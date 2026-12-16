import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from tracker_lambda import (
    record_is_newer,
    status_category,
    track_pending_loads,
    update_record,
)


class Body:
    def __init__(self, value):
        self.value = value

    def read(self):
        return json.dumps(self.value).encode("utf-8")


class FakePaginator:
    def __init__(self, keys):
        self.keys = keys

    def paginate(self, **kwargs):
        prefix = kwargs.get("Prefix", "")
        return [{"Contents": [{"Key": key} for key in self.keys if key.startswith(prefix)]}]


class FakeS3Client:
    def __init__(self, records, latest=None):
        self.records = records
        self.latest = latest
        self.puts = {}
        self.deletes = []

    def get_object(self, Bucket, Key):
        if Key.endswith("/latest.json"):
            if self.latest is None:
                error = Exception("missing latest")
                error.response = {"Error": {"Code": "NoSuchKey"}}
                raise error
            return {"Body": Body(self.latest)}
        return {"Body": Body(self.records[Key])}

    def get_paginator(self, name):
        return FakePaginator(list(self.records))

    def put_object(self, Bucket, Key, Body, ContentType):
        value = json.loads(Body.decode("utf-8"))
        self.puts[Key] = value
        if Key.endswith("/latest.json"):
            self.latest = value
        else:
            self.records[Key] = value

    def delete_object(self, Bucket, Key):
        self.deletes.append(Key)
        self.records.pop(Key, None)


class FakeNeptuneClient:
    def __init__(self, statuses):
        self.statuses = statuses

    def get_loader_job_status(self, loadId, **kwargs):
        return self.statuses[loadId]


class TrackerTests(unittest.TestCase):
    def test_status_categories(self):
        self.assertEqual(status_category("LOAD_IN_PROGRESS"), "pending")
        self.assertEqual(status_category("LOAD_COMPLETED"), "completed")
        self.assertEqual(status_category("LOAD_FAILED"), "failed")
        self.assertEqual(status_category("LOAD_CANCELLED"), "cancelled")
        self.assertEqual(status_category("LOAD_UNEXPECTED_ERROR"), "failed")
        self.assertEqual(status_category("LOAD_COMMITTED_W_WRITE_CONFLICTS"), "completed")

    def test_completed_record_contains_loader_metadata(self):
        record = {
            "loadId": "load-1",
            "status": "pending",
            "submittedAt": "2026-11-16T05:00:00Z",
        }
        updated = update_record(
            record,
            {
                "payload": {
                    "overallStatus": {
                        "status": "LOAD_COMPLETED",
                        "totalRecords": 100,
                        "parsingErrors": 1,
                        "datatypeMismatchErrors": 1,
                        "insertErrors": 0,
                        "totalTimeSpent": 2.5,
                    },
                }
            },
            observed_at="2026-11-16T05:00:05Z",
        )

        self.assertEqual(updated["status"], "completed")
        self.assertEqual(updated["loaderStatus"], "LOAD_COMPLETED")
        self.assertEqual(updated["totalRecords"], 100)
        self.assertEqual(updated["errorCount"], 2)
        self.assertEqual(updated["durationSeconds"], 2.5)
        self.assertEqual(updated["completedAt"], "2026-11-16T05:00:05Z")

    def test_tracker_updates_completed_and_failed_records_and_latest(self):
        records = {
            "bulk-load-history/pending/load-1.json": {
                "loadId": "load-1",
                "recordKey": "bulk-load-history/records/load-1.json",
            },
            "bulk-load-history/pending/load-2.json": {
                "loadId": "load-2",
                "recordKey": "bulk-load-history/records/load-2.json",
            },
            "bulk-load-history/records/load-1.json": {
                "loadId": "load-1",
                "status": "pending",
                "submittedAt": "2026-11-16T05:00:00Z",
            },
            "bulk-load-history/records/load-2.json": {
                "loadId": "load-2",
                "status": "pending",
                "submittedAt": "2026-11-16T05:01:00Z",
            },
        }
        s3_client = FakeS3Client(records)
        neptune_client = FakeNeptuneClient({
            "load-1": {"overallStatus": "LOAD_COMPLETED"},
            "load-2": {"overallStatus": "LOAD_FAILED"},
        })

        result = track_pending_loads(
            s3_client,
            neptune_client,
            "admin-bucket",
            "bulk-load-history/",
        )

        self.assertEqual(result, {"pending": 2, "completed": 1, "failed": 1, "cancelled": 0, "errors": 0, "pendingRemaining": 0})
        self.assertEqual(s3_client.records["bulk-load-history/records/load-1.json"]["status"], "completed")
        self.assertEqual(s3_client.records["bulk-load-history/records/load-2.json"]["status"], "failed")
        self.assertEqual(s3_client.latest["loadId"], "load-1")
        self.assertEqual(
            set(s3_client.deletes),
            {
                "bulk-load-history/pending/load-1.json",
                "bulk-load-history/pending/load-2.json",
            },
        )

    def test_tracker_disables_rule_when_pending_index_is_empty(self):
        records = {
            "bulk-load-history/pending/load-1.json": {
                "loadId": "load-1",
                "recordKey": "bulk-load-history/records/load-1.json",
            },
            "bulk-load-history/records/load-1.json": {
                "loadId": "load-1",
                "status": "pending",
                "submittedAt": "2026-11-16T05:00:00Z",
            },
        }
        s3_client = FakeS3Client(records)
        events_client = unittest.mock.Mock()
        result = track_pending_loads(
            s3_client,
            FakeNeptuneClient({"load-1": {"overallStatus": "LOAD_FAILED"}}),
            "admin-bucket",
            "bulk-load-history/",
            events_client=events_client,
            rule_name="bulk-load-tracker-stage",
        )

        self.assertEqual(result["pendingRemaining"], 0)
        events_client.disable_rule.assert_called_once_with(Name="bulk-load-tracker-stage")

    def test_tracker_reenables_rule_if_work_arrives_during_shutdown(self):
        records = {}
        s3_client = FakeS3Client(records)
        events_client = unittest.mock.Mock()

        def disable_rule(Name):
            s3_client.records["bulk-load-history/pending/load-2.json"] = {
                "loadId": "load-2",
                "recordKey": "bulk-load-history/records/load-2.json",
            }

        events_client.disable_rule.side_effect = disable_rule
        result = track_pending_loads(
            s3_client,
            FakeNeptuneClient({}),
            "admin-bucket",
            "bulk-load-history/",
            events_client=events_client,
            rule_name="bulk-load-tracker-stage",
        )

        self.assertEqual(result["pendingRemaining"], 1)
        events_client.disable_rule.assert_called_once_with(Name="bulk-load-tracker-stage")
        events_client.enable_rule.assert_called_once_with(Name="bulk-load-tracker-stage")

    def test_tracker_does_not_replace_newer_latest_record(self):
        candidate = {"completedAt": "2026-11-16T05:00:00Z"}
        existing = {"completedAt": "2026-11-16T06:00:00Z"}
        self.assertFalse(record_is_newer(candidate, existing))

    def test_documented_nested_status_is_parsed(self):
        updated = update_record(
            {"loadId": "load-1", "status": "pending", "submittedAt": "2026-11-16T05:00:00Z"},
            {"payload": {"overallStatus": {"status": "LOAD_FAILED", "startTime": 1794805200, "totalTimeSpent": 5}}},
            observed_at="2026-11-16T05:00:05Z",
        )
        self.assertEqual(updated["loaderStatus"], "LOAD_FAILED")
        self.assertEqual(updated["status"], "failed")
        self.assertEqual(updated["durationSeconds"], 5)


if __name__ == "__main__":
    unittest.main()
