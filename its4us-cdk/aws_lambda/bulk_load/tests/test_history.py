import json
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from history import (
    create_pending_record,
    extract_load_id,
    history_record_key,
    infer_source,
    pending_index_key,
    summarize_s3_prefix,
)


class FakeS3Client:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.requests = []

    def list_objects_v2(self, **request):
        self.requests.append(request)
        return next(self.pages)


class HistoryTests(unittest.TestCase):
    def test_extracts_nested_loader_id(self):
        payload = {"status": "200 OK", "payload": {"loadId": "load-123"}}
        self.assertEqual(extract_load_id(payload), "load-123")

    def test_creates_pending_sql_record(self):
        record = create_pending_record(
            "stage",
            "upload-bucket",
            "sql-neptune-import/20261116/",
            {"payload": {"loadId": "load-123"}},
            submitted_at="2026-11-16T05:02:13Z",
            metadata={"fileCount": 12, "sizeBytes": 1234},
        )

        self.assertEqual(record["loadId"], "load-123")
        self.assertEqual(record["status"], "pending")
        self.assertEqual(record["source"], "sql")
        self.assertEqual(record["fileCount"], 12)
        self.assertEqual(record["sizeBytes"], 1234)
        self.assertEqual(record["s3Location"], "s3://upload-bucket/sql-neptune-import/20261116/")

    def test_infers_file_source(self):
        self.assertEqual(infer_source("impedance/file.csv"), "file")

    def test_summarizes_paginated_prefix(self):
        client = FakeS3Client([
            {
                "Contents": [{"Key": "a.csv", "Size": 10}],
                "IsTruncated": True,
                "NextContinuationToken": "next",
            },
            {
                "Contents": [{"Key": "b.csv", "Size": 25}],
                "IsTruncated": False,
            },
        ])

        self.assertEqual(
            summarize_s3_prefix(client, "bucket", "prefix/"),
            {"fileCount": 2, "sizeBytes": 35},
        )
        self.assertEqual(client.requests[1]["ContinuationToken"], "next")

    def test_history_key_sanitizes_load_id(self):
        self.assertEqual(
            history_record_key("bulk-load-history/", "load/123"),
            "bulk-load-history/records/load-123.json",
        )

    def test_rejects_unsafe_location(self):
        with self.assertRaises(ValueError):
            create_pending_record("stage", "bucket", "sql/../other/", {"loadId": "load"})

    def test_pending_index_sanitizes_load_id(self):
        self.assertEqual(
            pending_index_key("bulk-load-history/", "load/123"),
            "bulk-load-history/pending/load-123.json",
        )


if __name__ == "__main__":
    unittest.main()
