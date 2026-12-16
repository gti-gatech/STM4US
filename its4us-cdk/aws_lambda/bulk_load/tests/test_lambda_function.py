import json
import os
import sys
import types
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

requests_stub = types.ModuleType("requests")
requests_stub.post = None
sys.modules.setdefault("requests", requests_stub)

import lambda_function


class FakeResponse:
    def __init__(self, payload, text=None, error=None):
        self.payload = payload
        self.text = text if text is not None else json.dumps(payload)
        self.error = error

    def raise_for_status(self):
        if self.error:
            raise self.error

    def json(self):
        return self.payload


class BulkLoadLambdaTests(unittest.TestCase):
    def setUp(self):
        self.params = {
            "LOADER_URL": "https://neptune.example/loader",
            "UPLOAD_BUCKET": "upload-bucket",
            "ADMIN_LOG_BUCKET": "admin-log-bucket",
            "BULK_LOAD_HISTORY_PREFIX": "bulk-load-history/",
            "location": "sql-neptune-import/20261116/",
        }
        self.environment = {
            "STAGE": "stage",
            "NEPTUNE_S3_ROLE_ARN": "arn:aws:iam::123456789012:role/neptune-s3-read-access",
            "AWS_REGION_NAME": "us-east-1",
            "BULK_LOAD_TRACKER_RULE_NAME": "bulk-load-tracker-stage",
        }

    def test_missing_location_returns_bad_request_without_submitting(self):
        params = dict(self.params, location=None)

        with patch.object(lambda_function, "find_params", return_value=params), \
                patch.object(lambda_function.requests, "post") as post:
            response = lambda_function.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 400)
        post.assert_not_called()

    def test_failed_loader_submission_does_not_write_history(self):
        failed_response = FakeResponse(
            {"message": "loader unavailable"},
            error=RuntimeError("loader unavailable"),
        )

        with patch.object(lambda_function, "find_params", return_value=self.params), \
                patch.object(lambda_function.requests, "post", return_value=failed_response), \
                patch.object(lambda_function, "get_s3_client") as get_s3_client, \
                patch.dict(os.environ, self.environment, clear=False):
            response = lambda_function.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 502)
        get_s3_client.assert_not_called()

    def test_successful_submission_writes_pending_history(self):
        response = FakeResponse({"payload": {"loadId": "load-123"}}, text='{"payload":{"loadId":"load-123"}}')
        s3_client = Mock()

        with patch.object(lambda_function, "find_params", return_value=self.params), \
                patch.object(lambda_function.requests, "post", return_value=response) as post, \
                patch.object(lambda_function, "get_s3_client", return_value=s3_client), \
                patch.object(
                    lambda_function,
                    "collect_s3_metadata",
                    return_value=({"fileCount": 12, "sizeBytes": 3456}, None),
                ), \
                patch.object(lambda_function, "write_history_record", return_value="history-key") as write_record, \
                patch.object(lambda_function, "write_pending_index", return_value="pending-key") as write_pending, \
                patch.object(lambda_function, "get_events_client") as get_events_client, \
                patch.dict(os.environ, self.environment, clear=False):
            result = lambda_function.lambda_handler({}, None)

        self.assertEqual(result["statusCode"], 200)
        self.assertEqual(result["body"], response.text)
        post.assert_called_once()
        request = post.call_args.kwargs["json"]
        self.assertEqual(request["source"], "s3://upload-bucket/sql-neptune-import/20261116/")
        write_record.assert_called_once()
        write_pending.assert_called_once()
        get_events_client.return_value.enable_rule.assert_called_once_with(
            Name="bulk-load-tracker-stage"
        )
        record = write_record.call_args.args[3]
        self.assertEqual(record["loadId"], "load-123")
        self.assertEqual(record["status"], "pending")
        self.assertEqual(record["source"], "sql")
        self.assertEqual(record["fileCount"], 12)
        self.assertEqual(record["sizeBytes"], 3456)

    def test_impedance_location_is_recorded_as_file_source_but_not_special_cased(self):
        response = FakeResponse({"loadId": "load-file"})
        s3_client = Mock()
        params = dict(self.params, location="impedance/impedance.csv")

        with patch.object(lambda_function, "find_params", return_value=params), \
                patch.object(lambda_function.requests, "post", return_value=response), \
                patch.object(lambda_function, "get_s3_client", return_value=s3_client), \
                patch.object(
                    lambda_function,
                    "collect_s3_metadata",
                    return_value=({"fileCount": 1, "sizeBytes": 10}, None),
                ), \
                patch.object(lambda_function, "write_history_record", return_value="history-key") as write_record, \
                patch.dict(os.environ, self.environment, clear=False):
            lambda_function.lambda_handler({}, None)

        record = write_record.call_args.args[3]
        self.assertEqual(record["source"], "file")

    def test_tracking_failure_does_not_report_accepted_load_as_retryable_failure(self):
        response = FakeResponse({"payload": {"loadId": "load-accepted"}})
        s3_client = Mock()

        with patch.object(lambda_function, "find_params", return_value=self.params), \
                patch.object(lambda_function.requests, "post", return_value=response), \
                patch.object(lambda_function, "get_s3_client", return_value=s3_client), \
                patch.object(lambda_function, "collect_s3_metadata", return_value=({}, None)), \
                patch.object(lambda_function, "get_events_client", side_effect=RuntimeError("events unavailable")), \
                patch.dict(os.environ, self.environment, clear=False):
            result = lambda_function.lambda_handler({}, None)

        self.assertEqual(result["statusCode"], 202)
        body = json.loads(result["body"])
        self.assertEqual(body["loadId"], "load-accepted")
        self.assertFalse(body["trackingEnabled"])

    def test_index_failure_does_not_report_accepted_load_as_retryable_failure(self):
        response = FakeResponse({"payload": {"loadId": "load-indexed"}})
        s3_client = Mock()

        with patch.object(lambda_function, "find_params", return_value=self.params), \
                patch.object(lambda_function.requests, "post", return_value=response), \
                patch.object(lambda_function, "get_s3_client", return_value=s3_client), \
                patch.object(lambda_function, "collect_s3_metadata", return_value=({}, None)), \
                patch.object(lambda_function, "write_history_record", side_effect=RuntimeError("s3 unavailable")), \
                patch.dict(os.environ, self.environment, clear=False):
            result = lambda_function.lambda_handler({}, None)

        self.assertEqual(result["statusCode"], 202)
        body = json.loads(result["body"])
        self.assertEqual(body["loadId"], "load-indexed")
        self.assertFalse(body["trackingEnabled"])


if __name__ == "__main__":
    unittest.main()
