import json
import os
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

import latest_lambda


class LatestLambdaTests(unittest.TestCase):
    def test_returns_latest_date_and_location(self):
        latest = {
            "loadId": "load-123",
            "completedAt": "2026-11-16T05:04:42Z",
            "s3Location": "s3://upload-bucket/sql-neptune-import/20261116/",
            "status": "completed",
        }

        with patch.object(latest_lambda, "get_s3_client") as get_s3_client, \
                patch.object(latest_lambda, "read_latest_record", return_value=latest), \
                patch.dict(os.environ, {
                    "ADMIN_LOG_BUCKET": "admin-log-bucket",
                    "BULK_LOAD_HISTORY_PREFIX": "bulk-load-history/",
                }, clear=False):
            response = latest_lambda.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(
            json.loads(response["body"]),
            {
                "loadId": "load-123",
                "latestImportDate": "2026-11-16T05:04:42Z",
                "s3Location": "s3://upload-bucket/sql-neptune-import/20261116/",
            },
        )
        get_s3_client.assert_called_once_with()

    def test_returns_nulls_when_latest_record_does_not_exist(self):
        error = Exception("not found")
        error.response = {"Error": {"Code": "NoSuchKey", "Message": "not found"}}

        with patch.object(latest_lambda, "get_s3_client"), \
                patch.object(latest_lambda, "read_latest_record", side_effect=error), \
                patch.dict(os.environ, {"ADMIN_LOG_BUCKET": "bucket"}, clear=False):
            response = latest_lambda.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 200)
        self.assertEqual(
            json.loads(response["body"]),
            {"loadId": None, "latestImportDate": None, "s3Location": None},
        )

    def test_returns_server_error_for_invalid_history(self):
        with patch.object(latest_lambda, "get_s3_client"), \
                patch.object(latest_lambda, "read_latest_record", side_effect=ValueError("bad json")), \
                patch.dict(os.environ, {"ADMIN_LOG_BUCKET": "bucket"}, clear=False):
            response = latest_lambda.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(
            json.loads(response["body"]),
            {"message": "Latest import history is invalid"},
        )

    def test_returns_server_error_for_non_object_history(self):
        with patch.object(latest_lambda, "get_s3_client"), \
                patch.object(latest_lambda, "read_latest_record", return_value=[]), \
                patch.dict(os.environ, {"ADMIN_LOG_BUCKET": "bucket"}, clear=False):
            response = latest_lambda.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 500)

    def test_returns_server_error_for_pending_history(self):
        with patch.object(latest_lambda, "get_s3_client"), \
                patch.object(latest_lambda, "read_latest_record", return_value={"status": "pending"}), \
                patch.dict(os.environ, {"ADMIN_LOG_BUCKET": "bucket"}, clear=False):
            response = latest_lambda.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 500)

    def test_legacy_completed_history_returns_null_load_id(self):
        latest = {
            "completedAt": "2026-11-16T05:04:42Z",
            "s3Location": "s3://bucket/sql-neptune-import/20261116/",
            "status": "completed",
        }

        with patch.object(latest_lambda, "get_s3_client"), \
                patch.object(latest_lambda, "read_latest_record", return_value=latest), \
                patch.dict(os.environ, {"ADMIN_LOG_BUCKET": "bucket"}, clear=False):
            response = latest_lambda.lambda_handler({}, None)

        self.assertEqual(response["statusCode"], 200)
        self.assertIsNone(json.loads(response["body"])["loadId"])


if __name__ == "__main__":
    unittest.main()
