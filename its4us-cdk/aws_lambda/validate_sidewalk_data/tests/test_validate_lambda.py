import json
import importlib.util
import os
import sys
import unittest
from unittest.mock import Mock, patch

MODULE_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "lambda_function.py")
MODULE_SPEC = importlib.util.spec_from_file_location("validate_sidewalk_lambda", MODULE_PATH)
lambda_function = importlib.util.module_from_spec(MODULE_SPEC)
sys.path.insert(0, os.path.dirname(MODULE_PATH))
sys.modules[MODULE_SPEC.name] = lambda_function
MODULE_SPEC.loader.exec_module(lambda_function)


class FakePaginator:
    def __init__(self, pages):
        self.pages = pages

    def paginate(self, **kwargs):
        return self.pages


class ValidatorTests(unittest.TestCase):
    def setUp(self):
        self.params = {
            "UPLOAD_BUCKET": "upload-bucket",
            "LOG_BUCKET": "admin-bucket",
            "FACTORS_FILE_KEY": "factors.csv",
            "FACTOR_FIELDS": {
                "Variable Name": "Variable Name",
                "Units": "Units",
                "Enumerated": "Enumerated",
            },
            "VALIDATION_HEADERS": ["File", "Row", "Column", "Info"],
        }

    def invoke(self, objects, download_side_effect=None):
        s3 = Mock()
        s3.get_paginator.return_value = FakePaginator([{"Contents": objects}])

        def download(bucket, key, path):
            if download_side_effect:
                download_side_effect(bucket, key, path)
            else:
                with open(path, "w", encoding="utf-8") as file:
                    if key == "factors.csv":
                        file.write("Variable Name,Units\nvalue,meters\n")
                    else:
                        file.write("value\n1.0\n")

        s3.download_file.side_effect = download
        with patch.object(lambda_function, "find_params", return_value=dict(self.params, location="  imports/2026/  ")), \
                patch.object(lambda_function.boto3, "client", return_value=s3):
            return lambda_function.lambda_handler({}, None), s3

    def test_valid_prefix_returns_normalized_json_and_excludes_folder_marker(self):
        objects = [{"Key": "imports/2026/"}] + [
            {"Key": f"imports/2026/{name}"}
            for name in lambda_function.SUPPORTED_FILES
        ]
        response, s3 = self.invoke(objects)
        body = json.loads(response["body"])
        self.assertEqual(response["statusCode"], 200)
        self.assertTrue(body["validationPassed"])
        self.assertEqual(body["location"], "imports/2026/")
        self.assertEqual(body["filesChecked"], len(lambda_function.SUPPORTED_FILES))
        self.assertEqual(body["filesSkipped"], ["imports/2026/"])
        s3.upload_file.assert_not_called()

    def test_missing_location_returns_400(self):
        with patch.object(lambda_function, "find_params", return_value=dict(self.params, location=" ")):
            response = lambda_function.lambda_handler({}, None)
        self.assertEqual(response["statusCode"], 400)
        self.assertEqual(response["headers"]["Content-Type"], "application/json")

    def test_unsafe_location_returns_400(self):
        with patch.object(lambda_function, "find_params", return_value=dict(self.params, location="imports/../secret")):
            response = lambda_function.lambda_handler({}, None)
        self.assertEqual(response["statusCode"], 400)

    def test_s3_uri_location_returns_400(self):
        with patch.object(lambda_function, "find_params", return_value=dict(self.params, location="s3://bucket/imports/2026/")):
            response = lambda_function.lambda_handler({}, None)
        self.assertEqual(response["statusCode"], 400)

    def test_empty_prefix_returns_404(self):
        response, _ = self.invoke([])
        self.assertEqual(response["statusCode"], 404)
        body = json.loads(response["body"])
        self.assertFalse(body["validationPassed"])
        self.assertEqual(body["missingFiles"], [])

    def test_validation_errors_return_log_metadata(self):
        objects = [{"Key": "imports/2026/unexpected.txt"}]
        response, s3 = self.invoke(objects)
        body = json.loads(response["body"])
        self.assertEqual(response["statusCode"], 200)
        self.assertFalse(body["validationPassed"])
        self.assertGreater(body["errorCount"], 0)
        self.assertEqual(body["validationLog"]["s3Location"], "s3://admin-bucket/" + body["validationLog"]["key"])
        s3.upload_file.assert_called_once()

    def test_s3_failure_returns_controlled_500(self):
        def fail(*args):
            raise RuntimeError("S3 failure")

        response, _ = self.invoke([], download_side_effect=fail)
        self.assertEqual(response["statusCode"], 500)
        self.assertEqual(response["headers"]["Content-Type"], "application/json")

    def test_malformed_csv_is_reported_as_validation_failure(self):
        objects = [{"Key": "imports/2026/osmnodes.csv"}]

        def download(bucket, key, path):
            with open(path, "w", encoding="utf-8") as file:
                if key == "factors.csv":
                    file.write("Variable Name,Units\nvalue,meters\n")
                else:
                    file.write('"unterminated\n')

        response, s3 = self.invoke(objects, download_side_effect=download)
        body = json.loads(response["body"])
        self.assertEqual(response["statusCode"], 200)
        self.assertFalse(body["validationPassed"])
        self.assertEqual(body["errorCount"], 1)
        s3.upload_file.assert_called_once()


if __name__ == "__main__":
    unittest.main()
