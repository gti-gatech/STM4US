import json
import logging
import os

from history import get_s3_client, read_latest_record


logger = logging.getLogger(__name__)


def lambda_handler(event, context):
    s3_client = get_s3_client()
    bucket = os.environ["ADMIN_LOG_BUCKET"]
    history_prefix = os.environ.get("BULK_LOAD_HISTORY_PREFIX", "bulk-load-history/")

    try:
        latest = read_latest_record(s3_client, bucket, history_prefix)
    except (KeyError, TypeError, ValueError):
        return {
            "statusCode": 500,
            "body": json.dumps({"message": "Latest import history is invalid"}),
        }
    except Exception as error:
        error_code = getattr(error, "response", {}).get("Error", {}).get("Code")
        if error_code in ("NoSuchKey", "404", "NoSuchBucket"):
            latest = None
        else:
            return {
                "statusCode": 500,
                "body": json.dumps({"message": "Unable to retrieve latest import"}),
            }
    if latest is not None and (
        not isinstance(latest, dict)
        or latest.get("status") != "completed"
        or not latest.get("completedAt")
        or not latest.get("s3Location")
    ):
        logger.error("Latest import history is malformed")
        return {
            "statusCode": 500,
            "body": json.dumps({"message": "Latest import history is invalid"}),
        }

    if latest is not None and not latest.get("loadId"):
        logger.warning("Latest completed import history record does not contain loadId")

    response = {
        "loadId": latest.get("loadId") if latest else None,
        "latestImportDate": latest.get("completedAt") if latest else None,
        "s3Location": latest.get("s3Location") if latest else None,
    }
    return {
        "statusCode": 200,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(response),
    }
