import json
import os
from datetime import datetime, timezone

try:
    import boto3
    from botocore.config import Config
except ModuleNotFoundError:
    boto3 = None
    Config = None

from history import (
    get_s3_client,
    list_pending_index_keys,
    read_history_record,
    read_latest_record,
    delete_pending_index,
    write_history_record,
    write_latest_record,
)


TERMINAL_FAILURE_MARKERS = (
    "FAILED",
    "UNEXPECTED_ERROR",
    "S3_READ_ERROR",
    "S3_ACCESS_DENIED_ERROR",
    "DATA_DEADLOCK",
    "INVALID_REQUEST",
)
TERMINAL_CANCEL_MARKERS = ("CANCELLED", "CANCELED")
TERMINAL_COMMITTED_MARKERS = ("COMMITTED_W_WRITE_CONFLICTS",)
MAX_STATUS_ERRORS = 3


def _as_dict(value):
    return value if isinstance(value, dict) else {}


def _loader_payload(response):
    payload = response.get("payload") if isinstance(response, dict) else None
    return payload if isinstance(payload, dict) else _as_dict(response)


def _find_value(value, keys):
    if isinstance(value, dict):
        for key in keys:
            if key in value and value[key] is not None:
                return value[key]
        for child in value.values():
            found = _find_value(child, keys)
            if found is not None:
                return found
    elif isinstance(value, list):
        for child in value:
            found = _find_value(child, keys)
            if found is not None:
                return found
    return None


def loader_status(response):
    payload = _loader_payload(response)
    overall_status = payload.get("overallStatus")
    if isinstance(overall_status, dict):
        status = overall_status.get("status")
    elif isinstance(overall_status, str):
        status = overall_status
    else:
        status = _find_value(payload, ("status",))
    return str(status).upper() if status is not None else "UNKNOWN"


def status_category(status):
    normalized = str(status).upper()
    if "COMPLETED" in normalized:
        return "completed"
    if any(marker in normalized for marker in TERMINAL_COMMITTED_MARKERS):
        return "completed"
    if any(marker in normalized for marker in TERMINAL_CANCEL_MARKERS):
        return "cancelled"
    if any(marker in normalized for marker in TERMINAL_FAILURE_MARKERS):
        return "failed"
    return "pending"


def parse_timestamp(value):
    if value is None:
        return None
    if isinstance(value, (int, float)):
        timestamp = float(value)
        if timestamp > 100000000000:
            timestamp /= 1000
        return datetime.fromtimestamp(timestamp, timezone.utc)

    value = str(value).strip()
    if not value:
        return None
    if value.isdigit():
        return parse_timestamp(int(value))
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def format_timestamp(value):
    parsed = parse_timestamp(value)
    return parsed.isoformat().replace("+00:00", "Z") if parsed else None


def duration_seconds(record, response, completed_at):
    payload = _loader_payload(response)
    overall_status = payload.get("overallStatus")
    total_time = (
        overall_status.get("totalTimeSpent")
        if isinstance(overall_status, dict)
        else _find_value(payload, ("totalTimeSpent", "durationSeconds"))
    )
    if isinstance(total_time, (int, float)):
        return round(float(total_time), 3)

    submitted_at = parse_timestamp(record.get("submittedAt"))
    completed_at_value = parse_timestamp(completed_at)
    if submitted_at and completed_at_value:
        return round((completed_at_value - submitted_at).total_seconds(), 3)
    return None


def update_record(record, response, observed_at=None):
    payload = _loader_payload(response)
    status = loader_status(response)
    category = status_category(status)
    record = dict(record)
    record["status"] = category
    record["loaderStatus"] = status
    record["updatedAt"] = observed_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    overall_status = payload.get("overallStatus")
    if isinstance(overall_status, dict):
        if overall_status.get("totalRecords") is not None:
            record["totalRecords"] = overall_status["totalRecords"]
        record["errorCount"] = sum(
            int(overall_status.get(field, 0) or 0)
            for field in ("parsingErrors", "datatypeMismatchErrors", "insertErrors")
        )
    else:
        for field, keys in {
            "totalRecords": ("totalRecords", "recordsTotal"),
            "loadedRecords": ("loadedRecords", "recordsLoaded", "totalLoaded"),
            "errorCount": ("errorCount", "errorsCount", "totalErrors"),
        }.items():
            value = _find_value(payload, keys)
            if value is not None:
                record[field] = value

    if category in ("completed", "failed", "cancelled"):
        completion_value = _find_value(payload, ("endTime", "completedAt"))
        if completion_value is None and isinstance(overall_status, dict):
            start_time = parse_timestamp(overall_status.get("startTime"))
            total_time = overall_status.get("totalTimeSpent")
            if start_time and isinstance(total_time, (int, float)):
                completion_value = start_time.timestamp() + float(total_time)
        completed_at = format_timestamp(completion_value) or record["updatedAt"]
        record["completedAt"] = completed_at
        record["durationSeconds"] = duration_seconds(record, response, completed_at)

    return record


def record_is_newer(candidate, existing):
    if not existing:
        return True
    candidate_time = parse_timestamp(candidate.get("completedAt"))
    existing_time = parse_timestamp(existing.get("completedAt"))
    if candidate_time is None:
        return False
    if existing_time is None:
        return True
    return candidate_time > existing_time


def get_neptune_client():
    if boto3 is None or Config is None:
        raise RuntimeError("boto3 is required to track bulk-load history")
    endpoint = os.environ["BASE_DB_URL"]
    return boto3.client(
        "neptunedata",
        endpoint_url=endpoint,
        config=Config(read_timeout=30, retries={"total_max_attempts": 1}),
    )


def get_events_client():
    if boto3 is None:
        raise RuntimeError("boto3 is required to control bulk-load tracking")
    return boto3.client("events")


def track_pending_loads(
    s3_client,
    neptune_client,
    bucket,
    history_prefix,
    logger=None,
    events_client=None,
    rule_name=None,
):
    processed = {"pending": 0, "completed": 0, "failed": 0, "cancelled": 0, "errors": 0}
    latest = None
    try:
        latest = read_latest_record(s3_client, bucket, history_prefix)
    except Exception as error:
        error_code = getattr(error, "response", {}).get("Error", {}).get("Code")
        if error_code not in ("NoSuchKey", "404", "NoSuchBucket"):
            raise

    pending_keys = list_pending_index_keys(s3_client, bucket, history_prefix)
    for pending_key in pending_keys:
        try:
            pending = read_history_record(s3_client, bucket, pending_key)
            record = read_history_record(s3_client, bucket, pending["recordKey"])
            status = record.get("status")
            if status == "completed":
                if record_is_newer(record, latest):
                    write_latest_record(s3_client, bucket, history_prefix, record)
                    latest = record
                delete_pending_index(s3_client, bucket, history_prefix, record["loadId"])
                continue
            if status in ("failed", "cancelled"):
                delete_pending_index(s3_client, bucket, history_prefix, record["loadId"])
                continue
            if status not in ("pending", "in_progress"):
                continue

            if status in ("pending", "in_progress"):
                processed["pending"] += 1
                try:
                    response = neptune_client.get_loader_job_status(
                        loadId=record["loadId"],
                        details=True,
                        errors=True,
                        errorsPerPage=100,
                        page=1,
                    )
                    updated_record = update_record(record, response)
                except Exception as error:
                    updated_record = dict(record)
                    status_errors = int(record.get("statusErrorCount", 0)) + 1
                    updated_record["statusErrorCount"] = status_errors
                    updated_record["lastStatusError"] = str(error)
                    updated_record["updatedAt"] = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
                    if status_errors >= MAX_STATUS_ERRORS:
                        updated_record["status"] = "failed"
                        updated_record["completedAt"] = updated_record["updatedAt"]
                    write_history_record(s3_client, bucket, history_prefix, updated_record)
                    if logger:
                        logger.warning("Neptune status attempt %s failed for %s: %s", status_errors, pending_key, error)
                    if updated_record["status"] == "failed":
                        delete_pending_index(s3_client, bucket, history_prefix, updated_record["loadId"])
                    continue
                write_history_record(s3_client, bucket, history_prefix, updated_record)

            category = updated_record["status"]
            if category == "completed":
                processed["completed"] += 1
                if record_is_newer(updated_record, latest):
                    write_latest_record(s3_client, bucket, history_prefix, updated_record)
                    latest = updated_record
                delete_pending_index(s3_client, bucket, history_prefix, updated_record["loadId"])
            elif category == "failed":
                processed["failed"] += 1
                delete_pending_index(s3_client, bucket, history_prefix, updated_record["loadId"])
            elif category == "cancelled":
                processed["cancelled"] += 1
                delete_pending_index(s3_client, bucket, history_prefix, updated_record["loadId"])
        except Exception as error:
            processed["errors"] += 1
            if logger:
                logger.exception("Failed to track bulk-load history record %s: %s", pending_key, error)

    processed["pendingRemaining"] = len(list_pending_index_keys(s3_client, bucket, history_prefix))
    if processed["pendingRemaining"] == 0 and events_client and rule_name:
        events_client.disable_rule(Name=rule_name)
        processed["pendingRemaining"] = len(list_pending_index_keys(s3_client, bucket, history_prefix))
        if processed["pendingRemaining"]:
            events_client.enable_rule(Name=rule_name)
    return processed


def lambda_handler(event, context):
    s3_client = get_s3_client()
    neptune_client = get_neptune_client()
    events_client = get_events_client()
    result = track_pending_loads(
        s3_client,
        neptune_client,
        os.environ["ADMIN_LOG_BUCKET"],
        os.environ.get("BULK_LOAD_HISTORY_PREFIX", "bulk-load-history/"),
        events_client=events_client,
        rule_name=os.environ["BULK_LOAD_TRACKER_RULE_NAME"],
    )
    return {"statusCode": 200, "body": json.dumps(result)}
