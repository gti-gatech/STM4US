import json
from datetime import datetime, timezone

try:
    import boto3
except ModuleNotFoundError:
    boto3 = None


SQL_IMPORT_PREFIX = "sql-neptune-import/"


def utc_now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def extract_load_id(response_payload):
    if isinstance(response_payload, dict):
        for key in ("loadId", "loadID", "load_id"):
            if response_payload.get(key):
                return str(response_payload[key])
        for value in response_payload.values():
            load_id = extract_load_id(value)
            if load_id:
                return load_id
    elif isinstance(response_payload, list):
        for value in response_payload:
            load_id = extract_load_id(value)
            if load_id:
                return load_id
    elif isinstance(response_payload, str):
        try:
            return extract_load_id(json.loads(response_payload))
        except json.JSONDecodeError:
            return None
    return None


def normalize_location(location):
    return str(location or "").strip().lstrip("/")


def validate_location(location):
    normalized = normalize_location(location)
    if not normalized or normalized.startswith("s3://"):
        raise ValueError("location must be a non-empty S3 key or prefix")
    parts = normalized.rstrip("/").split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError("location contains an unsafe path")
    return normalized


def infer_source(location):
    return "sql" if validate_location(location).startswith(SQL_IMPORT_PREFIX) else "file"


def summarize_s3_prefix(s3_client, bucket, location):
    prefix = validate_location(location)
    file_count = 0
    size_bytes = 0
    continuation_token = None

    while True:
        request = {"Bucket": bucket, "Prefix": prefix}
        if continuation_token:
            request["ContinuationToken"] = continuation_token
        response = s3_client.list_objects_v2(**request)
        for item in response.get("Contents", []):
            file_count += 1
            size_bytes += item.get("Size", 0)

        if not response.get("IsTruncated"):
            break
        continuation_token = response.get("NextContinuationToken")
        if not continuation_token:
            break

    return {"fileCount": file_count, "sizeBytes": size_bytes}


def create_pending_record(stage, bucket, location, response_payload, submitted_at=None, metadata=None):
    load_id = extract_load_id(response_payload)
    if not load_id:
        raise ValueError("Neptune loader response did not contain a load ID")

    normalized_location = validate_location(location)
    record = {
        "loadId": load_id,
        "stage": stage,
        "status": "pending",
        "source": infer_source(location),
        "s3Location": f"s3://{bucket}/{normalized_location}",
        "submittedAt": submitted_at or utc_now(),
        "completedAt": None,
        "durationSeconds": None,
        "fileCount": None,
        "sizeBytes": None,
        "totalRecords": None,
        "loadedRecords": None,
        "errorCount": None,
    }
    if metadata:
        record.update({key: metadata[key] for key in ("fileCount", "sizeBytes") if key in metadata})
    return record


def history_record_key(history_prefix, load_id):
    safe_load_id = safe_load_id_value(load_id)
    return f"{history_prefix.rstrip('/')}/records/{safe_load_id}.json"


def safe_load_id_value(load_id):
    return "".join(
        character if character.isalnum() or character in "-_." else "-"
        for character in str(load_id)
    )


def write_history_record(s3_client, bucket, history_prefix, record):
    key = history_record_key(history_prefix, record["loadId"])
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(record).encode("utf-8"),
        ContentType="application/json",
    )
    return key


def read_history_record(s3_client, bucket, key):
    response = s3_client.get_object(Bucket=bucket, Key=key)
    body = response["Body"].read()
    if isinstance(body, bytes):
        body = body.decode("utf-8")
    return json.loads(body)


def latest_history_key(history_prefix):
    return f"{history_prefix.rstrip('/')}/latest.json"


def pending_index_key(history_prefix, load_id):
    return f"{history_prefix.rstrip('/')}/pending/{safe_load_id_value(load_id)}.json"


def write_pending_index(s3_client, bucket, history_prefix, record):
    key = pending_index_key(history_prefix, record["loadId"])
    body = json.dumps({
        "loadId": record["loadId"],
        "recordKey": history_record_key(history_prefix, record["loadId"]),
    }).encode("utf-8")
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json",
    )
    return key


def delete_pending_index(s3_client, bucket, history_prefix, load_id):
    key = pending_index_key(history_prefix, load_id)
    s3_client.delete_object(Bucket=bucket, Key=key)
    return key


def list_pending_index_keys(s3_client, bucket, history_prefix):
    prefix = f"{history_prefix.rstrip('/')}/pending/"
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item.get("Key")
            if key and key.endswith(".json"):
                keys.append(key)
    return keys


def write_latest_record(s3_client, bucket, history_prefix, record):
    key = latest_history_key(history_prefix)
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(record).encode("utf-8"),
        ContentType="application/json",
    )
    return key


def read_latest_record(s3_client, bucket, history_prefix):
    return read_history_record(s3_client, bucket, latest_history_key(history_prefix))


def list_record_keys(s3_client, bucket, history_prefix):
    prefix = f"{history_prefix.rstrip('/')}/records/"
    paginator = s3_client.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item.get("Key")
            if key and key.endswith(".json"):
                keys.append(key)
    return keys


def get_s3_client():
    if boto3 is None:
        raise RuntimeError("boto3 is required to write bulk-load history")
    return boto3.client("s3")


def collect_s3_metadata(s3_client, bucket, location):
    try:
        return summarize_s3_prefix(s3_client, bucket, location), None
    except Exception as error:
        return {"fileCount": None, "sizeBytes": None}, str(error)
