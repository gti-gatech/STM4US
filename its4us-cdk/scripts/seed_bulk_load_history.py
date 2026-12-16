import argparse
import json
import os
from datetime import datetime
import re

import boto3


def parse_timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.isoformat().replace("+00:00", "Z")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--stage", required=True, choices=("dev", "stage", "prod"))
    parser.add_argument("--load-id", required=True)
    parser.add_argument("--s3-location", required=True)
    parser.add_argument("--completed-at", required=True)
    parser.add_argument("--history-prefix", default="bulk-load-history/")
    args = parser.parse_args()

    safe_load_id = re.sub(r"[^A-Za-z0-9_.-]", "-", args.load_id).strip("-")
    if not safe_load_id:
        parser.error("--load-id must contain at least one safe key character")

    completed_at = parse_timestamp(args.completed_at)
    record = {
        "loadId": args.load_id,
        "stage": args.stage,
        "status": "completed",
        "source": "sql" if "/sql-neptune-import/" in args.s3_location else "file",
        "s3Location": args.s3_location,
        "submittedAt": completed_at,
        "completedAt": completed_at,
        "durationSeconds": None,
        "fileCount": None,
        "sizeBytes": None,
        "totalRecords": None,
        "loadedRecords": None,
        "errorCount": None,
        "seeded": True,
    }
    prefix = args.history_prefix.rstrip("/")
    client = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-2"))
    body = json.dumps(record).encode("utf-8")
    client.put_object(
        Bucket=args.bucket,
        Key=f"{prefix}/records/{safe_load_id}.json",
        Body=body,
        ContentType="application/json",
    )
    client.put_object(
        Bucket=args.bucket,
        Key=f"{prefix}/latest.json",
        Body=body,
        ContentType="application/json",
    )
    print(json.dumps({"bucket": args.bucket, "latestKey": f"{prefix}/latest.json"}))


if __name__ == "__main__":
    main()
