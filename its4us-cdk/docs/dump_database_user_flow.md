# Whole-Graph Database Dump User Flow

This flow starts an authenticated whole-Neptune export and polls until the
export is complete. The dump endpoint does not accept a dataset ID; every node
and relationship is included.

Set the deployment-specific values first:

```bash
API_BASE="https://<api-host>/<stage>"
TOKEN="<access-token>"
```

- `<api-host>` is the API Gateway hostname or configured custom domain.
- `<stage>` is usually `dev`, `stage`, or `prod`.
- `TOKEN` must be accepted by the existing API authorizer.

## 1. Start the export

```bash
curl --request GET \
  --url "${API_BASE}/api/dump-database/export" \
  --header "Authorization: ${TOKEN}" \
  --header "Accept: application/json"
```

The endpoint returns quickly with `202 Accepted` because the graph export runs
asynchronously. Save the `exportId` and `snapshotDate` from the response.

Example response:

```json
{
  "level": "INFO",
  "message": "Whole Neptune graph export accepted for asynchronous processing.",
  "exportId": "550e8400-e29b-41d4-a716-446655440000",
  "exportPrefix": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/",
  "manifestKey": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/manifest.csv",
  "snapshotDate": "20261209",
  "status": "PENDING"
}
```

## 2. Check the export status

Replace the example values with the values returned by the start request:

```bash
EXPORT_ID="550e8400-e29b-41d4-a716-446655440000"
SNAPSHOT_DATE="20261209"

curl --request GET \
  --url "${API_BASE}/api/dump-database/status?exportId=${EXPORT_ID}&snapshotDate=${SNAPSHOT_DATE}" \
  --header "Authorization: ${TOKEN}" \
  --header "Accept: application/json"
```

Poll periodically while the status is `PENDING` or `RUNNING`.

Example running response:

```json
{
  "level": "INFO",
  "message": "Whole Neptune graph export is running.",
  "exportId": "550e8400-e29b-41d4-a716-446655440000",
  "exportPrefix": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/",
  "manifestKey": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/manifest.csv",
  "snapshotDate": "20261209",
  "status": "RUNNING"
}
```

## 3. Handle successful completion

An export is valid only when the status is `COMPLETED`. The manifest is
uploaded last and is the completion signal.

Example completed response:

```json
{
  "level": "SUCCESS",
  "message": "Whole Neptune graph export completed.",
  "exportId": "550e8400-e29b-41d4-a716-446655440000",
  "exportPrefix": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/",
  "manifestKey": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/manifest.csv",
  "snapshotDate": "20261209",
  "status": "COMPLETED",
  "files": 12,
  "recordCount": 123456,
  "fileRecords": {
    "dump/20261209/550e8400-e29b-41d4-a716-446655440000/nodes/OSM-NODE.csv": 100000,
    "dump/20261209/550e8400-e29b-41d4-a716-446655440000/relationships/FIRST.csv": 23456
  }
}
```

The CSV files and manifest are stored in the admin log bucket under the
returned `exportPrefix`. Use `manifestKey` to locate the manifest and the S3
download/API export integration to retrieve individual files.

## 4. Handle failure

Example failed response:

```json
{
  "level": "ERROR",
  "message": "Database export failed. Reference: 550e8400-e29b-41d4-a716-446655440000",
  "exportId": "550e8400-e29b-41d4-a716-446655440000",
  "exportPrefix": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/",
  "manifestKey": "dump/20261209/550e8400-e29b-41d4-a716-446655440000/manifest.csv",
  "status": "FAILED"
}
```

Do not consume a failed or incomplete prefix as a snapshot. A completed
manifest is not published for failed exports. Incomplete prefixes and aborted
multipart uploads are cleaned up by the admin log bucket lifecycle policy.
