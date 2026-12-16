import os


def _get_s3_buckets():
    configured_buckets = os.environ.get('S3_BUCKETS') or os.environ.get('S3_BUCKET')
    if not configured_buckets:
        return ()
    buckets = tuple(bucket.strip() for bucket in configured_buckets.split(',') if bucket.strip())
    if not buckets:
        return ()
    return buckets

DB_CONFIG = {
    'host': 'sql_host',
    'port': 3306,
    'user': 'your_username',
    'password': 'your_password',
    'database': 'wheelchair_playback',
}

AWS_CONFIG = {
    'region': os.environ.get('AWS_REGION', 'us-east-1'),
    's3_buckets': _get_s3_buckets(),
    's3_prefix': os.environ.get('S3_PREFIX', 'sql-neptune-import/'),
}

# Set to True for initial full load, False for incremental updates
FULL_LOAD = False
