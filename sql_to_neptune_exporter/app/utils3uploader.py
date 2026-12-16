"""
S3 upload utilities.
"""
import os
from typing import List
from dbconfig import AWS_CONFIG

try:
    import boto3
except ModuleNotFoundError:
    boto3 = None


def upload_to_s3(local_files: List[str], logger, timestamp_folder: str = None) -> dict:
    """
    Upload CSV files to every configured S3 bucket with an optional folder.
    
    Args:
        local_files: List of local file paths to upload
        logger: Logger instance
        timestamp_folder: Optional timestamp folder name (e.g., '20240820_120000')
        
    Returns:
        A structured result with per-bucket upload details and failures.
    """
    s3_buckets = AWS_CONFIG.get('s3_buckets', ())
    s3_prefix = AWS_CONFIG.get('s3_prefix', 'sql-neptune-import/')

    if isinstance(s3_buckets, str):
        s3_buckets = (s3_buckets,)

    s3_prefix = s3_prefix.strip('/') + '/'
    
    # Add timestamp folder to prefix if provided
    if timestamp_folder:
        s3_prefix = f"{s3_prefix}{timestamp_folder}/"

    result = {
        'success': False,
        'prefix': s3_prefix,
        'file_count': len(local_files),
        'total_size_bytes': 0,
        'buckets': [],
        'failures': [],
    }

    if not s3_buckets:
        message = 'No S3 upload buckets configured'
        logger.error(message)
        result['failures'].append({'bucket': None, 'error': message})
        return result

    missing_files = [local_file for local_file in local_files if not os.path.exists(local_file)]
    for local_file in missing_files:
        message = f'File not found: {local_file}'
        logger.error(message)
        result['failures'].append({'bucket': None, 'file': local_file, 'error': message})

    file_details = []
    for local_file in local_files:
        if os.path.exists(local_file):
            file_details.append({
                'path': local_file,
                'name': os.path.basename(local_file),
                'size_bytes': os.path.getsize(local_file),
            })

    result['total_size_bytes'] = sum(file['size_bytes'] for file in file_details)

    if boto3 is None:
        message = 'boto3 is required for S3 uploads'
        logger.error(message)
        result['failures'].append({'bucket': None, 'error': message})
        return result

    try:
        s3_client = boto3.client('s3', region_name=AWS_CONFIG.get('region'))
    except Exception as error:
        message = f'Failed to create S3 client: {error}'
        logger.error(message, exc_info=True)
        result['failures'].append({'bucket': None, 'error': message})
        return result

    for s3_bucket in s3_buckets:
        bucket_result = {
            'bucket': s3_bucket,
            's3_location': f's3://{s3_bucket}/{s3_prefix}',
            'uploaded_files': [],
            'uploaded_size_bytes': 0,
            'failures': [],
        }

        for file_detail in file_details:
            s3_key = f"{s3_prefix}{file_detail['name']}"
            try:
                logger.info(f"Uploading {file_detail['name']} to s3://{s3_bucket}/{s3_key}")
                s3_client.upload_file(file_detail['path'], s3_bucket, s3_key)
                bucket_result['uploaded_files'].append({
                    'file': file_detail['name'],
                    's3_key': s3_key,
                    'size_bytes': file_detail['size_bytes'],
                })
                bucket_result['uploaded_size_bytes'] += file_detail['size_bytes']
                logger.info(f"Successfully uploaded {file_detail['name']} to {s3_bucket}")
            except Exception as error:
                failure = {
                    'file': file_detail['name'],
                    's3_key': s3_key,
                    'error': str(error),
                }
                bucket_result['failures'].append(failure)
                result['failures'].append({
                    'bucket': s3_bucket,
                    **failure,
                })
                logger.error(
                    f"Failed to upload {file_detail['name']} to {s3_bucket}: {error}",
                    exc_info=True,
                )

        result['buckets'].append(bucket_result)

    result['success'] = not result['failures']
    return result
