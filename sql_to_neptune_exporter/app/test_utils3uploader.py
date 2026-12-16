import logging
import os
import tempfile
import unittest
from unittest.mock import patch

import utils3uploader


class FakeS3Client:
    def __init__(self, failures=None):
        self.uploads = []
        self.failures = failures or set()

    def upload_file(self, local_file, bucket, key):
        self.uploads.append((local_file, bucket, key))
        if (bucket, key) in self.failures:
            raise RuntimeError('upload failed')


class FakeBoto3:
    def __init__(self, client):
        self.client_instance = client

    def client(self, service_name, region_name=None):
        self.service_name = service_name
        self.region_name = region_name
        return self.client_instance


class UploadToS3Tests(unittest.TestCase):
    def setUp(self):
        self.logger = logging.getLogger('test-sql-to-neptune-uploader')
        self.logger.disabled = True
        self.temp_dir = tempfile.TemporaryDirectory()
        self.file_one = os.path.join(self.temp_dir.name, 'nodes.csv')
        self.file_two = os.path.join(self.temp_dir.name, 'edges.csv')
        with open(self.file_one, 'wb') as output:
            output.write(b'123')
        with open(self.file_two, 'wb') as output:
            output.write(b'12345')

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_uploads_every_file_to_every_bucket(self):
        client = FakeS3Client()
        fake_boto3 = FakeBoto3(client)
        config = {
            'region': 'us-east-1',
            's3_buckets': ('upload-bucket-one', 'upload-bucket-two', 'upload-bucket-three'),
            's3_prefix': 'sql-neptune-import/',
        }

        with patch.object(utils3uploader, 'boto3', fake_boto3), \
                patch.object(utils3uploader, 'AWS_CONFIG', config):
            result = utils3uploader.upload_to_s3(
                [self.file_one, self.file_two],
                self.logger,
                '20261116',
            )

        self.assertTrue(result['success'])
        self.assertEqual(result['file_count'], 2)
        self.assertEqual(result['total_size_bytes'], 8)
        self.assertEqual(len(client.uploads), 6)
        self.assertEqual(
            {upload[1] for upload in client.uploads},
            {'upload-bucket-one', 'upload-bucket-two', 'upload-bucket-three'},
        )
        self.assertEqual(
            {upload[2] for upload in client.uploads},
            {
                'sql-neptune-import/20261116/nodes.csv',
                'sql-neptune-import/20261116/edges.csv',
            },
        )

    def test_partial_failure_is_not_success(self):
        failed_key = 'sql-neptune-import/20261116/edges.csv'
        client = FakeS3Client({('upload-bucket-two', failed_key)})
        fake_boto3 = FakeBoto3(client)
        config = {
            'region': 'us-east-1',
            's3_buckets': ('upload-bucket-one', 'upload-bucket-two'),
            's3_prefix': 'sql-neptune-import/',
        }

        with patch.object(utils3uploader, 'boto3', fake_boto3), \
                patch.object(utils3uploader, 'AWS_CONFIG', config):
            result = utils3uploader.upload_to_s3(
                [self.file_one, self.file_two],
                self.logger,
                '20261116',
            )

        self.assertFalse(result['success'])
        self.assertEqual(len(result['failures']), 1)
        self.assertEqual(result['failures'][0]['bucket'], 'upload-bucket-two')
        self.assertEqual(result['buckets'][0]['uploaded_size_bytes'], 8)
        self.assertEqual(result['buckets'][1]['uploaded_size_bytes'], 3)

    def test_missing_file_fails_without_uploading_existing_files(self):
        missing_file = os.path.join(self.temp_dir.name, 'missing.csv')
        client = FakeS3Client()
        fake_boto3 = FakeBoto3(client)
        config = {
            'region': 'us-east-1',
            's3_buckets': ('upload-bucket',),
            's3_prefix': 'sql-neptune-import/',
        }

        with patch.object(utils3uploader, 'boto3', fake_boto3), \
                patch.object(utils3uploader, 'AWS_CONFIG', config):
            result = utils3uploader.upload_to_s3(
                [self.file_one, missing_file],
                self.logger,
                '20261116',
            )

        self.assertFalse(result['success'])
        self.assertEqual(len(client.uploads), 1)
        self.assertEqual(result['failures'][0]['file'], missing_file)


if __name__ == '__main__':
    unittest.main()
