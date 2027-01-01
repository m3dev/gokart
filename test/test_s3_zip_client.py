import os
import shutil
import unittest
import zipfile
from unittest import mock

import boto3
from moto import mock_aws

from gokart.s3_zip_client import S3ZipClient
from test.util import _get_temporary_directory


class TestS3ZipClient(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = _get_temporary_directory()

    def tearDown(self):
        shutil.rmtree(self.temporary_directory, ignore_errors=True)

        # remove temporary zip archive if exists.
        if os.path.exists(f'{self.temporary_directory}.zip'):
            os.remove(f'{self.temporary_directory}.zip')

    @mock_aws
    def test_make_archive(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')

        file_path = os.path.join('s3://test/', 'test.zip')
        temporary_directory = self.temporary_directory

        zip_client = S3ZipClient(file_path=file_path, temporary_directory=temporary_directory)
        # raise error if temporary directory does not exist.
        with self.assertRaises(FileNotFoundError):
            zip_client.make_archive()

        # run without error because temporary directory exists.
        os.makedirs(temporary_directory, exist_ok=True)
        zip_client.make_archive()

    @mock_aws
    def test_make_archive_accepts_and_ignores_metadata(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        os.makedirs(self.temporary_directory, exist_ok=True)

        zip_client = S3ZipClient(file_path='s3://test/test.zip', temporary_directory=self.temporary_directory)
        zip_client.make_archive(metadata={'owner': 'me'})

        self.assertTrue(zip_client.exists())

    @mock_aws
    def test_unpack_archive(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')

        file_path = os.path.join('s3://test/', 'test.zip')
        in_temporary_directory = os.path.join(self.temporary_directory, 'in', 'dummy')
        out_temporary_directory = os.path.join(self.temporary_directory, 'out', 'dummy')

        # make dummy zip file.
        os.makedirs(in_temporary_directory, exist_ok=True)
        in_zip_client = S3ZipClient(file_path=file_path, temporary_directory=in_temporary_directory)
        in_zip_client.make_archive()

        # load dummy zip file.
        out_zip_client = S3ZipClient(file_path=file_path, temporary_directory=out_temporary_directory)
        self.assertFalse(os.path.exists(out_temporary_directory))
        out_zip_client.unpack_archive()

    @mock_aws
    def test_make_archive_removes_temporary_archive(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        os.makedirs(self.temporary_directory, exist_ok=True)

        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=self.temporary_directory).make_archive()

        self.assertFalse(os.path.exists(f'{self.temporary_directory}.zip'))

    @mock_aws
    def test_unpack_archive_removes_temporary_archive(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        in_directory = os.path.join(self.temporary_directory, 'in')
        out_directory = os.path.join(self.temporary_directory, 'out')
        os.makedirs(in_directory)
        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=in_directory).make_archive()

        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=out_directory).unpack_archive()

        self.assertFalse(os.path.exists(f'{out_directory}.zip'))

    @mock_aws
    def test_make_archive_removes_temporary_archive_if_upload_fails(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        os.makedirs(self.temporary_directory, exist_ok=True)
        zip_client = S3ZipClient(file_path='s3://test/test.zip', temporary_directory=self.temporary_directory)

        with mock.patch.object(zip_client._client, 'put', side_effect=RuntimeError('upload failed')), self.assertRaises(RuntimeError):
            zip_client.make_archive()

        self.assertFalse(os.path.exists(f'{self.temporary_directory}.zip'))

    @mock_aws
    def test_make_archive_with_trailing_slash_uploads_the_archive_and_keeps_sibling_zip(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        in_directory = os.path.join(self.temporary_directory, 'in')
        os.makedirs(in_directory)
        with open(os.path.join(in_directory, 'weights.txt'), 'w') as f:
            f.write('w')
        sibling = f'{in_directory}.zip'
        with open(sibling, 'w') as f:
            f.write('sibling')

        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=in_directory + '/').make_archive()

        out_directory = os.path.join(self.temporary_directory, 'out')
        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=out_directory).unpack_archive()
        with open(os.path.join(out_directory, 'weights.txt')) as f:
            self.assertEqual(f.read(), 'w')
        with open(sibling) as f:
            self.assertEqual(f.read(), 'sibling')

    @mock_aws
    def test_unpack_archive_with_trailing_slash_keeps_sibling_zip(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        in_directory = os.path.join(self.temporary_directory, 'in')
        out_directory = os.path.join(self.temporary_directory, 'out')
        os.makedirs(in_directory)
        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=in_directory).make_archive()
        with open(f'{out_directory}.zip', 'w') as f:
            f.write('sibling')

        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=out_directory + '/').unpack_archive()

        with open(f'{out_directory}.zip') as f:
            self.assertEqual(f.read(), 'sibling')

    @mock_aws
    def test_make_archive_stages_next_to_temporary_directory_and_leaves_nothing(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        parent = os.path.join(self.temporary_directory, 'parent')
        in_directory = os.path.join(parent, 'in')
        os.makedirs(in_directory)
        zip_client = S3ZipClient(file_path='s3://test/test.zip', temporary_directory=in_directory + '/')
        staged_parents = []
        original_put = zip_client._client.put

        def spy_put(local_path, dest_path):
            staged_parents.append(os.path.dirname(os.path.dirname(local_path)))
            original_put(local_path, dest_path)

        with mock.patch.object(zip_client._client, 'put', side_effect=spy_put):
            zip_client.make_archive()

        self.assertEqual(staged_parents, [parent])
        self.assertEqual(os.listdir(parent), ['in'])

    @mock_aws
    def test_unpack_archive_stages_next_to_temporary_directory_and_leaves_nothing(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        in_directory = os.path.join(self.temporary_directory, 'in')
        os.makedirs(in_directory)
        S3ZipClient(file_path='s3://test/test.zip', temporary_directory=in_directory).make_archive()
        parent = os.path.join(self.temporary_directory, 'parent')
        out_directory = os.path.join(parent, 'out')
        os.makedirs(parent)
        zip_client = S3ZipClient(file_path='s3://test/test.zip', temporary_directory=out_directory + '/')
        staged_parents = []
        original_get = zip_client._client.get

        def spy_get(source_path, local_path):
            staged_parents.append(os.path.dirname(os.path.dirname(local_path)))
            original_get(source_path, local_path)

        with mock.patch.object(zip_client._client, 'get', side_effect=spy_get):
            zip_client.unpack_archive()

        self.assertEqual(staged_parents, [parent])
        self.assertEqual(os.listdir(parent), ['out'])

    @mock_aws
    def test_make_archive_does_not_archive_the_staging_directory_when_temporary_directory_links_to_its_parent(self):
        conn = boto3.resource('s3', region_name='us-east-1')
        conn.create_bucket(Bucket='test')
        base = os.path.join(self.temporary_directory, 'base')
        os.makedirs(base)
        with open(os.path.join(base, 'weights.txt'), 'w') as f:
            f.write('w')
        link = os.path.join(base, 'link')
        os.symlink('.', link)
        zip_client = S3ZipClient(file_path='s3://test/test.zip', temporary_directory=link)
        archived_names = []
        original_put = zip_client._client.put

        def spy_put(local_path, dest_path):
            with zipfile.ZipFile(local_path) as archive:
                archived_names.extend(archive.namelist())
            original_put(local_path, dest_path)

        with mock.patch.object(zip_client._client, 'put', side_effect=spy_put):
            zip_client.make_archive()

        self.assertEqual(sorted(archived_names), ['link/', 'weights.txt'])
