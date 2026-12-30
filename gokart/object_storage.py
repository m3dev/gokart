from __future__ import annotations

import sys
from datetime import datetime
from typing import Any, cast

import luigi
from luigi.format import Format

from gokart.zip_client import ZipClientProtocol

object_storage_path_prefix = ['s3://', 'gs://']


class ObjectStorage:
    @staticmethod
    def if_object_storage_path(path: str) -> bool:
        for prefix in object_storage_path_prefix:
            if path.startswith(prefix):
                return True
        return False

    @staticmethod
    def get_object_storage_target(path: str, format: Format | None) -> luigi.target.FileSystemTarget:
        if path.startswith('s3://'):
            from gokart.s3_config import S3Config, import_s3_dependency

            import_s3_dependency('boto3')

            import luigi.contrib.s3

            return luigi.contrib.s3.S3Target(path, client=S3Config().get_s3_client(), format=format)
        elif path.startswith('gs://'):
            from gokart._gcs import GCSTarget

            return GCSTarget(path, format=format)
        else:
            raise ValueError(f'{path} is not an object storage path')

    @staticmethod
    def exists(path: str) -> bool:
        if path.startswith('s3://'):
            from gokart.s3_config import S3Config

            return cast(bool, cast(Any, S3Config().get_s3_client()).exists(path))
        elif path.startswith('gs://'):
            from gokart._gcs import GCSClient

            return GCSClient().exists(path)
        else:
            raise ValueError(f'{path} is not an object storage path')

    @staticmethod
    def get_timestamp(path: str) -> datetime:
        if path.startswith('s3://'):
            from gokart.s3_config import S3Config

            key = cast(Any, S3Config().get_s3_client()).get_key(path)
            if key is None:
                raise FileNotFoundError(f'S3 key not found: {path}')
            return cast(datetime, key.last_modified)
        elif path.startswith('gs://'):
            from gokart._gcs import GCSClient

            return GCSClient().get_timestamp(path)
        else:
            raise ValueError(f'{path} is not an object storage path')

    @staticmethod
    def get_zip_client(file_path: str, temporary_directory: str) -> ZipClientProtocol:
        if file_path.startswith('s3://'):
            from gokart.s3_zip_client import S3ZipClient

            return S3ZipClient(file_path=file_path, temporary_directory=temporary_directory)
        elif file_path.startswith('gs://'):
            from gokart.gcs_zip_client import GCSZipClient

            return GCSZipClient(file_path=file_path, temporary_directory=temporary_directory)
        else:
            raise ValueError(f'{file_path} is not an object storage path')

    @staticmethod
    def is_buffered_reader(file: object) -> bool:
        # A ReadableS3File can only exist once luigi.contrib.s3 has been imported, so there is no need to import boto3 here: that would
        # slow down the first local load, and a broken boto3 would break loading local files that never touch S3.
        # getattr: while another thread is importing luigi.contrib.s3, it is in sys.modules before ReadableS3File is defined.
        readable_s3_file = getattr(sys.modules.get('luigi.contrib.s3'), 'ReadableS3File', None)
        return readable_s3_file is None or not isinstance(file, readable_s3_file)
