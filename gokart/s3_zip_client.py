from __future__ import annotations

import os
import tempfile
from typing import Any, cast

from gokart.zip_client import ObjectStorageZipClient, unzip_file


class S3ZipClient(ObjectStorageZipClient):
    def __init__(self, file_path: str, temporary_directory: str) -> None:
        from gokart.s3_config import S3Config

        super().__init__(file_path, temporary_directory)
        self._client: Any = S3Config().get_s3_client()

    def exists(self) -> bool:
        return cast(bool, self._client.exists(self._file_path))

    def _upload(self, local_path: str, metadata: dict[str, str] | None) -> None:
        self._client.put(local_path, self._file_path)

    def unpack_archive(self) -> None:
        os.makedirs(self._temporary_directory, exist_ok=True)
        with tempfile.TemporaryDirectory() as staging_directory:
            archive_path = os.path.join(staging_directory, 'archive')
            self._client.get(self._file_path, archive_path)
            unzip_file(fp=archive_path, extract_dir=self._temporary_directory)

    def remove(self) -> None:
        self._client.remove(self._file_path)
