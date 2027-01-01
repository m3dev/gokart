from __future__ import annotations

import os

from gokart.zip_client import ObjectStorageZipClient, unzip_file


class GCSZipClient(ObjectStorageZipClient):
    def __init__(self, file_path: str, temporary_directory: str) -> None:
        from gokart._gcs import GCSClient

        super().__init__(file_path, temporary_directory)
        self._client = GCSClient()

    def exists(self) -> bool:
        return self._client.exists(self._file_path)

    def _upload(self, local_path: str, metadata: dict[str, str] | None) -> None:
        self._client.put(local_path, self._file_path, metadata=metadata)

    def unpack_archive(self) -> None:
        os.makedirs(self._temporary_directory, exist_ok=True)
        with self._client.download(self._file_path) as file_pointer:
            unzip_file(fp=file_pointer, extract_dir=self._temporary_directory)

    def remove(self) -> None:
        self._client.remove(self._file_path)
