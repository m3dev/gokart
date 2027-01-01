from __future__ import annotations

import contextlib
import os
import shutil
import tempfile
import uuid
import zipfile
from abc import abstractmethod
from typing import IO, Protocol


def unzip_file(fp: str | IO[bytes] | os.PathLike[str], extract_dir: str) -> None:
    zip_file = zipfile.ZipFile(fp)
    zip_file.extractall(extract_dir)
    zip_file.close()


class ZipClientProtocol(Protocol):
    """The contract of a zip client, which any object with these members satisfies without inheriting from ZipClient."""

    @abstractmethod
    def exists(self) -> bool: ...

    @abstractmethod
    def make_archive(self, metadata: dict[str, str] | None = None) -> None:
        """Archive the temporary directory to the file path. `metadata` is attached to the object where the storage supports it (only GCS)."""

    @abstractmethod
    def unpack_archive(self) -> None: ...

    @abstractmethod
    def remove(self) -> None: ...

    @property
    @abstractmethod
    def path(self) -> str: ...


class ZipClient(ZipClientProtocol):
    """Base class of the built-in zip clients.

    Instantiating a subclass that does not implement every member raises TypeError.
    """


class LocalZipClient(ZipClient):
    def __init__(self, file_path: str, temporary_directory: str) -> None:
        self._file_path = file_path
        self._temporary_directory = temporary_directory

    def exists(self) -> bool:
        return os.path.exists(self._file_path)

    def make_archive(self, metadata: dict[str, str] | None = None) -> None:
        # Write next to the destination and rename it into place, so readers without a target lock see either the old or the new archive, never a partial one.
        # Resolve symlinks so the rename replaces the file they point to, as writing in place did, instead of the link itself.
        destination = os.path.realpath(self._file_path)
        extension = os.path.splitext(self._file_path)[1]
        # The name does not derive from the destination, so a long file name does not exceed the file system limit, and the dot hides leftovers from globs.
        temporary_base = os.path.join(os.path.dirname(destination), f'.gokart-tmp-{uuid.uuid4().hex}')
        temporary_file_path = temporary_base + extension
        try:
            shutil.make_archive(base_name=temporary_base, format=extension[1:], root_dir=self._temporary_directory)
            os.replace(temporary_file_path, destination)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.remove(temporary_file_path)
            raise

    def unpack_archive(self) -> None:
        unzip_file(fp=self._file_path, extract_dir=self._temporary_directory)

    def remove(self) -> None:
        # Ignore a missing archive to match S3ZipClient/GCSZipClient, whose underlying clients return False instead of raising.
        try:
            os.remove(self._file_path)
        except FileNotFoundError:
            pass

    @property
    def path(self) -> str:
        return self._file_path


class ObjectStorageZipClient(ZipClient):
    """Base of the zip clients on object storage, which archive in the temporary directory and leave the transfer to `_upload`."""

    def __init__(self, file_path: str, temporary_directory: str) -> None:
        self._file_path = file_path
        self._temporary_directory = temporary_directory

    @abstractmethod
    def _upload(self, local_path: str, metadata: dict[str, str] | None) -> None: ...

    def make_archive(self, metadata: dict[str, str] | None = None) -> None:
        extension = os.path.splitext(self._file_path)[1]
        if not os.path.exists(self._temporary_directory):
            # Check path existence since shutil.make_archive() of python 3.10+ does not check it.
            raise FileNotFoundError(f'Temporary directory {self._temporary_directory} is not found.')
        # Stage outside the input tree: a base name derived from it can collide with a sibling file, and ends up inside the tree when it has a trailing slash.
        with self._staging_directory() as staging_directory:
            archive_path = shutil.make_archive(base_name=os.path.join(staging_directory, 'archive'), format=extension[1:], root_dir=self._temporary_directory)
            self._upload(archive_path, metadata)

    @property
    def path(self) -> str:
        return self._file_path

    def _staging_directory(self) -> tempfile.TemporaryDirectory[str]:
        # Next to the temporary directory, not in the OS temp dir, so local_temporary_directory decides where large archives go. realpath drops a trailing slash and resolves a symlink to an ancestor, which would put the staging directory inside the archived tree.
        return tempfile.TemporaryDirectory(dir=os.path.dirname(os.path.realpath(self._temporary_directory)))
