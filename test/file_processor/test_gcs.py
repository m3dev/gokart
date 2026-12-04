"""Tests for file processors reading and writing through a Google Cloud Storage backend."""

from __future__ import annotations

from google.cloud import storage  # pyright: ignore[reportMissingTypeStubs]

from gokart.file_processor import PickleFileProcessor
from gokart.object_storage import ObjectStorage


class TestPickleFileProcessorOnGcs:
    def test_dump_and_load_with_readable_gcs_file(self, gcs_bucket: str):
        file_path = f'gs://{gcs_bucket}/test.pkl'
        var = 'abc'
        processor = PickleFileProcessor()

        target = ObjectStorage.get_object_storage_target(file_path, processor.format())
        # luigi.target.FileSystemTarget.open() has no annotation and its body is `pass`, so pyright infers its return type as None.
        with target.open('w') as f:  # pyright: ignore[reportGeneralTypeIssues]
            processor.dump(var, f)
        with target.open('r') as f:  # pyright: ignore[reportGeneralTypeIssues]
            loaded = processor.load(f)

        assert loaded == var
        # Guards against the round trip passing through something other than the emulator.
        assert [blob.name for blob in storage.Client().list_blobs(gcs_bucket)] == ['test.pkl']
