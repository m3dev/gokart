import os

import pytest
from google.cloud import storage  # pyright: ignore[reportMissingTypeStubs]

from gokart.gcs_zip_client import GCSZipClient


class TestGCSZipClient:
    def test_make_and_unpack_archive(self, gcs_bucket, tmp_path):
        file_path = f'gs://{gcs_bucket}/model.zip'
        in_directory = tmp_path / 'in'
        in_directory.mkdir()
        (in_directory / 'weights.txt').write_text('w')

        in_client = GCSZipClient(file_path=file_path, temporary_directory=str(in_directory))
        in_client.make_archive()
        assert in_client.exists()

        out_directory = tmp_path / 'out'
        GCSZipClient(file_path=file_path, temporary_directory=str(out_directory)).unpack_archive()

        assert (out_directory / 'weights.txt').read_text() == 'w'

    def test_make_archive_attaches_metadata(self, gcs_bucket, tmp_path):
        client = GCSZipClient(file_path=f'gs://{gcs_bucket}/model.zip', temporary_directory=str(tmp_path / 'in'))
        (tmp_path / 'in').mkdir()

        client.make_archive(metadata={'owner': 'me'})

        blob = storage.Client().bucket(gcs_bucket).get_blob('model.zip')
        assert blob is not None
        assert blob.metadata == {'owner': 'me'}

    def test_remove(self, gcs_bucket, tmp_path):
        in_directory = tmp_path / 'in'
        os.makedirs(in_directory)
        client = GCSZipClient(file_path=f'gs://{gcs_bucket}/model.zip', temporary_directory=str(in_directory))
        client.make_archive()

        client.remove()

        assert not client.exists()

    def test_remove_missing_archive_does_not_raise(self, gcs_bucket, tmp_path):
        GCSZipClient(file_path=f'gs://{gcs_bucket}/missing.zip', temporary_directory=str(tmp_path)).remove()

    def test_make_archive_raises_if_temporary_directory_is_missing(self, gcs_bucket, tmp_path):
        client = GCSZipClient(file_path=f'gs://{gcs_bucket}/model.zip', temporary_directory=str(tmp_path / 'missing'))

        with pytest.raises(FileNotFoundError):
            client.make_archive()

    def test_make_archive_removes_temporary_archive(self, gcs_bucket, tmp_path):
        in_directory = tmp_path / 'in'
        in_directory.mkdir()

        GCSZipClient(file_path=f'gs://{gcs_bucket}/model.zip', temporary_directory=str(in_directory)).make_archive()

        assert not (tmp_path / 'in.zip').exists()

    def test_make_archive_stages_next_to_temporary_directory_and_leaves_nothing(self, gcs_bucket, tmp_path, monkeypatch):
        parent = tmp_path / 'parent'
        in_directory = parent / 'in'
        in_directory.mkdir(parents=True)
        client = GCSZipClient(file_path=f'gs://{gcs_bucket}/model.zip', temporary_directory=str(in_directory) + '/')
        staged_parents = []
        original_put = client._client.put

        def spy_put(local_path, dest_path, metadata=None):
            staged_parents.append(os.path.dirname(os.path.dirname(local_path)))
            original_put(local_path, dest_path, metadata=metadata)

        monkeypatch.setattr(client._client, 'put', spy_put)
        client.make_archive()

        assert staged_parents == [str(parent)]
        assert os.listdir(parent) == ['in']
