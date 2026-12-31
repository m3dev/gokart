"""Tests for polars-specific file processors."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import textwrap
import warnings
from collections.abc import Callable
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock

import pandas as pd
import pytest
from luigi import LocalTarget

from gokart.file_processor import CsvFileProcessor, FeatherFileProcessor, JsonFileProcessor, NdjsonFileProcessor, ParquetFileProcessor
from gokart.target import make_target

if TYPE_CHECKING:
    import polars as pl

try:
    import polars as pl

    _has_polars = True
except ImportError:
    _has_polars = False


@pytest.mark.skipif(not _has_polars, reason='polars not installed')
@pytest.mark.parametrize('extension', ['csv', 'parquet', 'feather'])
@pytest.mark.parametrize('mode', ['polars', 'polars-lazy'])
class TestPolarsSources:
    @pytest.fixture
    def source(self, tmp_path, extension, mode):
        df = pl.DataFrame({'a': [1], 'b': ['café']})
        path = tmp_path / f'data.{extension}'
        if extension == 'csv':
            df.write_csv(path)
            processor = CsvFileProcessor(dataframe_type=mode)
        elif extension == 'parquet':
            df.write_parquet(path)
            processor = ParquetFileProcessor(dataframe_type=mode)
        else:
            df.write_ipc(path)
            processor = FeatherFileProcessor(store_index_in_feather=False, dataframe_type=mode)
        return path, processor, df

    def assert_loaded(self, loaded, mode, expected):
        if mode == 'polars-lazy':
            assert isinstance(loaded, pl.LazyFrame)
            loaded = loaded.collect()
        assert isinstance(loaded, pl.DataFrame)
        assert loaded.equals(expected)

    def test_local_file(self, source, extension, mode, monkeypatch):
        path, processor, df = source
        name = {'csv': 'scan_csv', 'parquet': 'scan_parquet', 'feather': 'scan_ipc'}[extension]
        scan = Mock(wraps=getattr(pl, name))
        monkeypatch.setattr(pl, name, scan)
        with LocalTarget(str(path), format=processor.format()).open('r') as file:
            loaded = processor.load(file)

        if mode == 'polars-lazy':
            assert scan.call_args.args[0] == str(path)
        self.assert_loaded(loaded, mode, df)

    def test_s3_stream(self, source, extension, mode):
        from botocore.response import StreamingBody
        from luigi.contrib.s3 import ReadableS3File

        path, processor, df = source
        data = path.read_bytes()
        if extension == 'csv':
            processor = CsvFileProcessor(encoding='latin-1', dataframe_type=mode)
            data = data.decode().encode('latin-1')

        s3_object = Mock()
        s3_object.get.return_value = {'Body': StreamingBody(BytesIO(data), len(data))}
        with processor.format().pipe_reader(ReadableS3File(s3_object)) as file:
            loaded = processor.load(file)

        assert file.closed
        self.assert_loaded(loaded, mode, df)

    def test_gcs_download(self, source, extension, mode, monkeypatch):
        pytest.importorskip('google.cloud.storage')
        from gokart.gcs_config import GCSConfig

        path, processor, df = source
        downloads = []

        def download_to_file(file):
            downloads.append(Path(file.name))
            file.write(path.read_bytes())

        client = Mock()
        client.bucket.return_value.blob.return_value.download_to_file.side_effect = download_to_file
        monkeypatch.setattr(GCSConfig(), '_storage_client', (os.getpid(), client))

        name = {'csv': 'read_csv', 'parquet': 'read_parquet', 'feather': 'read_ipc'}[extension]
        read = Mock(wraps=getattr(pl, name))
        monkeypatch.setattr(pl, name, read)

        target = make_target(f'gs://test-bucket/data.{extension}', processor=processor)
        loaded = target.load()

        assert downloads and all(not path.exists() for path in downloads)
        if extension == 'csv':
            assert read.call_args.args[0].name == str(downloads[0])
        else:
            read.assert_called_once_with(str(downloads[0]))
        self.assert_loaded(loaded, mode, df)


@pytest.mark.skipif(not _has_polars, reason='polars not installed')
class TestCsvFileProcessorWithPolars:
    def test_dump_polars_dataframe(self):
        """Test dumping a polars DataFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = CsvFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            # Verify file was created and can be read by polars
            loaded_df = pl.read_csv(temp_path)
            assert loaded_df.equals(df)

    def test_load_polars_dataframe(self):
        """Test loading a CSV as polars DataFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = CsvFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'
            df.write_csv(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_and_load_polars_roundtrip(self):
        """Test roundtrip dump and load with polars"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = CsvFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_polars_with_pandas_load(self):
        """Test that polars dump can be loaded by pandas processor"""
        df_polars = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor_polars = CsvFileProcessor(dataframe_type='polars')
        processor_pandas = CsvFileProcessor(dataframe_type='pandas')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'

            # Dump with polars
            local_target = LocalTarget(path=temp_path, format=processor_polars.format())
            with local_target.open('w') as f:
                processor_polars.dump(df_polars, f)

            # Load with pandas
            with local_target.open('r') as f:
                loaded_df = processor_pandas.load(f)

            assert isinstance(loaded_df, pd.DataFrame)
            # Compare values
            df_polars.equals(pl.from_pandas(loaded_df))

    def test_polars_with_different_separator(self):
        """Test polars with TSV (tab-separated values)"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = CsvFileProcessor(sep='\t', dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.tsv'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dataframe_type_polars_loads_polars_dataframe(self):
        """dataframe_type='polars' selects the polars backend"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = CsvFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            local_target = LocalTarget(path=os.path.join(temp_dir, 'test.csv'), format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)
            with local_target.open('r') as f:
                loaded_df = processor.load(f)

        assert isinstance(loaded_df, pl.DataFrame)


@pytest.mark.skipif(not _has_polars, reason='polars not installed')
class TestJsonFileProcessorWithPolars:
    """Tests for JsonFileProcessor with polars support"""

    def test_dump_polars_dataframe(self):
        """Test dumping a polars DataFrame to JSON"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = JsonFileProcessor(orient=None, dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            # Verify file was created and can be read by polars
            loaded_df = pl.read_json(temp_path)
            assert loaded_df.equals(df)

    def test_load_polars_dataframe(self):
        """Test loading a JSON as polars DataFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = JsonFileProcessor(orient=None, dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'
            df.write_json(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_and_load_polars_roundtrip(self):
        """Test roundtrip dump and load with polars"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = JsonFileProcessor(orient=None, dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_and_load_ndjson_with_polars(self):
        """Test ndjson with polars"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = NdjsonFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.ndjson'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    @pytest.mark.parametrize('dataframe_type', ['polars', 'polars-lazy'])
    @pytest.mark.parametrize('content', [b'', b'\n'], ids=['empty', 'newline only'])
    def test_load_empty_ndjson_with_polars(self, dataframe_type, content):
        processor = NdjsonFileProcessor(dataframe_type=dataframe_type)

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.ndjson'
            with open(temp_path, 'wb') as f:
                f.write(content)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded = processor.load(f)

        loaded_df = loaded.collect() if isinstance(loaded, pl.LazyFrame) else loaded
        assert loaded_df.equals(pl.DataFrame())

    @pytest.mark.parametrize('dataframe_type', ['polars', 'polars-lazy'])
    def test_records_orient_reads_and_writes_json_array_with_polars(self, dataframe_type):
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        with warnings.catch_warnings():
            warnings.simplefilter('error')
            processor = JsonFileProcessor(orient='records', dataframe_type=dataframe_type)

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)
            with local_target.open('r') as f:
                loaded = processor.load(f)
                f.seek(0)
                dumped_json = f.read().decode('utf-8')

        assert dumped_json == '[{"a":1,"b":4},{"a":2,"b":5},{"a":3,"b":6}]'
        loaded_df = loaded.collect() if isinstance(loaded, pl.LazyFrame) else loaded
        assert loaded_df.equals(df)

    @pytest.mark.parametrize('dataframe_type', ['polars', 'polars-lazy'])
    def test_records_orient_file_is_shared_between_pandas_and_polars(self, dataframe_type):
        pandas_processor = JsonFileProcessor(orient='records', dataframe_type='pandas')
        polars_processor = JsonFileProcessor(orient='records', dataframe_type=dataframe_type)

        with tempfile.TemporaryDirectory() as temp_dir:
            pandas_target = LocalTarget(path=f'{temp_dir}/pandas.json', format=pandas_processor.format())
            with pandas_target.open('w') as f:
                pandas_processor.dump(pd.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}), f)
            with pandas_target.open('r') as f:
                loaded_by_polars = polars_processor.load(f)

            polars_target = LocalTarget(path=f'{temp_dir}/polars.json', format=polars_processor.format())
            with polars_target.open('w') as f:
                polars_processor.dump(pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}), f)
            with polars_target.open('r') as f:
                loaded_by_pandas = pandas_processor.load(f)

        loaded_by_polars_df = loaded_by_polars.collect() if isinstance(loaded_by_polars, pl.LazyFrame) else loaded_by_polars
        assert loaded_by_polars_df.equals(pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}))
        pd.testing.assert_frame_equal(loaded_by_pandas, pd.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}))

    def test_dump_polars_with_pandas_load(self):
        """Test that polars dump can be loaded by pandas processor"""
        df_polars = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor_polars = JsonFileProcessor(orient=None, dataframe_type='polars')
        processor_pandas = JsonFileProcessor(orient=None, dataframe_type='pandas')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'

            # Dump with polars
            local_target = LocalTarget(path=temp_path, format=processor_polars.format())
            with local_target.open('w') as f:
                processor_polars.dump(df_polars, f)

            # Load with pandas
            with local_target.open('r') as f:
                loaded_df = processor_pandas.load(f)

            assert isinstance(loaded_df, pd.DataFrame)
            # Compare values
            assert list(loaded_df['a']) == [1, 2, 3]
            assert list(loaded_df['b']) == [4, 5, 6]


@pytest.mark.skipif(not _has_polars, reason='polars not installed')
class TestJsonFileProcessorOrientWithPolars:
    """polars only supports orient=None and 'records', so the other orients must fail instead of being silently ignored."""

    @pytest.mark.parametrize('dataframe_type', ['polars', 'polars-lazy'])
    @pytest.mark.parametrize('orient', ['split', 'index', 'columns', 'values', 'table'])
    def test_unsupported_orient_raises_value_error(self, orient: str, dataframe_type: str):
        # No deprecation period: it must fail directly, without a warning first.
        with warnings.catch_warnings():
            warnings.simplefilter('error')
            with pytest.raises(ValueError, match=orient):
                JsonFileProcessor(orient=orient, dataframe_type=dataframe_type)  # type: ignore[arg-type]

    @pytest.mark.parametrize('lazy', [False, True])
    @pytest.mark.parametrize('orient', ['split', 'index', 'columns', 'values', 'table'])
    def test_unsupported_orient_raises_value_error_for_polars_processor(self, orient: str, lazy: bool):
        from gokart.file_processor.polars import JsonFileProcessorPolars

        with pytest.raises(ValueError, match=orient):
            JsonFileProcessorPolars(orient=orient, lazy=lazy)  # pyright: ignore[reportArgumentType]

    @pytest.mark.parametrize('dataframe_type', ['polars', 'polars-lazy'])
    @pytest.mark.parametrize('orient', [None, 'records'])
    def test_supported_orient_round_trips(self, orient: str | None, dataframe_type: str):
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = JsonFileProcessor(orient=orient, dataframe_type=dataframe_type)  # type: ignore[arg-type]

        with tempfile.TemporaryDirectory() as temp_dir:
            local_target = LocalTarget(path=f'{temp_dir}/temp.json', format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)
            with local_target.open('r') as f:
                loaded = processor.load(f)

        loaded_df = loaded.collect() if isinstance(loaded, pl.LazyFrame) else loaded
        assert loaded_df.equals(df)


@pytest.mark.skipif(not _has_polars, reason='polars not installed')
class TestParquetFileProcessorWithPolars:
    """Tests for ParquetFileProcessor with polars support"""

    def test_dump_polars_dataframe(self):
        """Test dumping a polars DataFrame to Parquet"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = ParquetFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            # Verify file was created and can be read by polars
            loaded_df = pl.read_parquet(temp_path)
            assert loaded_df.equals(df)

    def test_load_polars_dataframe(self):
        """Test loading a Parquet as polars DataFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = ParquetFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'
            df.write_parquet(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_and_load_polars_roundtrip(self):
        """Test roundtrip dump and load with polars"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = ParquetFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_polars_with_pandas_load(self):
        """Test that polars dump can be loaded by pandas processor"""
        df_polars = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor_polars = ParquetFileProcessor(dataframe_type='polars')
        processor_pandas = ParquetFileProcessor(dataframe_type='pandas')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'

            # Dump with polars
            local_target = LocalTarget(path=temp_path, format=processor_polars.format())
            with local_target.open('w') as f:
                processor_polars.dump(df_polars, f)

            # Load with pandas
            with local_target.open('r') as f:
                loaded_df = processor_pandas.load(f)

            assert isinstance(loaded_df, pd.DataFrame)
            df_polars.equals(pl.from_pandas(loaded_df))

    def test_parquet_with_compression(self):
        """Test polars with parquet compression"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = ParquetFileProcessor(compression='gzip', dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)


@pytest.mark.skipif(not _has_polars, reason='polars not installed')
class TestFeatherFileProcessorWithPolars:
    """Tests for FeatherFileProcessor with polars support"""

    def test_dump_polars_dataframe(self):
        """Test dumping a polars DataFrame to Feather"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = FeatherFileProcessor(store_index_in_feather=False, dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            # Verify file was created and can be read by polars
            loaded_df = pl.read_ipc(temp_path)
            assert loaded_df.equals(df)

    def test_load_polars_dataframe(self):
        """Test loading a Feather as polars DataFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = FeatherFileProcessor(store_index_in_feather=False, dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'
            df.write_ipc(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_and_load_polars_roundtrip(self):
        """Test roundtrip dump and load with polars"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = FeatherFileProcessor(store_index_in_feather=False, dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            assert isinstance(loaded_df, pl.DataFrame)
            assert loaded_df.equals(df)

    def test_dump_polars_with_pandas_load(self):
        """Test that polars dump can be loaded by pandas processor"""
        df_polars = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor_polars = FeatherFileProcessor(store_index_in_feather=False, dataframe_type='polars')
        processor_pandas = FeatherFileProcessor(store_index_in_feather=False, dataframe_type='pandas')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'

            # Dump with polars
            local_target = LocalTarget(path=temp_path, format=processor_polars.format())
            with local_target.open('w') as f:
                processor_polars.dump(df_polars, f)

            # Load with pandas
            with local_target.open('r') as f:
                loaded_df = processor_pandas.load(f)

            assert isinstance(loaded_df, pd.DataFrame)
            # Compare values
            df_polars.equals(pl.from_pandas(loaded_df))


@pytest.mark.skipif(not _has_polars, reason='polars not installed')
class TestLazyFrameSupport:
    """Tests for LazyFrame support in file processors using dataframe_type='polars-lazy'"""

    def test_csv_load_lazy(self):
        """Test loading CSV as LazyFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = CsvFileProcessor(dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'
            df.write_csv(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded = processor.load(f)

            assert isinstance(loaded, pl.LazyFrame)
            assert loaded.collect().equals(df)

    def test_csv_dump_lazyframe(self):
        """Test dumping a LazyFrame to CSV"""
        lf = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}).lazy()
        processor = CsvFileProcessor(dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(lf, f)

            # Verify file was created and can be read
            loaded_df = pl.read_csv(temp_path)
            assert loaded_df.equals(lf.collect())

    def test_parquet_load_lazy(self):
        """Test loading Parquet as LazyFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = ParquetFileProcessor(dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'
            df.write_parquet(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded = processor.load(f)

            assert isinstance(loaded, pl.LazyFrame)
            assert loaded.collect().equals(df)

    def test_parquet_dump_lazyframe(self):
        """Test dumping a LazyFrame to Parquet"""
        lf = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}).lazy()
        processor = ParquetFileProcessor(dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(lf, f)

            # Verify file was created and can be read
            loaded_df = pl.read_parquet(temp_path)
            assert loaded_df.equals(lf.collect())

    def test_feather_load_lazy(self):
        """Test loading Feather as LazyFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = FeatherFileProcessor(store_index_in_feather=False, dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'
            df.write_ipc(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded = processor.load(f)

            assert isinstance(loaded, pl.LazyFrame)
            assert loaded.collect().equals(df)

    def test_feather_dump_lazyframe(self):
        """Test dumping a LazyFrame to Feather"""
        lf = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}).lazy()
        processor = FeatherFileProcessor(store_index_in_feather=False, dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(lf, f)

            # Verify file was created and can be read
            loaded_df = pl.read_ipc(temp_path)
            assert loaded_df.equals(lf.collect())

    def test_json_load_lazy_ndjson(self):
        """Test loading NDJSON as LazyFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = NdjsonFileProcessor(dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.ndjson'
            df.write_ndjson(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded = processor.load(f)

            assert isinstance(loaded, pl.LazyFrame)
            assert loaded.collect().equals(df)

    def test_json_dump_lazyframe_ndjson(self):
        """Test dumping a LazyFrame to NDJSON"""
        lf = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}).lazy()
        processor = NdjsonFileProcessor(dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.ndjson'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(lf, f)

            # Verify file was created and can be read
            loaded_df = pl.read_ndjson(temp_path)
            assert loaded_df.equals(lf.collect())

    def test_json_load_lazy_standard(self):
        """Test loading standard JSON (orient=None) as LazyFrame"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = JsonFileProcessor(orient=None, dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'
            df.write_json(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded = processor.load(f)

            assert isinstance(loaded, pl.LazyFrame)
            assert loaded.collect().equals(df)

    def test_json_dump_lazyframe_standard(self):
        """Test dumping a LazyFrame to standard JSON (orient=None)"""
        lf = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]}).lazy()
        processor = JsonFileProcessor(orient=None, dataframe_type='polars-lazy')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(lf, f)

            # Verify file was created and can be read
            loaded_df = pl.read_json(temp_path)
            assert loaded_df.equals(lf.collect())

    def test_polars_returns_dataframe(self):
        """Test that dataframe_type='polars' returns DataFrame (not LazyFrame)"""
        df = pl.DataFrame({'a': [1, 2, 3], 'b': [4, 5, 6]})
        processor = ParquetFileProcessor(dataframe_type='polars')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.parquet'
            df.write_parquet(temp_path)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                loaded = processor.load(f)

            assert isinstance(loaded, pl.DataFrame)
            assert loaded.equals(df)


def test_import_gokart_does_not_import_polars() -> None:
    code = textwrap.dedent(
        """
        import sys
        import gokart
        import gokart.file_processor
        assert 'polars' not in sys.modules, 'import gokart imported polars'
        """
    )
    subprocess.run([sys.executable, '-c', code], check=True)


_POLARS_PROCESSOR_FACTORIES = [
    pytest.param(lambda: CsvFileProcessor(dataframe_type='polars'), id='csv'),
    pytest.param(lambda: JsonFileProcessor(dataframe_type='polars'), id='json'),
    pytest.param(lambda: NdjsonFileProcessor(dataframe_type='polars-lazy'), id='ndjson-lazy'),
    pytest.param(lambda: NdjsonFileProcessor(dataframe_type='polars'), id='ndjson'),
    pytest.param(lambda: ParquetFileProcessor(dataframe_type='polars'), id='parquet'),
    pytest.param(lambda: FeatherFileProcessor(store_index_in_feather=False, dataframe_type='polars-lazy'), id='feather-lazy'),
]


@pytest.mark.parametrize('make_processor', _POLARS_PROCESSOR_FACTORIES)
def test_polars_processor_raises_install_hint_without_polars(monkeypatch: pytest.MonkeyPatch, make_processor: Callable[[], Any]) -> None:
    # The error is raised when the processor is created, not when a task dumps its output after run().
    monkeypatch.setitem(sys.modules, 'polars', None)
    with pytest.raises(ImportError, match=r'pip install gokart\[polars\]'):
        make_processor()


@pytest.mark.parametrize(
    ('polars_init', 'expected_error', 'expected_message'),
    [
        pytest.param('import _gokart_missing_polars_dependency', ModuleNotFoundError, '_gokart_missing_polars_dependency', id='missing-dependency'),
        pytest.param('import polars._gokart_missing_submodule', ModuleNotFoundError, r'polars\._gokart_missing_submodule', id='missing-submodule'),
        pytest.param("raise ImportError('broken polars dependency')", ImportError, 'broken polars dependency', id='import-error'),
    ],
)
def test_polars_processor_keeps_original_error_when_installed_polars_fails_to_import(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, polars_init: str, expected_error: type[ImportError], expected_message: str
) -> None:
    # The install hint would be wrong here and would hide the real cause.
    package = tmp_path / 'polars'
    package.mkdir()
    (package / '__init__.py').write_text(polars_init)
    monkeypatch.delitem(sys.modules, 'polars', raising=False)
    monkeypatch.syspath_prepend(str(tmp_path))

    with pytest.raises(expected_error, match=expected_message) as exc_info:
        CsvFileProcessor(dataframe_type='polars')
    assert 'pip install' not in str(exc_info.value)
