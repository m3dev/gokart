"""Polars-specific file processor implementations."""

from __future__ import annotations

from io import BytesIO
from typing import Any, Literal

import luigi
import luigi.format
from luigi.format import TextFormat

from gokart._optional_dependency import import_optional_dependency
from gokart.file_processor.base import FileProcessor
from gokart.object_storage import ObjectStorage

_CsvEncoding = Literal['utf8', 'utf8-lossy']
_ParquetCompression = Literal['lz4', 'uncompressed', 'snappy', 'gzip', 'brotli', 'zstd']


def _check_polars_installed() -> None:
    # WHY: polars is imported only when a polars processor is used, so that import gokart does not pay for it. Checking here
    # in __init__ still reports a missing polars when the target is created, not when a task dumps its output after run().
    import_optional_dependency('polars', extra='polars', feature='Polars')


class CsvFileProcessorPolars(FileProcessor):
    """CSV file processor for polars DataFrames."""

    def __init__(self, sep: str = ',', encoding: str = 'utf-8', lazy: bool = False) -> None:
        _check_polars_installed()
        self._sep = sep
        self._encoding = encoding
        self._lazy = lazy
        super().__init__()

    def format(self):
        return TextFormat(encoding=self._encoding)

    def load(self, file: Any):
        import polars as pl

        try:
            # scan_csv/read_csv only support 'utf8' and 'utf8-lossy'
            encoding: _CsvEncoding = 'utf8' if self._encoding in ('utf-8', 'utf8') else 'utf8-lossy'
            if self._lazy:
                # scan_csv requires a file path, not a file object
                return pl.scan_csv(file.name, separator=self._sep, encoding=encoding)
            return pl.read_csv(file, separator=self._sep, encoding=encoding)
        except Exception as e:
            # Handle empty data gracefully
            if 'empty' in str(e).lower() or 'no data' in str(e).lower():
                return pl.LazyFrame() if self._lazy else pl.DataFrame()
            raise

    def dump(self, obj: Any, file: Any):
        import polars as pl

        if isinstance(obj, pl.LazyFrame):
            obj = obj.collect()
        if not isinstance(obj, pl.DataFrame):
            raise TypeError(f'requires pl.DataFrame or pl.LazyFrame, but {type(obj)} is passed.')
        obj.write_csv(file, separator=self._sep, include_header=True)


class JsonFileProcessorPolars(FileProcessor):
    """JSON file processor for polars DataFrames."""

    def __init__(self, orient: Literal['records'] | None = None, lazy: bool = False):
        _check_polars_installed()
        # polars can only read/write a JSON array of records (None) or NDJSON ('records'); failing here instead of ignoring
        # the orient keeps a file from silently being written in a different layout than the one requested.
        if orient not in (None, 'records'):
            raise ValueError(f"orient={orient!r} is not supported with the polars backend; only None and 'records' are supported.")
        self._orient = orient
        self._lazy = lazy

    def format(self):
        return luigi.format.Nop

    def load(self, file: Any):
        import polars as pl

        try:
            if self._orient == 'records':
                if self._lazy:
                    return pl.scan_ndjson(file)
                return pl.read_ndjson(file)
            else:
                # polars doesn't have scan_json, so we read and convert if lazy
                df = pl.read_json(file)
                return df.lazy() if self._lazy else df
        except Exception as e:
            # Handle empty files
            if 'empty' in str(e).lower() or 'no data' in str(e).lower():
                return pl.LazyFrame() if self._lazy else pl.DataFrame()
            raise

    def dump(self, obj: Any, file: Any):
        import polars as pl

        if isinstance(obj, pl.LazyFrame):
            obj = obj.collect()
        if not isinstance(obj, pl.DataFrame):
            raise TypeError(f'requires pl.DataFrame or pl.LazyFrame, but {type(obj)} is passed.')
        if self._orient == 'records':
            obj.write_ndjson(file)
        else:
            obj.write_json(file)


class NdjsonFileProcessorPolars(FileProcessor):
    """Newline-delimited JSON file processor for polars DataFrames."""

    def __init__(self, lazy: bool = False):
        _check_polars_installed()
        self._lazy = lazy

    def format(self):
        return luigi.format.Nop

    def load(self, file: Any):
        import polars as pl

        data = file.read()
        # polars cannot infer a schema from an empty NDJSON file, and scan_ndjson only raises that error at collect(),
        # so emptiness has to be checked up front instead of catching the exception.
        if not data or data.isspace():
            return pl.LazyFrame() if self._lazy else pl.DataFrame()
        source = BytesIO(data)
        return pl.scan_ndjson(source) if self._lazy else pl.read_ndjson(source)

    def dump(self, obj: Any, file: Any):
        import polars as pl

        if isinstance(obj, pl.LazyFrame):
            obj = obj.collect()
        if not isinstance(obj, pl.DataFrame):
            raise TypeError(f'requires pl.DataFrame or pl.LazyFrame, but {type(obj)} is passed.')
        obj.write_ndjson(file)


class ParquetFileProcessorPolars(FileProcessor):
    """Parquet file processor for polars DataFrames."""

    def __init__(self, engine: str = 'pyarrow', compression: _ParquetCompression | None = None, lazy: bool = False) -> None:
        _check_polars_installed()
        self._engine = engine  # Ignored for polars
        self._compression: _ParquetCompression | None = compression
        self._lazy = lazy
        super().__init__()

    def format(self):
        return luigi.format.Nop

    def load(self, file: Any):
        import polars as pl

        # polars.read_parquet can handle file paths or file-like objects
        if ObjectStorage.is_buffered_reader(file):
            if self._lazy:
                return pl.scan_parquet(file.name)
            return pl.read_parquet(file.name)
        else:
            data = BytesIO(file.read())
            if self._lazy:
                # scan_parquet doesn't work with BytesIO, so read and convert
                return pl.read_parquet(data).lazy()
            return pl.read_parquet(data)

    def dump(self, obj: Any, file: Any):
        import polars as pl

        if isinstance(obj, pl.LazyFrame):
            obj = obj.collect()
        if not isinstance(obj, pl.DataFrame):
            raise TypeError(f'requires pl.DataFrame or pl.LazyFrame, but {type(obj)} is passed.')
        # polars write_parquet requires a file path; default to 'zstd' when compression is None
        obj.write_parquet(file.name, compression=self._compression or 'zstd')


class FeatherFileProcessorPolars(FileProcessor):
    """Feather file processor for polars DataFrames."""

    def __init__(self, store_index_in_feather: bool, lazy: bool = False):
        _check_polars_installed()
        super().__init__()
        self._store_index_in_feather = store_index_in_feather  # Ignored for polars
        self._lazy = lazy

    def format(self):
        return luigi.format.Nop

    def load(self, file: Any):
        import polars as pl

        # polars uses read_ipc for feather format
        if ObjectStorage.is_buffered_reader(file):
            if self._lazy:
                return pl.scan_ipc(file.name)
            return pl.read_ipc(file.name)
        else:
            data = BytesIO(file.read())
            if self._lazy:
                # scan_ipc doesn't work with BytesIO, so read and convert
                return pl.read_ipc(data).lazy()
            return pl.read_ipc(data)

    def dump(self, obj: Any, file: Any):
        import polars as pl

        if isinstance(obj, pl.LazyFrame):
            obj = obj.collect()
        if not isinstance(obj, pl.DataFrame):
            raise TypeError(f'requires pl.DataFrame or pl.LazyFrame, but {type(obj)} is passed.')
        # polars uses write_ipc for feather format
        # Note: store_index_in_feather is ignored for polars as it's pandas-specific
        obj.write_ipc(file.name)
