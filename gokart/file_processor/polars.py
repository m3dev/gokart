"""Polars-specific file processor implementations."""

from __future__ import annotations

from collections.abc import Callable
from io import BytesIO
from typing import TYPE_CHECKING, Any, Literal

import luigi
import luigi.format
from luigi.format import TextFormat, TextWrapper

from gokart._gcs import is_temporary_download
from gokart._optional_dependency import import_optional_dependency
from gokart.file_processor.base import FileProcessor
from gokart.object_storage import ObjectStorage

if TYPE_CHECKING:
    import polars as pl

_CsvEncoding = Literal['utf8', 'utf8-lossy']
_ParquetCompression = Literal['lz4', 'uncompressed', 'snappy', 'gzip', 'brotli', 'zstd']


def _check_polars_installed() -> None:
    # WHY: polars is imported only when a polars processor is used, so that import gokart does not pay for it. Checking here
    # in __init__ still reports a missing polars when the target is created, not when a task dumps its output after run().
    import_optional_dependency('polars', extra='polars', feature='Polars')


def _to_dataframe(obj: Any) -> pl.DataFrame:
    import polars as pl

    if isinstance(obj, pl.LazyFrame):
        obj = obj.collect()
    if not isinstance(obj, pl.DataFrame):
        raise TypeError(f'requires pl.DataFrame or pl.LazyFrame, but {type(obj)} is passed.')
    return obj


def _load_from_path_or_bytes(file: Any, *, lazy: bool, scan: Callable[[Any], pl.LazyFrame], read: Callable[[Any], pl.DataFrame]) -> pl.DataFrame | pl.LazyFrame:
    # an S3 stream (ReadableS3File) has no local path that polars can scan, so it is read into memory first
    if ObjectStorage.is_buffered_reader(file):
        # Read temporary GCS downloads eagerly before the target removes them.
        if lazy and is_temporary_download(file):
            return read(file.name).lazy()
        return scan(file.name) if lazy else read(file.name)
    df = read(BytesIO(file.read()))
    return df.lazy() if lazy else df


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
            stream = file.buffer if isinstance(file, TextWrapper) else file
            if not ObjectStorage.is_buffered_reader(stream):
                # Buffer S3 streams because they cannot seek and have no local path to scan.
                data = file.read()
                source = data.encode('utf-8') if isinstance(data, str) else data
            elif self._lazy and not is_temporary_download(file):
                return pl.scan_csv(file.name, separator=self._sep, encoding=encoding)
            else:
                source = file
            df = pl.read_csv(source, separator=self._sep, encoding=encoding)
            return df.lazy() if self._lazy else df
        except Exception as e:
            # Handle empty data gracefully
            if 'empty' in str(e).lower() or 'no data' in str(e).lower():
                return pl.LazyFrame() if self._lazy else pl.DataFrame()
            raise

    def dump(self, obj: Any, file: Any):
        obj = _to_dataframe(obj)
        obj.write_csv(file, separator=self._sep, include_header=True)


class JsonFileProcessorPolars(FileProcessor):
    """JSON file processor for polars DataFrames."""

    def __init__(self, orient: Literal['records'] | None = None, lazy: bool = False):
        _check_polars_installed()
        # polars only reads/writes a JSON array of records, which is what both None and 'records' mean; failing here instead of
        # ignoring the orient keeps a file from silently being written in a different layout than the one requested.
        if orient not in (None, 'records'):
            raise ValueError(f"orient={orient!r} is not supported with the polars backend; only None and 'records' are supported.")
        self._lazy = lazy

    def format(self):
        return luigi.format.Nop

    def load(self, file: Any):
        import polars as pl

        try:
            # polars doesn't have scan_json, so we read and convert if lazy
            df = pl.read_json(file)
            return df.lazy() if self._lazy else df
        except Exception as e:
            # Handle empty files
            if 'empty' in str(e).lower() or 'no data' in str(e).lower():
                return pl.LazyFrame() if self._lazy else pl.DataFrame()
            raise

    def dump(self, obj: Any, file: Any):
        obj = _to_dataframe(obj)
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
        obj = _to_dataframe(obj)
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

        return _load_from_path_or_bytes(file, lazy=self._lazy, scan=pl.scan_parquet, read=pl.read_parquet)

    def dump(self, obj: Any, file: Any):
        obj = _to_dataframe(obj)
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
        return _load_from_path_or_bytes(file, lazy=self._lazy, scan=pl.scan_ipc, read=pl.read_ipc)

    def dump(self, obj: Any, file: Any):
        obj = _to_dataframe(obj)
        # polars uses write_ipc for feather format
        # Note: store_index_in_feather is ignored for polars as it's pandas-specific
        obj.write_ipc(file.name)
