"""File processor module with support for multiple DataFrame backends."""

from __future__ import annotations

import os
import warnings
from collections.abc import Callable
from typing import Any, Literal

# Export common processors and types from base
from gokart.file_processor.base import (
    BinaryFileProcessor,
    DataFrameType,
    FileProcessor,
    GzipFileProcessor,
    NpzFileProcessor,
    PickleFileProcessor,
    TextFileProcessor,
    XmlFileProcessor,
)

# Import backend-specific implementations
from gokart.file_processor.pandas import (
    CsvFileProcessorPandas,
    FeatherFileProcessorPandas,
    JsonFileProcessorPandas,
    NdjsonFileProcessorPandas,
    ParquetFileProcessorPandas,
)
from gokart.file_processor.polars import (
    CsvFileProcessorPolars,
    FeatherFileProcessorPolars,
    JsonFileProcessorPolars,
    NdjsonFileProcessorPolars,
    ParquetFileProcessorPolars,
)


class CsvFileProcessor(FileProcessor):
    """CSV file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, sep: str = ',', encoding: str = 'utf-8', dataframe_type: DataFrameType = 'pandas') -> None:
        """
        CSV file processor with support for both pandas and polars DataFrames.

        Args:
            sep: CSV delimiter (default: ',')
            encoding: File encoding (default: 'utf-8')
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        self._sep = sep
        self._encoding = encoding
        self._dataframe_type = dataframe_type  # Store for tests

        if dataframe_type == 'polars-lazy':
            self._impl: FileProcessor = CsvFileProcessorPolars(sep=sep, encoding=encoding, lazy=True)
        elif dataframe_type == 'polars':
            self._impl = CsvFileProcessorPolars(sep=sep, encoding=encoding, lazy=False)
        else:
            self._impl = CsvFileProcessorPandas(sep=sep, encoding=encoding)

    def format(self):
        return self._impl.format()

    def load(self, file: Any):
        return self._impl.load(file)

    def dump(self, obj: Any, file: Any):
        return self._impl.dump(obj, file)


class JsonFileProcessor(FileProcessor):
    """JSON file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, orient: Literal['split', 'records', 'index', 'table', 'columns', 'values'] | None = None, dataframe_type: DataFrameType = 'pandas'):
        """
        JSON file processor with support for both pandas and polars DataFrames.

        Args:
            orient: JSON orientation. 'records' currently reads/writes newline-delimited JSON, but this is deprecated
                and will change to a JSON array in gokart 2.0.0. Use NdjsonFileProcessor for newline-delimited JSON.
                With the polars backends ('polars' / 'polars-lazy') only None and 'records' are supported;
                any other value raises ValueError.
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        if orient == 'records':
            warnings.warn(
                "JsonFileProcessor(orient='records') reads/writes newline-delimited JSON, but this will change to a JSON array in gokart 2.0.0. "
                'Use NdjsonFileProcessor to keep NDJSON.',
                FutureWarning,
                stacklevel=2,
            )
        self._orient = orient
        self._dataframe_type = dataframe_type  # Store for tests

        if orient == 'records':
            self._impl: FileProcessor = NdjsonFileProcessor(dataframe_type=dataframe_type)
        # the other orients are rejected at run time by JsonFileProcessorPolars, so that the error is the same for every caller
        elif dataframe_type == 'polars-lazy':
            self._impl = JsonFileProcessorPolars(orient=orient, lazy=True)  # pyright: ignore[reportArgumentType]
        elif dataframe_type == 'polars':
            self._impl = JsonFileProcessorPolars(orient=orient, lazy=False)  # pyright: ignore[reportArgumentType]
        else:
            self._impl = JsonFileProcessorPandas(orient=orient)

    def format(self):
        return self._impl.format()

    def load(self, file: Any):
        return self._impl.load(file)

    def dump(self, obj: Any, file: Any):
        return self._impl.dump(obj, file)


class NdjsonFileProcessor(FileProcessor):
    """Newline-delimited JSON (NDJSON) file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, dataframe_type: DataFrameType = 'pandas') -> None:
        """
        Newline-delimited JSON file processor with support for both pandas and polars DataFrames.

        Args:
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        self._dataframe_type = dataframe_type  # Store for tests

        if dataframe_type == 'polars-lazy':
            self._impl: FileProcessor = NdjsonFileProcessorPolars(lazy=True)
        elif dataframe_type == 'polars':
            self._impl = NdjsonFileProcessorPolars(lazy=False)
        else:
            self._impl = NdjsonFileProcessorPandas()

    def format(self):
        return self._impl.format()

    def load(self, file: Any):
        return self._impl.load(file)

    def dump(self, obj: Any, file: Any):
        return self._impl.dump(obj, file)


class ParquetFileProcessor(FileProcessor):
    """Parquet file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, engine: Any = 'pyarrow', compression: Any = None, dataframe_type: DataFrameType = 'pandas') -> None:
        """
        Parquet file processor with support for both pandas and polars DataFrames.

        Args:
            engine: Parquet engine (pandas-specific, ignored for polars).
            compression: Compression type.
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        self._engine = engine
        self._compression = compression
        self._dataframe_type = dataframe_type  # Store for tests

        if dataframe_type == 'polars-lazy':
            self._impl: FileProcessor = ParquetFileProcessorPolars(engine=engine, compression=compression, lazy=True)
        elif dataframe_type == 'polars':
            self._impl = ParquetFileProcessorPolars(engine=engine, compression=compression, lazy=False)
        else:
            self._impl = ParquetFileProcessorPandas(engine=engine, compression=compression)

    def format(self):
        return self._impl.format()

    def load(self, file: Any):
        return self._impl.load(file)

    def dump(self, obj: Any, file: Any):
        # Use the configured implementation (pandas by default)
        return self._impl.dump(obj, file)


class FeatherFileProcessor(FileProcessor):
    """Feather file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, store_index_in_feather: bool, dataframe_type: DataFrameType = 'pandas'):
        """
        Feather file processor with support for both pandas and polars DataFrames.

        Args:
            store_index_in_feather: Whether to store pandas index (pandas-only feature).
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        self._store_index_in_feather = store_index_in_feather
        self._dataframe_type = dataframe_type  # Store for tests

        if dataframe_type == 'polars-lazy':
            self._impl: FileProcessor = FeatherFileProcessorPolars(store_index_in_feather=store_index_in_feather, lazy=True)
        elif dataframe_type == 'polars':
            self._impl = FeatherFileProcessorPolars(store_index_in_feather=store_index_in_feather, lazy=False)
        else:
            self._impl = FeatherFileProcessorPandas(store_index_in_feather=store_index_in_feather)

    def format(self):
        return self._impl.format()

    def load(self, file: Any):
        return self._impl.load(file)

    def dump(self, obj: Any, file: Any):
        # Use the configured implementation (pandas by default)
        return self._impl.dump(obj, file)


def make_file_processor(file_path: str, store_index_in_feather: bool = True, *, dataframe_type: DataFrameType = 'pandas') -> FileProcessor:
    """Create a file processor based on file extension with default parameters."""
    # WHY: factories, so that only the processor for the extension is created: creating the DataFrame processors requires pandas or polars.
    extension2processor: dict[str, Callable[[], FileProcessor]] = {
        '.txt': TextFileProcessor,
        '.ini': TextFileProcessor,
        '.csv': lambda: CsvFileProcessor(sep=',', dataframe_type=dataframe_type),
        '.tsv': lambda: CsvFileProcessor(sep='\t', dataframe_type=dataframe_type),
        '.pkl': PickleFileProcessor,
        '.gz': GzipFileProcessor,
        '.json': lambda: JsonFileProcessor(dataframe_type=dataframe_type),
        '.ndjson': lambda: NdjsonFileProcessor(dataframe_type=dataframe_type),
        '.xml': XmlFileProcessor,
        '.npz': NpzFileProcessor,
        '.parquet': lambda: ParquetFileProcessor(compression='gzip', dataframe_type=dataframe_type),
        '.feather': lambda: FeatherFileProcessor(store_index_in_feather=store_index_in_feather, dataframe_type=dataframe_type),
        '.png': BinaryFileProcessor,
        '.jpg': BinaryFileProcessor,
    }

    extension = os.path.splitext(file_path)[1]
    assert extension in extension2processor, f'{extension} is not supported. The supported extensions are {list(extension2processor.keys())}.'
    return extension2processor[extension]()


__all__ = [
    'BinaryFileProcessor',
    'CsvFileProcessor',
    'DataFrameType',
    'FeatherFileProcessor',
    'FileProcessor',
    'GzipFileProcessor',
    'JsonFileProcessor',
    'NdjsonFileProcessor',
    'NpzFileProcessor',
    'ParquetFileProcessor',
    'PickleFileProcessor',
    'TextFileProcessor',
    'XmlFileProcessor',
    # Utility functions
    'make_file_processor',
]
