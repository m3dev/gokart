"""File processor module with support for multiple DataFrame backends."""

from __future__ import annotations

import os
from collections.abc import Callable
from functools import partial
from typing import Any, Literal

# Export common processors and types from base
from gokart.file_processor.base import (
    BinaryFileProcessor,
    DataFrameType,
    FileProcessor,
    FileProcessorProtocol,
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


class _BackendDispatchProcessor(FileProcessor):
    """Delegates everything to the pandas or polars implementation chosen by dataframe_type.

    The factories are called lazily so that only the selected backend is created, which is what requires pandas or polars to be installed.
    """

    def __init__(
        self,
        dataframe_type: DataFrameType,
        pandas_impl: Callable[[], FileProcessorProtocol],
        polars_impl: Callable[[bool], FileProcessorProtocol],
    ) -> None:
        if dataframe_type in ('polars', 'polars-lazy'):
            self._impl = polars_impl(dataframe_type == 'polars-lazy')
        else:
            self._impl = pandas_impl()

    def format(self) -> Any:
        return self._impl.format()

    def load(self, file: Any) -> Any:
        return self._impl.load(file)

    def dump(self, obj: Any, file: Any) -> None:
        return self._impl.dump(obj, file)


class CsvFileProcessor(_BackendDispatchProcessor):
    """CSV file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, sep: str = ',', encoding: str = 'utf-8', dataframe_type: DataFrameType = 'pandas') -> None:
        """
        CSV file processor with support for both pandas and polars DataFrames.

        Args:
            sep: CSV delimiter (default: ',')
            encoding: File encoding (default: 'utf-8')
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        super().__init__(
            dataframe_type,
            pandas_impl=lambda: CsvFileProcessorPandas(sep=sep, encoding=encoding),
            polars_impl=lambda lazy: CsvFileProcessorPolars(sep=sep, encoding=encoding, lazy=lazy),
        )


class JsonFileProcessor(_BackendDispatchProcessor):
    """JSON file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, orient: Literal['split', 'records', 'index', 'table', 'columns', 'values'] | None = None, dataframe_type: DataFrameType = 'pandas'):
        """
        JSON file processor with support for both pandas and polars DataFrames.

        Args:
            orient: JSON orientation. 'records' reads/writes a JSON array of records. Use NdjsonFileProcessor for newline-delimited JSON.
                With the polars backends ('polars' / 'polars-lazy') only None and 'records' are supported;
                any other value raises ValueError.
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        # the other orients are rejected at run time by JsonFileProcessorPolars, so that the error is the same for every caller
        super().__init__(
            dataframe_type,
            pandas_impl=lambda: JsonFileProcessorPandas(orient=orient),
            polars_impl=lambda lazy: JsonFileProcessorPolars(orient=orient, lazy=lazy),  # pyright: ignore[reportArgumentType]
        )


class NdjsonFileProcessor(_BackendDispatchProcessor):
    """Newline-delimited JSON (NDJSON) file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, dataframe_type: DataFrameType = 'pandas') -> None:
        """
        Newline-delimited JSON file processor with support for both pandas and polars DataFrames.

        Args:
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        super().__init__(
            dataframe_type,
            pandas_impl=NdjsonFileProcessorPandas,
            polars_impl=lambda lazy: NdjsonFileProcessorPolars(lazy=lazy),
        )


class ParquetFileProcessor(_BackendDispatchProcessor):
    """Parquet file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, engine: Any = 'pyarrow', compression: Any = None, dataframe_type: DataFrameType = 'pandas') -> None:
        """
        Parquet file processor with support for both pandas and polars DataFrames.

        Args:
            engine: Parquet engine (pandas-specific, ignored for polars).
            compression: Compression type.
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        super().__init__(
            dataframe_type,
            pandas_impl=lambda: ParquetFileProcessorPandas(engine=engine, compression=compression),
            polars_impl=lambda lazy: ParquetFileProcessorPolars(engine=engine, compression=compression, lazy=lazy),
        )


class FeatherFileProcessor(_BackendDispatchProcessor):
    """Feather file processor with automatic backend selection based on dataframe_type."""

    def __init__(self, store_index_in_feather: bool, dataframe_type: DataFrameType = 'pandas'):
        """
        Feather file processor with support for both pandas and polars DataFrames.

        Args:
            store_index_in_feather: Whether to store pandas index (pandas-only feature).
            dataframe_type: DataFrame library to use for load() - 'pandas', 'polars', or 'polars-lazy' (default: 'pandas')
        """
        super().__init__(
            dataframe_type,
            pandas_impl=lambda: FeatherFileProcessorPandas(store_index_in_feather=store_index_in_feather),
            polars_impl=lambda lazy: FeatherFileProcessorPolars(store_index_in_feather=store_index_in_feather, lazy=lazy),
        )


def make_file_processor(file_path: str, store_index_in_feather: bool = True, *, dataframe_type: DataFrameType = 'pandas') -> FileProcessorProtocol:
    """Create a file processor based on file extension with default parameters."""
    # WHY: factories, so that only the processor for the extension is created: creating the DataFrame processors requires pandas or polars.
    extension2processor: dict[str, Callable[[], FileProcessorProtocol]] = {
        '.txt': TextFileProcessor,
        '.ini': TextFileProcessor,
        '.csv': partial(CsvFileProcessor, sep=',', dataframe_type=dataframe_type),
        '.tsv': partial(CsvFileProcessor, sep='\t', dataframe_type=dataframe_type),
        '.pkl': PickleFileProcessor,
        '.gz': GzipFileProcessor,
        '.json': partial(JsonFileProcessor, dataframe_type=dataframe_type),
        '.ndjson': partial(NdjsonFileProcessor, dataframe_type=dataframe_type),
        '.xml': XmlFileProcessor,
        '.npz': NpzFileProcessor,
        '.parquet': partial(ParquetFileProcessor, compression='gzip', dataframe_type=dataframe_type),
        '.feather': partial(FeatherFileProcessor, store_index_in_feather=store_index_in_feather, dataframe_type=dataframe_type),
        '.png': BinaryFileProcessor,
        '.jpg': BinaryFileProcessor,
    }

    extension = os.path.splitext(file_path)[1]
    if extension not in extension2processor:
        raise ValueError(f'{extension} is not supported. The supported extensions are {list(extension2processor.keys())}.')
    return extension2processor[extension]()


__all__ = [
    'BinaryFileProcessor',
    'CsvFileProcessor',
    'DataFrameType',
    'FeatherFileProcessor',
    'FileProcessor',
    'FileProcessorProtocol',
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
