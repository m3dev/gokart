from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, Literal, Protocol, TypeAlias, TypeVar, cast, get_args, get_origin

import dill  # pyright: ignore[reportMissingTypeStubs]
import luigi


class FileLike(Protocol):
    # Structurally compatible with pandas' ReadPickleBuffer, so that it can be passed to pd.read_pickle without a cast.
    @property
    def mode(self) -> str: ...

    def read(self, n: int = ..., /) -> bytes: ...

    def readline(self) -> bytes: ...

    def seek(self, offset: int, whence: int = ..., /) -> int: ...

    def seekable(self) -> bool: ...

    def tell(self) -> int: ...


class ReadableFileLike(Protocol):
    """What a file processor gets to load from: luigi hands over str for a text format (format() is None) and bytes for a binary one (e.g. Nop)."""

    def read(self, n: int = ..., /) -> str | bytes: ...


class WritableFileLike(Protocol):
    """What a file processor needs from the stream it dumps to. The data is bytes or str, depending on the luigi format of the processor."""

    def write(self, data: Any, /) -> object: ...


def add_config(file_path: str) -> None:
    # luigi only warns and returns False when the file does not exist
    if not cast(Any, luigi.configuration).add_config_path(file_path):
        raise FileNotFoundError(f'luigi config file {file_path} does not exist.')


T = TypeVar('T')
FlattenableItems: TypeAlias = T | Sequence['FlattenableItems[T]'] | Mapping[str, 'FlattenableItems[T]']


def flatten(targets: FlattenableItems[T]) -> list[T]:
    """
    Creates a flat list of all items in structured output (dicts, lists, items):

    .. code-block:: python

        >>> sorted(flatten({'a': 'foo', 'b': 'bar'}))
        ['bar', 'foo']
        >>> sorted(flatten(['foo', ['bar', 'troll']]))
        ['bar', 'foo', 'troll']
        >>> flatten('foo')
        ['foo']
        >>> flatten(42)
        [42]

    This method is copied and modified from [luigi.task.flatten](https://github.com/spotify/luigi/blob/367edc2e3a099b8a0c2d15b1676269e33ad06117/luigi/task.py#L958) in accordance with [Apache License 2.0](https://github.com/spotify/luigi/blob/367edc2e3a099b8a0c2d15b1676269e33ad06117/LICENSE).
    """
    if targets is None:
        return []
    flat: list[T] = []
    if isinstance(targets, Mapping):
        for result in cast(Mapping[str, FlattenableItems[T]], targets).values():
            flat += flatten(result)
        return flat

    if isinstance(targets, str):
        return [targets]  # pyright: ignore[reportReturnType]

    if not isinstance(targets, Iterable):
        return [targets]

    for result in cast(Iterable[FlattenableItems[T]], targets):
        flat += flatten(result)
    return flat


K = TypeVar('K')


def map_flattenable_items(func: Callable[[T], K], items: FlattenableItems[T]) -> FlattenableItems[K]:
    if isinstance(items, Mapping):
        return {k: map_flattenable_items(func, v) for k, v in cast(Mapping[str, FlattenableItems[T]], items).items()}
    if isinstance(items, tuple):
        return tuple(map_flattenable_items(func, i) for i in cast(tuple[FlattenableItems[T], ...], items))
    # str is a Sequence, so it has to be checked before Sequence.
    if isinstance(items, str):
        return func(items)  # pyright: ignore[reportArgumentType]
    if isinstance(items, Sequence):
        return [map_flattenable_items(func, item) for item in cast(Sequence[FlattenableItems[T]], items)]
    return func(items)


def load_dill_with_pandas_backward_compatibility(file: FileLike) -> Any:
    """Load binary dumped by dill with pandas backward compatibility.
    pd.read_pickle can load binary dumped in backward pandas version, and also any objects dumped by pickle.
    It is unclear whether all objects dumped by dill can be loaded by pd.read_pickle, we use dill.load as a fallback.
    """
    try:
        return cast(Any, dill).load(file)
    except Exception as dill_error:
        try:
            import pandas as pd
        except ModuleNotFoundError as e:
            # Without pandas, the binary cannot be a pickle of an older pandas version, so the error of dill is the real cause.
            if e.name != 'pandas':
                raise
            raise dill_error from None
        if not file.seekable():
            raise ValueError(f'{file} is not seekable.') from dill_error
        file.seek(0)
        return pd.read_pickle(file)


def _resolve_type_var(type_arg: Any, substitutions: dict[TypeVar, Any]) -> Any:
    # Follow a chain of TypeVar substitutions (e.g. T_a -> T_b -> pl.DataFrame) to a concrete type.
    # seen guards against cyclic substitutions.
    seen: set[TypeVar] = set()
    while isinstance(type_arg, TypeVar) and type_arg in substitutions and type_arg not in seen:
        seen.add(type_arg)
        type_arg = substitutions[type_arg]
    return type_arg


def get_dataframe_type_from_task(task: Any) -> Literal['pandas', 'polars', 'polars-lazy']:
    """
    Extract DataFrame type from TaskOnKart[T] type parameter.

    Examines the type parameter T of a TaskOnKart subclass to determine
    whether it uses pandas or polars DataFrames/LazyFrames.

    Args:
        task: A TaskOnKart instance or class

    Returns:
        'pandas', 'polars', or 'polars-lazy' (defaults to 'pandas' if type cannot be determined)

    Examples:
        >>> class MyTask(TaskOnKart[pd.DataFrame]): pass
        >>> get_dataframe_type_from_task(MyTask())
        'pandas'

        >>> class MyPolarsTask(TaskOnKart[pl.DataFrame]): pass
        >>> get_dataframe_type_from_task(MyPolarsTask())
        'polars'
    """
    task_class = task if isinstance(task, type) else task.__class__

    # Walk the MRO to find TaskOnKart[...] even when defined on a parent class
    mro = task_class.mro() if hasattr(task_class, 'mro') else [task_class]

    # Collect TypeVar bindings so TaskOnKart[T] bound through an intermediate generic class
    # (e.g. class Base(TaskOnKart[T]) with class Concrete(Base[pl.DataFrame])) resolves instead of
    # falling back to pandas. The MRO runs most-derived first, so bindings are recorded before the
    # TaskOnKart base that needs them, letting us collect and resolve in a single pass.
    type_var_substitutions: dict[TypeVar, Any] = {}
    for cls in mro:
        for base in getattr(cls, '__orig_bases__', ()):
            origin = get_origin(base)
            if origin is None:
                continue
            origin_parameters: tuple[Any, ...] = getattr(origin, '__parameters__', ())
            for parameter, arg in zip(origin_parameters, get_args(base), strict=False):
                if isinstance(parameter, TypeVar) and parameter not in type_var_substitutions:
                    type_var_substitutions[parameter] = arg

            if hasattr(origin, '__name__') and origin.__name__ == 'TaskOnKart':
                args = get_args(base)
                if not args:
                    continue
                df_type = _resolve_type_var(args[0], type_var_substitutions)
                module = getattr(df_type, '__module__', '')

                # Check module name to determine DataFrame type
                if 'polars' in module:
                    name = getattr(df_type, '__name__', '')
                    if name == 'LazyFrame':
                        return 'polars-lazy'
                    return 'polars'
                elif 'pandas' in module:
                    return 'pandas'

    return 'pandas'  # Default to pandas for backward compatibility
