from __future__ import annotations

import functools
import hashlib
import importlib.metadata
import inspect
import os
import random
import sys
import types
import warnings
from collections.abc import Callable, Generator, Iterable, Sequence
from datetime import UTC
from importlib import import_module
from logging import getLogger
from typing import Any, Generic, Self, TypeVar, cast, overload

import luigi
from luigi.parameter import ParameterVisibility

import gokart.parameter as gokart_parameter
from gokart._gcs import needs_task_state_labels
from gokart._pandas import is_pandas_data_frame
from gokart.conflict_prevention_lock.lock_config import (
    NO_LOCK_BACKEND_MESSAGE,
    check_object_storage_lock_settings,
    check_redis_lock_settings,
    check_removed_task_lock_options,
    resolve_redis_lock_settings,
    uses_object_storage_lock,
)
from gokart.conflict_prevention_lock.redis_import import import_redis
from gokart.file_processor import FileProcessor, make_file_processor
from gokart.in_memory.target import make_in_memory_target
from gokart.pandas_type_config import PandasTypeConfigMap
from gokart.parameter import ExplicitBoolParameter, ListTaskInstanceParameter, TaskInstanceParameter
from gokart.required_task_output import RequiredTaskOutput
from gokart.target import (
    TargetOnKart,
    is_persistent_target,
    make_model_target,
    make_target,
    target_last_modification_time,
    target_path,
)
from gokart.utils import FlattenableItems, flatten, get_dataframe_type_from_task, map_flattenable_items

logger = getLogger(__name__)


T = TypeVar('T')
_F = TypeVar('_F', bound=Callable[..., Any])
K = TypeVar('K')


class EmptyDumpError(ValueError):
    """Raised when the task attempts to dump an empty DataFrame even though it is prohibited (``fail_on_empty_dump`` is set to True)"""


_DROPPED = object()


def _is_empty_data_frame(obj: Any) -> bool:
    if is_pandas_data_frame(obj):
        return obj.empty
    # WHY: polars is an optional dependency, and a polars DataFrame can only exist once polars has been imported,
    # so looking it up in sys.modules is enough and needs no ImportError handling.
    # getattr: while another thread is importing polars, the module is in sys.modules before DataFrame is defined.
    polars_data_frame = getattr(sys.modules.get('polars'), 'DataFrame', None)
    return polars_data_frame is not None and isinstance(obj, polars_data_frame) and obj.is_empty()


def _drop_marked(items: Any) -> Any:
    """Drop the _DROPPED items and the containers they leave empty, keeping the rest of the structure as is."""
    # WHY: a container that was empty from the start is kept, so that the labels of tasks without in-memory inputs do not change.
    if isinstance(items, dict):
        pruned_dict = {key: value for key, value in ((key, _drop_marked(value)) for key, value in cast(dict[str, Any], items).items()) if value is not _DROPPED}
        return _DROPPED if items and not pruned_dict else pruned_dict
    if isinstance(items, list | tuple):
        pruned = [value for value in map(_drop_marked, cast(list[Any] | tuple[Any, ...], items)) if value is not _DROPPED]
        if items and not pruned:
            return _DROPPED
        return tuple(pruned) if isinstance(items, tuple) else pruned
    return items


_TASK_ON_KART_EVENT_HANDLERS: list[tuple[str, Callable[..., Any]]] = []


def _event_handler(event: str) -> Callable[[_F], _F]:
    # WHY: only collects the handler; they are registered on TaskOnKart after its class body, where it exists. Registering them on luigi.Task
    # would run them for every luigi.Task in the process, and they fail on a plain luigi.Task.
    def collect(handler: _F) -> _F:
        _TASK_ON_KART_EVENT_HANDLERS.append((event, handler))
        return handler

    return collect


# Cache type identities only: user-defined metaclasses can be unhashable or compare equal.
_PLAIN_TYPES = frozenset(map(id, (types.FunctionType, property, str, int, float, bool, tuple, list, dict, set, frozenset, type, type(None))))
_NON_PARAMETER_TYPES = _PLAIN_TYPES.union(map(id, map(type, vars(object).values())), {id(type(cast(object, vars(luigi.Task).get('_abc_impl'))))})
_STANDARD_PARAMETERS = tuple(
    cast(type[luigi.Parameter[Any]], cls)
    for module in (luigi.parameter, gokart_parameter)
    for cls in vars(module).values()
    if isinstance(cls, type)
    and cls.__module__ == module.__name__
    and getattr(cls, '__get__', None) in (luigi.Parameter.__get__, luigi.OptionalParameter.__get__, luigi.parameter.ChoiceListParameter.__get__)
    and issubclass(cls, luigi.Parameter)
)
_CANDIDATE_TYPES = frozenset(map(id, (*_STANDARD_PARAMETERS, staticmethod, classmethod)))


@functools.lru_cache(maxsize=128)
def _parameter_candidates(layout: tuple[tuple[tuple[str, ...], tuple[int, ...]], ...]) -> tuple[str, ...] | None:
    # Register.task_family calls get_task_namespace during the scan, which can mutate the class.
    if sum('get_task_namespace' in keys for keys, _ in layout) != 1:
        return None
    names: set[str] = set()
    for keys, kinds in layout:
        for name, kind in zip(keys, kinds, strict=True):
            if kind in _CANDIDATE_TYPES or name == 'task_family':
                names.add(name)
            # An unknown descriptor can replace a later attribute during Luigi's scan.
            elif kind not in _NON_PARAMETER_TYPES:
                return None
    return tuple(sorted(names))


class TaskOnKart(luigi.Task, Generic[T]):
    """
    This is a wrapper class of luigi.Task.

    The key methods of a TaskOnKart are:

    * :py:meth:`make_target` - this makes output target with a relative file path.
    * :py:meth:`make_model_target` - this makes output target for models which generate multiple files to save.
    * :py:meth:`load` - this loads input files of this task.
    * :py:meth:`dump` - this save a object as output of this task.
    """

    workspace_directory: luigi.Parameter[str] = luigi.Parameter(
        default='./resources/', description='A directory to set outputs on. Please use a path starts with s3:// when you use s3.', significant=False
    )
    local_temporary_directory: luigi.Parameter[str] = luigi.Parameter(
        default='./resources/tmp/', description='A directory to save temporary files.', significant=False
    )
    rerun: luigi.BoolParameter = luigi.BoolParameter(
        default=False, description='If this is true, this task will run even if all output files exist.', significant=False
    )
    strict_check: luigi.BoolParameter = luigi.BoolParameter(
        default=False, description='If this is true, this task will not run only if all input and output files exist.', significant=False
    )
    modification_time_check: luigi.BoolParameter = luigi.BoolParameter(
        default=False,
        description='If this is true, this task will not run only if all input and output files exist,'
        ' and no input is newer than any output. A target that is both an input and an output is left out of both sides,'
        ' so that a task that returns one of its inputs as an output is not rerun forever;'
        ' if no output is left after that, the check passes.',
        significant=False,
    )
    serialized_task_definition_check: luigi.BoolParameter = luigi.BoolParameter(
        default=False,
        description='If this is true, even if all outputs are present,this task will be executed if any changes have been made to the code.',
        significant=False,
    )
    delete_unnecessary_output_files: luigi.BoolParameter = luigi.BoolParameter(
        default=False, description='If this is true, delete unnecessary output files.', significant=False
    )
    significant: luigi.BoolParameter = luigi.BoolParameter(
        default=True, description='If this is false, this task is not treated as a part of dependent tasks for the unique id.', significant=False
    )
    fix_random_seed_methods: luigi.Parameter[tuple[str, ...]] = luigi.ListParameter(
        default=('random.seed', 'numpy.random.seed'), description='Fix random seed method list.', significant=False
    )
    FIX_RANDOM_SEED_VALUE_NONE_MAGIC_NUMBER = -42497368
    fix_random_seed_value: luigi.Parameter[int] = luigi.IntParameter(
        default=FIX_RANDOM_SEED_VALUE_NONE_MAGIC_NUMBER, description='Fix random seed method value.', significant=False
    )  # FIXME: should fix with OptionalIntParameter after newer luigi (https://github.com/spotify/luigi/pull/3079) will be released

    fail_on_empty_dump: luigi.Parameter[bool] = ExplicitBoolParameter(default=False, description='Fail when task dumps empty DF', significant=False)
    store_index_in_feather: luigi.Parameter[bool] = ExplicitBoolParameter(
        default=True, description='Wether to store index when using feather as a output object.', significant=False
    )

    cache_unique_id: luigi.Parameter[bool] = ExplicitBoolParameter(default=True, description='Cache unique id during runtime', significant=False)
    should_dump_supplementary_log_files: luigi.Parameter[bool] = ExplicitBoolParameter(
        default=True,
        description='Whether to dump supplementary files (task_log, random_seed, task_params, processing_time, module_versions) or not. \
         Note that when set to False, task_info functions (e.g. gokart.tree.task_info.make_task_info_as_tree_str()) cannot be used.',
        significant=False,
    )
    complete_check_at_run: luigi.Parameter[bool] = ExplicitBoolParameter(
        default=True,
        description='Check if output file exists at run. If exists, run() will be skipped. The check is performed by the gokart worker (gokart.build / gokart.run).',
        significant=False,
    )
    should_lock_run: luigi.Parameter[bool] = ExplicitBoolParameter(
        default=False, significant=False, description='Whether to use redis lock or not at task run.'
    )

    @property
    def priority(self):
        return random.Random().random()  # seed is fixed, so we need to use random.Random().random() instead f random.random()

    @classmethod
    def get_params(cls) -> list[tuple[str, luigi.Parameter[Any]]]:
        inherited = super().get_params
        if type(cls) is not type(luigi.Task) or getattr(inherited, '__func__', None) is not luigi.Task.get_params.__func__:
            return cast(list[tuple[str, luigi.Parameter[Any]]], inherited())

        if sys.version_info < (3, 13) and any(
            type(value) is classmethod and type(value.__func__) is not types.FunctionType for base in cls.__mro__ for value in vars(base).values()
        ):
            return cast(list[tuple[str, luigi.Parameter[Any]]], inherited())

        layout = tuple((tuple(namespace), tuple(map(id, map(type, namespace.values())))) for namespace in map(vars, cls.__mro__))
        candidates = _parameter_candidates(layout)
        if candidates is None:
            return cast(list[tuple[str, luigi.Parameter[Any]]], inherited())
        params: list[tuple[str, luigi.Parameter[Any]]] = [(name, value) for name in candidates if isinstance(value := getattr(cls, name), luigi.Parameter)]
        params.sort(key=lambda item: item[1]._counter)  # pyright: ignore[reportPrivateUsage]
        return params

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self._add_configuration(kwargs, 'TaskOnKart')
        # 'This parameter is dumped into "workspace_directory/log/task_log/" when this task finishes with success.'
        self.task_log: dict[str, Any] = {}
        self.task_unique_id = None
        cast(Any, super()).__init__(*args, **kwargs)
        self._rerun_state = self.rerun
        # Set by the gokart worker while it holds the run lock of this task.
        self._run_lock_held = False
        self._has_only_in_memory_outputs_cache: bool | None = None

        # Cache to_str_params to avoid slow task creation in a deep task tree.
        # For example, gokart.build(RecursiveTask(dep=RecursiveTask(dep=RecursiveTask(dep=HelloWorldTask())))) results in O(n^2) calls to to_str_params.
        # However, @lru_cache cannot be used as a decorator because luigi.Task employs metaclass tricks.
        self._cache_to_str_params()

        # Resolved here, so that an unsupported `url` fails at construction; the run lock reads the result.
        self._lock_settings = resolve_redis_lock_settings()
        if self.should_lock_run:
            # Only the run lock still used redis_* after the dump, load and remove locks were removed, so other tasks are not checked.
            # [TaskOnKart] is read by _add_configuration and the section of the task by luigi, so both used to set redis_*.
            check_removed_task_lock_options(('TaskOnKart', self.get_task_family()), cast(dict[str, Any], cast(Any, self).param_kwargs))
            # Not an assert, which python -O would drop: the task would then fail only when the worker takes the run lock.
            if not (self._has_redis_lock() or uses_object_storage_lock()):
                raise ValueError(NO_LOCK_BACKEND_MESSAGE)
            # Fail at construction rather than when the worker takes the run lock, possibly after its upstream tasks have run.
            if self._has_redis_lock():
                import_redis()
                check_redis_lock_settings(self._lock_settings.timeout)
            else:
                check_object_storage_lock_settings(self._lock_settings.timeout)

    def _cache_to_str_params(self) -> None:
        self.to_str_params = functools.lru_cache(maxsize=None)(self.to_str_params)

    # The cached to_str_params cannot be pickled, but parallel_scheduling pickles tasks to check complete() in a multiprocessing.Pool.
    def __getstate__(self) -> dict[str, Any]:
        state = self.__dict__.copy()
        state.pop('to_str_params', None)
        return state

    def __setstate__(self, state: dict[str, Any]) -> None:
        vars(self).update(state)
        self._cache_to_str_params()

    # luigi's FlattenableItems is invariant (built on dict/list), so narrowing the
    # element type in these overrides (Target -> TargetOnKart, Task -> TaskOnKart)
    # is flagged as incompatible even though it is a valid covariant refinement.
    # Suppress until luigi makes FlattenableItems covariant upstream.
    def input(self) -> FlattenableItems[TargetOnKart]:  # pyright: ignore[reportIncompatibleMethodOverride]
        return cast(FlattenableItems[TargetOnKart], super().input())

    def output(self) -> FlattenableItems[TargetOnKart]:  # pyright: ignore[reportIncompatibleMethodOverride]
        return self.make_target()

    def requires(self) -> FlattenableItems[TaskOnKart[Any]]:  # pyright: ignore[reportIncompatibleMethodOverride]
        tasks = self.make_task_instance_dictionary()
        if tasks:
            return cast(FlattenableItems[TaskOnKart[Any]], tasks)
        return []  # when tasks is empty dict, then this returns empty list.

    def make_task_instance_dictionary(self) -> dict[str, TaskOnKart[Any]]:
        return {key: var for key, var in vars(self).items() if self.is_task_on_kart(var)}

    @staticmethod
    def is_task_on_kart(value: Any) -> bool:
        return isinstance(value, TaskOnKart) or (
            isinstance(value, tuple) and bool(cast(tuple[Any, ...], value)) and all(isinstance(v, TaskOnKart) for v in cast(tuple[Any, ...], value))
        )

    @classmethod
    def _add_configuration(cls, kwargs: dict[str, Any], section: str) -> None:
        config = cast(Any, luigi.configuration).get_config()
        class_variables = dict(TaskOnKart.__dict__)
        class_variables.update(dict(cls.__dict__))
        if section not in config:
            return
        for key, value in dict(config[section]).items():
            if key not in kwargs and key in class_variables:
                kwargs[key] = class_variables[key].parse(value)

    def complete(self) -> bool:
        return self._complete_uncached({})

    def _complete_uncached(self, memo: dict[int, tuple[TaskOnKart[Any], bool]]) -> bool:
        outputs = flatten(self.output())
        if self._rerun_state:
            for target in outputs:
                target.remove()
            self._rerun_state = False
            return False

        # Generators short-circuit on the first False, avoiding needless remote `exists` calls.
        if not all(t.exists() for t in outputs):
            return False

        if not (self.strict_check or self.modification_time_check):
            return True

        raw_inputs = self.input()
        inputs = flatten(raw_inputs)
        # WHY: a plain loop rather than `all(<genexpr>)` keeps this at two Python frames per dependency level
        # (`_complete_uncached` -> `_complete_requirement`), so the recursion depth `complete()` can handle on a
        # long chain of requirements does not shrink.
        for requirement in flatten(self.requires()):
            if not self._complete_requirement(requirement, memo):
                return False
        if not all(i.exists() for i in inputs):
            return False

        if not self.modification_time_check or not raw_inputs:
            return True

        return self._check_modification_time(inputs, outputs)

    @staticmethod
    def _complete_requirement(task: luigi.Task, memo: dict[int, tuple[TaskOnKart[Any], bool]]) -> bool:
        # WHY: `memo` is scoped to one top-level `complete()` call. Without it, a diamond dependency
        # re-checks the shared task (and its remote `exists`) once per path. It is passed as an argument
        # rather than stored on the instance so that nothing stale survives across calls or pickling.
        # It is keyed by instance, not `task_id`: `rerun` / `strict_check` / `modification_time_check` /
        # `workspace_directory` are not significant, so distinct instances can share a `task_id` yet
        # complete differently. The task is stored alongside so that its `id()` cannot be reused.
        # luigi's instance cache returns one object per identical parameters, so diamonds are still deduplicated.
        #
        # A requirement that overrides `complete()` (on its class or on the instance, or a plain luigi task) keeps its own logic.
        # If it delegates to `super().complete()`, that starts a fresh memo, so diamonds below it are re-checked per path,
        # and each such level is one frame deeper than master, which lowers the longest chain `complete()` can handle.
        if isinstance(task, TaskOnKart) and getattr(task.complete, '__func__', None) is _TASK_ON_KART_COMPLETE:
            requirement = cast(TaskOnKart[Any], task)
            key = id(requirement)
            if key not in memo:
                memo[key] = (requirement, requirement._complete_uncached(memo))
            return memo[key][1]
        return task.complete()

    @staticmethod
    def _check_modification_time(inputs: Sequence[luigi.Target], outputs: Sequence[luigi.Target]) -> bool:
        # WHY: an in-memory key is built like a file path, so the path alone cannot tell a file from an in-memory output.
        def identity(target: luigi.Target) -> tuple[bool, str]:
            return is_persistent_target(target), target_path(target)

        # WHY: a task may return one of its inputs as an output without rewriting it in run(). complete() cannot tell that
        # from an in-place update, so such a target is left out of both sides; otherwise the task would never become complete
        # once another input is newer, and its downstream tasks would fail with "Unfulfilled dependency at run time".
        # When no output is left, the check passes.
        common_targets = set(map(identity, inputs)) & set(map(identity, outputs))
        input_tasks = [t for t in inputs if identity(t) not in common_targets]
        output_tasks = [t for t in outputs if identity(t) not in common_targets]

        input_times = [target_last_modification_time(target) for target in input_tasks]
        output_times = [target_last_modification_time(target) for target in output_tasks]
        timestamps = input_times + output_times
        if any(t.utcoffset() is None for t in timestamps) and any(t.utcoffset() is not None for t in timestamps):
            # Naive timestamps from local and custom targets represent system-local time.
            input_times = [t.astimezone(UTC) for t in input_times]
            output_times = [t.astimezone(UTC) for t in output_times]

        input_modification_time = max(input_times, default=None)
        output_modification_time = min(output_times, default=None)

        if input_modification_time is None or output_modification_time is None:
            return True

        # "=" must be required in the following statements, because some tasks use input targets as output targets.
        return input_modification_time <= output_modification_time

    def clone(self, cls: type[TaskOnKart[Any]] | None = None, **kwargs: Any) -> Any:
        _SPECIAL_PARAMS = {'rerun', 'strict_check', 'modification_time_check'}
        if cls is None:
            cls = self.__class__

        new_k = {}
        for param_name, _ in cls.get_params():
            if param_name in kwargs:
                new_k[param_name] = kwargs[param_name]
            elif hasattr(self, param_name) and (param_name not in _SPECIAL_PARAMS):
                new_k[param_name] = getattr(self, param_name)

        return cls(**new_k)

    def make_target(
        self, relative_file_path: str | None = None, use_unique_id: bool = True, processor: FileProcessor | None = None, persist: bool = True
    ) -> TargetOnKart:
        """
        Make output target.

        :param persist: If this is false, the output is kept in memory during ``gokart.build`` instead of being written to a file.
            This is an experimental feature. See "Keep output in memory instead of dumping to files" in the docs.
        """
        formatted_relative_file_path = (
            relative_file_path if relative_file_path is not None else os.path.join(self.__module__.replace('.', '/'), f'{type(self).__name__}.pkl')
        )
        file_path = os.path.join(self.workspace_directory, formatted_relative_file_path)
        unique_id = self.make_unique_id() if use_unique_id else None

        if not persist:
            if processor is not None:
                raise ValueError('`processor` cannot be used with `persist=False`.')
            return make_in_memory_target(file_path, unique_id=unique_id)

        # Auto-select processor based on type parameter if not provided
        if processor is None and relative_file_path is not None:
            processor = self._create_processor_for_dataframe_type(file_path)

        return make_target(file_path=file_path, unique_id=unique_id, processor=processor, store_index_in_feather=self.store_index_in_feather)

    def _has_redis_lock(self) -> bool:
        return self._lock_settings.host is not None and self._lock_settings.port is not None

    def _create_processor_for_dataframe_type(self, file_path: str) -> FileProcessor:
        df_type = get_dataframe_type_from_task(self)
        return make_file_processor(file_path, dataframe_type=df_type, store_index_in_feather=self.store_index_in_feather)

    def make_model_target(
        self, relative_file_path: str, save_function: Callable[[Any, str], None], load_function: Callable[[str], Any], use_unique_id: bool = True
    ) -> TargetOnKart:
        """
        Make target for models which generate multiple files in saving, e.g. gensim.Word2Vec, Tensorflow, and so on.

        :param relative_file_path: A file path to save. Its extension must be ``.zip``.
        :param save_function: A function to save a model. This takes a model object and a file path.
        :param load_function: A function to load a model. This takes a file path and returns a model object.
        :param use_unique_id: If this is true, add an unique id to a file base name.
        """
        if os.path.splitext(relative_file_path)[1] != '.zip':
            raise ValueError(f'extension must be zip, but {relative_file_path} is passed.')
        file_path = os.path.join(self.workspace_directory, relative_file_path)
        unique_id = self.make_unique_id() if use_unique_id else None

        return make_model_target(
            file_path=file_path,
            temporary_directory=self.local_temporary_directory,
            unique_id=unique_id,
            save_function=save_function,
            load_function=load_function,
        )

    @overload
    def load(self, target: None | str | TargetOnKart = None) -> Any: ...

    @overload
    def load(self, target: TaskOnKart[K]) -> K: ...

    @overload
    def load(self, target: list[TaskOnKart[K]]) -> list[K]: ...

    def load(self, target: None | str | TargetOnKart | TaskOnKart[K] | list[TaskOnKart[K]] = None) -> Any:
        def _load(targets: Any) -> Any:
            if isinstance(targets, (list, tuple)):
                return [_load(t) for t in cast(list[Any] | tuple[Any, ...], targets)]
            if isinstance(targets, dict):
                return {k: _load(t) for k, t in cast(dict[str, Any], targets).items()}
            return targets.load()

        return _load(self._get_input_targets(target))

    @overload
    def load_generator(self, target: None | str | TargetOnKart = None) -> Generator[Any, None, None]: ...

    @overload
    def load_generator(self, target: list[TaskOnKart[K]]) -> Generator[K, None, None]: ...

    def load_generator(self, target: None | str | TargetOnKart | list[TaskOnKart[K]] = None) -> Generator[Any, None, None]:
        def _load(targets: Any) -> Generator[Any, None, None]:
            if isinstance(targets, (list, tuple)):
                for t in cast(list[Any] | tuple[Any, ...], targets):
                    yield from _load(t)
            elif isinstance(targets, dict):
                for t in cast(dict[str, Any], targets).values():
                    yield from _load(t)
            else:
                yield targets.load()

        return _load(self._get_input_targets(target))

    @overload
    def dump(self, obj: T, target: None = None, custom_labels: dict[Any, Any] | None = None) -> None: ...

    @overload
    def dump(self, obj: Any, target: str | TargetOnKart, custom_labels: dict[Any, Any] | None = None) -> None: ...

    def dump(self, obj: object, target: None | str | TargetOnKart = None, custom_labels: dict[str, Any] | None = None) -> None:
        self._check_dump_value(obj)

        if self.should_lock_run and not self._run_lock_held:
            warnings.warn(
                f'{self.get_task_family()} has should_lock_run=True, but it is not run by the gokart worker, so no lock is taken. '
                'Use gokart.build or gokart.run to take the run lock.',
                UserWarning,
                stacklevel=2,
            )

        if target is None:
            output = self.output()
            if isinstance(output, dict) and isinstance(obj, dict):
                values = cast(dict[object, object], obj)
                items = self._validate_dump_items(values, cast(dict[object, object], output))
                self._dump_items(items, custom_labels)
                return
            if not isinstance(output, TargetOnKart):
                raise TypeError(f'output must be TargetOnKart, but {type(output)} is passed.')
            target = output
        elif isinstance(target, str):
            target = self._get_named_output_target(target)

        self._dump_items([(obj, target)], custom_labels)

    def _check_dump_value(self, obj: object) -> None:
        PandasTypeConfigMap().check(obj, task_namespace=self.task_namespace)
        if self.fail_on_empty_dump and _is_empty_data_frame(obj):
            raise EmptyDumpError()

    def _validate_dump_items(self, values: dict[object, object], output: dict[object, object]) -> list[tuple[object, TargetOnKart]]:
        if values.keys() != output.keys():
            missing = sorted(output.keys() - values.keys(), key=repr)
            extra = sorted(values.keys() - output.keys(), key=repr)
            raise ValueError(f'dump keys must match output keys: missing={missing}, extra={extra}')
        items: list[tuple[object, TargetOnKart]] = []
        for key, item in output.items():
            if not isinstance(key, str):
                raise TypeError(f'output keys must be strings, got {key!r}.')
            if not isinstance(item, TargetOnKart):
                raise TypeError(f'output must be dict[str, TargetOnKart], but output[{key!r}] is {type(item)}.')
            items.append((values[key], item))
        for value, _ in items:
            self._check_dump_value(value)
        return items

    def _dump_items(self, items: Iterable[tuple[object, TargetOnKart]], custom_labels: dict[str, Any] | None) -> None:
        task_params: dict[str, str] | None = None
        required_task_outputs: FlattenableItems[RequiredTaskOutput] | None = None
        for value, target in items:
            needs_labels = target.is_persistent() and needs_task_state_labels(target.path())
            if needs_labels and task_params is None:
                task_params = cast(dict[str, str], super().to_str_params(only_significant=True, only_public=True))
                required_task_outputs = self._get_required_task_outputs()

            target.dump(
                value,
                task_params=task_params if needs_labels else None,
                custom_labels=custom_labels,
                required_task_outputs=required_task_outputs if needs_labels else None,
            )

    def _get_required_task_outputs(self) -> FlattenableItems[RequiredTaskOutput] | None:
        # WHY: the key of an in-memory output looks like a file path (it may start with gs://), but nothing is stored there.
        required_task_outputs = _drop_marked(
            map_flattenable_items(
                lambda task: map_flattenable_items(
                    lambda output: (
                        RequiredTaskOutput(task_name=task.get_task_family(), output_path=target_path(output)) if is_persistent_target(output) else _DROPPED
                    ),
                    task.output(),
                ),
                self.requires(),
            )
        )
        return None if required_task_outputs is _DROPPED else required_task_outputs

    @staticmethod
    def get_code(target_class: Any) -> set[str]:
        def has_sourcecode(obj: Any) -> bool:
            return inspect.ismethod(obj) or inspect.isfunction(obj) or inspect.isframe(obj) or inspect.iscode(obj)

        return {inspect.getsource(t) for _, t in inspect.getmembers(target_class, has_sourcecode)}

    def get_own_code(self):
        gokart_codes = self.get_code(TaskOnKart)
        own_codes = self.get_code(self)
        return ''.join(sorted(own_codes - gokart_codes))

    def make_unique_id(self) -> str:
        unique_id = self.task_unique_id or self._make_hash_id()
        if self.cache_unique_id:
            self.task_unique_id = unique_id
        return unique_id

    def _make_hash_id(self) -> str:
        def _to_str_params(task: Any) -> str | dict[str, str] | None:
            if isinstance(task, TaskOnKart):
                return str(task.make_unique_id()) if task.significant else None

            if not isinstance(task, luigi.Task):
                raise ValueError(f'Task.requires method returns {type(task)}. You should return luigi.Task.')

            return cast(dict[str, str], task.to_str_params(only_significant=True))

        dependencies: list[Any] = [_to_str_params(task) for task in flatten(self.requires())]
        dependencies = [d for d in dependencies if d is not None]
        dependencies.append(self.to_str_params(only_significant=True))
        dependencies.append(self.__class__.__name__)
        if self.serialized_task_definition_check:
            dependencies.append(self.get_own_code())
        return hashlib.md5(str(dependencies).encode()).hexdigest()

    def _get_input_targets(self, target: None | str | TargetOnKart | TaskOnKart[Any] | list[TaskOnKart[Any]]) -> FlattenableItems[TargetOnKart]:
        required_ids: set[str] | None = None

        def resolve(target: None | str | TargetOnKart | TaskOnKart[Any] | list[TaskOnKart[Any]]) -> FlattenableItems[TargetOnKart]:
            nonlocal required_ids
            if target is None:
                return self.input()
            if isinstance(target, str):
                input = self.input()
                if not isinstance(input, dict):
                    raise TypeError(f'input must be dict[str, TargetOnKart], but {type(input)} is passed.')
                result: FlattenableItems[TargetOnKart] = input[target]
                return result
            if isinstance(target, Iterable):
                return [resolve(t) for t in target]
            if isinstance(target, TaskOnKart):
                if required_ids is None:
                    required_ids = {task.make_unique_id() for task in flatten(self.requires())}
                if target.make_unique_id() not in required_ids:
                    raise ValueError(f'{target} should be in requires method')
                return target.output()
            return target

        return resolve(target)

    def _get_named_output_target(self, target: str) -> TargetOnKart:
        output = self.output()
        if not isinstance(output, dict):
            raise TypeError(f'output must be dict[str, TargetOnKart], but {type(output)} is passed.')
        result = output[target]
        if not isinstance(result, TargetOnKart):
            raise TypeError(f'output must be dict[str, TargetOnKart], but output[{target!r}] is {type(result)}.')
        return result

    def get_info(self, only_significant: bool = False) -> dict[str, str]:
        params_str: dict[str, str] = {}
        params = cast(dict[str, Any], dict(self.get_params()))
        for param_name, param_value in cast(dict[str, Any], cast(Any, self).param_kwargs).items():
            if (not only_significant) or params[param_name].significant:
                if isinstance(params[param_name], TaskInstanceParameter):
                    params_str[param_name] = type(param_value).__name__ + '-' + cast(TaskOnKart[Any], param_value).make_unique_id()
                else:
                    params_str[param_name] = params[param_name].serialize(param_value)
        return params_str

    def _has_only_in_memory_outputs(self) -> bool:
        if self._has_only_in_memory_outputs_cache is None:
            outputs = flatten(self.output())
            self._has_only_in_memory_outputs_cache = bool(outputs) and not any(map(is_persistent_target, outputs))
        return self._has_only_in_memory_outputs_cache

    def _should_dump_supplementary_log_files(self) -> bool:
        # WHY: in-memory outputs are meant to avoid I/O to the workspace, so the log files of such tasks are not dumped either.
        return self.should_dump_supplementary_log_files and not self._has_only_in_memory_outputs()

    def _get_task_log_target(self):
        return self.make_target(f'log/task_log/{type(self).__name__}.pkl')

    def get_task_log(self) -> dict[str, Any]:
        target = self._get_task_log_target()
        if self.task_log:
            return self.task_log
        if target.exists():
            return cast(dict[Any, Any], self.load(target))
        return {}

    @_event_handler(luigi.Event.SUCCESS)
    def _dump_task_log(self):
        self.task_log['file_path'] = [target_path(target) for target in flatten(self.output())]
        if self._should_dump_supplementary_log_files():
            self.dump(self.task_log, self._get_task_log_target())

    def _get_task_params_target(self):
        return self.make_target(f'log/task_params/{type(self).__name__}.pkl')

    def get_task_params(self) -> dict[str, Any]:
        target = self._get_task_params_target()
        if target.exists():
            return cast(dict[Any, Any], self.load(target))
        return {}

    @_event_handler(luigi.Event.START)
    def _set_random_seed(self):
        if self.should_dump_supplementary_log_files:
            random_seed = self._get_random_seed()
            seed_methods = self.try_set_seed(list(self.fix_random_seed_methods), random_seed)
            # WHY: the seed is fixed even for a task with only in-memory outputs; only the log file is skipped.
            if not self._has_only_in_memory_outputs():
                self.dump({'seed': random_seed, 'seed_methods': seed_methods}, self._get_random_seeds_target())

    def _get_random_seeds_target(self):
        return self.make_target(f'log/random_seed/{type(self).__name__}.pkl')

    @staticmethod
    def try_set_seed(methods: list[str], random_seed: int) -> list[str]:
        success_methods: list[str] = []
        for method_name in methods:
            try:
                parts = method_name.split('.')
                m: Any = import_module(parts[0])
                for x in parts[1:]:
                    m = getattr(m, x)
                m(random_seed)
                success_methods.append(method_name)
            except ModuleNotFoundError:
                pass
            except AttributeError:
                pass
        return success_methods

    def _get_random_seed(self):
        if self.fix_random_seed_value and (self.fix_random_seed_value != self.FIX_RANDOM_SEED_VALUE_NONE_MAGIC_NUMBER):
            return self.fix_random_seed_value
        return int(self.make_unique_id(), 16) % (2**32 - 1)  # maximum numpy.random.seed

    @_event_handler(luigi.Event.START)
    def _dump_task_params(self):
        if self._should_dump_supplementary_log_files():
            self.dump(self.to_str_params(only_significant=True), self._get_task_params_target())

    def _get_processing_time_target(self):
        return self.make_target(f'log/processing_time/{type(self).__name__}.pkl')

    def get_processing_time(self) -> str:
        target = self._get_processing_time_target()
        if target.exists():
            return cast(str, self.load(target))
        return 'unknown'

    @_event_handler(luigi.Event.PROCESSING_TIME)
    def _dump_processing_time(self, processing_time: float) -> None:
        if self._should_dump_supplementary_log_files():
            self.dump(processing_time, self._get_processing_time_target())

    @classmethod
    def restore(cls, unique_id: str) -> Self:
        params = TaskOnKart().make_target(f'log/task_params/{cls.__name__}_{unique_id}.pkl', use_unique_id=False).load()
        return cast(Self, cast(Any, cls).from_str_params(params))

    @_event_handler(luigi.Event.FAILURE)
    def _log_unique_id(self, exception: BaseException) -> None:
        logger.info(f'FAILURE:\n    task name={type(self).__name__}\n    unique id={self.make_unique_id()}')

    @_event_handler(luigi.Event.START)
    def _dump_module_versions(self):
        if self._should_dump_supplementary_log_files():
            self.dump(self._get_module_versions(), self._get_module_versions_target())

    def _get_module_versions_target(self):
        return self.make_target(f'log/module_versions/{type(self).__name__}.txt')

    def _get_module_versions(self) -> str:
        module_versions: list[str] = []
        top_level_module_names = {v.__name__.split('.')[0] for v in globals().values() if isinstance(v, types.ModuleType)}
        # WHY: pandas was always recorded while this module imported it. It is imported lazily now, so when it is not loaded yet, its version
        # is read from the package metadata, which records it whenever pandas is installed, without importing it.
        top_level_module_names.add('pandas')
        for x in sorted(name for name in top_level_module_names if '_' not in name):
            if x == 'pandas':
                # The loaded module comes first: it is the pandas the task actually uses, even when another pandas shadows the installed
                # distribution (e.g. a source checkout on PYTHONPATH, or a vendored pandas without metadata), and it needs no sys.path scan.
                pandas_version: str | None = getattr(sys.modules.get('pandas'), '__version__', None)
                if pandas_version is None:
                    try:
                        pandas_version = importlib.metadata.version('pandas')
                    except importlib.metadata.PackageNotFoundError:
                        pass
                if pandas_version is not None:
                    module_versions.append(f'pandas=={pandas_version}')
                continue
            module = import_module(x)
            if '__version__' in dir(module):
                if isinstance(module.__version__, str):
                    version = module.__version__.split(' ')[0]
                else:
                    version = '.'.join([str(v) for v in cast(Iterable[Any], module.__version__)])
                module_versions.append(f'{x}=={version}')
        return '\n'.join(module_versions)

    def __repr__(self):
        """
        Build a task representation like
        `MyTask[aca2f28555dadd0f1e3dee3d4b973651](param1=1.5, param2='5', data_task=DataTask(c1f5d06aa580c5761c55bd83b18b0b4e))`
        """
        return self._get_task_string()

    def __str__(self):
        """
        Build a human-readable task representation like
        `MyTask[aca2f28555dadd0f1e3dee3d4b973651](param1=1.5, param2='5', data_task=DataTask(c1f5d06aa580c5761c55bd83b18b0b4e))`
        This includes only public parameters
        """
        return self._get_task_string(only_public=True)

    def _get_task_string(self, only_public: bool = False):
        """
        Convert a task representation like `MyTask(param1=1.5, param2='5', data_task=DataTask(id=35tyi))`
        """
        params = self.get_params()
        param_values = cast(list[tuple[str, Any]], cast(Any, self).get_param_values(params, [], cast(Any, self).param_kwargs))

        # Build up task id
        repr_parts: list[str] = []
        param_objs = dict(params)
        for param_name, param_value in param_values:
            param_obj = param_objs[param_name]
            if param_obj.significant and ((not only_public) or param_obj.visibility == ParameterVisibility.PUBLIC):
                repr_parts.append(f'{param_name}={self._make_representation(param_obj, param_value)}')

        task_str = f'{self.get_task_family()}[{self.make_unique_id()}]({", ".join(repr_parts)})'
        return task_str

    def _make_representation(self, param_obj: luigi.Parameter, param_value: Any) -> str:
        if isinstance(param_obj, TaskInstanceParameter):
            return f'{param_value.get_task_family()}({param_value.make_unique_id()})'
        if isinstance(param_obj, ListTaskInstanceParameter):
            return f'[{", ".join(f"{v.get_task_family()}({v.make_unique_id()})" for v in param_value)}]'
        return str(cast(Any, param_obj).serialize(param_value))


def _register_task_on_kart_event_handlers() -> None:
    for event, handler in _TASK_ON_KART_EVENT_HANDLERS:
        cast(Any, TaskOnKart).event_handler(event)(handler)


_register_task_on_kart_event_handlers()

# WHY: captured once so that `_complete_requirement` can tell the original `complete` from a wrapper installed on the class later.
_TASK_ON_KART_COMPLETE: Any = cast(Any, TaskOnKart).complete
