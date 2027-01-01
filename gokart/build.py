from __future__ import annotations

import enum
import io
import logging
import os
import warnings
from collections.abc import Callable
from dataclasses import dataclass
from logging import getLogger
from types import TracebackType
from typing import Any, Literal, Protocol, Self, TypeVar, cast, overload

import luigi
import luigi.execution_summary
from luigi import LuigiStatusCode, rpc, task_register
from luigi import scheduler as luigi_scheduler
from luigi.execution_summary import LuigiRunResult
from luigi.task import Task

# WHY: these errors moved to gokart.errors; the `X as X` form is an explicit re-export, so the old import path keeps working for pyright too.
from gokart.errors import GokartBuildError as GokartBuildError  # noqa: PLC0414
from gokart.in_memory.repository import in_memory_scope
from gokart.object_storage import ObjectStorage
from gokart.pandas_type_config import PandasTypeConfig
from gokart.scheduler.incremental import IncrementalScheduler
from gokart.scheduler.native import NativeScheduler
from gokart.scheduler.protocol import LuigiScheduler, SchedulerProtocol
from gokart.target import TargetOnKart, is_persistent_target, make_target, target_path
from gokart.task import TaskOnKart
from gokart.tree.task_info import make_task_info_as_table, make_task_info_as_tree_str
from gokart.utils import flatten
from gokart.worker import Worker

T = TypeVar('T')

logger: logging.Logger = logging.getLogger(__name__)


class LoggerConfig:
    def __init__(self, level: int):
        self.logger = getLogger(__name__)
        self.default_level = self.logger.level
        self.default_disable_level = logging.root.manager.disable
        self.level = level

    def __enter__(self):
        logging.disable(self.level - 10)  # subtract 10 to disable below self.level
        self.logger.setLevel(self.level)
        return self

    def __exit__(self, exception_type: type[BaseException] | None, exception_value: BaseException | None, traceback: TracebackType | None):
        logging.disable(self.default_disable_level)
        self.logger.setLevel(self.default_level)


class WorkerProtocol(Protocol):
    """Protocol for Worker.
    This protocol is determined by luigi.worker.Worker.
    """

    def add(self, task: Task, multiprocess: bool = False, processes: int = 0) -> bool: ...

    def run(self) -> bool: ...

    def __enter__(self) -> Self: ...

    def __exit__(self, exc_type: type[BaseException] | None, exc_value: BaseException | None, exc_tb: TracebackType | None) -> Literal[False]: ...


class WorkerSchedulerFactory:
    def __init__(
        self, on_child_process_failure: Callable[[Task, BaseException], None] | None = None, *, scheduler: Literal['luigi', 'incremental'] = 'luigi'
    ) -> None:
        if scheduler not in ('luigi', 'incremental'):
            raise ValueError(f'Unknown scheduler: {scheduler}')
        self._incremental = scheduler == 'incremental'
        self._on_child_process_failure = on_child_process_failure

    def create_local_scheduler(self) -> luigi_scheduler.Scheduler:
        # Pyright checks both assignments against the protocol and narrows local to the concrete return types.
        local: LuigiScheduler
        if self._incremental:
            local = IncrementalScheduler()
        else:
            local = luigi_scheduler.Scheduler(prune_on_get_work=True, record_task_history=False)
        return local

    def create_remote_scheduler(self, url: str) -> rpc.RemoteScheduler:
        if self._incremental:
            raise ValueError('The incremental scheduler is local only')
        return rpc.RemoteScheduler(url)

    def create_worker(self, scheduler: SchedulerProtocol | luigi_scheduler.Scheduler, worker_processes: int, assistant: bool = False) -> WorkerProtocol:
        return Worker(scheduler=scheduler, worker_processes=worker_processes, assistant=assistant, on_child_process_failure=self._on_child_process_failure)


def _get_output(task: TaskOnKart[T]) -> T:
    output = task.output()
    # FIXME: currently, nested output is not supported
    if isinstance(output, (list, tuple)):
        return cast(T, [t.load() for t in output if isinstance(t, TargetOnKart)])
    if isinstance(output, dict):
        return cast(T, {k: t.load() for k, t in output.items() if isinstance(t, TargetOnKart)})
    if isinstance(output, TargetOnKart):
        return cast(T, output.load())
    raise ValueError(f'output type is not supported: {type(output)}')


def _reset_register(keep: set[str] = {'gokart', 'luigi'}):
    """reset task_register.Register._reg everytime gokart.build called to avoid TaskClassAmbigiousException"""
    task_register.Register._reg = [  # pyright: ignore[reportPrivateUsage]
        x
        for x in task_register.Register._reg  # pyright: ignore[reportPrivateUsage]
        if (
            (x.__module__.split('.')[0] in keep)  # keep luigi and gokart
            or (issubclass(x, PandasTypeConfig))
        )  # PandasTypeConfig should be kept
    ]


class TaskDumpMode(enum.Enum):
    TREE = 'tree'
    TABLE = 'table'
    NONE = 'none'


class TaskDumpOutputType(enum.Enum):
    PRINT = 'print'
    DUMP = 'dump'
    NONE = 'none'


@dataclass
class TaskDumpConfig:
    mode: TaskDumpMode = TaskDumpMode.NONE
    output_type: TaskDumpOutputType = TaskDumpOutputType.NONE


def _normalize_path(path: str) -> str:
    # WHY: a local output may be spelled absolute while the dump path is relative (or goes through a symlink) yet name the same file.
    if ObjectStorage.if_object_storage_path(path):
        return path
    return os.path.realpath(path)


def _collect_output_paths(task: TaskOnKart[Any], visited: dict[int, TaskOnKart[Any]], paths: set[str]) -> None:
    # WHY: keyed by instance, not task_id: instances differing only in an insignificant parameter such as workspace_directory share a task_id but have different outputs.
    if id(task) in visited:
        return
    # WHY: the task is stored so that it stays alive and its id() cannot be reused by a later task (see TaskOnKart._complete_requirement).
    visited[id(task)] = task
    for output in flatten(task.output()):
        # WHY: a plain luigi.Target may have no path at all (it only has exists()), so it cannot collide with a file.
        if is_persistent_target(output) and hasattr(output, 'path'):
            paths.add(_normalize_path(target_path(output)))
    for dep in flatten(task.requires()):
        _collect_output_paths(dep, visited, paths)


def _make_task_info_dump_target(task: TaskOnKart[Any], file_name: str) -> TargetOnKart:
    # WHY: built directly instead of via task.make_target(), which a subclass may override (e.g. with persist=False) and then fail outside the scheduler.
    target = make_target(os.path.join(task.workspace_directory, 'log', 'task_info', file_name), unique_id=task.make_unique_id())
    # WHY: the dump runs before scheduling, so writing over a task's output would make build() skip run() or clobber a cached result.
    output_paths: set[str] = set()
    _collect_output_paths(task, {}, output_paths)
    if _normalize_path(target.path()) in output_paths:
        raise ValueError(f'The task info dump path {target.path()} is also the output of a task in the tree. Change that output path to avoid overwriting it.')
    return target


def process_task_info(task: TaskOnKart[Any], task_dump_config: TaskDumpConfig = TaskDumpConfig()) -> None:
    match task_dump_config:
        case TaskDumpConfig(mode=TaskDumpMode.NONE, output_type=TaskDumpOutputType.NONE):
            pass
        case TaskDumpConfig(mode=TaskDumpMode.TREE, output_type=TaskDumpOutputType.PRINT):
            tree = make_task_info_as_tree_str(task)
            logger.info(tree)
        case TaskDumpConfig(mode=TaskDumpMode.TABLE, output_type=TaskDumpOutputType.PRINT):
            table = make_task_info_as_table(task)
            output = io.StringIO()
            table.to_csv(output, index=False, sep='\t')
            output.seek(0)
            logger.info(output.read())
        case TaskDumpConfig(mode=TaskDumpMode.TREE, output_type=TaskDumpOutputType.DUMP):
            tree = make_task_info_as_tree_str(task)
            _make_task_info_dump_target(task, f'{type(task).__name__}.txt').dump(tree)
        case TaskDumpConfig(mode=TaskDumpMode.TABLE, output_type=TaskDumpOutputType.DUMP):
            table = make_task_info_as_table(task)
            _make_task_info_dump_target(task, f'{type(task).__name__}.pkl').dump(table)
        case _:
            raise ValueError(f'Unsupported TaskDumpConfig: {task_dump_config}')


def _validate_native_options(env_params: dict[str, Any]) -> int:
    unsupported = env_params.keys() - {'workers', 'assistant', 'parallel_scheduling', 'parallel_scheduling_processes'}
    if unsupported:
        raise ValueError(f'Unsupported native scheduler options: {sorted(unsupported)}')
    core = cast(Any, luigi).interface.core(**env_params)
    if not isinstance(core.workers, int) or core.workers < 1 or (core.workers > 1 and 'workers' not in env_params):
        raise ValueError('The native scheduler requires a positive worker count and explicit workers for parallel execution')
    if core.assistant or core.parallel_scheduling or core.parallel_scheduling_processes:
        raise ValueError('The native scheduler does not support assistants or parallel scheduling')
    if core.scheduler_url or core.scheduler_host != 'localhost' or core.scheduler_port != 8082:
        raise ValueError('The native scheduler does not support a remote scheduler')
    return core.workers


def _warn_incremental_deprecation() -> None:
    warnings.warn(
        'scheduler="incremental" is deprecated and scheduled for removal in v3.0.0. Use scheduler="native" for supported single-worker local builds.',
        DeprecationWarning,
        stacklevel=3,
    )


@overload
def build(
    task: TaskOnKart[T],
    return_value: Literal[True] = True,
    reset_register: bool = True,
    log_level: int = logging.ERROR,
    task_dump_config: TaskDumpConfig = TaskDumpConfig(),
    *,
    scheduler: Literal['luigi', 'incremental', 'native'] = 'luigi',
    **env_params: Any,
) -> T: ...


@overload
def build(
    task: TaskOnKart[T],
    return_value: Literal[False],
    reset_register: bool = True,
    log_level: int = logging.ERROR,
    task_dump_config: TaskDumpConfig = TaskDumpConfig(),
    *,
    scheduler: Literal['luigi', 'incremental', 'native'] = 'luigi',
    **env_params: Any,
) -> None: ...


def build(
    task: TaskOnKart[T],
    return_value: bool = True,
    reset_register: bool = True,
    log_level: int = logging.ERROR,
    task_dump_config: TaskDumpConfig = TaskDumpConfig(),
    *,
    scheduler: Literal['luigi', 'incremental', 'native'] = 'luigi',
    **env_params: Any,
) -> T | None:
    """
    Run gokart task for local interpreter.
    Sharing the most of its parameters with luigi.build (see https://luigi.readthedocs.io/en/stable/api/luigi.html?highlight=build#luigi.build)

    Use ``scheduler="native"`` to run one local gokart worker with in-process task state and direct yields.
    With ``workers > 1``, native execution requires a static graph and outputs shared across processes.
    ``scheduler="incremental"`` is deprecated and scheduled for removal in v3.0.0. Use ``"native"`` where supported.
    Use ``reset_register=False`` to keep yielded task classes registered for Luigi's task loader.
    Tasks restart after incomplete yields. Repeating the same incomplete dependencies at the same yield
    more than ``max_reschedules`` extra times fails the yielding task. Cycles raise ValueError.
    Unlike Luigi, a task with missing dependencies at run time fails without rescheduling.
    Parallel scheduling, batching, resources, retries, scheduler messages and worker timeouts are unsupported.
    """
    if scheduler == 'incremental':
        _warn_incremental_deprecation()
    workers = _validate_native_options(env_params) if scheduler == 'native' else 1
    if reset_register:
        _reset_register()
    # WHY: in-memory outputs live only for this build, so a second build never sees the previous build's results.
    with in_memory_scope(), LoggerConfig(level=log_level):
        log_handler_before_run = logging.StreamHandler()
        logger.addHandler(log_handler_before_run)
        try:
            process_task_info(task, task_dump_config)
        finally:
            logger.removeHandler(log_handler_before_run)
            log_handler_before_run.close()

        raised_exceptions: dict[str, list[Exception]] = {}

        @cast(Any, TaskOnKart).event_handler(luigi.Event.FAILURE)
        def when_failure(task: Any, exception: BaseException):
            # WHY: a task run can fail with a BaseException such as SystemExit. It is kept as is, but the public type of
            # GokartBuildError.raised_exceptions stays list[Exception], since widening it would break typed callers.
            raised_exceptions.setdefault(task.make_unique_id(), []).append(cast(Exception, exception))

        def when_child_process_failure(task: Any, exception: BaseException):
            # WHY: the worker calls this for every task, but the FAILURE event handler above fires only for TaskOnKart.
            if isinstance(task, TaskOnKart):
                when_failure(task, exception)

        try:
            if scheduler == 'native':
                local = NativeScheduler()
                with Worker(scheduler=local, worker_processes=workers, on_child_process_failure=when_child_process_failure) as worker:
                    worker.add(task)
                    worker.run()
                status = local.result(task.task_id)
                if status != LuigiStatusCode.SUCCESS:
                    raise GokartBuildError(f'{task.task_id} did not complete ({status.name})', raised_exceptions, status)
                return _get_output(task) if return_value else None

            result = cast(Any, luigi).build(
                [task],
                worker_scheduler_factory=WorkerSchedulerFactory(on_child_process_failure=when_child_process_failure, scheduler=scheduler),
                local_scheduler=True,
                detailed_summary=True,
                log_level=logging.getLevelName(log_level),
                **env_params,
            )
            result = cast(LuigiRunResult, result)
            # WHY: MISSING_EXT / NOT_RUN mean the requested task did not run.
            if result.status not in (LuigiStatusCode.SUCCESS, LuigiStatusCode.SUCCESS_WITH_RETRY):
                raise GokartBuildError(result.summary_text, raised_exceptions=raised_exceptions, status=result.status)
            # WHY: luigi reports SUCCESS_WITH_RETRY whenever every failed task succeeded on a retry, even if the root task is still
            # waiting on a missing input or never ran (#690). Check the root task as gokart.run does, from the worker's history without calling complete().
            task_sets = cast(dict[str, Any], cast(Any, luigi.execution_summary)._summary_dict(result.worker))
            if task not in task_sets['completed'] and task not in task_sets['already_done']:
                raise GokartBuildError(
                    f'{task.get_task_family()}[{task.make_unique_id()}] did not complete.\n{result.summary_text}',
                    raised_exceptions=raised_exceptions,
                    status=result.status,
                )
            return _get_output(task) if return_value else None
        finally:
            cast(Any, TaskOnKart).remove_event_handler(luigi.Event.FAILURE, when_failure)
