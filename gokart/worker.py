#
# Copyright 2012-2015 Spotify AB
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""
The worker communicates with the scheduler and does two things:

1. Sends all tasks that has to be run
2. Gets tasks from the scheduler that should be run

When running in local mode, the worker talks directly to a :py:class:`~luigi.scheduler.Scheduler` instance.
When you run a central server, the worker will talk to the scheduler using a :py:class:`~luigi.rpc.RemoteScheduler` instance.

Everything in this module is private to luigi and may change in incompatible
ways between versions. The exception is the exception types and the
:py:class:`worker` config class.
"""

from __future__ import annotations

import collections
import collections.abc
import contextlib
import datetime
import functools
import getpass
import hashlib
import importlib
import inspect
import json
import logging
import multiprocessing
import os
import pickle
import queue as Queue
import random
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections.abc import Callable, Generator
from multiprocessing.connection import wait
from multiprocessing.reduction import ForkingPickler
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, BinaryIO, ClassVar, Literal, NamedTuple, Self, TypeVar, Unpack, cast

import luigi
import luigi.worker
from luigi import notifications
from luigi.event import Event
from luigi.scheduler import WORKER_STATE_ACTIVE, WORKER_STATE_DISABLED, RetryPolicy, Scheduler
from luigi.target import Target
from luigi.task import DynamicRequirements, Task, flatten  # pyright: ignore[reportUnknownVariableType]
from luigi.task_register import TaskClassException, load_task  # pyright: ignore[reportUnknownVariableType]
from luigi.task_status import DISABLED, DONE, FAILED, PENDING, RUNNING, UNKNOWN

from gokart.conflict_prevention_lock.lock_config import LOCK_EXTEND_SECONDS
from gokart.conflict_prevention_lock.run_lock import RunLock, RunLockHeartbeat, make_run_lock
from gokart.in_memory.release_tracker import OutputReleaseTracker
from gokart.in_memory.repository import InMemoryCacheRepository, InMemoryTargetError, acquire_repository
from gokart.in_memory.target import InMemoryTarget
from gokart.parameter import ExplicitBoolParameter, ListTaskInstanceParameter, TaskInstanceParameter
from gokart.scheduler.incremental import LocalDispatch
from gokart.scheduler.native import NativeScheduler
from gokart.scheduler.protocol import LuigiScheduler, PendingReply, RpcMessage, RunningTask, SchedulerProtocol, TaskUpdate, WorkReply
from gokart.task import TaskOnKart, _track_output_inputs, _yield_rerun_scope  # pyright: ignore[reportPrivateUsage]

if TYPE_CHECKING:
    import psutil

logger = logging.getLogger(__name__)

# Use fork context instead of the default (spawn on macOS), which ensures compatibility with gokart's multiprocessing requirements.
_fork_context = multiprocessing.get_context('fork')
_ForkProcess = _fork_context.Process

# Prevent fork() from being called during a C-level getaddrinfo() which uses a process-global mutex,
# that may not be unlocked in child process, resulting in the process being locked indefinitely.
fork_lock = threading.Lock()

# Why we check wait_interval against _WAIT_INTERVAL_EPS:
# multiprocessing.Queue.get() is undefined for timeout=0 it seems:
# https://docs.python.org/3.4/library/multiprocessing.html#multiprocessing.Queue.get.
# I also tried with really low epsilon, but then ran into the same issue where
# the test case "test_external_dependency_worker_is_patient" got stuck. So I
# unscientifically just set the final value to a floating point number that
# "worked for me".
_WAIT_INTERVAL_EPS = 0.00001


class ChildProcessTaskError(Exception):
    """Stands in for a task exception that was raised in a worker process and could not be sent back to the parent by pickle.

    It keeps the original exception's type name, message and traceback as strings.
    """

    def __init__(self, type_name: str, message: str, traceback: str) -> None:
        # WHY: all fields go in args so that the default Exception.__reduce__ can pickle this error.
        super().__init__(type_name, message, traceback)
        self.type_name = type_name
        self.message = message
        self.traceback = traceback

    def __str__(self) -> str:
        return f'{self.type_name}: {self.message}'


class _ExceptionFromChildProcess(NamedTuple):
    """A task exception sent from a worker process to the parent through the result queue."""

    # WHY: the exception is pickled here so that one that can't be pickled never reaches the queue, which would
    # drop the whole result and make the parent wait for the task forever. The parent unpickles it with a fallback.
    pickled: bytes | None
    type_name: str
    message: str
    traceback: str
    pid: int

    @classmethod
    def from_exception(cls, ex: BaseException) -> _ExceptionFromChildProcess:
        try:
            message = str(ex)
        except Exception:
            message = f'<{type(ex).__name__}.__str__() failed>'
        try:
            pickled: bytes | None = pickle.dumps(ex)
        except Exception:
            pickled = None
        return cls(
            pickled=pickled,
            type_name=f'{type(ex).__module__}.{type(ex).__qualname__}',
            message=message,
            traceback=''.join(traceback.format_exception(ex)),
            pid=os.getpid(),
        )

    def load(self) -> BaseException:
        ex: BaseException | None = None
        if self.pickled is not None:
            try:
                loaded = pickle.loads(self.pickled)
            except Exception:
                logger.warning(f'Failed to unpickle the exception from the worker process. Using {ChildProcessTaskError.__name__} instead.', exc_info=True)
            else:
                # WHY: a custom __reduce__ can rebuild any object, and a non-exception would end up in GokartBuildError.raised_exceptions.
                if isinstance(loaded, BaseException):
                    ex = loaded
                else:
                    logger.warning(f'Unpickled {type(loaded).__name__} is not an exception. Using {ChildProcessTaskError.__name__} instead.')
        if ex is None:
            ex = ChildProcessTaskError(self.type_name, self.message, self.traceback)
        # WHY: pickle drops __traceback__, so the parent would not know where the task failed. The note is added here rather
        # than in the worker process because an exception whose __reduce__ rebuilds it from args alone drops __notes__.
        try:
            ex.add_note(f'Traceback in the worker process (pid {self.pid}):\n{self.traceback}')
        except Exception:
            logger.warning('Failed to add the traceback in the worker process as a note.', exc_info=True)
        return ex


_Requirements = list[Task] | list[tuple[str, str, dict[str, str]]]
_TaskResult = tuple[str, str | None, str | None, list[str], _Requirements | None, _ExceptionFromChildProcess | None]


# luigi's rpc_message_callback decorator is untyped; declare it as signature-preserving
_F = TypeVar('_F', bound=Callable[..., Any])


def _rpc_message_callback(func: _F) -> _F:
    return cast(_F, cast(Any, luigi.worker).rpc_message_callback(func))


def _trigger_event(task: Task, event: str, *args: Any) -> None:
    cast(Any, task).trigger_event(event, *args)


_RUN_LOCK_EXTEND_SECONDS = LOCK_EXTEND_SECONDS
_RUN_LOCK_MAX_RETRY_INTERVAL_SECONDS = 60.0


class _RunLockWaiter(NamedTuple):
    lock: RunLock
    retry_count: int
    retry_at: float


def _is_external(task: Task) -> bool:
    return task.run is None or task.run == NotImplemented


def _rerun_parameters(roots: list[Task]) -> dict[int, TaskOnKart[Any]]:
    pending = roots.copy()
    seen: set[int] = set()
    parameters: dict[int, TaskOnKart[Any]] = {}
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        for name, value in cast(dict[str, Any], cast(Any, current).param_kwargs).items():
            if isinstance(getattr(type(current), name, None), (TaskInstanceParameter, ListTaskInstanceParameter)):
                children = cast(collections.abc.Sequence[object], value) if isinstance(value, (list, tuple)) else (value,)
                pending.extend(child for child in children if isinstance(child, Task))
        if isinstance(current, TaskOnKart) and current.rerun:
            parameter = cast(TaskOnKart[Any], current)
            parameters[id(parameter)] = parameter
    return parameters


def _task_params(task: Task) -> dict[str, str]:
    return task.to_str_params()  # pyright: ignore[reportUnknownVariableType]


def _get_retry_policy_dict(task: Task) -> dict[str, int | None]:
    return RetryPolicy(task.retry_count, task.disable_hard_timeout, task.disable_window)._asdict()


class GetWorkResponse(NamedTuple):
    task_id: str | None
    running_tasks: list[RunningTask] | Literal[0]
    n_pending_tasks: int
    n_unique_pending: int
    n_pending_last_scheduled: int
    worker_state: str


def _native_complete(task: Task) -> bool:
    return task.complete()


class TaskProcess(_ForkProcess):
    """Wrap all task execution in this class.

    Mainly for convenience since this is run in a separate process."""

    # mapping of status_reporter attributes to task attributes that are added to tasks
    # before they actually run, and removed afterwards
    forward_reporter_attributes: ClassVar[dict[str, str]] = {
        'update_tracking_url': 'set_tracking_url',
        'update_status_message': 'set_status_message',
        'update_progress_percentage': 'set_progress_percentage',
        'decrease_running_resources': 'decrease_running_resources',
        'scheduler_messages': 'scheduler_messages',
    }

    def __init__(
        self,
        task: luigi.Task,
        worker_id: str,
        result_queue: multiprocessing.Queue[Any],
        status_reporter: luigi.worker.TaskStatusReporter,
        use_multiprocessing: bool = False,
        worker_timeout: int = 0,
        check_unfulfilled_deps: bool = True,
        check_complete_on_run: bool = False,
        task_completion_cache: dict[str, Any] | None = None,
        task_completion_check_at_run: bool = True,
        check_yield: Callable[[str, int, list[Task]], None] | None = None,
        local_requirements: bool = False,
    ) -> None:
        super().__init__()
        self.task = task
        self.worker_id = worker_id
        self.result_queue = result_queue
        self.send_result: Callable[[_TaskResult], None] = result_queue.put
        self.status_reporter = status_reporter
        self.worker_timeout = task.worker_timeout if task.worker_timeout is not None else worker_timeout
        self.timeout_time = time.time() + self.worker_timeout if self.worker_timeout else None
        self.use_multiprocessing = use_multiprocessing or self.timeout_time is not None
        self.check_unfulfilled_deps = check_unfulfilled_deps
        self.check_complete_on_run = check_complete_on_run
        self.task_completion_cache = task_completion_cache
        self.task_completion_check_at_run = task_completion_check_at_run
        self.local_requirements = local_requirements
        self.check_yield = check_yield
        self.yield_position = 0
        self.restarting = False
        self.ran = False
        self.consumed_reruns: set[str] = set()
        self.observed_reruns: set[str] = set()
        self.rerun_parameters: dict[int, TaskOnKart[Any]] = {}
        self.completed_parameters: set[int] = set()
        self.wait_for_yield: Callable[[Task], bool] | None = None

        self.check_complete: Callable[[Task], bool] = (
            _native_complete if local_requirements else functools.partial(cast(Any, luigi.worker).check_complete_cached, completion_cache=task_completion_cache)
        )

    def _check_runtime_complete(self, task: Task) -> bool:
        if not self.consumed_reruns:
            return self.check_complete(task)
        with _yield_rerun_scope(self.consumed_reruns, in_child=True):
            return self.check_complete(task)

    def _should_check_completion_at_run(self) -> bool:
        # `TaskOnKart.complete_check_at_run` used to skip run() by itself, so keep honoring it even when the worker-level check is disabled.
        return self.task_completion_check_at_run or bool(getattr(self.task, 'complete_check_at_run', False))

    def _run_task(self) -> collections.abc.Generator[Any, Any, Any] | None:
        if not self.restarting and self._should_check_completion_at_run() and self._check_runtime_complete(self.task):
            logger.warning(f'{self.task} is skipped because the task is already completed.')
            return None
        self.ran = True
        return cast(collections.abc.Generator[Any, Any, Any] | None, self.task.run())

    def _yield_complete(self, requires: DynamicRequirements) -> bool:
        if self.wait_for_yield is None:
            return bool(cast(Any, requires).complete(self.check_complete))
        tasks = cast(list[Task], cast(Any, requires).flat_requirements)
        wait_for_yield = self.wait_for_yield
        observed = {id(task): task for task in tasks}

        def observe(task: Task) -> bool:
            observed[id(task)] = task
            return wait_for_yield(task)

        def blocked(*, probing: bool = False) -> bool:
            # Every writer observed here can finish before the parent receives the yield.
            waiting = False
            for task in observed.values():
                try:
                    if wait_for_yield(task):
                        waiting = True
                except Exception:
                    if not probing:
                        raise
                    logger.debug('Deferring dependency traversal to the completion check for %s', task.task_id, exc_info=True)
            return waiting

        if blocked(probing=True):
            return False
        try:
            with _yield_rerun_scope(self.consumed_reruns, in_child=True, unfinished=observe):
                complete = bool(cast(Any, requires).complete(self.check_complete))
        except Exception:
            if blocked(probing=True):
                return False
            raise
        if blocked(probing=not complete) or not complete:
            return False
        for task in tasks:
            parameter = self.rerun_parameters.get(id(task))
            if parameter is not None and parameter is task and not parameter._rerun_state:  # pyright: ignore[reportPrivateUsage]
                self.completed_parameters.add(id(task))
        return True

    def _run_get_new_deps(self) -> _Requirements | None:
        if self.restarting:
            with _yield_rerun_scope(self.consumed_reruns, in_child=True, unfinished=self.wait_for_yield):
                task_gen = self._run_task()
        else:
            task_gen = self._run_task()

        if not isinstance(task_gen, collections.abc.Generator):
            return None

        if self.wait_for_yield is not None:
            with _yield_rerun_scope(self.consumed_reruns, in_child=True, unfinished=self.wait_for_yield):
                result = self._advance_generator(task_gen)
                # Release only our reference under the guard. Explicit close would also finalize retained generators.
                del task_gen
                return result
        return self._advance_generator(task_gen)

    def _advance_generator(self, task_gen: collections.abc.Generator[Any, Any, Any]) -> _Requirements | None:
        next_send = None
        position = 0
        while True:
            try:
                if next_send is None:
                    requires = next(task_gen)
                else:
                    requires = task_gen.send(next_send)
            except StopIteration:
                return None

            # if requires is not a DynamicRequirements, create one to use its default behavior
            if not isinstance(requires, DynamicRequirements):
                requires = DynamicRequirements(requires)

            inputs: list[Task] = []
            with _track_output_inputs(inputs) if self.wait_for_yield is not None else contextlib.nullcontext():
                complete = self._yield_complete(requires)
                if complete:
                    next_send = cast(Any, requires.paths)
            if complete and self.wait_for_yield is not None:
                for dependency in inputs:
                    if self.wait_for_yield(dependency):
                        complete = False

            if not complete:
                tasks = cast(list[Task], cast(Any, requires).flat_requirements)
                if self.check_yield is not None:
                    self.check_yield(self.task.task_id, position, tasks)
                if self.local_requirements:
                    self.yield_position = position
                    return tasks
                return [(t.task_module, t.task_family, cast(dict[str, str], t.to_str_params())) for t in tasks]

            position += 1

    def run(self) -> None:
        logger.info('[pid %s] Worker %s running   %s', os.getpid(), self.worker_id, self.task)

        if self.local_requirements and self.use_multiprocessing:
            os.setpgid(0, 0)
        if self.use_multiprocessing:
            # Need to have different random seeds if running in separate processes
            processID = os.getpid()
            currentTime = time.time()
            random.seed(processID * currentTime)

        status: str | None = FAILED
        expl = ''
        missing: list[str] = []
        new_deps: _Requirements | None = []
        exception_from_child: _ExceptionFromChildProcess | None = None
        try:
            # Verify that all the tasks are fulfilled! For external tasks we
            # don't care about unfulfilled dependencies, because we are just
            # checking completeness of self.task so outputs of dependencies are
            # irrelevant.
            if self.check_unfulfilled_deps and not _is_external(self.task):
                missing = []
                for dep in cast(list[Task], self.task.deps()):
                    if not self._check_runtime_complete(dep):
                        nonexistent_outputs = [output for output in cast(list[Target], flatten(dep.output())) if not output.exists()]
                        if nonexistent_outputs:
                            missing.append(f'{dep.task_id} ({", ".join(map(str, nonexistent_outputs))})')
                        else:
                            missing.append(dep.task_id)
                if missing:
                    deps = 'dependency' if len(missing) == 1 else 'dependencies'
                    raise RuntimeError('Unfulfilled {} at run time: {}'.format(deps, ', '.join(missing)))
            _trigger_event(self.task, Event.START, self.task)
            t0 = time.time()
            status = None

            if _is_external(self.task):
                # External task
                if self._check_runtime_complete(self.task):
                    status = DONE
                else:
                    status = FAILED
                    expl = 'Task is an external data dependency and data does not exist (yet?).'
            else:
                with self._forward_attributes():
                    new_deps = self._run_get_new_deps()
                if not new_deps:
                    if not self.check_complete_on_run:
                        # update the cache
                        if self.task_completion_cache is not None:
                            self.task_completion_cache[self.task.task_id] = True
                        status = DONE
                    elif self._check_runtime_complete(self.task):
                        status = DONE
                    else:
                        raise luigi.worker.TaskException('Task finished running, but complete() is still returning false.')
                else:
                    status = PENDING

            if new_deps:
                logger.info('[pid %s] Worker %s new requirements      %s', os.getpid(), self.worker_id, self.task)
            elif status == DONE:
                _trigger_event(self.task, Event.PROCESSING_TIME, self.task, time.time() - t0)
                expl = self.task.on_success()
                logger.info('[pid %s] Worker %s done      %s', os.getpid(), self.worker_id, self.task)
                _trigger_event(self.task, Event.SUCCESS, self.task)

        except KeyboardInterrupt:
            raise
        except BaseException as ex:
            status = FAILED
            try:
                expl = self._handle_run_exception(ex)
            finally:
                # WHY: FAILURE handlers ran in this process, so the parent gets the exception only through the result queue.
                # It is sent even when on_failure() raises, since the FAILURE handlers have already seen it by then.
                if self.use_multiprocessing:
                    exception_from_child = _ExceptionFromChildProcess.from_exception(ex)

        finally:
            self.send_result((self.task.task_id, status, expl, missing, new_deps, exception_from_child))

    def send_native_result(self, output: BinaryIO, result: _TaskResult) -> None:
        try:
            requested = _rerun_parameters(cast(list[Task], result[4] or []))
            # Only pending references need to alias the tasks checked by the parent after unpickling.
            yielded: dict[int, TaskOnKart[Any] | None] = dict.fromkeys(self.completed_parameters)
            yielded.update((key, child) for key, child in requested.items() if self.rerun_parameters.get(key) is child)
            payload = pickle.dumps((result, self.yield_position, self.observed_reruns, self.ran, yielded))
        except Exception as ex:
            error = result[-1] or _ExceptionFromChildProcess.from_exception(ex)
            failure: _TaskResult = (result[0], FAILED, error.message, [], [], error)
            payload = pickle.dumps((failure, 0, set[str](), False, {}))
        output.write(payload)

    def _handle_run_exception(self, ex: BaseException) -> str:
        logger.exception('[pid %s] Worker %s failed    %s', os.getpid(), self.worker_id, self.task)
        _trigger_event(self.task, Event.FAILURE, self.task, ex)
        return cast(str, cast(Any, self.task).on_failure(ex))

    def _recursive_terminate(self) -> None:
        import psutil

        try:
            parent = psutil.Process(self.pid)
            children = parent.children(recursive=True)

            # terminate parent. Give it a chance to clean up
            super().terminate()
            parent.wait()

            # terminate children
            for child in children:
                try:
                    child.terminate()
                except psutil.NoSuchProcess:
                    continue
        except psutil.NoSuchProcess:
            return

    def terminate(self) -> None:
        """Terminate this process and its subprocesses."""
        # default terminate() doesn't cleanup child processes, it orphans them.
        try:
            return self._recursive_terminate()
        except ImportError:
            super().terminate()

    @contextlib.contextmanager
    def _forward_attributes(self):
        # forward configured attributes to the task
        for reporter_attr, task_attr in self.forward_reporter_attributes.items():
            setattr(self.task, task_attr, getattr(self.status_reporter, reporter_attr))
        try:
            yield self
        finally:
            # reset attributes again
            for task_attr in self.forward_reporter_attributes.values():
                setattr(self.task, task_attr, None)


# This code and the task_process_context config key currently feels a bit ad-hoc.
# Discussion on generalizing it into a plugin system: https://github.com/spotify/luigi/issues/1897
class ContextManagedTaskProcess(TaskProcess):
    def __init__(self, context: Any, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.context = context

    def run(self) -> None:
        if self.context:
            logger.debug('Importing module and instantiating ' + self.context)
            module_path, class_name = self.context.rsplit('.', 1)
            module = importlib.import_module(module_path)
            cls = getattr(module, class_name)

            with cls(self):
                super().run()
        else:
            super().run()


class gokart_worker(luigi.Config):
    """Configuration for the gokart worker.

    You can set these options of section [gokart_worker] in your luigi.cfg file.

    NOTE: use snake_case for this class to match the luigi.Config convention.
    """

    id: luigi.StrParameter = luigi.StrParameter(default='', description='Override the auto-generated worker_id')
    ping_interval: luigi.FloatParameter = luigi.FloatParameter(
        default=1.0,
        config_path={'section': 'core', 'name': 'worker-ping-interval'},
    )
    keep_alive: luigi.BoolParameter = luigi.BoolParameter(
        default=False,
        config_path={'section': 'core', 'name': 'worker-keep-alive'},
    )
    count_uniques: luigi.BoolParameter = luigi.BoolParameter(
        default=False,
        config_path={'section': 'core', 'name': 'worker-count-uniques'},
        description='worker-count-uniques means that we will keep a worker alive only if it has a unique pending task, as well as having keep-alive true',
    )
    count_last_scheduled: luigi.BoolParameter = luigi.BoolParameter(
        default=False, description='Keep a worker alive only if there are pending tasks which it was the last to schedule.'
    )
    wait_interval: luigi.FloatParameter = luigi.FloatParameter(
        default=1.0,
        config_path={'section': 'core', 'name': 'worker-wait-interval'},
    )
    wait_jitter: luigi.FloatParameter = luigi.FloatParameter(default=5.0)

    max_keep_alive_idle_duration: luigi.TimeDeltaParameter = luigi.TimeDeltaParameter(default=datetime.timedelta(0))

    max_reschedules: luigi.IntParameter = luigi.IntParameter(
        default=1,
        config_path={'section': 'core', 'name': 'worker-max-reschedules'},
    )
    timeout: luigi.IntParameter = luigi.IntParameter(
        default=0,
        config_path={'section': 'core', 'name': 'worker-timeout'},
    )
    task_limit: luigi.OptionalIntParameter = luigi.OptionalIntParameter(
        default=None,
        config_path={'section': 'core', 'name': 'worker-task-limit'},
    )
    retry_external_tasks: luigi.BoolParameter = luigi.BoolParameter(
        default=False,
        config_path={'section': 'core', 'name': 'retry-external-tasks'},
        description='If true, incomplete external tasks will be retested for completion while Luigi is running.',
    )
    send_failure_email: luigi.BoolParameter = luigi.BoolParameter(default=True, description='If true, send e-mails directly from the worker on failure')
    no_install_shutdown_handler: luigi.BoolParameter = luigi.BoolParameter(
        default=False, description='If true, the SIGUSR1 shutdown handler willNOT be install on the worker'
    )
    check_unfulfilled_deps: luigi.BoolParameter = luigi.BoolParameter(
        default=True, description='If true, check for completeness of dependencies before running a task'
    )
    check_complete_on_run: luigi.BoolParameter = luigi.BoolParameter(
        default=False,
        description='If true, only mark tasks as done after running if they are complete. '
        'Regardless of this setting, the worker will always check if external '
        'tasks are complete before marking them as done.',
    )
    force_multiprocessing: luigi.BoolParameter = luigi.BoolParameter(default=False, description='If true, use multiprocessing also when running with 1 worker')
    task_process_context: luigi.OptionalStrParameter = luigi.OptionalStrParameter(
        default=None,
        description='If set to a fully qualified class name, the class will '
        'be instantiated with a TaskProcess as its constructor parameter and '
        'applied as a context manager around its run() call, so this can be '
        'used for obtaining high level customizable monitoring or logging of '
        'each individual Task run.',
    )
    cache_task_completion: luigi.BoolParameter = luigi.BoolParameter(
        default=False,
        description='If true, cache the response of successful completion checks '
        'of tasks assigned to a worker. This can especially speed up tasks with '
        'dynamic dependencies but assumes that the completion status does not change '
        'after it was true the first time.',
    )
    task_completion_check_at_run: luigi.BoolParameter = ExplicitBoolParameter(
        default=True, description='If true, tasks completeness will be re-checked just before the run, in case they are finished elsewhere.'
    )


def _check_complete(task: Task, out_queue: Any, completion_cache: Any, native: bool = False) -> None:
    """Same as luigi.worker.check_complete, but puts the task_id instead of the task.

    WHY: With parallel_scheduling, complete() runs on an unpickled copy of the task. Worker.add looks the task_id up so that
         it keeps scheduling its own task objects, the same ones that the requires() of other tasks return.
         Otherwise the state that complete() changes (e.g. TaskOnKart's rerun) differs between those objects.
    """
    is_complete: bool | luigi.worker.TracebackWrapper
    try:
        is_complete = _native_complete(task) if native else cast(Any, luigi.worker).check_complete_cached(task, completion_cache)
    except Exception:
        is_complete = luigi.worker.TracebackWrapper(traceback.format_exc())
    out_queue.put((task.task_id, is_complete))


def _check_complete_pickled(task_id: str, pickled_task: bytes, out_queue: Any, completion_cache: Any) -> None:
    try:
        task = cast(Task, pickle.loads(pickled_task))
    except Exception:
        out_queue.put((task_id, luigi.worker.TracebackWrapper(_cannot_pass_to_pool_message(task_id) + traceback.format_exc())))
        return
    _check_complete(task, out_queue, completion_cache)


def _cannot_pass_to_pool_message(task_id: str) -> str:
    return f'{task_id} could not be passed to a parallel scheduling process to check complete() (e.g. it cannot be pickled):\n'


def _native_exited(process: TaskProcess) -> bool:
    import psutil

    try:
        return psutil.Process(process.pid).status() == psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:
        return True
    except psutil.AccessDenied:
        return not process.is_alive()


def _native_group_members(pid: int) -> tuple[list[psutil.Process], bool]:
    import psutil

    members: list[psutil.Process] = []
    verified = True
    for child in psutil.process_iter():
        try:
            if os.getpgid(child.pid) == pid and child.status() != psutil.STATUS_ZOMBIE:
                members.append(child)
        except (ProcessLookupError, psutil.NoSuchProcess):
            continue
        except (PermissionError, psutil.AccessDenied):
            verified = False
    return members, verified


class Worker:
    """
    Worker object communicates with a scheduler.

    Simple class that talks to a scheduler and:

    * tells the scheduler what it has to do + its dependencies
    * asks for stuff to do (pulls it in a loop and runs it)
    """

    def __init__(
        self,
        scheduler: SchedulerProtocol | Scheduler | None = None,
        worker_id: str | None = None,
        worker_processes: int = 1,
        assistant: bool = False,
        config: gokart_worker | None = None,
        on_child_process_failure: Callable[[Task, BaseException], None] | None = None,
    ) -> None:
        """
        :param on_child_process_failure: called in this process with the exception of a task that failed in a worker process.
            FAILURE handlers run in that worker process, so they can't pass the exception back to this process.
        """
        if scheduler is None:
            scheduler = Scheduler()

        if isinstance(scheduler, LocalDispatch):
            scheduler.bind_worker()
        self.worker_processes = int(worker_processes)
        self._worker_info = self._generate_worker_info()
        if config is None:
            self._config = gokart_worker()
        else:
            self._config = config

        if isinstance(scheduler, NativeScheduler) and (
            self._config.cache_task_completion or self._config.task_process_context or self._config.task_limit is not None
        ):
            raise ValueError('The native scheduler does not support cache_task_completion, task_process_context or task_limit')

        worker_id = worker_id or self._config.id or self._generate_worker_id(self._worker_info)

        # Not asserts, which python -O would drop. `not >=` rather than `<` so that NaN is rejected as well.
        if not self._config.wait_interval >= _WAIT_INTERVAL_EPS:
            raise ValueError(f'[gokart_worker] wait_interval must be positive, but {self._config.wait_interval} is set')
        if not self._config.wait_jitter >= 0.0:
            raise ValueError(f'[gokart_worker] wait_jitter must be equal or greater than zero, but {self._config.wait_jitter} is set')

        self._id = worker_id
        self._scheduler: SchedulerProtocol | LuigiScheduler = scheduler
        self._assistant = assistant
        self._on_child_process_failure = on_child_process_failure
        self._stop_requesting_work = False

        self.host = socket.gethostname()
        self._scheduled_tasks: dict[str, Task] = {}
        self._suspended_tasks: dict[str, Task] = {}
        self._batch_running_tasks: dict[str, Any] = {}
        self._batch_families_sent: set[str] = set()

        self._first_task = None

        self.add_succeeded = True
        self.run_succeeded = True

        self.unfulfilled_counts: dict[str, int] = collections.defaultdict(int)

        self._yield_attempts: dict[str, collections.Counter[tuple[int, frozenset[str]]]] = collections.defaultdict(collections.Counter)
        self._output_release_tracker = OutputReleaseTracker()

        # note that ``signal.signal(signal.SIGUSR1, fn)`` only works inside the main execution thread, which is why we
        # provide the ability to conditionally install the hook.
        if not isinstance(scheduler, NativeScheduler) and not self._config.no_install_shutdown_handler:
            try:
                signal.signal(signal.SIGUSR1, self.handle_interrupt)
                signal.siginterrupt(signal.SIGUSR1, False)
            except AttributeError:
                pass

        # Keep info about what tasks are running (could be in other processes)
        self._task_result_queue: multiprocessing.Queue[Any] = _fork_context.Queue()
        self._local_results: Queue.SimpleQueue[_TaskResult] = Queue.SimpleQueue()
        self._native_results: dict[str, BinaryIO] = {}
        self._consumed_reruns: set[str] = set()
        self._executed: set[str] = set()
        self._joined_reruns: dict[int, Task] = {}
        self._yielded_parameters: list[tuple[TaskOnKart[Any], TaskOnKart[Any] | None]] = []
        self._deferred_reruns: dict[str, Task] = {}
        self._unfinished: tempfile.TemporaryDirectory[str] | None = None
        self._running_tasks: dict[str, TaskProcess] = {}
        self._idle_since: datetime.datetime | None = None

        # Run locks are held by this (parent) process so that they are released even if a task process dies.
        self._run_locks: dict[str, RunLock] = {}
        # Tasks whose run lock is held by another worker. They stay RUNNING in the scheduler (see `_get_work`) so that it hands out other tasks.
        self._run_lock_waiters: dict[str, _RunLockWaiter] = {}
        self._run_lock_heartbeat = RunLockHeartbeat(interval_seconds=_RUN_LOCK_EXTEND_SECONDS)

        # mp-safe dictionary for caching completation checks across task processes
        self._task_completion_cache = None
        if self._config.cache_task_completion:
            self._task_completion_cache = _fork_context.Manager().dict()

        # Stuff for execution_summary
        self._add_task_history: list[Any] = []
        self._get_work_response_history: list[Any] = []

    def _add_task(self, *, runnable: bool | None, **kwargs: Unpack[TaskUpdate]) -> None:
        """
        Call ``self._scheduler.add_task``, but store the values too so we can
        implement :py:func:`luigi.execution_summary.summary`.
        """
        task_id = kwargs['task_id']
        status = kwargs['status']
        task = self._scheduled_tasks.get(task_id)
        if task:
            self._add_task_history.append((task, status, runnable))
            kwargs['owners'] = task._owner_list()  # pyright: ignore[reportPrivateUsage]

        if task_id in self._batch_running_tasks:
            for batch_task in self._batch_running_tasks.pop(task_id):
                self._add_task_history.append((batch_task, status, True))

        if task and kwargs.get('params'):
            kwargs['param_visibilities'] = task._get_param_visibilities()  # pyright: ignore[reportPrivateUsage]

        self._scheduler.add_task(
            # Luigi infers bool from runnable=True but accepts None for status updates.
            runnable=runnable,  # pyright: ignore[reportArgumentType]
            **kwargs,
        )

        logger.info('Informed scheduler that task   %s   has status   %s', task_id, status)

    def __enter__(self) -> Self:
        """
        Start the KeepAliveThread.
        """
        if isinstance(self._scheduler, NativeScheduler):
            return self
        self._keep_alive_thread = luigi.worker.KeepAliveThread(self._scheduler, self._id, self._config.ping_interval, self._handle_rpc_message)
        self._keep_alive_thread.daemon = True
        self._keep_alive_thread.start()
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc_value: BaseException | None, exc_tb: TracebackType | None) -> Literal[False]:
        """
        Stop the KeepAliveThread and kill still running tasks.
        """
        if not isinstance(self._scheduler, NativeScheduler):
            self._keep_alive_thread.stop()
            self._keep_alive_thread.join()
        for task_id, task in self._running_tasks.items():
            if task_id in self._native_results:
                self._native_results[task_id].close()
                self._stop_native_task(task_id, task)
            elif task.is_alive():
                task.terminate()
                if task_id in self._run_locks:
                    # terminate() only sends SIGTERM. Releasing the run lock while the process is still writing output would let another worker run the task concurrently.
                    task.join(timeout=_RUN_LOCK_EXTEND_SECONDS)
                    if task.is_alive():
                        logger.warning(f'Task process of {task_id} did not exit. Its run lock is left to expire after the lock timeout.')
                        self._run_lock_heartbeat.remove(self._run_locks.pop(task_id))
        for task_id in list(self._run_locks):
            self._release_run_lock(task_id)
        for waiter in self._run_lock_waiters.values():
            waiter.lock.release()
        self._run_lock_heartbeat.stop()
        if self._unfinished is not None:
            self._unfinished.cleanup()
        self._task_result_queue.close()
        return False  # Don't suppress exception

    def _generate_worker_info(self) -> list[tuple[str, Any]]:
        # Generate as much info as possible about the worker
        # Some of these calls might not be available on all OS's
        args: list[tuple[str, Any]] = [('salt', f'{random.randrange(0, 10_000_000_000):09d}'), ('workers', self.worker_processes)]
        try:
            args += [('host', socket.gethostname())]
        except BaseException:
            pass
        try:
            args += [('username', getpass.getuser())]
        except BaseException:
            pass
        try:
            args += [('pid', os.getpid())]
        except BaseException:
            pass
        try:
            sudo_user = os.getenv('SUDO_USER')
            if sudo_user:
                args.append(('sudo_user', sudo_user))
        except BaseException:
            pass
        return args

    def _generate_worker_id(self, worker_info: list[Any]) -> str:
        worker_info_str = ', '.join([f'{k}={v}' for k, v in worker_info])
        return f'Worker({worker_info_str})'

    def _validate_task(self, task: Task) -> None:
        # runtime validation mirroring luigi, since callers may pass non-Task objects despite the annotation
        if not isinstance(task, Task):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise luigi.worker.TaskException(f'Can not schedule non-task {task}')

        if isinstance(self._scheduler, LocalDispatch) and (
            task.batchable or task.accepts_messages or (task.worker_timeout if task.worker_timeout is not None else self._config.timeout)
        ):
            raise ValueError(f'The {self._scheduler.name} scheduler does not support batching, messages or worker timeouts')

        if not task.initialized():
            # we can't get the repr of it since it's not initialized...
            raise luigi.worker.TaskException(
                f'Task of class {task.__class__.__name__} not initialized. Did you override __init__ and forget to call super(...).__init__?'
            )

    def _log_complete_error(self, task: Task, tb: str) -> None:
        log_msg = f'Will not run {task} or any dependencies due to error in complete() method:\n{tb}'
        logger.warning(log_msg)

    def _log_dependency_error(self, task: Task, tb: str) -> None:
        log_msg = f'Will not run {task} or any dependencies due to error in deps() method:\n{tb}'
        logger.warning(log_msg)

    def _log_unexpected_error(self, task: Task) -> None:
        logger.exception('Luigi unexpected framework error while scheduling %s', task)  # needs to be called from within except clause

    def _announce_scheduling_failure(self, task: Task, expl: str) -> None:
        try:
            self._scheduler.announce_scheduling_failure(
                worker=self._id,
                task_name=str(task),
                family=task.task_family,
                params=task.to_str_params(only_significant=True),  # pyright: ignore[reportUnknownArgumentType]
                expl=expl,
                owners=task._owner_list(),  # pyright: ignore[reportPrivateUsage, reportUnknownArgumentType]
            )
        except Exception:
            formatted_traceback = traceback.format_exc()
            self._email_unexpected_error(task, formatted_traceback)
            raise

    def _email_complete_error(self, task: Task, formatted_traceback: str) -> None:
        self._announce_scheduling_failure(task, formatted_traceback)
        if self._config.send_failure_email:
            self._email_error(
                task,
                formatted_traceback,
                subject='Luigi: {task} failed scheduling. Host: {host}',
                headline='Will not run {task} or any dependencies due to error in complete() method',
            )

    def _email_dependency_error(self, task: Task, formatted_traceback: str) -> None:
        self._announce_scheduling_failure(task, formatted_traceback)
        if self._config.send_failure_email:
            self._email_error(
                task,
                formatted_traceback,
                subject='Luigi: {task} failed scheduling. Host: {host}',
                headline='Will not run {task} or any dependencies due to error in deps() method',
            )

    def _email_unexpected_error(self, task: Task, formatted_traceback: str) -> None:
        # this sends even if failure e-mails are disabled, as they may indicate
        # a more severe failure that may not reach other alerting methods such
        # as scheduler batch notification
        self._email_error(
            task,
            formatted_traceback,
            subject='Luigi: Framework error while scheduling {task}. Host: {host}',
            headline='Luigi framework error',
        )

    def _email_task_failure(self, task: Task, formatted_traceback: str) -> None:
        if self._config.send_failure_email:
            self._email_error(
                task,
                formatted_traceback,
                subject='Luigi: {task} FAILED. Host: {host}',
                headline='A task failed when running. Most likely run() raised an exception.',
            )

    def _email_error(self, task: Task, formatted_traceback: str, subject: str, headline: str) -> None:
        formatted_subject = subject.format(task=task, host=self.host)
        formatted_headline = headline.format(task=task, host=self.host)
        command = subprocess.list2cmdline(sys.argv)
        message = cast(Any, notifications).format_task_error(formatted_headline, task, command, formatted_traceback)
        cast(Any, notifications).send_error_email(formatted_subject, message, task.owner_email)

    def _handle_task_load_error(self, exception: Exception, task_ids: list[str]) -> None:
        msg = 'Cannot find task(s) sent by scheduler: {}'.format(','.join(task_ids))
        logger.exception(msg)
        subject = f'Luigi: {msg}'
        error_message = cast(str, cast(Any, notifications).wrap_traceback(exception))
        for task_id in task_ids:
            self._add_task(
                worker=self._id,
                task_id=task_id,
                status=FAILED,
                runnable=False,
                expl=error_message,
            )
        cast(Any, notifications).send_error_email(subject, error_message)

    def _join_scheduled(self, task: Task) -> bool:
        # Re-registering a failed task through a new branch would implicitly retry it.
        scheduled = (
            isinstance(self._scheduler, LocalDispatch)
            and task.task_id in self._scheduled_tasks
            and not _is_external(task)
            and not self._scheduler.is_done(task.task_id)
        )
        if scheduled:
            self._track_rerun(task, joined=True)
        return scheduled

    def _track_rerun(self, task: Task, *, joined: bool = False) -> None:
        if self.worker_processes <= 1 or self._unfinished is None or not self._yield_attempts or not isinstance(task, TaskOnKart) or not task.rerun:
            return
        if joined:
            reference = cast(Task, task)
            self._joined_reruns[id(reference)] = reference
        if task.task_id in self._yield_attempts:
            self._consumed_reruns.add(task.task_id)
        elif task.task_id not in self._consumed_reruns:
            self._deferred_reruns.setdefault(task.task_id, cast(Task, task))

    def add(self, task: Task, multiprocess: bool = False, processes: int = 0) -> bool:
        """
        Add a Task for the worker to check and possibly schedule and run.

        Returns True if task and its dependencies were successfully scheduled or completed before.
        """
        if isinstance(self._scheduler, LocalDispatch) and (
            self.worker_processes < 1
            or (self.worker_processes > 1 and not isinstance(self._scheduler, NativeScheduler))
            or self._assistant
            or multiprocess
            or self._config.force_multiprocessing
            or self._config.keep_alive
            or self._config.retry_external_tasks
        ):
            raise ValueError(f'The {self._scheduler.name} scheduler requires one local worker without parallel scheduling, keep_alive or external retries')
        if self._join_scheduled(task):
            return True
        if self._first_task is None and hasattr(task, 'task_id'):
            self._first_task = task.task_id
        self.add_succeeded = True
        if multiprocess:
            queue: Any = _fork_context.Manager().Queue()
            pool: Any = _fork_context.Pool(processes=processes if processes > 0 else None)
        else:
            queue = luigi.worker.DequeQueue()
            pool = luigi.worker.SingleProcessPool()
        self._validate_task(task)
        blockers: dict[str, set[str]] = {}
        self._check_complete_async(pool, queue, task, multiprocess, blockers)

        # we track queue size ourselves because len(queue) won't work for multiprocessing
        queue_size = 1
        try:
            seen = {task.task_id: task}
            while queue_size:
                task_id, is_complete = queue.get()
                queue_size -= 1
                for next in self._add(seen[task_id], is_complete, blockers.get(task_id)):
                    if self._join_scheduled(next):
                        continue
                    if next.task_id not in seen:
                        self._validate_task(next)
                        seen[next.task_id] = next
                        self._check_complete_async(pool, queue, next, multiprocess, blockers)
                        queue_size += 1
        except (KeyboardInterrupt, luigi.worker.TaskException):
            raise
        except Exception as ex:
            self.add_succeeded = False
            formatted_traceback = traceback.format_exc()
            self._log_unexpected_error(task)
            _trigger_event(task, Event.BROKEN_TASK, task, ex)
            self._email_unexpected_error(task, formatted_traceback)
            raise
        finally:
            pool.close()
            pool.join()
        return self.add_succeeded

    def _check_complete_async(self, pool: Any, queue: Any, task: Task, multiprocess: bool, blockers: dict[str, set[str]]) -> None:
        try:
            waiting: set[str] = set()
            unfinished = self._unfinished is not None and bool(self._yield_attempts) and self._has_unfinished_dependency(task, blockers=waiting)
        except Exception:
            queue.put((task.task_id, luigi.worker.TracebackWrapper(traceback.format_exc())))
            return
        if unfinished:
            blockers[task.task_id] = waiting
            queue.put((task.task_id, False))
            return
        if not multiprocess:
            pool.apply_async(_check_complete, [task, queue, self._task_completion_cache, isinstance(self._scheduler, NativeScheduler)])
            return

        # WHY: Pickle here rather than leave it to multiprocessing.Pool. A task that Pool fails to pickle or unpickle
        #      never puts a result on the queue, and add() would wait for it forever.
        try:
            pickled_task = bytes(ForkingPickler.dumps(task))
        except Exception:
            queue.put((task.task_id, luigi.worker.TracebackWrapper(_cannot_pass_to_pool_message(task.task_id) + traceback.format_exc())))
            return
        pool.apply_async(_check_complete_pickled, [task.task_id, pickled_task, queue, self._task_completion_cache])

    def _add_task_batcher(self, task: Task) -> None:
        family = task.task_family
        if family not in self._batch_families_sent:
            task_class = type(task)
            batch_param_names = cast(list[str], task_class.batch_param_names())
            if batch_param_names:
                self._scheduler.add_task_batcher(
                    worker=self._id,
                    task_family=family,
                    batched_args=batch_param_names,
                    max_batch_size=task.max_batch_size,
                )
            self._batch_families_sent.add(family)

    @staticmethod
    def _get_in_memory_targets(task: Task) -> list[InMemoryTarget]:
        try:
            outputs = cast(list[Target], flatten(task.output()))
        except Exception:
            # WHY: complete() has already called output() and reports the error as a scheduling failure in _add.
            return []
        return [target for target in outputs if isinstance(target, InMemoryTarget)]

    def _check_in_memory_target_support(self, task: Task) -> InMemoryCacheRepository:
        if self.worker_processes > 1:
            reason = f'workers={self.worker_processes} runs tasks in separate processes'
        elif self._config.force_multiprocessing:
            reason = 'force_multiprocessing runs tasks in separate processes'
        elif task.worker_timeout if task.worker_timeout is not None else self._config.timeout:
            reason = 'worker_timeout runs tasks in separate processes'
        elif getattr(task, 'should_lock_run', False):
            reason = 'should_lock_run is set, which is not supported because the in-memory store is not shared with other processes'
        else:
            try:
                # WHY: the repository is created only for builds with in-memory outputs, so builds without them can run in other threads.
                return acquire_repository()
            except InMemoryTargetError as e:
                raise InMemoryTargetError(f'{task} has an InMemoryTarget output: {e}') from e
        # WHY: the in-memory store lives in this process, so data written in a child process would be silently lost.
        raise InMemoryTargetError(f'{task} has an InMemoryTarget output, but {reason}. InMemoryTarget supports only a single process.')

    @staticmethod
    def _needs_in_memory_outputs_until_build_ends(task: Task) -> bool:
        # WHY: with strict_check / modification_time_check, complete() also checks the outputs of the dependencies of its dependencies,
        # so releasing them early would make an already finished task look incomplete.
        # A task whose run() is a generator may yield a released task, which the scheduler refuses to re-run during
        # stable_done_cooldown_secs, so the yielding task would be re-run over and over in the meantime.
        # inspect.unwrap sees through functools.wraps decorators, which would otherwise hide the generator.
        return bool(
            getattr(task, 'strict_check', False) or getattr(task, 'modification_time_check', False) or inspect.isgeneratorfunction(inspect.unwrap(task.run))
        )

    def _release_in_memory_outputs(self, finished_task_id: str) -> None:
        for dependency_id in self._output_release_tracker.finish(finished_task_id):
            # WHY: if a released task is required again (e.g. yielded by a run() the generator check missed), a cached "complete"
            # would let the yielding task load the removed output and fail instead of re-running the released task.
            if self._task_completion_cache is not None:
                self._task_completion_cache.pop(dependency_id, None)

    def _add(self, task: Task, is_complete: bool, blockers: set[str] | None = None) -> Generator[Task, None, None]:
        in_memory_targets = self._get_in_memory_targets(task)
        if in_memory_targets:
            repository = self._check_in_memory_target_support(task)
            self._output_release_tracker.register(task.task_id, in_memory_targets)
            for target in in_memory_targets:
                repository.register(target.path())
        if self._needs_in_memory_outputs_until_build_ends(task):
            self._output_release_tracker.disable_early_release()
        if self._config.task_limit is not None and len(self._scheduled_tasks) >= self._config.task_limit:
            logger.warning('Will not run %s or any dependencies due to exceeded task-limit of %d', task, self._config.task_limit)
            deps = None
            status = UNKNOWN
            runnable = False

        else:
            formatted_traceback: str | None = None
            try:
                self._check_complete_value(is_complete)
            except KeyboardInterrupt:
                raise
            except luigi.worker.AsyncCompletionException as ex:
                formatted_traceback = cast(str, ex.trace)
            except BaseException:
                formatted_traceback = traceback.format_exc()

            if formatted_traceback is not None:
                self.add_succeeded = False
                self._log_complete_error(task, formatted_traceback)
                _trigger_event(task, Event.DEPENDENCY_MISSING, task)
                self._email_complete_error(task, formatted_traceback)
                deps = None
                status = UNKNOWN
                runnable = False

            elif is_complete:
                deps = None
                status = DONE
                runnable = False
                _trigger_event(task, Event.DEPENDENCY_PRESENT, task)

            elif _is_external(task):
                deps = None
                status = PENDING
                runnable = self._config.retry_external_tasks
                _trigger_event(task, Event.DEPENDENCY_MISSING, task)
                logger.warning('Data for %s does not exist (yet?). The task is an external data dependency, so it cannot be run from this luigi process.', task)

            else:
                try:
                    deps = cast(list[Task], task.deps())
                    self._add_task_batcher(task)
                except Exception as ex:
                    formatted_traceback = traceback.format_exc()
                    self.add_succeeded = False
                    self._log_dependency_error(task, formatted_traceback)
                    _trigger_event(task, Event.BROKEN_TASK, task, ex)
                    self._email_dependency_error(task, formatted_traceback)
                    deps = None
                    status = UNKNOWN
                    runnable = False
                else:
                    status = PENDING
                    runnable = True

            if task.disabled:
                status = DISABLED

            if status == PENDING and runnable and isinstance(self._scheduler, NativeScheduler) and self.worker_processes > 1:
                self._unfinished_path(task).touch()
                self._track_rerun(task)

            if deps is not None:
                for d in deps:
                    self._validate_dependency(d)
                    _trigger_event(task, Event.DEPENDENCY_DISCOVERED, task, d)
                    yield d  # return additional tasks to add

                deps = [d.task_id for d in deps]
                if blockers:
                    deps.extend(sorted(blockers.difference(deps)))
                if deps:
                    self._output_release_tracker.add_dependencies(task.task_id, deps)

        self._scheduled_tasks[task.task_id] = task
        self._add_task(
            worker=self._id,
            task_id=task.task_id,
            status=status,
            deps=deps,
            runnable=runnable,
            priority=task.priority,
            resources=task.process_resources(),
            params=_task_params(task),
            family=task.task_family,
            module=task.task_module,
            batchable=task.batchable,
            retry_policy_dict=_get_retry_policy_dict(task),
            accepts_messages=task.accepts_messages,
        )

    def _validate_dependency(self, dependency: Task) -> None:
        if isinstance(dependency, Target):
            raise Exception('requires() can not return Target objects. Wrap it in an ExternalTask class')
        elif not isinstance(dependency, Task):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise Exception(f'requires() must return Task objects but {dependency} is a {type(dependency)}')

    def _check_complete_value(self, is_complete: bool | luigi.worker.TracebackWrapper) -> None:
        if isinstance(is_complete, luigi.worker.TracebackWrapper):
            raise luigi.worker.AsyncCompletionException(cast(str, cast(Any, is_complete).trace))
        if not isinstance(is_complete, bool):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise Exception(f'Return value of Task.complete() must be boolean (was {is_complete!r})')

    def _add_worker(self) -> None:
        self._worker_info.append(('first_task', self._first_task))
        self._scheduler.add_worker(self._id, self._worker_info)

    def _log_remote_tasks(self, get_work_response: GetWorkResponse) -> None:
        logger.debug('Done')
        logger.debug('There are no more tasks to run at this time')
        if get_work_response.running_tasks:
            for r in get_work_response.running_tasks:
                logger.debug('%s is currently run by worker %s', r['task_id'], r['worker'])
        elif get_work_response.n_pending_tasks:
            logger.debug('There are %s pending tasks possibly being run by other workers', get_work_response.n_pending_tasks)
            if get_work_response.n_unique_pending:
                logger.debug('There are %i pending tasks unique to this worker', get_work_response.n_unique_pending)
            if get_work_response.n_pending_last_scheduled:
                logger.debug('There are %i pending tasks last scheduled by this worker', get_work_response.n_pending_last_scheduled)

    def _get_work_task_id(self, get_work_response: WorkReply) -> str | None:
        task_id = get_work_response.get('task_id')
        if task_id is not None:
            return task_id
        elif 'batch_id' in get_work_response:
            try:
                if 'task_family' not in get_work_response:
                    raise KeyError('task_family')
                if 'task_params' not in get_work_response:
                    raise KeyError('task_params')
                task = cast(
                    Task,
                    load_task(
                        module=get_work_response.get('task_module'),
                        task_name=get_work_response['task_family'],
                        params_str=get_work_response['task_params'],
                    ),
                )
            except Exception as ex:
                if 'batch_task_ids' not in get_work_response:
                    raise KeyError('batch_task_ids') from ex
                self._handle_task_load_error(ex, get_work_response['batch_task_ids'])
                self.run_succeeded = False
                return None

            self._scheduler.add_task(
                worker=self._id,
                task_id=task.task_id,
                module=get_work_response.get('task_module'),
                family=get_work_response['task_family'],
                params=_task_params(task),
                status=RUNNING,
                batch_id=get_work_response['batch_id'],
            )
            return task.task_id
        else:
            return None

    def _get_work(self) -> GetWorkResponse:
        if self._stop_requesting_work:
            return GetWorkResponse(None, 0, 0, 0, 0, WORKER_STATE_DISABLED)

        if self.worker_processes > 0:
            logger.debug('Asking scheduler for work...')
            work = self._scheduler.get_work(
                worker=self._id,
                host=self.host,
                assistant=self._assistant,
                current_tasks=[*self._running_tasks.keys(), *self._run_lock_waiters.keys()],
            )
            r: PendingReply = work
        else:
            logger.debug('Checking if tasks are still pending')
            work = None
            # Luigi returns a plain dict without a declared response type.
            r = self._scheduler.count_pending(worker=self._id)  # pyright: ignore[reportAssignmentType]

        running_tasks = r['running_tasks']
        task_id = self._get_work_task_id(work) if work is not None else None

        self._get_work_response_history.append(
            {
                'task_id': task_id,
                'running_tasks': running_tasks,
            }
        )

        if work is not None and task_id is not None and task_id not in self._scheduled_tasks:
            logger.info('Did not schedule %s, will load it dynamically', task_id)

            try:
                # TODO: we should obtain the module name from the server!
                # Narrow the NotRequired keys for Pyright while preserving KeyError for incomplete replies.
                if 'task_family' not in work:
                    raise KeyError('task_family')
                if 'task_params' not in work:
                    raise KeyError('task_params')
                self._scheduled_tasks[task_id] = load_task(module=work.get('task_module'), task_name=work['task_family'], params_str=work['task_params'])
            except TaskClassException as ex:
                self._handle_task_load_error(ex, [task_id])
                task_id = None
                self.run_succeeded = False

        if work is not None and task_id is not None and 'batch_task_ids' in work:
            batch_tasks = filter(None, [self._scheduled_tasks.get(batch_id) for batch_id in work['batch_task_ids']])
            self._batch_running_tasks[task_id] = batch_tasks

        return GetWorkResponse(
            task_id=task_id,
            running_tasks=running_tasks,
            n_pending_tasks=r['n_pending_tasks'],
            n_unique_pending=r['n_unique_pending'],
            # TODO: For a tiny amount of time (a month?) we'll keep forwards compatibility
            #  That is you can user a newer client than server (Sep 2016)
            n_pending_last_scheduled=r.get('n_pending_last_scheduled', 0),
            worker_state=r.get('worker_state', WORKER_STATE_ACTIVE),
        )

    def _run_task(self, task_id: str) -> None:
        if task_id in self._running_tasks:
            logger.debug(f'Got already running task id {task_id} from scheduler, taking a break')
            next(self._sleeper())
            return

        if task_id in self._run_lock_waiters:
            logger.debug(f'Got already parked task id {task_id} from scheduler, taking a break')
            next(self._sleeper())
            return

        task = self._scheduled_tasks[task_id]
        run_lock = None
        try:
            run_lock = make_run_lock(task)
            acquired = run_lock is None or run_lock.try_acquire()
        except Exception as ex:
            if run_lock is not None:
                # release() only closes the client here, as nothing is held.
                run_lock.release()
            self._fail_task_before_run(task_id, ex)
            return
        if run_lock is not None and not acquired:
            logger.info(f'Run lock of {task_id} is held by another worker. Other tasks run first.')
            self._run_lock_waiters[task_id] = self._next_run_lock_waiter(run_lock, retry_count=0)
            return
        self._start_task_process(task_id, run_lock)

    def _fail_task_before_run(self, task_id: str, ex: Exception) -> None:
        # Report the failure like a failed run() so that a Redis outage or a run lock that cannot be created
        # fails only this task instead of crashing the whole worker loop.
        task = self._scheduled_tasks[task_id]
        logger.exception(f'Failed to create or take the run lock of {task_id}.')
        _trigger_event(task, Event.FAILURE, task, ex)
        expl = cast(str, cast(Any, task).on_failure(ex))
        self._email_task_failure(task, expl)
        self._add_task(
            worker=self._id,
            task_id=task_id,
            status=FAILED,
            expl=json.dumps(expl),
            resources=task.process_resources(),
            runnable=None,
            params=_task_params(task),
            family=task.task_family,
            module=task.task_module,
            new_deps=[],
            assistant=self._assistant,
            retry_policy_dict=_get_retry_policy_dict(task),
        )
        self.run_succeeded = False

    def _unfinished_path(self, task: Task) -> Path:
        if self._unfinished is None:
            self._unfinished = tempfile.TemporaryDirectory()
        return Path(self._unfinished.name) / hashlib.sha256(task.task_id.encode()).hexdigest()

    def _has_unfinished_dependency(self, task: Task, *, observed: set[str] | None = None, blockers: set[str] | None = None) -> bool:
        pending = [(task, False)]
        # A task ID can have different descendants on separate paths. Keep objects alive to prevent id reuse.
        seen: dict[int, Task] = {}
        active: set[str] = set()
        blocked = False
        while pending:
            dep, leaving = pending.pop()
            if leaving:
                active.remove(dep.task_id)
                continue
            if dep.task_id in active or id(dep) in seen:
                continue
            seen[id(dep)] = dep
            if self._unfinished_path(dep).exists():
                if blockers is not None:
                    blockers.add(dep.task_id)
                elif observed is None:
                    return True
                if observed is not None and isinstance(dep, TaskOnKart) and dep.rerun:
                    observed.add(dep.task_id)
                blocked = True
                continue
            check_inputs = isinstance(dep, luigi.WrapperTask) or bool(getattr(dep, 'strict_check', False) or getattr(dep, 'modification_time_check', False))
            if check_inputs:
                active.add(dep.task_id)
                pending.append((dep, True))
                pending.extend((child, False) for child in cast(list[Task], dep.deps()))
        return blocked

    def _start_task_process(self, task_id: str, run_lock: RunLock | None) -> None:
        task = self._scheduled_tasks[task_id]
        if run_lock is not None:
            self._run_locks[task_id] = run_lock
            self._run_lock_heartbeat.add(run_lock)
            # Tells dump() not to warn that the run lock is not taken.
            task._run_lock_held = True  # pyright: ignore[reportAttributeAccessIssue]

        if task_id in self._deferred_reruns:
            forced = self._deferred_reruns.pop(task_id)
            try:
                with _yield_rerun_scope(self._consumed_reruns, in_child=False):
                    forced.complete()
            except Exception as ex:
                self._release_run_lock(task_id)
                self._fail_task_before_run(task_id, ex)
                return
        task_process = self._create_task_process(task)

        # Child processes cannot share the local queue, and draining it first could bypass an earlier result.
        if not task_process.use_multiprocessing and self.worker_processes == 1 and not self._running_tasks:
            task_process.send_result = self._local_results.put
        self._running_tasks[task_id] = task_process

        if task_process.use_multiprocessing:
            if isinstance(self._scheduler, NativeScheduler):
                task_process.rerun_parameters = _rerun_parameters([task])
                task_process.restarting = task_id in self._yield_attempts
                task_process.consumed_reruns = self._consumed_reruns
                task_process.wait_for_yield = functools.partial(self._has_unfinished_dependency, observed=task_process.observed_reruns)
                # A grandchild can inherit a pipe writer and prevent EOF after the task exits.
                output = tempfile.TemporaryFile(buffering=0)  # noqa: SIM115
                self._native_results[task_id] = output
                task_process.send_result = functools.partial(task_process.send_native_result, output)
            with fork_lock:
                task_process.start()
        else:
            # Run in the same process
            task_process.run()

    def _next_run_lock_waiter(self, run_lock: RunLock, retry_count: int) -> _RunLockWaiter:
        # Cap the exponent: `float * 2**n` overflows once n reaches 1024, i.e. after ~17 hours of 60-second retries.
        interval = min(self._config.wait_interval * 2 ** min(retry_count, 32), _RUN_LOCK_MAX_RETRY_INTERVAL_SECONDS)
        retry_at = time.time() + interval + random.uniform(0, self._config.wait_jitter)
        return _RunLockWaiter(lock=run_lock, retry_count=retry_count, retry_at=retry_at)

    def _start_run_lock_waiters(self) -> bool:
        """Start waiting tasks whose run lock has become available. Returns True if any task was started."""
        started = False
        now = time.time()
        for task_id, waiter in list(self._run_lock_waiters.items()):
            if len(self._running_tasks) >= self.worker_processes:
                break
            if waiter.retry_at > now:
                continue
            try:
                acquired = waiter.lock.try_acquire()
            except Exception as ex:
                del self._run_lock_waiters[task_id]
                waiter.lock.release()
                self._fail_task_before_run(task_id, ex)
                continue
            if acquired:
                del self._run_lock_waiters[task_id]
                self._start_task_process(task_id, waiter.lock)
                started = True
            else:
                self._run_lock_waiters[task_id] = self._next_run_lock_waiter(waiter.lock, retry_count=waiter.retry_count + 1)
        return started

    def _sleep_until_next_run_lock_retry(self) -> None:
        retry_at = min(waiter.retry_at for waiter in self._run_lock_waiters.values())
        # Wake up at least every wait_interval so that tasks that became runnable meanwhile are not delayed by the lock backoff.
        time.sleep(min(max(retry_at - time.time(), 0), self._config.wait_interval))

    def _release_run_lock(self, task_id: str) -> None:
        run_lock = self._run_locks.pop(task_id, None)
        if run_lock is None:
            return
        self._run_lock_heartbeat.remove(run_lock)
        run_lock.release()
        self._scheduled_tasks[task_id]._run_lock_held = False  # pyright: ignore[reportAttributeAccessIssue]

    def _check_yield(self, task_id: str, position: int, dependencies: list[Task]) -> None:
        attempts = self._yield_attempts[task_id]
        key = (position, frozenset(dep.task_id for dep in dependencies))
        if attempts[key] > self._config.max_reschedules:
            raise RuntimeError(f'Yielded dependencies made no progress for {task_id}')
        attempts[key] += 1

    def _create_task_process(self, task: Any):
        message_queue: Any = _fork_context.Queue() if task.accepts_messages else None
        reporter = luigi.worker.TaskStatusReporter(self._scheduler, task.task_id, self._id, message_queue)
        use_multiprocessing = self._config.force_multiprocessing or bool(self.worker_processes > 1)
        return ContextManagedTaskProcess(
            self._config.task_process_context,
            task,
            self._id,
            self._task_result_queue,
            reporter,
            use_multiprocessing=use_multiprocessing,
            worker_timeout=self._config.timeout,
            check_unfulfilled_deps=self._config.check_unfulfilled_deps,
            check_complete_on_run=self._config.check_complete_on_run,
            task_completion_cache=self._task_completion_cache,
            task_completion_check_at_run=self._config.task_completion_check_at_run,
            local_requirements=isinstance(self._scheduler, NativeScheduler),
            check_yield=self._check_yield if isinstance(self._scheduler, LocalDispatch) else None,
        )

    def _purge_children(self) -> None:
        """
        Find dead children and put a response on the result queue.

        :return:
        """
        for task_id, p in self._running_tasks.items():
            if not p.is_alive() and p.exitcode:
                error_msg = f'Task {task_id} died unexpectedly with exit code {p.exitcode}'
                _trigger_event(p.task, Event.PROCESS_FAILURE, p.task, error_msg)
            elif p.timeout_time is not None and time.time() > float(p.timeout_time) and p.is_alive():
                p.terminate()
                error_msg = f'Task {task_id} timed out after {p.worker_timeout} seconds and was terminated.'
                _trigger_event(p.task, Event.TIMEOUT, p.task, error_msg)
            else:
                continue

            logger.info(error_msg)
            self._task_result_queue.put((task_id, FAILED, error_msg, [], [], None))

    def _stop_native_task(self, task_id: str, process: TaskProcess) -> None:
        import psutil

        pid = process.pid
        if pid is None:
            return
        try:
            # An interrupt may arrive before the child creates its process group.
            process.kill()
            with contextlib.suppress(ProcessLookupError, psutil.NoSuchProcess, PermissionError, psutil.AccessDenied):
                if psutil.Process(pid).ppid() == os.getpid():
                    os.killpg(pid, signal.SIGKILL)
            process.join()
        except (PermissionError, psutil.AccessDenied):
            logger.warning('Cannot stop native process %s.', pid, exc_info=True)
        else:
            deadline = time.monotonic() + 1
            while time.monotonic() < deadline:
                try:
                    os.killpg(pid, 0)
                    members, verified = _native_group_members(pid)
                    if not members and verified:
                        return
                    # Starting a sibling can reap the leader. Only signal identified survivors after reaping.
                    if psutil.pid_exists(pid):
                        return
                    for member in members:
                        with contextlib.suppress(psutil.NoSuchProcess):
                            member.kill()
                except ProcessLookupError:
                    return
                except (PermissionError, psutil.AccessDenied):
                    logger.debug('Cannot verify termination of task group %s.', pid, exc_info=True)
                time.sleep(0.01)
        if task_id in self._run_locks:
            logger.warning('Leaving the run lock of %s to expire.', task_id)
            self._run_lock_heartbeat.remove(self._run_locks.pop(task_id))

    def _get_native_result(self) -> _TaskResult:
        # A forked descendant may hold the process sentinel open after the task exits.
        timeout = 0.1
        if self._run_lock_waiters and len(self._running_tasks) < self.worker_processes:
            retry_at = min(waiter.retry_at for waiter in self._run_lock_waiters.values())
            timeout = min(timeout, max(0, retry_at - time.time()))
        ready = wait([p.sentinel for p in self._running_tasks.values()], timeout=timeout)
        for task_id, process in self._running_tasks.items():
            if process.sentinel not in ready and not _native_exited(process):
                continue
            with self._native_results[task_id] as output:
                output.seek(0)
                try:
                    result, position, observed, ran, yielded = cast(
                        tuple[_TaskResult, int, set[str], bool, dict[int, TaskOnKart[Any] | None]], pickle.load(output)
                    )
                except Exception:
                    logger.exception('Could not read the result of %s', task_id)
                    result, position, observed, ran, yielded = None, 0, set[str](), False, {}
            if result is not None and result[1] == DONE:
                process.join()
            if result is None or result[1] != DONE or process.exitcode != 0:
                self._stop_native_task(task_id, process)
            del self._native_results[task_id]
            if result is not None and process.exitcode == 0:
                for key, requested in yielded.items():
                    self._yielded_parameters.append((process.rerun_parameters[key], requested))
                if ran:
                    self._executed.add(task_id)
                    if self._deferred_reruns.pop(task_id, None) is not None:
                        self._consumed_reruns.add(task_id)
                else:
                    self._executed.discard(task_id)
                if result[1] == DONE:
                    if task_id in self._deferred_reruns:
                        return task_id, PENDING, '', [], [], None
                    self._unfinished_path(process.task).unlink()
                    return result
                if result[1] == PENDING and result[4]:
                    if isinstance(self._scheduler, NativeScheduler):
                        self._consumed_reruns.update(filter(self._scheduler.is_done, observed & self._executed))
                    # The child checked the forked counter. Persist the attempt for the next fork.
                    self._check_yield(task_id, position, cast(list[Task], result[4]))
                    return result
            if result is not None and result[1] == FAILED:
                return result
            message = f'Task {task_id} exited without a valid result (exit code {process.exitcode})'
            _trigger_event(process.task, Event.PROCESS_FAILURE, process.task, message)
            return task_id, FAILED, message, [], [], None
        raise Queue.Empty

    def _get_task_result(self) -> tuple[Any, ...]:
        if self._native_results:
            return self._get_native_result()
        self._purge_children()
        if not self._local_results.empty():
            return self._local_results.get_nowait()
        return cast(_TaskResult, self._task_result_queue.get(timeout=self._config.wait_interval))

    def _handle_next_task(self) -> None:
        """
        We have to catch three ways a task can be "done":

        1. normal execution: the task runs/fails and puts a result back on the queue,
        2. new dependencies: the task yielded new deps that were not complete and
           will be rescheduled and dependencies added,
        3. child process dies: we need to catch this separately.
        """
        self._idle_since = None
        while True:
            try:
                task_id, status, expl, missing, new_requirements, exception_from_child = self._get_task_result()
            except Queue.Empty:
                return

            task = self._scheduled_tasks[task_id]
            if not task or task_id not in self._running_tasks:
                # WHY: the run was already handled (e.g. _purge_children reported a timeout), so its exception is dropped with its status.
                continue
                # Not a running task. Probably already removed.
                # Maybe it yielded something?

            if exception_from_child is not None and self._on_child_process_failure is not None:
                try:
                    self._on_child_process_failure(task, exception_from_child.load())
                except Exception:
                    # WHY: like luigi's event callbacks, a broken callback must not stop the worker loop.
                    logger.exception(f'Error in on_child_process_failure for {task_id}')

            # external task if run not implemented, retry-able if config option is enabled.
            external_task_retryable = _is_external(task) and self._config.retry_external_tasks
            if status == FAILED and not external_task_retryable:
                self._email_task_failure(task, expl)

            new_deps: list[str] = []
            if new_requirements:
                new_req = [req if isinstance(req, Task) else cast(Task, load_task(*req)) for req in new_requirements]
                for t in new_req:
                    if isinstance(self._scheduler, NativeScheduler) and self.worker_processes > 1:
                        with _yield_rerun_scope(self._consumed_reruns, in_child=False, unfinished=self._has_unfinished_dependency):
                            self.add(t)
                    else:
                        self.add(t)
                new_deps = [t.task_id for t in new_req]
                self._output_release_tracker.add_dependencies(task_id, new_deps)

            self._add_task(
                worker=self._id,
                task_id=task_id,
                status=status,
                expl=json.dumps(expl),
                resources=task.process_resources(),
                runnable=None,
                params=_task_params(task),
                family=task.task_family,
                module=task.task_module,
                new_deps=new_deps,
                assistant=self._assistant,
                retry_policy_dict=_get_retry_policy_dict(task),
            )

            self._running_tasks.pop(task_id)
            if not new_deps:
                self._yield_attempts.pop(task_id, None)
            self._release_run_lock(task_id)
            if status == DONE:
                if self._yielded_parameters:
                    self._propagate_reruns()
                self._release_in_memory_outputs(task_id)

            # re-add task to reschedule missing dependencies
            if missing and not isinstance(self._scheduler, LocalDispatch):
                reschedule = True

                # keep out of infinite loops by not rescheduling too many times
                for task_id in missing:
                    self.unfulfilled_counts[task_id] += 1
                    if self.unfulfilled_counts[task_id] > self._config.max_reschedules:
                        reschedule = False
                if reschedule:
                    self.add(task)

            self.run_succeeded &= status in (DONE, PENDING)
            return

    def _sleeper(self) -> Generator[None, None, None]:
        # TODO is exponential backoff necessary?
        while True:
            jitter = self._config.wait_jitter
            wait_interval = self._config.wait_interval + random.uniform(0, jitter)
            logger.debug('Sleeping for %f seconds', wait_interval)
            time.sleep(wait_interval)
            yield

    def _keep_alive(self, get_work_response: Any) -> bool:
        """
        Returns true if a worker should stay alive given.

        If worker-keep-alive is not set, this will always return false.
        For an assistant, it will always return the value of worker-keep-alive.
        Otherwise, it will return true for nonzero n_pending_tasks.

        If worker-count-uniques is true, it will also
        require that one of the tasks is unique to this worker.
        """
        if not self._config.keep_alive:
            return False
        elif self._assistant:
            return True
        elif self._config.count_last_scheduled:
            return cast(bool, get_work_response.n_pending_last_scheduled > 0)
        elif self._config.count_uniques:
            return cast(bool, get_work_response.n_unique_pending > 0)
        elif get_work_response.n_pending_tasks == 0:
            return False
        elif not self._config.max_keep_alive_idle_duration or not self._idle_since:
            return True
        else:
            time_to_shutdown = self._idle_since + self._config.max_keep_alive_idle_duration - datetime.datetime.now()
            logger.debug('[%s] %s until shutdown', self._id, time_to_shutdown)
            return time_to_shutdown > datetime.timedelta(0)

    def handle_interrupt(self, signum: int, _: Any) -> None:
        """
        Stops the assistant from asking for more work on SIGUSR1
        """
        if signum == signal.SIGUSR1:
            self._start_phasing_out()

    def _start_phasing_out(self) -> None:
        """
        Go into a mode where we dont ask for more work and quit once existing
        tasks are done.
        """
        self._config.keep_alive = False
        self._stop_requesting_work = True

    def run(self) -> bool:
        """
        Returns True if all scheduled tasks were executed successfully.
        """
        logger.info('Running Worker with %d processes', self.worker_processes)

        sleeper = self._sleeper()
        self.run_succeeded = True

        self._add_worker()

        while True:
            while len(self._running_tasks) >= self.worker_processes > 0:
                logger.debug('%d running tasks, waiting for next task to finish', len(self._running_tasks))
                self._handle_next_task()

            if self._start_run_lock_waiters():
                continue

            get_work_response = self._get_work()

            if get_work_response.worker_state == WORKER_STATE_DISABLED:
                self._start_phasing_out()

            if get_work_response.task_id is None:
                if not self._stop_requesting_work:
                    self._log_remote_tasks(get_work_response)
                # Parked tasks are already claimed from the scheduler, so wait for them like running tasks, even when phasing out.
                if len(self._running_tasks) == 0 and self._run_lock_waiters:
                    self._sleep_until_next_run_lock_retry()
                    continue
                if len(self._running_tasks) == 0:
                    self._idle_since = self._idle_since or datetime.datetime.now()
                    if self._keep_alive(get_work_response):
                        next(sleeper)
                        continue
                    else:
                        break
                else:
                    self._handle_next_task()
                    continue

            # task_id is not None:
            logger.debug('Pending tasks: %s', get_work_response.n_pending_tasks)
            self._run_task(get_work_response.task_id)

        while len(self._running_tasks):
            logger.debug('Shut down Worker, %d more tasks to go', len(self._running_tasks))
            self._handle_next_task()

        self._propagate_reruns()
        self._joined_reruns.clear()
        self._yielded_parameters.clear()
        return self.run_succeeded

    def _propagate_reruns(self) -> None:
        # An inner yield consumes the copy that links its parent to the original reference.
        for original, requested in reversed(self._yielded_parameters):
            if original.task_id not in self._consumed_reruns:
                continue
            if requested is None or self._joined_reruns.get(id(requested)) is requested or not requested._rerun_state:  # pyright: ignore[reportPrivateUsage]
                original._rerun_state = False  # pyright: ignore[reportPrivateUsage]

    def _handle_rpc_message(self, message: RpcMessage) -> None:
        logger.info(f'Worker {self._id} got message {message}')

        name = message['name']
        kwargs = message['kwargs']

        # find the function and check if it's callable and configured to work
        # as a message callback
        func = getattr(self, name, None)
        tpl = (self._id, name)
        if not callable(func):
            logger.error("Worker {} has no function '{}'".format(*tpl))
        elif not getattr(func, 'is_rpc_message_callback', False):
            logger.error("Worker {} function '{}' is not available as rpc message callback".format(*tpl))
        else:
            logger.info("Worker {} successfully dispatched rpc message to function '{}'".format(*tpl))
            func(**kwargs)

    @_rpc_message_callback
    def set_worker_processes(self, n: int) -> None:
        # set the new value
        self.worker_processes = max(1, n)

        # tell the scheduler
        self._scheduler.add_worker(self._id, {'workers': self.worker_processes})

    @_rpc_message_callback
    def dispatch_scheduler_message(self, task_id: str, message_id: str, content: str, **kwargs: Any) -> None:
        task_id = str(task_id)
        if task_id in self._running_tasks:
            task_process = self._running_tasks[task_id]
            if task_process.status_reporter.scheduler_messages:
                message = luigi.worker.SchedulerMessage(self._scheduler, task_id, message_id, content, **kwargs)
                cast(Any, task_process.status_reporter).scheduler_messages.put(message)
