import contextlib
import os
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import fakeredis
import luigi
import luigi.worker
import psutil
import pytest
from luigi import scheduler
from redis.lock import Lock

import gokart
from gokart.conflict_prevention_lock.task_lock import make_task_lock_params_for_run
from gokart.scheduler.incremental import IncrementalScheduler
from gokart.scheduler.native import NativeScheduler
from gokart.worker import Worker, gokart_worker


class _DummyTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    random_id: luigi.StrParameter = luigi.StrParameter()

    def _run(self): ...

    def run(self):
        self._run()
        self.dump('test')


class TestWorkerRun:
    def test_run(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Check run is called when the task is not completed"""
        sch = scheduler.Scheduler()
        worker = Worker(scheduler=sch)

        task = _DummyTask(random_id=uuid.uuid4().hex)
        mock_run = Mock()
        monkeypatch.setattr(task, '_run', mock_run)
        with worker:
            assert worker.add(task)
            assert worker.run()
            mock_run.assert_called_once()


class _DummyTaskToCheckSkip(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.complete_call_count = 0

    def run(self):
        self.dump('dumped by run')

    def complete(self) -> bool:
        self.complete_call_count += 1
        return super().complete()


class TestWorkerSkipIfCompletedPreRun:
    @pytest.mark.parametrize(
        'task_completion_check_at_run,complete_check_at_run,is_completed,expect_skipped',
        [
            pytest.param(True, True, True, True, id='skipped when completed and both checks are enabled'),
            pytest.param(True, True, False, False, id='not skipped when not completed and both checks are enabled'),
            pytest.param(True, False, True, True, id='skipped when completed and only task_completion_check_at_run is True'),
            pytest.param(True, False, False, False, id='not skipped when not completed and only task_completion_check_at_run is True'),
            pytest.param(False, True, True, True, id='skipped when completed and only complete_check_at_run is True'),
            pytest.param(False, True, False, False, id='not skipped when not completed and only complete_check_at_run is True'),
            pytest.param(False, False, True, False, id='not skipped when completed and both checks are disabled'),
            pytest.param(False, False, False, False, id='not skipped when not completed and both checks are disabled'),
        ],
    )
    def test_skip_task(
        self,
        tmp_path: Path,
        task_completion_check_at_run: bool,
        complete_check_at_run: bool,
        is_completed: bool,
        expect_skipped: bool,
    ) -> None:
        sch = scheduler.Scheduler()
        worker = Worker(scheduler=sch, config=gokart_worker(task_completion_check_at_run=task_completion_check_at_run))

        task = _DummyTaskToCheckSkip(workspace_directory=str(tmp_path), complete_check_at_run=complete_check_at_run)

        with worker:
            assert worker.add(task)
            # NOTE: dump the output after `add` so that the task is scheduled but completed at run time,
            #       e.g. by another worker.
            if is_completed:
                task.dump('dumped by another worker')
            assert worker.run()

        expected = 'dumped by another worker' if expect_skipped else 'dumped by run'
        assert task.make_target().load() == expected

    def test_complete_is_checked_only_once_before_run(self, tmp_path: Path) -> None:
        sch = scheduler.Scheduler()
        worker = Worker(scheduler=sch, config=gokart_worker(task_completion_check_at_run=True))

        task = _DummyTaskToCheckSkip(workspace_directory=str(tmp_path), complete_check_at_run=True)

        with worker:
            assert worker.add(task)
            task.complete_call_count = 0
            assert worker.run()

        assert task.complete_call_count == 1


class TestWorkerCheckCompleteValue:
    def test_does_not_raise_for_boolean_values(self) -> None:
        worker = Worker(scheduler=scheduler.Scheduler())
        worker._check_complete_value(True)
        worker._check_complete_value(False)

    def test_raises_async_completion_exception_for_traceback_wrapper(self) -> None:
        # NOTE: When Task.complete() raises in an async check, the exception is wrapped
        #       in TracebackWrapper. This branch must raise AsyncCompletionException.
        worker = Worker(scheduler=scheduler.Scheduler())
        wrapped = luigi.worker.TracebackWrapper(trace='dummy traceback')
        with pytest.raises(luigi.worker.AsyncCompletionException):
            worker._check_complete_value(wrapped)

    def test_raises_exception_for_non_boolean_value(self) -> None:
        # NOTE: Pass a non-bool value to verify the runtime guard against a misimplemented
        #       Task.complete() returning a non-boolean. The type ignore is intentional.
        worker = Worker(scheduler=scheduler.Scheduler())
        with pytest.raises(Exception, match='Return value of Task.complete'):
            worker._check_complete_value('not a bool')  # pyright: ignore[reportArgumentType]


class _UnpicklableTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    random_id: luigi.StrParameter = luigi.StrParameter()

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._unpicklable = threading.Lock()

    def run(self):
        self.dump('test')


class _UnunpicklableTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    random_id: luigi.StrParameter = luigi.StrParameter()

    def __setstate__(self, state: dict[str, Any]) -> None:
        raise RuntimeError('cannot unpickle')

    def run(self):
        self.dump('test')


def _add_with_multiprocess(task: gokart.TaskOnKart[str]) -> bool:
    worker = Worker(scheduler=scheduler.Scheduler())
    results: list[bool] = []
    with worker:
        # WHY: A regression hangs add() forever. Run it in a daemon thread so the test fails instead of stalling CI (no pytest-timeout here).
        thread = threading.Thread(target=lambda: results.append(worker.add(task, multiprocess=True)), daemon=True)
        thread.start()
        thread.join(timeout=60)
    assert not thread.is_alive(), f'Worker.add hung on {task}'
    assert results, 'Worker.add raised an exception. See the thread exception warning.'
    return results[0]


class TestWorkerAddWithMultiprocess:
    def test_succeeds_for_picklable_task(self) -> None:
        assert _add_with_multiprocess(_DummyTask(random_id=uuid.uuid4().hex))

    def test_fails_without_hanging_when_task_cannot_be_pickled(self, caplog: pytest.LogCaptureFixture) -> None:
        assert not _add_with_multiprocess(_UnpicklableTask(random_id=uuid.uuid4().hex))
        assert 'could not be passed to a parallel scheduling process' in caplog.text

    def test_fails_without_hanging_when_task_cannot_be_unpickled(self, caplog: pytest.LogCaptureFixture) -> None:
        assert not _add_with_multiprocess(_UnunpicklableTask(random_id=uuid.uuid4().hex))
        assert 'could not be passed to a parallel scheduling process' in caplog.text
        assert 'cannot unpickle' in caplog.text


class _RunLockTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    random_id: luigi.StrParameter = luigi.StrParameter()
    fixed_priority: luigi.FloatParameter = luigi.FloatParameter(default=0.0, significant=False)

    @property
    def priority(self) -> float:
        # NOTE: TaskOnKart's priority is random; fix it so that the scheduler hands out tasks in a deterministic order.
        return self.fixed_priority

    def _run(self): ...

    def run(self):
        self._run()
        self.dump('test')

    def _complete(self) -> bool:
        return super().complete()

    def complete(self) -> bool:
        # NOTE: `complete_check_at_run` binds `self.complete` at `__init__`, so tests patch `_complete` instead.
        return self._complete()


@pytest.fixture
def redis_server() -> Iterator[fakeredis.FakeServer]:
    server = fakeredis.FakeServer()
    with patch('redis.Redis') as redis_mock:
        redis_mock.side_effect = lambda host, port: fakeredis.FakeRedis(server=server, host=host, port=port)
        yield server


def _make_run_lock_task(priority: float = 0.0) -> _RunLockTask:
    return _RunLockTask(random_id=uuid.uuid4().hex, fixed_priority=priority, should_lock_run=True)


def _run_lock_key(task: gokart.TaskOnKart[str]) -> str:
    return make_task_lock_params_for_run(task_self=task).redis_key


def _hold_run_lock(server: fakeredis.FakeServer, task: gokart.TaskOnKart[str]) -> Lock:
    lock = Lock(fakeredis.FakeRedis(server=server), name=_run_lock_key(task), timeout=180, thread_local=False)
    assert lock.acquire(blocking=False)
    return lock


def _fast_retry_config(force_multiprocessing: bool = False) -> gokart_worker:
    return gokart_worker(wait_interval=0.01, wait_jitter=0.0, force_multiprocessing=force_multiprocessing)


class _NoOutput(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def run(self):
        pass


class _StalledYield(gokart.TaskOnKart[str]):
    task_namespace = __name__
    attempts = 0

    def run(self) -> Any:
        self.attempts += 1
        assert self.attempts <= 3
        assert self._run_lock_held
        yield _NoOutput()


class _ForkingTask(_RunLockTask):
    def _run(self):
        if os.fork() == 0:
            Path('grandchild').write_text(str(os.getpid()))
            time.sleep(5)
            os._exit(0)
        time.sleep(5)


class _WaitForPeer(_RunLockTask):
    def _run(self):
        if self.random_id == 'locked':
            Path('ready').touch()
            return
        deadline = time.monotonic() + 2
        while not Path('ready').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)


class TestWorkerRunLock:
    def test_native_retries_lock_while_peer_runs(self, redis_server: fakeredis.FakeServer) -> None:
        locked = _WaitForPeer(random_id='locked', should_lock_run=True, fixed_priority=1.0)
        peer = _WaitForPeer(random_id='peer')
        external = _hold_run_lock(redis_server, locked)
        with Worker(scheduler=NativeScheduler(), worker_processes=2, config=_fast_retry_config()) as worker:
            assert worker.add(locked)
            assert worker.add(peer)
            assert worker._get_work().task_id == locked.task_id
            worker._run_task(locked.task_id)
            assert worker._run_lock_waiters
            external.release()
            assert worker.run()

    @pytest.mark.parametrize(('denied', 'persistent'), [(None, False), (PermissionError, False), (PermissionError, True), (psutil.AccessDenied, True)])
    def test_native_interrupt(self, redis_server: fakeredis.FakeServer, monkeypatch: pytest.MonkeyPatch, denied, persistent: bool) -> None:
        task = _ForkingTask(random_id=uuid.uuid4().hex, should_lock_run=True)
        client = fakeredis.FakeRedis(server=redis_server)
        pid = child = None
        with pytest.raises(KeyboardInterrupt), Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
            assert worker.add(task)
            worker._run_task(task.task_id)
            pid = worker._running_tasks[task.task_id].pid
            deadline = time.monotonic() + 3
            while not Path('grandchild').exists() or not Path('grandchild').read_text():
                assert time.monotonic() < deadline
                time.sleep(0.01)
            child = psutil.Process(int(Path('grandchild').read_text()))
            assert client.exists(_run_lock_key(task))
            if denied is not None:
                killpg = os.killpg
                probes = 0

                def signal_group(group: int, sig: int) -> None:
                    nonlocal probes
                    if not sig:
                        probes += 1
                        if persistent or probes == 1:
                            raise denied()
                    killpg(group, sig)

                monkeypatch.setattr(os, 'killpg', signal_group)
            raise KeyboardInterrupt
        assert pid is not None and child is not None
        with pytest.raises(ChildProcessError):
            os.waitpid(pid, os.WNOHANG)
        deadline = time.monotonic() + 3
        with contextlib.suppress(psutil.NoSuchProcess):
            while child.status() != psutil.STATUS_ZOMBIE:
                assert time.monotonic() < deadline
                time.sleep(0.01)
        assert bool(client.exists(_run_lock_key(task))) == persistent

    @pytest.fixture(autouse=True)
    def _redis_lock_url(self, lock_config: Callable[..., None]) -> None:
        lock_config(url='redis://0.0.0.0:12345', timeout='180')

    @pytest.mark.parametrize('fails', [pytest.param(False, id='succeeded'), pytest.param(True, id='failed')])
    def test_lock_is_released_after_task_finishes(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer, fails: bool) -> None:
        task = _make_run_lock_task()
        held_during_run: list[bool] = []

        def _run() -> None:
            held_during_run.append(bool(fakeredis.FakeRedis(server=redis_server).exists(_run_lock_key(task))))
            if fails:
                raise RuntimeError('failed')

        monkeypatch.setattr(task, '_run', _run)
        with Worker(scheduler=scheduler.Scheduler()) as worker:
            assert worker.add(task)
            assert worker.run() is not fails

        assert held_during_run == [True]
        assert not fakeredis.FakeRedis(server=redis_server).exists(_run_lock_key(task))

    @pytest.mark.parametrize('scheduler_type', [IncrementalScheduler, NativeScheduler])
    def test_stalled_yield_releases_run_lock_before_worker_exit(
        self, scheduler_type: type[IncrementalScheduler | NativeScheduler], redis_server: fakeredis.FakeServer
    ) -> None:
        task = _StalledYield(should_lock_run=True)
        with Worker(scheduler=scheduler_type()) as worker:
            assert worker.add(task)
            assert not worker.run()
            assert task.attempts == 3
            assert not worker._yield_attempts
            assert not worker._running_tasks
            assert not worker._run_locks
            assert not task._run_lock_held
            assert not fakeredis.FakeRedis(server=redis_server).exists(_run_lock_key(task))

    def test_completion_is_checked_after_lock_is_acquired(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer) -> None:
        task = _make_run_lock_task()
        lock_held_at_check: list[bool] = []

        def _complete() -> bool:
            lock_held_at_check.append(bool(fakeredis.FakeRedis(server=redis_server).exists(_run_lock_key(task))))
            return False

        with Worker(scheduler=scheduler.Scheduler()) as worker:
            assert worker.add(task)
            # NOTE: mock after `add` because `add` checks completion before any lock is taken.
            monkeypatch.setattr(task, '_complete', _complete)
            assert worker.run()

        # Completion is checked only once, by the worker, inside the lock.
        assert lock_held_at_check == [True]

    def test_locked_task_is_parked_and_other_task_runs_first(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer) -> None:
        # The scheduler hands out the locked task first.
        locked_task = _make_run_lock_task(priority=1.0)
        other_task = _make_run_lock_task()
        external_lock = _hold_run_lock(redis_server, locked_task)
        run_order: list[str] = []

        def _run_other() -> None:
            run_order.append('other')
            external_lock.release()

        monkeypatch.setattr(locked_task, '_run', lambda: run_order.append('locked'))
        monkeypatch.setattr(other_task, '_run', _run_other)
        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config()) as worker:
            assert worker.add(locked_task)
            assert worker.add(other_task)
            assert worker.run()

        assert run_order == ['other', 'locked']

    def test_waits_for_lock_and_skips_task_completed_by_another_worker(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer) -> None:
        task = _make_run_lock_task()
        external_lock = _hold_run_lock(redis_server, task)
        completed_elsewhere = threading.Event()

        def _finish_elsewhere() -> None:
            completed_elsewhere.set()
            external_lock.release()

        mock_run = Mock()
        monkeypatch.setattr(task, '_run', mock_run)
        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config()) as worker:
            assert worker.add(task)
            monkeypatch.setattr(task, '_complete', completed_elsewhere.is_set)
            timer = threading.Timer(0.1, _finish_elsewhere)
            timer.start()
            try:
                assert worker.run()
            finally:
                timer.join()

        mock_run.assert_not_called()

    def test_lock_is_released_when_task_process_dies(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer) -> None:
        task = _make_run_lock_task()
        monkeypatch.setattr(task, '_run', lambda: os._exit(1))
        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config(force_multiprocessing=True)) as worker:
            assert worker.add(task)
            assert not worker.run()

        assert not fakeredis.FakeRedis(server=redis_server).exists(_run_lock_key(task))

    def test_lock_is_released_when_worker_exits_with_running_task(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer) -> None:
        task = _make_run_lock_task()

        def _interrupt() -> None:
            raise KeyboardInterrupt

        monkeypatch.setattr(task, '_run', _interrupt)
        with pytest.raises(KeyboardInterrupt), Worker(scheduler=scheduler.Scheduler()) as worker:
            assert worker.add(task)
            worker.run()

        assert not fakeredis.FakeRedis(server=redis_server).exists(_run_lock_key(task))

    def test_parked_task_still_runs_when_worker_phases_out(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer) -> None:
        # The scheduler hands out the locked task first.
        locked_task = _make_run_lock_task(priority=1.0)
        other_task = _make_run_lock_task()
        external_lock = _hold_run_lock(redis_server, locked_task)
        run_order: list[str] = []

        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config()) as worker:

            def _run_other() -> None:
                run_order.append('other')
                # NOTE: SIGUSR1 makes the worker phase out; call the handler's target directly to do it while the locked task is parked.
                worker._start_phasing_out()
                external_lock.release()

            monkeypatch.setattr(locked_task, '_run', lambda: run_order.append('locked'))
            monkeypatch.setattr(other_task, '_run', _run_other)
            assert worker.add(locked_task)
            assert worker.add(other_task)
            assert worker.run()

        assert run_order == ['other', 'locked']

    def test_task_fails_without_crashing_worker_when_redis_is_unavailable(self, monkeypatch: pytest.MonkeyPatch, redis_server: fakeredis.FakeServer) -> None:
        task = _make_run_lock_task()
        mock_run = Mock()
        monkeypatch.setattr(task, '_run', mock_run)
        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config()) as worker:
            assert worker.add(task)
            redis_server.connected = False
            assert not worker.run()

        mock_run.assert_not_called()

    def test_task_fails_without_crashing_worker_when_run_lock_cannot_be_created(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        task = _make_run_lock_task()
        mock_run = Mock()
        monkeypatch.setattr(task, '_run', mock_run)
        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config()) as worker:
            assert worker.add(task)
            # Hide redis only after construction: TaskOnKart imports it at construction when `url` of [gokart_lock] is a Redis URL,
            # so this is how an error that only occurs when the worker creates the run lock reaches _run_task.
            # A None entry in sys.modules makes `import redis` raise ImportError.
            monkeypatch.setitem(sys.modules, 'redis', None)
            assert not worker.run()

        mock_run.assert_not_called()
        # The host is unreachable, so without this check a connection error would also make the task fail.
        failures = [record.exc_info[1] for record in caplog.records if record.exc_info and 'run lock' in record.getMessage()]
        assert len(failures) == 1
        assert isinstance(failures[0], ImportError)

    def test_lock_that_failed_to_acquire_is_released_to_close_its_client(self, monkeypatch: pytest.MonkeyPatch) -> None:
        run_lock = Mock()
        run_lock.try_acquire.side_effect = ConnectionError('unavailable')
        monkeypatch.setattr('gokart.worker.make_run_lock', lambda task: run_lock)
        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config()) as worker:
            assert worker.add(_make_run_lock_task())
            assert not worker.run()

        run_lock.release.assert_called_once_with()

    def test_parked_lock_is_released_when_the_worker_exits(self) -> None:
        run_lock = Mock()
        with Worker(scheduler=scheduler.Scheduler(), config=_fast_retry_config()) as worker:
            worker._run_lock_waiters['parked'] = worker._next_run_lock_waiter(run_lock, retry_count=0)

        run_lock.release.assert_called_once_with()

    def test_retry_backoff_does_not_overflow_after_many_retries(self) -> None:
        with Worker(scheduler=scheduler.Scheduler()) as worker:
            waiter = worker._next_run_lock_waiter(Mock(), retry_count=2000)

        assert waiter.retry_count == 2000


class TestWorkerConfigValidation:
    """Not asserts, which python -O would drop."""

    @pytest.mark.parametrize('wait_interval', [0.0, -1.0, float('nan')])
    def test_non_positive_wait_interval_is_rejected(self, wait_interval: float) -> None:
        with pytest.raises(ValueError, match='wait_interval'):
            Worker(scheduler=scheduler.Scheduler(), config=gokart_worker(wait_interval=wait_interval))

    @pytest.mark.parametrize('wait_jitter', [-1.0, float('nan')])
    def test_negative_wait_jitter_is_rejected(self, wait_jitter: float) -> None:
        with pytest.raises(ValueError, match='wait_jitter'):
            Worker(scheduler=scheduler.Scheduler(), config=gokart_worker(wait_jitter=wait_jitter))
