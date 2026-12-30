from __future__ import annotations

import contextlib
import multiprocessing
import os
import time
from multiprocessing.synchronize import Barrier
from pathlib import Path
from typing import Any, ClassVar

import luigi
import psutil
import pytest

import gokart
from gokart.build import GokartBuildError
from gokart.in_memory import InMemoryTargetError, make_in_memory_target
from gokart.scheduler.native import NativeScheduler
from gokart.worker import ChildProcessTaskError, Worker


class Branch(gokart.TaskOnKart[str]):
    task_namespace = __name__
    barrier: ClassVar[Barrier | None] = None
    name: luigi.Parameter = luigi.Parameter()

    def requires(self) -> Any:
        if self.name == 'root':
            return [Branch(name=str(i)) for i in range(4)]
        if self.name.isdigit():
            return [Branch(name='shared')]
        if self.name == 'blocked':
            return [Branch(name='fail')]
        return []

    def record(self, event: str):
        with Path('events').open('a') as stream:
            print(self.name, event, os.getpid(), file=stream)

    def run(self) -> Any:
        self.record('start')
        if self.name.isdigit():
            assert self.load() == ['shared']
            assert self.barrier is not None
            self.barrier.wait(timeout=10)
        if self.name == 'root':
            assert self.load() == ['0', '1', '2', '3']
        if self.name == 'fail':
            raise ValueError('failed')
        if self.name == 'unpicklable':
            raise ValueError(lambda: None)
        if self.name.startswith('exit'):
            os._exit(int(self.name[-1]))
        if self.name in ('fork', 'fork_fail'):
            pid = os.fork()
            if pid == 0:
                time.sleep(4)
                os._exit(0)
            Path('grandchild').write_text(str(pid))
            if self.name == 'fork_fail':
                raise RuntimeError('failed after fork')
            os._exit(0)
        self.dump(self.name)
        self.record('end')


def build_parallel(task: Branch):
    return gokart.build(task, scheduler='native', workers=2, reset_register=False)


def assert_reaped(pid: int):
    with pytest.raises(ChildProcessError):
        os.waitpid(pid, os.WNOHANG)


def test_shared_dependency_and_parallelism():
    Branch.barrier = multiprocessing.get_context('fork').Barrier(2)
    try:
        assert build_parallel(Branch(name='root')) == 'root'
    finally:
        Branch.barrier = None
    events = [line.split() for line in Path('events').read_text().splitlines()]
    assert [row[:2] for row in events[:2]] == [['shared', 'start'], ['shared', 'end']]
    assert [row[:2] for row in events[-2:]] == [['root', 'start'], ['root', 'end']]
    assert sorted(name for name, event, _ in events if event == 'start') == ['0', '1', '2', '3', 'root', 'shared']
    active = peak = 0
    for _, event, pid in events:
        assert int(pid) != os.getpid()
        assert_reaped(int(pid))
        active += 1 if event == 'start' else -1
        peak = max(peak, active)
    assert peak == 2


@pytest.mark.parametrize(('name', 'child', 'error'), [('blocked', 'fail', ValueError), ('unpicklable', 'unpicklable', ChildProcessTaskError)])
def test_failure(name, child, error):
    with pytest.raises(GokartBuildError) as exc:
        build_parallel(Branch(name=name))
    assert exc.value.status == luigi.LuigiStatusCode.FAILED
    (failure,) = exc.value.raised_exceptions[Branch(name=child).make_unique_id()]
    assert isinstance(failure, error)
    assert 'blocked' not in Path('events').read_text()


class InvalidFailure(Branch):
    def on_failure(self, exception: BaseException) -> Any:
        return ['x' * 200_000, lambda: None]


def test_large_unpicklable_failure_keeps_original_exception():
    task = InvalidFailure(name='fail')
    with pytest.raises(GokartBuildError) as exc:
        build_parallel(task)
    (failure,) = exc.value.raised_exceptions[task.make_unique_id()]
    assert isinstance(failure, ValueError)
    assert str(failure) == 'failed'


def test_group_is_signalled_before_reaping(monkeypatch):
    killpg = os.killpg
    seen = []

    def record_group(pid, sig):
        if sig:
            seen.append(psutil.pid_exists(pid))
        killpg(pid, sig)

    monkeypatch.setattr(os, 'killpg', record_group)
    with pytest.raises(GokartBuildError):
        build_parallel(Branch(name='fork_fail'))
    assert seen == [True]


def test_ready_peer_does_not_delay_reaped_leader():
    task = Branch(name='fork')
    peer = Branch(name='peer')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(task)
        assert worker.add(peer)
        for branch in (task, peer):
            worker._run_task(branch.task_id)
            worker._running_tasks[branch.task_id].join()
        worker._handle_next_task()
        assert task.task_id not in worker._running_tasks
        worker._handle_next_task()


@pytest.mark.parametrize('delayed', [False, True])
def test_reaped_leader_still_stops_grandchild(monkeypatch, delayed):
    task = Branch(name='fork')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(task)
        worker._run_task(task.task_id)
        worker._running_tasks[task.task_id].join()
        child = psutil.Process(int(Path('grandchild').read_text()))
        process_iter = psutil.process_iter
        scans = 0

        def members():
            nonlocal scans
            scans += 1
            for member in process_iter():
                if not delayed or scans > 1 or member.pid != child.pid:
                    yield member

        monkeypatch.setattr(psutil, 'process_iter', members)
        getpgid = os.getpgid

        def check_group(pid):
            if pid == os.getpid():
                raise PermissionError
            return getpgid(pid)

        monkeypatch.setattr(os, 'getpgid', check_group)
        worker._handle_next_task()
        assert not worker.run_succeeded
    with contextlib.suppress(psutil.NoSuchProcess):
        assert child.status() == psutil.STATUS_ZOMBIE


class InterruptedSuccess(Branch):
    def on_success(self) -> Any:
        raise KeyboardInterrupt


def test_abnormal_exit_overrides_success():
    with pytest.raises(GokartBuildError) as exc:
        build_parallel(InterruptedSuccess(name='interrupted'))
    assert exc.value.status == luigi.LuigiStatusCode.FAILED


class InvalidResult(Branch):
    def on_success(self) -> Any:
        return lambda: None


@pytest.mark.parametrize('task', [Branch(name='exit0'), Branch(name='exit7'), InvalidResult(name='invalid')])
def test_no_result(task):
    with pytest.raises(GokartBuildError) as exc:
        build_parallel(task)
    assert exc.value.status == luigi.LuigiStatusCode.FAILED
    assert_reaped(int(Path('events').read_text().split()[2]))


@pytest.mark.parametrize('name', ['fork', 'fork_fail'])
def test_grandchild_after_failure(name):
    start = time.monotonic()
    with pytest.raises(GokartBuildError):
        build_parallel(Branch(name=name))
    assert time.monotonic() - start < 3
    pid = int(Path('grandchild').read_text())
    with contextlib.suppress(psutil.NoSuchProcess):
        assert psutil.Process(pid).status() == psutil.STATUS_ZOMBIE


class Dynamic(Branch):
    def run(self):
        self.record('yield')
        yield Branch(name='child')
        self.dump(self.name)


class Hidden(Dynamic):
    def run(self):
        return super().run()


class Memory(Branch):
    def output(self):
        return make_in_memory_target('memory')


def test_reject_dynamic():
    with pytest.raises(ValueError, match='yield'):
        build_parallel(Dynamic(name='visible'))
    task = Hidden(name='hidden')
    with pytest.raises(GokartBuildError) as exc:
        build_parallel(task)
    (failure,) = exc.value.raised_exceptions[task.make_unique_id()]
    assert isinstance(failure, ValueError)
    assert 'yield' in str(failure)
    assert not Path('events').exists()


def test_reject_memory():
    with pytest.raises(InMemoryTargetError, match='workers'):
        build_parallel(Memory(name='memory'))


@pytest.mark.parametrize('task', [Dynamic(name='visible'), Memory(name='memory')])
def test_single_worker(task):
    assert gokart.build(task, scheduler='native', workers=1, reset_register=False) == task.name
