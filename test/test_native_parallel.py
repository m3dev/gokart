from __future__ import annotations

import contextlib
import os
import time
from pathlib import Path
from typing import Any

import luigi
import psutil
import pytest

import gokart
from gokart.build import GokartBuildError
from gokart.in_memory import InMemoryTargetError, make_in_memory_target
from gokart.worker import ChildProcessTaskError


class Branch(gokart.TaskOnKart[str]):
    task_namespace = __name__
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
            time.sleep(0.15)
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
    assert build_parallel(Branch(name='root')) == 'root'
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
