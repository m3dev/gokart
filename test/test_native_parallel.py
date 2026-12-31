from __future__ import annotations

import contextlib
import multiprocessing
import os
import time
from copy import copy
from multiprocessing.synchronize import Barrier
from pathlib import Path
from typing import Any, ClassVar

import luigi
import psutil
import pytest
from luigi.task import DynamicRequirements
from luigi.task_register import Register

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


class CompletionProbe(Branch):
    def complete(self):
        if self.name == 'registration' or (self.name == 'runtime' and Path('checked').exists()):
            raise ValueError('completion failed')
        Path('checked').touch()
        self.record('check')
        return super().complete()

    def run(self):
        child = Branch(name='child')

        def custom_complete(check):
            done = check(child)
            self.record(f'child-{done}')
            return done

        target = yield DynamicRequirements(child, custom_complete=custom_complete)
        self.dump(target.load())


@pytest.mark.parametrize('workers', [1, 2])
def test_native_completion_without_luigi_cache_helper(monkeypatch, workers):
    monkeypatch.delattr('luigi.worker.check_complete_cached', raising=False)
    task = CompletionProbe(name='probe')
    assert gokart.build(task, scheduler='native', workers=workers, reset_register=False) == 'child'
    events = [line.split()[1] for line in Path('events').read_text().splitlines()]
    assert events[:5] == ['check', 'check', 'child-False', 'start', 'end']
    assert events[5:] == (['check', 'child-True'] if workers == 1 else ['child-True'])


@pytest.mark.parametrize('workers', [1, 2])
@pytest.mark.parametrize(('name', 'status'), [('registration', luigi.LuigiStatusCode.SCHEDULING_FAILED), ('runtime', luigi.LuigiStatusCode.FAILED)])
def test_native_completion_error(workers, name, status):
    with pytest.raises(GokartBuildError) as exc:
        gokart.build(CompletionProbe(name=name), scheduler='native', workers=workers, reset_register=False)
    assert exc.value.status == status


class Hidden(Dynamic):
    def run(self):
        return super().run()


class Memory(Branch):
    def output(self):
        return make_in_memory_target('memory')


class FanOut(Branch):
    def run(self):
        self.record('start')
        if self.name == 'top':
            outputs = yield [FanOut(name='left'), FanOut(name='right')]
        else:
            outputs = yield [Branch(name='0'), Branch(name='1'), Branch(name='0')]
        self.record('receive')
        self.dump(''.join(target.load() for target in outputs))
        self.record('write')


@pytest.mark.parametrize('reset', [True, False])
def test_parallel_yield(reset):
    root = FanOut(name='top')
    registered = Register._reg
    Branch.barrier = multiprocessing.get_context('fork').Barrier(2)
    try:
        result = gokart.build(root, scheduler='native', workers=2) if reset else build_parallel(root)
    finally:
        Branch.barrier = None
        Register._reg = registered
    assert result == '010010'
    events = [line.split() for line in Path('events').read_text().splitlines()]
    for name in ('top', 'left', 'right'):
        assert [action for task, action, _ in events if task == name] == ['start', 'start', 'receive', 'write']
    for name in ('shared', '0', '1'):
        assert [action for task, action, _ in events if task == name] == ['start', 'end']
    assert [action for task, action, _ in events if task.isdigit()] == ['start', 'start', 'end', 'end']
    for _, _, pid in events:
        assert int(pid) != os.getpid()
        assert_reaped(int(pid))


def test_hidden_yield():
    assert build_parallel(Hidden(name='hidden')) == 'hidden'


def test_reject_memory():
    with pytest.raises(InMemoryTargetError, match='workers'):
        build_parallel(Memory(name='memory'))


@pytest.mark.parametrize('task', [Dynamic(name='visible'), Memory(name='memory')])
def test_single_worker(task):
    assert gokart.build(task, scheduler='native', workers=1, reset_register=False) == task.name


class NoOutput(Branch):
    def run(self):
        self.record('start')


class Waiting(Branch):
    def run(self):
        self.record('start')
        assert Path('events').read_text().count(f'{self.name} start') <= 4
        if self.name == 'self':
            yield self
        elif self.name in ('a', 'b'):
            yield Waiting(name='b' if self.name == 'a' else 'a')
        elif self.name == 'stall':
            yield NoOutput(name='missing')
        elif self.name == 'error':
            yield [Branch(name='fail'), Branch(name='peer')]
        elif self.name == 'bad':
            child = Branch(name='bad_child')
            vars(child)['callback'] = lambda: None
            yield child
        elif self.name == 'memory_parent':
            yield Memory(name='memory')
        elif self.name == 'interrupt':
            pid = os.fork()
            if not pid:
                time.sleep(5)
                os._exit(0)
            Path('grandchild').write_text(str(pid))
            yield Branch(name='0')
        self.dump('unexpected')


@pytest.mark.parametrize('name', ['self', 'a'])
def test_parallel_cycle(name):
    with pytest.raises(ValueError, match='cycle'):
        build_parallel(Waiting(name=name))


@pytest.mark.parametrize('limit', [0, 1])
@pytest.mark.parametrize('workers', [1, 2])
def test_stall(config_option, limit, workers):
    config_option('gokart_worker', 'max_reschedules', str(limit))
    task = Waiting(name='stall')
    with pytest.raises(GokartBuildError) as exc:
        gokart.build(task, scheduler='native', workers=workers, reset_register=False)
    (error,) = exc.value.raised_exceptions[task.make_unique_id()]
    assert 'no progress' in str(error)
    events = Path('events').read_text()
    assert events.count('missing start') == limit + 1
    assert events.count('stall start') == limit + 2


def test_yield_failure():
    with pytest.raises(GokartBuildError) as exc:
        build_parallel(Waiting(name='error'))
    assert list(exc.value.raised_exceptions) == [Branch(name='fail').make_unique_id()]
    events = Path('events').read_text()
    assert events.count('error start') == 1
    assert 'peer end' in events
    for line in events.splitlines():
        assert_reaped(int(line.split()[2]))


def test_unpicklable_yield():
    task = Waiting(name='bad')
    with pytest.raises(GokartBuildError) as exc:
        build_parallel(task)
    (error,) = exc.value.raised_exceptions[task.make_unique_id()]
    assert 'Waiting.run.<locals>.<lambda>' in str(error)


def test_yield_memory():
    with pytest.raises(InMemoryTargetError):
        build_parallel(Waiting(name='memory_parent'))


def test_interrupt_after_yield():
    pid = None
    with pytest.raises(KeyboardInterrupt), Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(Waiting(name='interrupt'))
        parent = worker._get_work().task_id
        assert parent is not None
        worker._run_task(parent)
        while worker._running_tasks:
            worker._handle_next_task()
        assert_grandchild_stopped()
        child = worker._get_work().task_id
        assert child is not None
        assert child == Branch(name='shared').task_id
        worker._run_task(child)
        pid = worker._running_tasks[child].pid
        raise KeyboardInterrupt
    assert pid is not None
    assert_reaped(pid)
    assert_grandchild_stopped()


def assert_grandchild_stopped():
    with contextlib.suppress(psutil.NoSuchProcess):
        assert psutil.Process(int(Path('grandchild').read_text())).status() == psutil.STATUS_ZOMBIE


class Stateful(Branch):
    attempts = 0

    def run(self):
        self.attempts += 1
        yield Branch(name='child')
        self.dump(str(self.attempts))


@pytest.mark.parametrize(('workers', 'expected'), [(1, '2'), (2, '1')])
def test_restart_state(workers, expected):
    assert gokart.build(Stateful(name='state'), scheduler='native', workers=workers, reset_register=False) == expected


class Sequence(Branch):
    def run(self):
        self.record('start')
        first = yield Branch(name='first')
        self.record('first')
        second = yield Branch(name='second')
        self.record('second')
        self.dump(first.load() + second.load())
        self.record('write')


@pytest.mark.parametrize('workers', [1, 2])
def test_sequence(workers):
    assert gokart.build(Sequence(name='sequence'), scheduler='native', workers=workers, reset_register=False) == 'firstsecond'
    events = [line.split()[1] for line in Path('events').read_text().splitlines() if line.startswith('sequence ')]
    assert events == ['start', 'start', 'first', 'start', 'first', 'second', 'write']


class LateFailure(Branch):
    def run(self):
        self.dump('partial')
        self.record('published')
        time.sleep(0.2)
        raise ValueError('late failure')


class Reader(Branch):
    def run(self):
        child = LateFailure(name='writer')
        deadline = time.monotonic() + 3
        while not Path('events').exists() or 'writer published' not in Path('events').read_text():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        self.record('check')
        if self.name == 'reader' or not child.complete():
            self.record('yield')
            try:
                target = yield child
            finally:
                self.record(f'finally-{child.complete()}')
        else:
            target = child.make_target()
        self.dump(target.load())


@pytest.mark.parametrize('order', ['reader_first', 'writer_first', 'failed'])
@pytest.mark.parametrize('name', ['reader', 'conditional'])
def test_yield_waits_for_success(order, name):
    reader = Reader(name=name)
    writer = LateFailure(name='writer')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        if order == 'reader_first':
            assert worker.add(reader)
        assert worker.add(writer)
        if order == 'failed':
            assert not worker.run()
        if order != 'reader_first':
            assert worker.add(reader)
        worker.run()
        assert not worker._running_tasks
    assert not reader.complete()
    events = Path('events').read_text()
    assert events.count(f'{name} check') == 1
    assert events.count(f'{name} yield') == 1
    assert events.count(f'{name} finally-False') == 1
    assert events.count('writer published') == 1
    for line in events.splitlines():
        assert_reaped(int(line.split()[2]))


class ForceChild(Branch):
    def run(self):
        target = yield Branch(name='forced', rerun=True)
        self.dump(target.load())


def test_yield_rerun():
    Branch(name='forced').dump('cached')
    assert build_parallel(ForceChild(name='parent')) == 'forced'
    assert Path('events').read_text().count('forced start') == 1


class Publishing(Branch):
    def complete(self):
        if Path('publishing').exists() and not Path('published').exists():
            raise ValueError('incomplete write')
        return super().complete()

    def run(self):
        Path('publishing').touch()
        time.sleep(0.2)
        self.dump('ready')
        Path('published').touch()


class DuringWrite(Branch):
    def run(self):
        deadline = time.monotonic() + 3
        while not Path('publishing').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        target = yield Publishing(name='writer')
        self.dump(target.load())


def test_yield_during_write():
    reader = DuringWrite(name='reader')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(reader)
        assert worker.add(Publishing(name='writer'))
        assert worker.run()
    assert reader.complete()


class StrictBranch(Branch):
    dependency: gokart.TaskInstanceParameter[Branch] = gokart.TaskInstanceParameter()

    def requires(self):
        return self.dependency

    def run(self):
        self.record('start')
        self.dump(self.load())


class RerunSequence(Branch):
    def run(self):
        forced = Branch(name='forced', rerun=True)
        if self.name == 'nested':
            target = yield StrictBranch(name='strict', dependency=forced, strict_check=True)
        else:
            target = yield forced
            yield [Branch(name='forced'), Branch(name='other')]
        self.dump(target.load())


@pytest.mark.parametrize('name', ['nested', 'same_id'])
def test_yield_remembers_rerun(name):
    assert build_parallel(RerunSequence(name=name)) == 'forced'
    assert Path('events').read_text().count('forced start') == 1


class WriterWrapper(luigi.WrapperTask):
    def requires(self):
        return [LateFailure(name='writer')]


class PassThrough(Branch):
    def requires(self):
        return LateFailure(name='writer')

    def output(self):
        return self.input()


class WrappedReader(Branch):
    def run(self):
        deadline = time.monotonic() + 3
        while not Path('events').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        if self.name in ('custom', 'cached_paths'):
            req: Any = DynamicRequirements(PassThrough(name='forward'), custom_complete=lambda _: self.name == 'custom' or req.paths.exists())
            target = yield req
            self.dump(target.load())
            return
        yield WriterWrapper() if self.name == 'wrapper' else PassThrough(name='forward')
        self.dump('unexpected')


@pytest.mark.parametrize('name', ['wrapper', 'forward', 'custom', 'cached_paths'])
def test_yield_wrapper_waits_for_success(name):
    reader = WrappedReader(name=name)
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(reader)
        assert worker.add(LateFailure(name='writer'))
        assert not worker.run()
    assert not reader.complete()


class SlowForced(Branch):
    def run(self):
        time.sleep(0.15)
        super().run()


class SharedForce(Branch):
    def run(self):
        child = SlowForced(name='forced', rerun=True)
        target = yield StrictBranch(name=self.name, dependency=child, strict_check=True)
        self.dump(target.load())


def test_shared_rerun():
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(SharedForce(name='one'))
        assert worker.add(SharedForce(name='two'))
        assert worker.run()
    assert Path('events').read_text().count('forced start') == 1


class ForceWaiting(Branch):
    def run(self):
        child = SlowForced(name='slow')
        forced = StrictBranch(name='forced', dependency=child, strict_check=True, rerun=True)
        targets = yield [forced, forced] if self.name == 'duplicate' else [forced]
        self.dump(targets[0].load())


@pytest.mark.parametrize('name', ['parent', 'duplicate'])
def test_rerun_waits_for_writer(name):
    parent = ForceWaiting(name=name)
    StrictBranch(name='forced', dependency=SlowForced(name='slow'), strict_check=True).dump('stale')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(SlowForced(name='slow'))
        assert worker.add(parent)
        assert worker.run()
    assert parent.make_target().load() == 'slow'
    assert Path('events').read_text().count('forced start') == 1


class CheckBeforeYield(Branch):
    def run(self):
        child = SlowForced(name='forced', rerun=True)
        if not child.complete():
            yield child
        assert child.complete()
        self.dump(child.name)


class JoinWriter(Branch):
    def run(self):
        try:
            target = yield SlowForced(name='forced', rerun=True)
        finally:
            if self.name == 'delayed':
                time.sleep(0.4)
        self.dump(target.load())


def test_check_before_yield():
    assert build_parallel(CheckBeforeYield(name='parent')) == 'forced'
    assert Path('events').read_text().count('forced start') == 1


@pytest.mark.parametrize('name', ['join', 'delayed'])
def test_join_running_rerun(name):
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(SlowForced(name='forced'))
        assert worker.add(JoinWriter(name=name))
        assert worker.run()
    assert Path('events').read_text().count('forced start') == 1


class Cached(Branch):
    def requires(self) -> Any:
        raise RuntimeError('offline')

    def output(self):
        return self.make_target('cached.pkl', use_unique_id=False)


class UseCached(Branch):
    def run(self):
        target = yield Cached(name='cached')
        self.dump(target.load())


def test_yield_cached_without_ancestors():
    Cached(name='cached').dump('saved')
    assert build_parallel(UseCached(name='parent')) == 'saved'


def test_join_nested_rerun():
    child = SlowForced(name='forced')
    parent = SharedForce(name='one')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(child)
        assert worker.add(parent)
        assert worker.run()
    assert Path('events').read_text().count('forced start') == 1
    assert child.make_target().load() == 'forced'
    assert parent.make_target().load() == 'forced'


class GeneratorPassThrough(PassThrough):
    def requires(self) -> Any:
        yield Branch(name='child')


class GeneratorReader(Branch):
    def run(self):
        targets = yield GeneratorPassThrough(name='forward')
        self.dump(targets[0].load())


@pytest.mark.parametrize('workers', [1, 2])
def test_generator_pass_through(workers):
    assert gokart.build(GeneratorReader(name='parent'), scheduler='native', workers=workers, reset_register=False) == 'child'
    assert Path('events').read_text().count('child start') == 1


class AwaitPublication(luigi.LocalTarget):
    def exists(self):
        Path('checking').touch()
        deadline = time.monotonic() + 3
        while not Path('events').exists() or 'writer published' not in Path('events').read_text():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        if Path('writing').exists() and not Path('finished').exists():
            raise ValueError('partial')
        return super().exists()


class SuccessfulWriter(Branch):
    def run(self):
        Path('writing').touch()
        self.record('published')
        time.sleep(0.2)
        self.dump('ready')
        Path('finished').touch()


class ForwardDuringWrite(Branch):
    def requires(self):
        return SuccessfulWriter(name='writer') if self.name == 'success' else LateFailure(name='writer')

    def output(self) -> Any:
        return [AwaitPublication('events'), self.input()]


class PublicationCheck(Branch):
    def output(self) -> Any:
        return AwaitPublication('events')


class BatchReader(Branch):
    def run(self):
        targets = yield [PassThrough(name='forward'), PublicationCheck(name='check')]
        self.dump(targets[0].load())


class ForwardReader(Branch):
    def run(self):
        targets = yield ForwardDuringWrite(name=self.name)
        self.dump(targets[1].load())


@pytest.mark.parametrize('name', ['success', 'failure', 'batch'])
def test_writer_starts_during_forwarded_output_check(name):
    success = name == 'success'
    if name == 'batch':
        reader = BatchReader(name=name)
        writer = LateFailure(name='writer', rerun=True)
        LateFailure(name='writer').dump('cached')
    else:
        reader = ForwardReader(name=name)
        writer = ForwardDuringWrite(name=name).requires()
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(reader)
        assert worker._get_work().task_id == reader.task_id
        worker._run_task(reader.task_id)
        deadline = time.monotonic() + 3
        while not Path('checking').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert worker.add(writer)
        assert worker.run() == success
    assert 'writer published' in Path('events').read_text()
    assert reader.complete() == success
    if success:
        assert reader.make_target().load() == 'ready'


class EarlyOutput(Branch):
    def run(self):
        self.record('start')
        self.dump('partial')
        yield Branch(name='child')
        self.dump('done')


def test_restart_with_early_output():
    assert build_parallel(EarlyOutput(name='parent')) == 'done'
    assert Path('events').read_text().count('parent start') == 2


class BrokenWrapper(luigi.WrapperTask):
    def requires(self) -> Any:
        raise ValueError('unavailable')


class NeedsWrapper(Branch):
    def requires(self):
        return BrokenWrapper()


class YieldBrokenGraph(Branch):
    def run(self):
        yield [NeedsWrapper(name='broken'), Branch(name='peer')]
        self.dump('unexpected')


@pytest.mark.parametrize('workers', [1, 2])
def test_yield_dependency_error(workers):
    with pytest.raises(GokartBuildError) as exc:
        gokart.build(YieldBrokenGraph(name='parent'), scheduler='native', workers=workers, reset_register=False)
    assert exc.value.status == luigi.LuigiStatusCode.SCHEDULING_FAILED
    assert Branch(name='peer').complete()


class HiddenCheck(Branch):
    def run(self):
        child = Branch(name='forced', rerun=True)
        return self.finish(child, child.complete())

    def finish(self, child, complete):
        if not complete:
            yield child
        self.dump(child.make_target().load())


def test_hidden_rerun_on_restart():
    assert build_parallel(HiddenCheck(name='parent')) == 'forced'
    assert Path('events').read_text().count('forced start') == 1


class Intermediate(Branch):
    def requires(self):
        return LateFailure(name='writer')


class MixedPolicy(Branch):
    def requires(self):
        return [Intermediate(name='cached', strict_check=True), Intermediate(name='cached')]


class MixedReader(Branch):
    def run(self):
        deadline = time.monotonic() + 3
        while not Path('events').exists() or 'writer published' not in Path('events').read_text():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        yield MixedPolicy(name='mixed', strict_check=True)
        self.dump('unexpected')


def test_yield_checks_both_completion_policies():
    Intermediate(name='cached').dump('cached')
    MixedPolicy(name='mixed').dump('cached')
    reader = MixedReader(name='reader')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(reader)
        assert worker.add(LateFailure(name='writer'))
        assert not worker.run()
    assert not reader.complete()


class JoinPending(Branch):
    def run(self):
        child = Branch(name='fresh')
        targets = yield [StrictBranch(name='cached', dependency=child, strict_check=True, rerun=rerun) for rerun in (False, True)]
        self.dump(targets[1].load())


def test_join_pending_rerun():
    StrictBranch(name='cached', dependency=Branch(name='fresh'), strict_check=True).dump('stale')
    assert build_parallel(JoinPending(name='parent')) == 'fresh'
    assert Path('events').read_text().count('cached start') == 1


class PendingReader(Branch):
    def run(self):
        target = yield StrictBranch(name='cached', dependency=Branch(name='fresh'))
        self.dump(target.load())


def test_reader_waits_for_pending_rerun():
    StrictBranch(name='cached', dependency=Branch(name='fresh')).dump('stale')
    parent = JoinPending(name='parent')
    reader = PendingReader(name='reader')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(parent)
        assert worker._get_work().task_id == parent.task_id
        worker._run_task(parent.task_id)
        while worker._running_tasks:
            worker._handle_next_task()
        assert worker.add(reader)
        assert worker.run()
    assert parent.make_target().load() == reader.make_target().load() == 'fresh'
    assert Path('events').read_text().count('cached start') == 1


class JoinWriters(Branch):
    def run(self):
        try:
            targets = yield [SlowForced(name=name, rerun=True) for name in ('left', 'right')]
        finally:
            time.sleep(0.4)
        self.dump(''.join(t.load() for t in targets))


def test_join_all_running_reruns():
    parent = JoinWriters(name='parent')
    with Worker(scheduler=NativeScheduler(), worker_processes=3) as worker:
        for name in ('left', 'right'):
            assert worker.add(SlowForced(name=name))
        assert worker.add(parent)
        assert worker.run()
    assert parent.make_target().load() == 'leftright'
    events = Path('events').read_text()
    assert events.count('left start') == events.count('right start') == 1


class CheckedWriter(SuccessfulWriter):
    reading = False

    def output(self) -> Any:
        if self.reading:
            return [AwaitPublication('events'), self.make_target()]
        return self.make_target()


class CheckDuringWrite(Branch):
    def run(self):
        child = CheckedWriter(name='writer')
        child.reading = True
        if not child.complete():
            yield child
        self.dump(child.make_target().load())


def test_writer_starts_during_explicit_check():
    reader = CheckDuringWrite(name='reader')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(reader)
        assert worker._get_work().task_id == reader.task_id
        worker._run_task(reader.task_id)
        deadline = time.monotonic() + 3
        while not Path('checking').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert worker.add(CheckedWriter(name='writer'))
        assert worker.run()
    assert reader.make_target().load() == 'ready'


class DescendantPolicy(Branch):
    deep: luigi.BoolParameter = luigi.BoolParameter(significant=False)

    def requires(self):
        return Intermediate(name='cached', strict_check=self.deep)


class PolicyPair(Branch):
    def requires(self):
        return [DescendantPolicy(name='same', strict_check=True, deep=deep) for deep in (self.name == 'both', self.name != 'both')]


class PolicyReader(Branch):
    def run(self):
        deadline = time.monotonic() + 3
        while not Path('events').exists() or 'writer published' not in Path('events').read_text():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        yield PolicyPair(name=self.name, strict_check=True)
        self.dump('unexpected')


@pytest.mark.parametrize('name', ['both', 'reverse'])
def test_same_id_with_distinct_descendants(name):
    both = PolicyPair(name=name, strict_check=True)
    first, second = both.requires()
    assert first.task_id == second.task_id
    for task in (first.requires(), first, both):
        task.dump('cached')
    reader = PolicyReader(name=name)
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(reader)
        assert worker.add(LateFailure(name='writer'))
        assert not worker.run()
    assert 'writer published' in Path('events').read_text()
    assert not reader.make_target().exists()


class ModificationReader(Branch):
    def run(self):
        target = yield StrictBranch(name='cached', dependency=SlowForced(name='fresh'), modification_time_check=self.name == 'check')
        self.dump(target.load())


def test_pending_writer_with_mixed_modification_checks():
    StrictBranch(name='cached', dependency=SlowForced(name='fresh')).dump('stale')
    first = ModificationReader(name='check')
    second = ModificationReader(name='default')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(first)
        assert worker._get_work().task_id == first.task_id
        worker._run_task(first.task_id)
        while worker._running_tasks:
            worker._handle_next_task()
        assert worker.add(second)
        assert worker.run()
    assert first.make_target().load() == second.make_target().load() == 'fresh'
    assert Path('events').read_text().count('cached start') == 1


class ForceWithInput(Branch):
    def requires(self):
        return SlowForced(name='block')

    def output(self):
        self.input()
        return self.make_target()


class ForwardedConsumer(Branch):
    def run(self):
        target = yield ForceWithInput(name='forced', rerun=True)
        self.dump(target.load())


def test_rerun_waiting_for_forwarded_input():
    reader = ForwardedConsumer(name='reader')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(SlowForced(name='block'))
        assert worker.add(reader)
        assert worker.run()
    assert reader.make_target().load() == 'forced'
    assert ForceWithInput(name='forced').output().load() == 'forced'
    assert Path('events').read_text().count('forced start') == 1


class CheckChain(luigi.WrapperTask):
    depth: luigi.IntParameter = luigi.IntParameter()

    def requires(self) -> Any:
        if self.depth < 0:
            return [CheckChain(depth=-1)]
        if self.depth:
            return [CheckChain(depth=self.depth - 1)]
        return [LateFailure(name='writer')]


def test_unfinished_traversal_is_iterative_and_cycle_safe():
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(LateFailure(name='writer'))
        assert worker._has_unfinished_dependency(CheckChain(depth=1500))
        assert not worker._has_unfinished_dependency(CheckChain(depth=-1))


class DelayedForce(Branch):
    def run(self):
        try:
            target = yield StrictBranch(name='cached', dependency=SlowForced(name='fresh'), rerun=True)
        finally:
            time.sleep(0.6)
        self.dump(target.load())


def test_skipped_writer_does_not_consume_rerun():
    cached = StrictBranch(name='cached', dependency=SlowForced(name='fresh'), strict_check=True)
    cached.dump('stale')
    reader = DelayedForce(name='reader')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(cached)
        assert worker.add(reader)
        assert worker.run()
    assert reader.make_target().load() == 'fresh'
    assert Path('events').read_text().count('cached start') == 1


class SlowPublication(Branch):
    def run(self):
        self.dump('ready')
        self.record('published')
        time.sleep(0.8)


class PolicyInput(Branch):
    def requires(self):
        return SlowPublication(name='writer')


class CachedPair(Branch):
    def requires(self):
        return [PolicyInput(name='same', strict_check=strict) for strict in (False, True)]


class PairReader(Branch):
    def run(self):
        target = yield CachedPair(name='pair', strict_check=True)
        self.dump(target.load())


def test_mixed_policies_wait_for_successful_writer(config_option):
    config_option('gokart_worker', 'max_reschedules', '1')
    PolicyInput(name='same').dump('cached')
    CachedPair(name='pair').dump('cached')
    reader = PairReader(name='reader')
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        writer = SlowPublication(name='writer')
        assert worker.add(writer)
        assert worker._get_work().task_id == writer.task_id
        worker._run_task(writer.task_id)
        deadline = time.monotonic() + 3
        while not Path('events').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert worker.add(reader)
        assert worker.run()
    assert reader.make_target().load() == 'cached'


class DynamicParameter(Branch):
    detached: Branch | None = None
    child: gokart.TaskInstanceParameter[Branch] = gokart.TaskInstanceParameter()
    other: gokart.TaskInstanceParameter[Branch] = gokart.TaskInstanceParameter()

    def run(self):
        if self.name == 'custom':
            yield DynamicRequirements(self.other, custom_complete=lambda _: True)
        target = yield self.detached if self.detached is not None else self.child
        self.dump(target.load())


@pytest.mark.parametrize('workers', [1, 2])
@pytest.mark.parametrize('name', ['original', 'copy', 'custom'])
def test_dynamic_parameter_consumes_only_yielded_reference(workers, name):
    child = Branch(name='fresh', rerun=True)
    other = copy(child)
    parent = DynamicParameter(name=name, child=child, other=other)
    if name == 'copy':
        parent.detached = copy(child)
        assert parent.detached is not child and parent.detached.task_id == child.task_id
    assert parent.child is child
    assert parent.other is other
    assert child is not other and child.task_id == other.task_id
    assert gokart.build(parent, scheduler='native', workers=workers, reset_register=False) == 'fresh'
    assert child.make_target().load() == 'fresh'
    assert child.complete() == (name != 'copy')
    assert child.make_target().exists() == (name != 'copy')
    if name == 'copy':
        other.dump('fresh')
    assert not other.complete()
    assert not other.make_target().exists()
    assert Path('events').read_text().count('fresh start') == 1


class BrokenBatch(Branch):
    def run(self):
        yield [Branch(name='valid'), BrokenWrapper()]


@pytest.mark.parametrize('workers', [1, 2])
def test_broken_wrapper_after_incomplete_dependency(workers):
    with pytest.raises(GokartBuildError) as exc:
        gokart.build(BrokenBatch(name='batch'), scheduler='native', workers=workers, reset_register=False)
    assert exc.value.status == luigi.LuigiStatusCode.SCHEDULING_FAILED
    assert Branch(name='valid').make_target().load() == 'valid'


class DynamicList(Branch):
    children: gokart.ListTaskInstanceParameter[Branch] = gokart.ListTaskInstanceParameter()

    def run(self):
        targets = yield self.children[1:]
        self.dump(','.join(target.load() for target in targets))


@pytest.mark.parametrize('workers', [1, 2])
def test_dynamic_list_consumes_only_yielded_items(workers):
    child = Branch(name='fresh', rerun=True)
    other = copy(child)
    second = Branch(name='second', rerun=True)
    parent = DynamicList(name='list', children=[other, child, second])
    assert parent.children[0] is other and parent.children[1] is child
    assert child is not other and child.task_id == other.task_id
    assert gokart.build(parent, scheduler='native', workers=workers, reset_register=False) == 'fresh,second'
    assert child.complete() and second.complete()
    assert child.make_target().load() == 'fresh'
    assert second.make_target().load() == 'second'
    assert not other.complete()
    assert not other.make_target().exists()


class SelectInput(StrictBranch):
    unused: gokart.TaskInstanceParameter[Branch] = gokart.TaskInstanceParameter()


@pytest.mark.parametrize('workers', [1, 2])
def test_nested_parameter_consumes_only_required_reference(workers):
    child = Branch(name='fresh', rerun=True)
    other = copy(child)
    item = SelectInput(name='item', dependency=child, unused=other, strict_check=True)
    assert item.dependency is child and item.unused is other
    assert child is not other and child.task_id == other.task_id
    parent = DynamicParameter(name='nested', child=item, other=other)
    assert gokart.build(parent, scheduler='native', workers=workers, reset_register=False) == 'fresh'
    assert child.complete()
    assert child.make_target().load() == 'fresh'
    assert not other.complete()
    assert not other.make_target().exists()


@pytest.mark.parametrize('nested', [False, True])
def test_dynamic_parameter_join_and_nested_yield(nested):
    child = SlowForced(name='fresh', rerun=True)
    other = copy(child)
    item = DynamicParameter(name='mid', child=child, other=other) if nested else child
    parent = DynamicParameter(name='outer', child=item, other=other)
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        if not nested:
            writer = SlowForced(name='fresh')
            assert writer is not child and writer.task_id == child.task_id
            assert worker.add(writer)
            assert worker._get_work().task_id == writer.task_id
            worker._run_task(writer.task_id)
        assert worker.add(parent)
        assert worker.run()
    assert parent.make_target().load() == 'fresh'
    assert Path('events').read_text().count('fresh start') == 1
    assert child.complete()
    assert child.make_target().load() == 'fresh'
    assert not other.complete()


class PlainDependency(luigi.Task):
    @property
    def rerun(self):
        raise AssertionError('unexpected rerun lookup')

    def output(self) -> Any:
        return luigi.LocalTarget('plain')

    def run(self):
        Path('plain').touch()


class SerialJoin(Branch):
    def run(self):
        dependency = PlainDependency()
        yield [dependency, dependency]
        self.dump('ready')


def test_serial_join_does_not_inspect_rerun():
    assert gokart.build(SerialJoin(name='serial'), scheduler='native', workers=1, reset_register=False) == 'ready'


class Downstream(Branch):
    parent: gokart.TaskInstanceParameter[DynamicParameter] = gokart.TaskInstanceParameter()

    def requires(self):
        return self.parent

    def run(self):
        assert self.parent.child.complete()
        self.dump(self.parent.child.make_target().load())


def test_dynamic_parameter_consumed_before_downstream_fork():
    child = Branch(name='fresh', rerun=True)
    parent = DynamicParameter(name='reader', child=child, other=copy(child))
    assert build_parallel(Downstream(name='downstream', parent=parent)) == 'fresh'
    assert child.complete()
    assert not parent.other.complete()


def test_parallel_join_does_not_inspect_plain_rerun():
    with Worker(scheduler=NativeScheduler(), worker_processes=2) as worker:
        assert worker.add(PlainDependency())
        writer = worker._get_work().task_id
        assert writer is not None
        worker._run_task(writer)
        deadline = time.monotonic() + 3
        while not Path('plain').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        reader = SerialJoin(name='parallel')
        assert worker.add(reader)
        assert worker._get_work().task_id == reader.task_id
        worker._run_task(reader.task_id)
        worker._running_tasks[reader.task_id].join(timeout=3)
        assert worker.run()
    assert reader.make_target().load() == 'ready'


class CountedRequirements(DynamicRequirements):
    @property
    def paths(self) -> Any:
        with Path('lookups').open('a') as stream:
            print('paths', file=stream)
        return super().paths


class ReadPaths(Branch):
    def run(self):
        child = Branch(name='cached')
        target = yield CountedRequirements(child, custom_complete=(lambda _: True) if self.name == 'custom' else None)
        self.dump(target.load())


@pytest.mark.parametrize('name', ['default', 'custom'])
def test_yield_resolves_paths_once(name):
    Branch(name='cached').dump('ready')
    assert build_parallel(ReadPaths(name=name)) == 'ready'
    assert Path('lookups').read_text().splitlines() == ['paths']


class RepeatedParameter(DynamicParameter):
    def run(self):
        yield self.child
        target = yield self.other
        self.dump(target.load())


def test_completed_yield_syncs_only_consumed_parameters():
    child = Branch(name='fresh', rerun=True)
    other = copy(child)
    untouched = copy(child)
    vars(other)['callback'] = lambda: None
    assert build_parallel(RepeatedParameter(name='reader', child=child, other=other)) == 'fresh'
    assert child.complete() and other.complete()
    assert not untouched.complete()


@pytest.mark.parametrize('pending', [False, True])
def test_completed_parameter_with_unpicklable_state(pending):
    child = Branch(name='cached', rerun=True)
    unused = copy(child)
    assert gokart.build(child, scheduler='native', workers=1, reset_register=False) == 'cached'
    vars(child)['callback'] = lambda: None
    if pending:
        other = Branch(name='fresh', rerun=True)
        assert build_parallel(RepeatedParameter(name='reader', child=child, other=other)) == 'fresh'
        assert other.complete()
        assert other.make_target().load() == 'fresh'
    else:
        assert build_parallel(DynamicParameter(name='reader', child=child, other=unused)) == 'cached'
    assert child.complete()
    assert child.make_target().load() == 'cached'
    assert not unused.complete()


def test_mixed_yield_preserves_original_references():
    cached = Branch(name='cached', rerun=True)
    unused = copy(cached)
    assert gokart.build(cached, scheduler='native', workers=1, reset_register=False) == 'cached'
    pending = Branch(name='fresh', rerun=True)
    parent = DynamicList(name='mixed', children=[unused, cached, pending])
    assert build_parallel(parent) == 'cached,fresh'
    assert cached.complete() and pending.complete()
    assert Path('events').read_text().count('cached start') == 1
    assert not unused.complete()
