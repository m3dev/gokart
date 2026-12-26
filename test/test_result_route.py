from __future__ import annotations

import os
import time
from typing import Any

import luigi
import pytest

import gokart
from gokart.scheduler.incremental import IncrementalScheduler
from gokart.worker import Worker, gokart_worker


class PidTask(gokart.TaskOnKart[int]):
    task_namespace = __name__
    index: luigi.IntParameter = luigi.IntParameter()

    def output(self):
        return self.make_target()

    def run(self):
        self.dump(os.getpid())


class TimedPid(PidTask):
    worker_timeout = 20


def start(worker: Worker) -> PidTask:
    task_id = worker._get_work().task_id
    assert task_id is not None
    worker._run_task(task_id)
    task = worker._scheduled_tasks[task_id]
    assert isinstance(task, PidTask)
    return task


def drain(worker: Worker):
    deadline = time.monotonic() + 10
    while worker._running_tasks:
        assert time.monotonic() < deadline, list(worker._running_tasks)
        worker._handle_next_task()
    assert worker._local_results.empty()
    assert worker.run_succeeded


@pytest.mark.parametrize('incremental', [False, True])
def test_local_result(incremental):
    with Worker(scheduler=IncrementalScheduler() if incremental else None) as w:
        assert w.add(PidTask(index=0))
        w._add_worker()
        task = start(w)
        assert not w._local_results.empty()
        assert not w._running_tasks[task.task_id].use_multiprocessing
        drain(w)
        assert task.output().load() == os.getpid()


@pytest.mark.parametrize('reason', ['forced', 'timeout', 'task_timeout', 'after_add'])
def test_process_route(reason):
    config = gokart_worker(force_multiprocessing=reason == 'forced', timeout=20 if reason == 'timeout' else 0)
    with Worker(config=config) as w:
        assert w.add((TimedPid if reason == 'task_timeout' else PidTask)(index=0))
        if reason == 'after_add':
            w.set_worker_processes(2)
        w._add_worker()
        task = start(w)
        assert w._running_tasks[task.task_id].use_multiprocessing
        assert w._local_results.empty()
        drain(w)
        assert task.output().load() != os.getpid()


@pytest.mark.parametrize('first', [1, 2])
def test_change_with_uncollected_result(first):
    with Worker(worker_processes=first) as w:
        for i in range(3):
            assert w.add(PidTask(index=i))
        w._add_worker()
        one = start(w)
        w.set_worker_processes(3 - first)
        two = start(w)
        assert w._local_results.empty() == (first == 2)
        drain(w)
        assert (one.output().load() == os.getpid()) == (first == 1)
        assert (two.output().load() == os.getpid()) == (first == 2)
        w.set_worker_processes(1)
        three = start(w)
        assert not w._local_results.empty()
        drain(w)
        assert three.output().load() == os.getpid()


class YieldPid(PidTask):
    def run(self) -> Any:
        result = yield PidTask(index=self.index + 1)
        self.dump(result.load())


@pytest.mark.parametrize('incremental', [False, True])
def test_reuse_after_yield(incremental):
    with Worker(scheduler=IncrementalScheduler() if incremental else None) as w:
        root = YieldPid(index=10)
        child = PidTask(index=11)
        assert w.add(root)
        w._add_worker()
        for expected, status in [(root, 'PENDING'), (child, 'DONE'), (root, 'DONE')]:
            assert start(w) == expected
            assert not w._local_results.empty()
            drain(w)
            assert w._add_task_history[-1][:2] == (expected, status)
        assert w._get_work().task_id is None
        assert root.output().load() == os.getpid()
