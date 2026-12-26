from collections import Counter
from typing import Literal

import luigi
import pytest

from gokart.build import WorkerSchedulerFactory
from gokart.scheduler.protocol import WorkReply
from gokart.worker import Worker
from test.util import run_pyright


@pytest.mark.parametrize('mode', ['luigi', 'incremental'])
def test_factory(mode: Literal['luigi', 'incremental']):
    factory = WorkerSchedulerFactory(scheduler=mode)
    scheduler = factory.create_local_scheduler()
    with factory.create_worker(scheduler, 1) as worker:
        assert worker.add(luigi.WrapperTask(), False, 0)
        assert worker.run()


def test_pending_without_task_id():
    scheduler = WorkerSchedulerFactory().create_local_scheduler()
    with Worker(scheduler=scheduler, worker_processes=0) as worker:
        worker._add_worker()
        assert 'task_id' not in worker._scheduler.count_pending(worker=worker._id)
        assert worker._get_work().task_id is None
        assert worker._scheduler.ping(worker=worker._id)['rpc_messages'] == []


def test_scheduler_contract():
    errors = run_pyright("""
from luigi.scheduler import Scheduler
from luigi.task import Task
from gokart.build import WorkerSchedulerFactory
from gokart.scheduler.incremental import IncrementalScheduler
from gokart.scheduler.protocol import PingReply, SchedulerProtocol
from gokart.worker import Worker

def check(s: SchedulerProtocol | Scheduler, task: Task) -> bool:
    worker = WorkerSchedulerFactory().create_worker(s, 1)
    with worker:
        return worker.add(task, False, 0) and worker.run()

reply: PingReply = {"rpc_messages": [{"name": "set_worker_processes", "kwargs": {"n": 1}}]}
check(Scheduler(), Task())
check(IncrementalScheduler(), Task())
Worker(scheduler=IncrementalScheduler())
""")
    assert errors == []


def test_scheduler_contract_errors():
    errors = run_pyright("""
from gokart.build import WorkerSchedulerFactory
from gokart.scheduler.incremental import IncrementalScheduler
from gokart.scheduler.protocol import LuigiScheduler, PingReply, SchedulerProtocol, WorkReply
from gokart.worker import Worker

def check(s: SchedulerProtocol):
    s.add_task(worker="w", task_id=1, status="DONE")
    s.get_work(worker="w", host="h", assistant=False, current_tasks=[1])
    Worker(scheduler=s)._add_task(worker="w", task_id="a", status="DONE")
    WorkerSchedulerFactory().create_worker(s, 1).add("invalid")

def incomplete(s: LuigiScheduler):
    WorkerSchedulerFactory().create_worker(s, 1)

Worker(scheduler=object())
missing: WorkReply = {"running_tasks": [], "n_pending_tasks": 0, "n_unique_pending": 0}
missing_name: PingReply = {"rpc_messages": [{"kwargs": {}}]}
missing_kwargs: PingReply = {"rpc_messages": [{"name": "set_worker_processes"}]}
wrong: str = IncrementalScheduler().get_work(worker="w")["n_pending_tasks"]
""")
    diagnostics = Counter((rule, None if rule == 'reportAssignmentType' else parameter) for rule, parameter in errors)
    assert diagnostics == {
        ('reportArgumentType', 'task_id'): 1,
        ('reportArgumentType', 'current_tasks'): 1,
        ('reportCallIssue', 'runnable'): 1,
        ('reportArgumentType', 'task'): 1,
        ('reportArgumentType', 'scheduler'): 2,
        ('reportAssignmentType', None): 4,
    }


def test_incomplete_batch(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr('luigi.notifications.send_error_email', lambda subject, message: None)
    reply: WorkReply = {
        'task_id': None,
        'batch_id': 'batch',
        'batch_task_ids': ['child'],
        'running_tasks': [],
        'n_pending_tasks': 0,
        'n_unique_pending': 0,
    }
    with Worker() as worker:
        assert worker._get_work_task_id(reply) is None
        assert not worker.run_succeeded
