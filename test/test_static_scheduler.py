from __future__ import annotations

from typing import Any

import luigi
import pytest

import gokart
from gokart.build import GokartBuildError, WorkerSchedulerFactory

_runs: list[str] = []


class Node(gokart.TaskOnKart[str]):
    task_namespace = __name__
    name: luigi.Parameter = luigi.Parameter()

    @property
    def priority(self):
        return {'missing_output': 20, 'fail_first': 20, 'high': 10, 'other': 5}.get(self.name, 0)

    def requires(self):
        edges = {
            'root': ['low', 'other', 'high', 'cached'],
            'low': ['shared'],
            'high': ['middle'],
            'middle': ['shared', 'shared'],
            'failed_root': ['blocked', 'other'],
            'blocked': ['fail'],
            'early_failure': ['blocked_first', 'other'],
            'blocked_first': ['fail_first'],
            'incomplete_root': ['missing_output', 'other'],
            'missing_output': ['no_output'],
            'cycle': ['cycle', 'other'],
        }
        return [Node(name=n) for n in edges.get(self.name, [])]

    def run(self) -> Any:
        _runs.append(self.name)
        if self.name in ('fail', 'fail_first'):
            raise RuntimeError('failed')
        if self.name != 'no_output':
            self.dump(self.name)


@pytest.mark.parametrize('options', [{}, {'scheduler': 'static'}])
def test_static_dag(options):
    _runs.clear()
    Node(name='cached').dump('cached')
    assert gokart.build(Node(name='root'), reset_register=False, **options) == 'root'
    assert _runs == ['shared', 'middle', 'high', 'other', 'low', 'root']


@pytest.mark.parametrize('options', [{}, {'scheduler': 'static'}])
@pytest.mark.parametrize(('root', 'expected'), [('failed_root', ['other', 'fail']), ('early_failure', ['fail_first', 'other'])])
def test_failure_blocks_only_dependents(options, root, expected):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(Node(name=root), reset_register=False, **options)
    assert error.value.status == luigi.LuigiStatusCode.FAILED
    assert _runs == expected


class Dynamic(Node):
    def run(self):
        _runs.append(self.name)
        yield Node(name='dynamic')


class ReturnsGenerator(Node):
    def run(self):
        return Dynamic(name='wrapped').run()


class Resource(Node):
    def process_resources(self):
        return {'gpu': 1}


class Batched(Node):
    size = luigi.IntParameter(default=1, batch_method=max)


@pytest.mark.parametrize('task_type', [Dynamic, Resource, Batched])
def test_unsupported_task(task_type):
    _runs.clear()
    with pytest.raises(ValueError, match='static'):
        gokart.build(task_type(name='root'), scheduler='static', reset_register=False)
    assert not _runs


def test_generator_returned_by_regular_method():
    _runs.clear()
    with pytest.raises(GokartBuildError, match='ReturnsGenerator'):
        gokart.build(ReturnsGenerator(name='wrapped'), scheduler='static', reset_register=False)
    assert not _runs


@pytest.mark.parametrize('options', [{'workers': 2}, {'workers': 0}, {'assistant': True}, {'parallel_scheduling': True, 'parallel_scheduling_processes': 1}])
def test_unsupported_options(options):
    _runs.clear()
    with pytest.raises(ValueError, match='static'):
        gokart.build(Node(name='root'), scheduler='static', reset_register=False, **options)
    assert not _runs


@pytest.mark.parametrize('options', [{}, {'scheduler': 'static'}])
def test_completed_root(options):
    _runs.clear()
    root = Node(name='root')
    root.dump('existing')
    assert gokart.build(root, reset_register=False, **options) == 'existing'
    assert not _runs


class Missing(luigi.ExternalTask):
    def complete(self):
        return False


class NeedsExternal(gokart.TaskOnKart[str]):
    def requires(self) -> Any:
        return Missing()

    def run(self):
        _runs.append('external')


@pytest.mark.parametrize('options', [{}, {'scheduler': 'static'}])
def test_missing_external(options):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(NeedsExternal(), reset_register=False, **options)
    assert error.value.status == luigi.LuigiStatusCode.MISSING_EXT
    assert not _runs


def test_cycle_rejected_before_running():
    _runs.clear()
    with pytest.raises(ValueError, match='cycle'):
        gokart.build(Node(name='cycle'), scheduler='static', reset_register=False)
    assert not _runs


class Retry(Node):
    @property
    def retry_count(self) -> Any:
        return 2


def test_retry_policy_rejected():
    _runs.clear()
    with pytest.raises(ValueError, match='static'):
        gokart.build(Retry(name='retry'), scheduler='static', reset_register=False)
    assert not _runs


def test_reject_remote_scheduler():
    with pytest.raises(ValueError, match='local'):
        WorkerSchedulerFactory(scheduler='static').create_remote_scheduler('')


def test_reject_shared_scheduler():
    factory = WorkerSchedulerFactory(scheduler='static')
    scheduler = factory.create_local_scheduler()
    with factory.create_worker(scheduler, 1) as first:
        first.add(Node(name='first'))
        with pytest.raises(ValueError, match='one local worker'), factory.create_worker(scheduler, 1) as second:
            second.add(Node(name='second'))


@pytest.mark.parametrize('option', ['force_multiprocessing', 'keep_alive', 'retry_external_tasks'])
def test_worker_config(luigi_config, option):
    luigi_config.set('gokart_worker', option, 'true')
    with pytest.raises(ValueError, match='static'):
        gokart.build(Node(name='root'), scheduler='static', reset_register=False)


def test_missing_output_does_not_reschedule_or_abort_independent_tasks():
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(Node(name='incomplete_root'), scheduler='static', reset_register=False)
    assert error.value.status == luigi.LuigiStatusCode.FAILED
    assert _runs == ['no_output', 'other']
