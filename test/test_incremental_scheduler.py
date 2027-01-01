from __future__ import annotations

import warnings
from copy import copy
from typing import Any

import luigi
import pytest
from luigi.task import externalize
from luigi.task_register import Register

import gokart
from gokart.build import GokartBuildError, WorkerSchedulerFactory
from gokart.scheduler.incremental import IncrementalScheduler

_runs: list[str] = []


class Node(gokart.TaskOnKart[str]):
    task_namespace = __name__
    name: luigi.Parameter = luigi.Parameter()

    @property
    def priority(self):
        return {'missing_output': 20, 'fail_first': 20, 'high': 10, 'other': 5}.get(self.name, 0)

    def requires(self) -> Any:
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


def test_incremental_deprecation():
    with pytest.warns(DeprecationWarning, match=r'incremental.*v3\.0\.0.*native') as caught:
        assert gokart.build(Node(name='leaf'), scheduler='incremental', reset_register=False) == 'leaf'
    assert caught[0].filename == __file__


@pytest.mark.parametrize('options', [{}, {'scheduler': 'luigi'}, {'scheduler': 'native'}])
def test_other_schedulers_do_not_warn(options):
    with warnings.catch_warnings():
        warnings.simplefilter('error', DeprecationWarning)
        assert gokart.build(Node(name='leaf'), reset_register=False, **options) == 'leaf'


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
def test_static_dag(options):
    _runs.clear()
    Node(name='cached').dump('cached')
    assert gokart.build(Node(name='root'), reset_register=False, **options) == 'root'
    assert _runs == ['shared', 'middle', 'high', 'other', 'low', 'root']


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
@pytest.mark.parametrize(('root', 'expected'), [('failed_root', ['other', 'fail']), ('early_failure', ['fail_first', 'other'])])
def test_failure_blocks_only_dependents(options, root, expected):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(Node(name=root), reset_register=False, **options)
    assert error.value.status == luigi.LuigiStatusCode.FAILED
    assert _runs == expected


class Disabled(Node):
    disabled = True


class NeedsDisabled(Node):
    def requires(self):
        return Disabled(name='child')


@pytest.mark.parametrize('root_type', [Disabled, NeedsDisabled])
def test_native_disabled_task_prevents_root_from_running(root_type):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(root_type(name='parent'), scheduler='native', reset_register=False)
    assert error.value.status == luigi.LuigiStatusCode.NOT_RUN
    assert error.value.raised_exceptions == {}
    assert _runs == []


def test_native_only_failed_child_emits_failure():
    failures = []

    @Node.event_handler(luigi.Event.FAILURE)
    def on_failure(task, exception):
        failures.append((task.make_unique_id(), exception))

    try:
        with pytest.raises(GokartBuildError) as error:
            gokart.build(Node(name='blocked'), scheduler='native', reset_register=False)
    finally:
        Node.remove_event_handler(luigi.Event.FAILURE, on_failure)

    child_id = Node(name='fail').make_unique_id()
    assert len(failures) == 1
    assert failures[0][0] == child_id
    assert isinstance(failures[0][1], RuntimeError)
    assert error.value.raised_exceptions == {child_id: [failures[0][1]]}


class Resource(Node):
    def process_resources(self):
        return {'gpu': 1}


class Batched(Node):
    size = luigi.IntParameter(default=1, batch_method=max)


@pytest.mark.parametrize('task_type', [Resource, Batched])
@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_unsupported_task(scheduler, task_type):
    _runs.clear()
    with pytest.raises(ValueError, match=scheduler):
        gokart.build(task_type(name='root'), scheduler=scheduler, reset_register=False)
    assert not _runs


def test_incremental_rejects_multiple_workers():
    with pytest.raises(ValueError, match='incremental'):
        gokart.build(Node(name='root'), scheduler='incremental', workers=2, reset_register=False)


@pytest.mark.parametrize('options', [{'workers': 0}, {'assistant': True}, {'parallel_scheduling': True, 'parallel_scheduling_processes': 1}])
@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_unsupported_options(scheduler, options):
    _runs.clear()
    with pytest.raises(ValueError, match=scheduler):
        gokart.build(Node(name='root'), scheduler=scheduler, reset_register=False, **options)
    assert not _runs


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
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


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
def test_missing_external(options):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(NeedsExternal(), reset_register=False, **options)
    assert error.value.status == luigi.LuigiStatusCode.MISSING_EXT
    assert not _runs


@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_cycle_rejected_before_running(scheduler):
    _runs.clear()
    with pytest.raises(ValueError, match='cycle'):
        gokart.build(Node(name='cycle'), scheduler=scheduler, reset_register=False)
    assert not _runs


class Retry(Node):
    @property
    def retry_count(self) -> Any:
        return 2


@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_retry_policy_rejected(scheduler):
    _runs.clear()
    with pytest.raises(ValueError, match=scheduler):
        gokart.build(Retry(name='retry'), scheduler=scheduler, reset_register=False)
    assert not _runs


def test_reject_remote_scheduler():
    with pytest.raises(ValueError, match='local'):
        WorkerSchedulerFactory(scheduler='incremental').create_remote_scheduler('')


def test_reject_shared_scheduler():
    factory = WorkerSchedulerFactory(scheduler='incremental')
    scheduler = factory.create_local_scheduler()
    with factory.create_worker(scheduler, 1) as first:
        first.add(Node(name='first'))
        with pytest.raises(ValueError, match='one local worker'), factory.create_worker(scheduler, 1) as second:
            second.add(Node(name='second'))


@pytest.mark.parametrize('option', ['force_multiprocessing', 'keep_alive', 'retry_external_tasks'])
@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_worker_config(scheduler, luigi_config, option):
    luigi_config.set('gokart_worker', option, 'true')
    with pytest.raises(ValueError, match=scheduler):
        gokart.build(Node(name='root'), scheduler=scheduler, reset_register=False)


@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_missing_output_does_not_reschedule_or_abort_independent_tasks(scheduler):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(Node(name='incomplete_root'), scheduler=scheduler, reset_register=False)
    assert error.value.status == luigi.LuigiStatusCode.FAILED
    assert _runs == ['no_output', 'other']


class Dynamic(Node):
    @property
    def priority(self):
        return 20 if self.name != 'second' else 15

    def run(self):
        _runs.append(self.name)
        if self.name in ('stalled', 'loop', 'mutual') and _runs.count(self.name) > 3:
            raise AssertionError('Unexpected restart')
        if self.name == 'sequence':
            first = yield Node(name='first_item')
            second = yield Node(name='second_item')
            result = first.load() + second.load()
        elif self.name == 'batch':
            outputs = yield [Node(name=n) for n in ['cached', 'new', 'new']]
            result = ''.join(output.load() for output in outputs)
        elif self.name in ('mutual', 'peer'):
            yield Dynamic(name='peer' if self.name == 'mutual' else 'mutual')
            raise AssertionError
        elif self.name == 'cached_only':
            target = yield Node(name='cached')
            result = target.load()
        elif self.name == 'loop':
            yield self
            raise AssertionError
        else:
            output = yield Node(name={'broken': 'fail', 'stalled': 'no_output', 'promote': 'low'}.get(self.name, 'shared'))
            result = output.load()
        self.dump(result)


class DynamicRoot(Node):
    def requires(self):
        if self.name == 'promote_root':
            return [Node(name='low'), Node(name='other'), Dynamic(name='promote')]
        if self.name == 'stalled_root':
            return [Dynamic(name='stalled'), Node(name='other')]
        if self.name == 'broken_root':
            return [Dynamic(name='broken'), Node(name='other')]
        return [Dynamic(name='single'), Dynamic(name='second')]


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
@pytest.mark.parametrize(
    ('name', 'result', 'order'),
    [
        ('single', 'shared', ['single', 'shared', 'single']),
        ('cached_only', 'cached', ['cached_only']),
        ('sequence', 'first_itemsecond_item', ['sequence', 'first_item', 'sequence', 'second_item', 'sequence']),
        ('batch', 'cachednewnew', ['batch', 'new', 'batch']),
    ],
)
def test_yield(options, name, result, order):
    _runs.clear()
    Node(name='cached').dump('cached')
    assert gokart.build(Dynamic(name=name), reset_register=False, **options) == result
    assert _runs == order


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
@pytest.mark.parametrize(
    ('name', 'order'),
    [
        ('promote_root', ['promote', 'shared', 'low', 'promote', 'other', 'promote_root']),
        ('shared_root', ['single', 'shared', 'single', 'second', 'shared_root']),
    ],
)
def test_yield_shared_and_queued(options, name, order):
    _runs.clear()
    assert gokart.build(DynamicRoot(name=name), reset_register=False, **options) == name
    assert _runs == order


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
def test_yield_failure(options):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(DynamicRoot(name='broken_root'), reset_register=False, **options)
    assert error.value.status == luigi.LuigiStatusCode.FAILED
    assert _runs == ['broken', 'fail', 'other']


class Recomputed(Node):
    def complete(self):
        return _runs.count(self.name) >= _runs.count('invalidate') + 1


class RepeatedYield(Node):
    def run(self):
        _runs.append('parent')
        child = Recomputed(name='child')
        if self.name == 'refresh_first' and _runs.count('parent') == 2:
            _runs.append('invalidate')
        target = yield child
        for step in range(1, 3):
            if step > _runs.count('invalidate'):
                _runs.append('invalidate')
            target = yield child
        self.dump(target.load())


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
def test_recompute_same_id_at_later_yields(luigi_config, options):
    luigi_config.set('scheduler', 'stable_done_cooldown_secs', '0')
    _runs.clear()
    assert gokart.build(RepeatedYield(name='repeat'), reset_register=False, **options) == 'child'
    assert _runs.count('child') == 3
    assert _runs.count('parent') == 4


@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_recompute_same_id_after_invalidation_at_first_yield(scheduler):
    _runs.clear()
    assert gokart.build(RepeatedYield(name='refresh_first'), scheduler=scheduler, reset_register=False) == 'child'
    assert _runs.count('child') == 3


@pytest.mark.parametrize('limit', [0, 1])
@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_stalled_yield_fails_parent_and_continues_independent_branch(scheduler, luigi_config, limit):
    luigi_config.set('gokart_worker', 'max_reschedules', str(limit))
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(DynamicRoot(name='stalled_root'), scheduler=scheduler, reset_register=False)
    assert error.value.status == luigi.LuigiStatusCode.FAILED
    failures = error.value.raised_exceptions[Dynamic(name='stalled').make_unique_id()]
    assert len(failures) == 1
    assert 'no progress' in str(failures[0])
    assert _runs.count('no_output') == limit + 1
    assert 'stalled_root' not in _runs
    assert _runs[-1] == 'other'


@pytest.mark.parametrize('name', ['loop', 'mutual'])
@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_invalid_yield_stops(scheduler, name):
    _runs.clear()
    with pytest.raises(ValueError, match='cycle'):
        gokart.build(Dynamic(name=name), scheduler=scheduler, reset_register=False)
    assert _runs.count(name) <= 2


class Refreshable(Node):
    def requires(self):
        return Node(name='refresh_input')

    def complete(self):
        return 'refresh' not in _runs or super().complete()


class ViaChild(Node):
    def requires(self):
        return Refreshable(name='refreshable')


class RefreshRoot(Node):
    def requires(self):
        return Refreshable(name='refreshable')

    def run(self):
        _runs.append('refresh')
        target = yield self.requires() if self.name == 'direct' else ViaChild(name='indirect')
        self.dump(target.load())


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
@pytest.mark.parametrize(('name', 'expected'), [('direct', 'refreshable'), ('via_child', 'indirect')])
def test_recheck_completed_dependency(luigi_config, options, name, expected):
    luigi_config.set('scheduler', 'stable_done_cooldown_secs', '0')
    _runs.clear()
    assert gokart.build(RefreshRoot(name=name), reset_register=False, **options) == expected
    assert _runs.count('refreshable') == 1


def test_shared_chain_registration_scales_linearly():
    def count_hashes(size):
        calls = 0

        class TaskId(str):
            def __hash__(self):
                nonlocal calls
                calls += 1
                return super().__hash__()

        scheduler = IncrementalScheduler()
        ids = [TaskId(str(i)) for i in range(size)]
        scheduler.add_task(task_id='root', worker='worker', deps=ids)
        for i, task_id in enumerate(ids):
            scheduler.add_task(task_id=task_id, worker='worker', deps=ids[max(0, i - 1) : i])
        assert scheduler.get_work(worker='worker')['task_id'] == ids[0]
        return calls

    assert count_hashes(256) < 3 * count_hashes(128)


class LateInput(luigi.ExternalTask):
    def complete(self):
        return 'publish' in _runs


class Consumer(Node):
    def requires(self):
        return LateInput()


class Publisher(Node):
    def run(self):
        _runs.append('publish')
        yield [LateInput(), Node(name='new')]
        self.dump('published')


class ExternalRoot(Node):
    def requires(self):
        return [Consumer(name='consumer'), Publisher(name='publisher')]


@pytest.mark.parametrize('options', [{}, {'scheduler': 'incremental'}, {'scheduler': 'native'}])
def test_yield_rechecks_external_input(options):
    _runs.clear()
    assert gokart.build(ExternalRoot(name='external_root'), reset_register=False, **options) == 'external_root'
    assert _runs.count('consumer') == 1


def test_stale_ready_parent_waits_for_reopened_dependency():
    scheduler = IncrementalScheduler()
    scheduler.add_task(worker='worker', task_id='child', status='DONE', runnable=False)
    scheduler.add_task(worker='worker', task_id='parent', deps=['child'], priority=10)
    scheduler.add_task(worker='worker', task_id='child', deps=['leaf'])
    scheduler.add_task(worker='worker', task_id='leaf')
    for expected in ['leaf', 'child', 'parent']:
        assert scheduler.get_work(worker='worker')['task_id'] == expected
        scheduler.add_task(worker='worker', task_id=expected, status='DONE', runnable=None)
    assert scheduler.get_work(worker='worker')['task_id'] is None


def test_replaced_dependency_cannot_block_or_reopen_parent():
    scheduler = IncrementalScheduler()
    scheduler.add_task(worker='worker', task_id='child', status='DONE', runnable=False)
    scheduler.add_task(worker='worker', task_id='parent', deps=['child'])
    scheduler.add_task(worker='worker', task_id='parent', deps=[])
    assert scheduler.get_work(worker='worker')['task_id'] == 'parent'
    scheduler.add_task(worker='worker', task_id='parent', status='DONE', runnable=None)
    scheduler.add_task(worker='worker', task_id='child', deps=['leaf'])
    scheduler.add_task(worker='worker', task_id='leaf')
    assert scheduler.get_work(worker='worker')['task_id'] == 'leaf'


class YieldedChild(Node):
    payload = 'original'

    def run(self):
        self.dump(self.payload)


class YieldsInstance(Node):
    def run(self):
        child = copy(YieldedChild(name='child'))
        child.payload = 'yielded'
        target = yield child
        self.dump(target.load())


def test_native_runs_the_yielded_instance():
    assert gokart.build(YieldsInstance(name='parent'), scheduler='native', reset_register=False) == 'yielded'


class Nested(Node):
    def run(self):
        target = yield Dynamic(name='sequence')
        self.dump(target.load())


def test_native_nested_yield():
    registered = Register._reg
    try:
        assert gokart.build(Nested(name='nested'), scheduler='native') == 'first_itemsecond_item'
    finally:
        Register._reg = registered


@pytest.mark.parametrize('option', ['workers', 'assistant', 'parallel_scheduling'])
def test_native_core_config(luigi_config, option):
    luigi_config.set('core', option, '2' if option == 'workers' else 'true')
    with pytest.raises(ValueError, match='native'):
        gokart.build(Node(name='root'), scheduler='native', reset_register=False)


@pytest.mark.parametrize('options', [{'scheduler_url': 'remote'}, {'local_scheduler': False}, {'parallel_scheduling_processes': 2}, {'unknown': True}])
def test_native_rejects_unused_options(options):
    with pytest.raises(ValueError, match='native'):
        gokart.build(Node(name='unused'), scheduler='native', reset_register=False, **options)


@pytest.mark.parametrize(('option', 'value'), [('cache_task_completion', 'true'), ('task_limit', '1'), ('timeout', '1'), ('task_process_context', 'context')])
def test_native_rejects_worker_options(luigi_config, option, value):
    luigi_config.set('gokart_worker', option, value)
    with pytest.raises(ValueError, match='native'):
        gokart.build(Node(name='unused'), scheduler='native', reset_register=False)


def test_native_rejects_remote_config(luigi_config):
    luigi_config.set('core', 'scheduler_url', 'remote')
    with pytest.raises(ValueError, match='native'):
        gokart.build(Node(name='unused'), scheduler='native', reset_register=False)


class BrokenCheck(Node):
    def complete(self):
        raise RuntimeError('cannot check')


class MixedFailure(Node):
    def requires(self):
        return [BrokenCheck(name='broken'), Node(name='fail'), Node(name='other')]


@pytest.mark.parametrize(('root', 'status'), [(BrokenCheck(name='broken'), 'SCHEDULING_FAILED'), (MixedFailure(name='mixed'), 'FAILED_AND_SCHEDULING_FAILED')])
def test_native_scheduling_failure(root, status):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(root, scheduler='native', reset_register=False)
    assert error.value.status is not None and error.value.status.name == status
    if isinstance(root, MixedFailure):
        assert sorted(_runs) == ['fail', 'other']
        assert isinstance(error.value.raised_exceptions[Node(name='fail').make_unique_id()][0], RuntimeError)
    else:
        assert not error.value.raised_exceptions


def test_native_cleanup():
    def handlers():
        return set(gokart.TaskOnKart._event_callbacks.get(gokart.TaskOnKart, {}).get(luigi.Event.FAILURE, set()))

    before = handlers()
    assert gokart.build(Node(name='first'), scheduler='native', workers=1, return_value=False, reset_register=False) is None
    with pytest.raises(GokartBuildError) as error:
        gokart.build(Node(name='fail'), scheduler='native', reset_register=False)
    with pytest.raises(ValueError, match='cycle'):
        gokart.build(Node(name='cycle'), scheduler='native', reset_register=False)
    with pytest.raises(ValueError, match='native'):
        gokart.build(Node(name='other'), scheduler='native', reset_register=False, workers=0)
    assert handlers() == before
    assert gokart.build(Node(name='last'), scheduler='native', reset_register=False) == 'last'
    assert len(error.value.raised_exceptions[Node(name='fail').make_unique_id()]) == 1


class NegativePriority(Node):
    @property
    def priority(self):
        return {'parent': -3, 'later': -2, 'earlier': -1}[self.name]

    def requires(self):
        return [NegativePriority(name='later'), NegativePriority(name='earlier')] if self.name == 'parent' else []


@pytest.mark.parametrize('scheduler', ['incremental', 'native'])
def test_negative_priority(scheduler):
    _runs.clear()
    gokart.build(NegativePriority(name='parent'), scheduler=scheduler, reset_register=False)
    assert _runs == ['earlier', 'later', 'parent']


class Producer(Node):
    @property
    def priority(self):
        return 10 if self.name == 'write_then_fail' else 0

    def run(self):
        self.dump('output')
        raise RuntimeError('failed after writing')


class ExternalConsumer(Node):
    @property
    def priority(self):
        return 5

    def run(self):
        yield [externalize(Producer(name=self.name)), Node(name='new')]
        self.dump('consumed')


class ExternalizedRoot(Node):
    def requires(self):
        return [Producer(name=self.name), ExternalConsumer(name=self.name)]


@pytest.mark.parametrize(('name', 'expected'), [('write_then_fail', luigi.LuigiStatusCode.FAILED), ('queued', luigi.LuigiStatusCode.MISSING_EXT)])
def test_native_externalized_producer(name, expected):
    _runs.clear()
    with pytest.raises(GokartBuildError) as error:
        gokart.build(ExternalizedRoot(name=name), scheduler='native', reset_register=False)
    assert error.value.status == expected
    assert name not in _runs
    if name == 'write_then_fail':
        assert str(error.value.raised_exceptions[Producer(name=name).make_unique_id()][0]) == 'failed after writing'
    else:
        assert not error.value.raised_exceptions
