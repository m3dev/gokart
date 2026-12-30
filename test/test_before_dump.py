from collections.abc import Iterator
from pathlib import Path
from typing import Any

import luigi
import pandas as pd
import pytest
from luigi.task_register import Register

import gokart
from gokart.errors import EmptyDumpError, PandasTypeError
from gokart.task import _dump_validators
from gokart.worker import Worker


@pytest.fixture(autouse=True)
def isolate() -> Iterator[None]:
    saved = _dump_validators.copy()
    tasks = Register._reg.copy()
    namespaces = Register._default_namespace_dict.copy()
    try:
        yield
    finally:
        _dump_validators.clear()
        _dump_validators.update(saved)
        Register._reg = tasks
        Register._default_namespace_dict = namespaces


class Sales(gokart.TaskOnKart[Any]):
    task_namespace = 'sales'


class Single(Sales):
    def output(self):
        return self.make_target('single.pkl')


class Pair(Sales):
    calls = 0

    def output(self):
        self.calls += 1
        return {key: self.make_target(f'{key}.pkl') for key in ('a', 'b')}


def reject(task: gokart.TaskOnKart[Any], value: object) -> None:
    raise ValueError('rejected')


@pytest.mark.parametrize('kind', ['single', 'key', 'target'])
def test_failure_writes_nothing(kind):
    gokart.before_dump(namespace='sales')(reject)
    task = Single() if kind == 'single' else Pair()
    with pytest.raises(ValueError, match='rejected'):
        if kind == 'single':
            task.dump(1)
        elif kind == 'key':
            task.dump(1, 'a')
        else:
            task.dump(1, task.make_target('log/task_log/data.pkl'))
    assert not list(Path.cwd().rglob('*.pkl'))


def test_direct_target_dump_bypasses_task_validation():
    gokart.before_dump()(reject)
    task = Single()
    target = task.output()
    with pytest.raises(ValueError, match='rejected'):
        task.dump(1, target)
    assert not target.exists()

    target.dump(1)
    assert target.load() == 1


@pytest.mark.parametrize('global_first', [True, False])
@pytest.mark.parametrize('failure', ['global', 'sales'])
def test_batch_checks_values_once_in_output_order_before_writing(global_first: bool, failure: str):
    seen = []

    def check_all(task: gokart.TaskOnKart[Any], value: object) -> None:
        seen.append(('global', task, value))
        if value == 2 and failure == 'global':
            raise ValueError('global')

    def check_sales(task: gokart.TaskOnKart[Any], value: object) -> None:
        seen.append(('sales', task, value))
        if value == 2 and failure == 'sales':
            raise ValueError('sales')

    registrations = [(gokart.before_dump(), check_all), (gokart.before_dump(namespace='sales'), check_sales)]
    for register, validator in registrations if global_first else reversed(registrations):
        register(validator)

    pair = Pair()
    with pytest.raises(ValueError, match='keys'):
        pair.dump({'a': 1})
    assert not seen
    pair.calls = 0
    with pytest.raises(ValueError, match=failure):
        pair.dump({'b': 2, 'a': 1})
    assert pair.calls == 1
    expected = [('global', pair, 1), ('sales', pair, 1), ('global', pair, 2)]
    if failure == 'sales':
        expected.append(('sales', pair, 2))
    assert seen == expected
    assert not any(t.exists() for t in pair.output().values())


def test_registration_identity_and_exact_match():
    seen = []

    class Recorder:
        def __call__(self, owner: gokart.TaskOnKart[Any], data: object) -> None:
            seen.append(data)

    validator: gokart.DumpValidator = Recorder()
    register = gokart.before_dump(namespace='sales')
    assert register(validator) is register(validator) is validator
    with pytest.raises(ValueError, match='sales'):
        register(Recorder())

    class Other(Single):
        task_namespace = 'sales.eu'

    Other().dump(0)
    Single().dump({'a': 1})
    Pair().dump(2, 'a')
    Pair().dump(3, Pair().output()['b'])
    assert seen == [{'a': 1}, 2, 3]


def test_resolved_namespace():
    class Resolved(Single):
        @classmethod
        def get_task_namespace(cls):
            return 'resolved'

    gokart.before_dump(namespace='resolved')(reject)
    with pytest.raises(ValueError, match='rejected'):
        Resolved().dump(1)


@pytest.mark.parametrize('automatic', [False, True])
def test_implicit_namespace(automatic: bool):
    if automatic:
        luigi.auto_namespace(scope=__name__)
    else:
        luigi.namespace('sales', scope=__name__)

    class Implicit(gokart.TaskOnKart[int]):
        pass

    gokart.before_dump(namespace=__name__ if automatic else 'sales')(reject)
    with pytest.raises(ValueError, match='rejected'):
        Implicit().dump(1)


def test_global_and_namespace_registrations_are_independent():
    seen = []

    @gokart.before_dump()
    def check(task: gokart.TaskOnKart[Any], value: object) -> None:
        seen.append(value)

    assert gokart.before_dump()(check) is check
    with pytest.raises(ValueError):
        gokart.before_dump()(reject)
    gokart.before_dump(namespace='sales')(check)
    Single().dump(1)
    assert seen == [1, 1]


def test_none_and_empty_share_registration():
    class Unnamed(gokart.TaskOnKart[int]):
        pass

    seen = []

    @gokart.before_dump()
    def check(task: gokart.TaskOnKart[Any], value: object) -> None:
        seen.append(value)

    gokart.before_dump(namespace=None)(reject)
    assert gokart.before_dump(namespace='')(reject) is reject
    with pytest.raises(ValueError):
        gokart.before_dump(namespace='')(check)
    Single().dump(0)
    with pytest.raises(ValueError, match='rejected'):
        Unnamed().dump(1)
    assert seen == [0, 1]


def test_existing_checks_run_before_validator():
    class Schema(gokart.PandasTypeConfig):
        task_namespace = 'sales'

        @classmethod
        def type_dict(cls):
            return {'count': int}

    gokart.before_dump()(reject)
    gokart.before_dump(namespace='sales')(reject)
    pair = Pair(fail_on_empty_dump=True)
    with pytest.raises(PandasTypeError):
        pair.dump({'a': 1, 'b': pd.DataFrame({'count': ['bad']})})
    with pytest.raises(EmptyDumpError):
        pair.dump({'a': 1, 'b': pd.DataFrame()})
    with pytest.raises(ValueError, match='rejected'):
        pair.dump({'a': 1, 'b': pd.DataFrame({'count': [1]})})
    assert not any(t.exists() for t in pair.output().values())


def test_builds_keep_registration_and_log_dumps_still_reach_override(tmp_path: Path):
    seen = []
    dumps = []

    class Job(Single):
        def run(self):
            self.dump(42)

        def dump(self, obj, target=None, custom_labels=None):
            dumps.append(obj)
            super().dump(obj, target, custom_labels)

    @gokart.before_dump()
    @gokart.before_dump(namespace='sales')
    def check(task: gokart.TaskOnKart[Any], value: object) -> None:
        seen.append(value)

    for name in ('one', 'two'):
        root = tmp_path / name
        job = Job(workspace_directory=str(root), should_dump_supplementary_log_files=True)
        assert gokart.build(job) == 42
        assert {p.parent.name for p in (root / 'log').glob('*/*')} == {'module_versions', 'random_seed', 'task_params', 'processing_time', 'task_log'}
    assert seen == [42, 42, 42, 42]
    assert len(dumps) == 12


def test_override_can_dump_an_empty_batch_during_log_write():
    class Empty(gokart.TaskOnKart[dict[str, object]]):
        task_namespace = 'sales'

        def output(self) -> dict[str, Any]:
            return {}

        def dump(self, obj, target=None, custom_labels=None):
            if target is not None:
                self.dump({})
            super().dump(obj, target, custom_labels)

    gokart.before_dump(namespace='sales')(reject)
    task = Empty(should_dump_supplementary_log_files=True)
    task._dump_task_params()
    assert task._get_task_params_target().exists()


class WriteSale(Single):
    value: luigi.IntParameter = luigi.IntParameter()

    def run(self):
        self.dump(self.value)


@pytest.mark.parametrize('options', [{}, {'namespace': 'sales'}])
def test_parallel_worker_applies_parent_validator_before_saving(options: dict[str, str]):
    @gokart.before_dump(**options)
    def validate(task: gokart.TaskOnKart[Any], value: object) -> None:
        if isinstance(value, int) and value < 0:
            raise ValueError('negative sale')

    invalid = WriteSale(value=-1)
    valid = WriteSale(value=2)
    failures: list[tuple[luigi.Task, BaseException]] = []
    with Worker(worker_processes=2, on_child_process_failure=lambda task, error: failures.append((task, error))) as worker:
        assert worker.add(invalid)
        assert worker.add(valid)
        success = worker.run()

    assert valid.output().load() == 2
    assert not invalid.output().exists()
    assert not success
    ((failed, error),) = failures
    assert failed is invalid
    assert isinstance(error, ValueError)
    assert str(error) == 'negative sale'
