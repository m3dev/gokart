from pathlib import Path
from typing import TypedDict

import luigi
import pandas as pd
import pytest

import gokart
from gokart.in_memory import InMemoryTarget
from gokart.in_memory.repository import acquire_repository, in_memory_scope
from gokart.task import EmptyDumpError


class Outputs(TypedDict):
    count: int
    name: str


class _Pair(gokart.TaskOnKart[Outputs]):
    task_namespace = __name__
    calls = 0

    def output(self):
        self.calls += 1
        return {'count': self.make_target('count.pkl'), 'name': self.make_target('name.pkl')}

    def run(self):
        self.dump({'name': 'sample', 'count': 2})


def test_build_reads_back_both_outputs(tmp_path: Path):
    task = _Pair(workspace_directory=str(tmp_path))
    assert gokart.build(task, reset_register=False) == {'count': 2, 'name': 'sample'}


def test_dump_resolves_output_once(tmp_path: Path):
    task = _Pair(workspace_directory=str(tmp_path))
    task.run()
    assert task.calls == 1


class _Files(gokart.TaskOnKart[dict[str, object]]):
    task_namespace = __name__

    def output(self):
        return {'first': self.make_target('first.pkl'), 'last': self.make_target('last.pkl')}


@pytest.mark.parametrize('values', [{'first': 1}, {'first': 1, 'last': 2, 'extra': 3}])
def test_key_mismatch_writes_nothing(tmp_path: Path, values):
    task = _Files(workspace_directory=str(tmp_path))
    with pytest.raises(ValueError, match='keys'):
        task.dump(values)
    assert not any(target.exists() for target in task.output().values())


def test_nested_output_writes_nothing(tmp_path: Path):
    class Nested(gokart.TaskOnKart[dict[str, int]]):
        def output(self):
            return {'first': self.make_target('first.pkl'), 'last': [self.make_target('last.pkl')]}

    task = Nested(workspace_directory=str(tmp_path))
    with pytest.raises(TypeError, match='last'):
        task.dump({'first': 1, 'last': 2})
    assert not task.make_target('first.pkl').exists()


def test_empty_frame_check_applies_to_each_value(tmp_path: Path):
    task = _Files(workspace_directory=str(tmp_path), fail_on_empty_dump=True)
    with pytest.raises(EmptyDumpError):
        task.dump({'first': 1, 'last': pd.DataFrame()})
    assert not any(target.exists() for target in task.output().values())


def test_dict_as_a_single_value(tmp_path: Path):
    class Single(gokart.TaskOnKart[Outputs]):
        def output(self):
            return self.make_target('single.pkl')

    value: Outputs = {'count': 2, 'name': 'sample'}
    single = Single(workspace_directory=str(tmp_path))
    single.dump(value)
    assert single.output().load() == value
    task = _Files(workspace_directory=str(tmp_path))
    task.dump(value, 'first')
    task.dump(value, task.output()['last'])
    assert all(target.load() == value for target in task.output().values())


def test_custom_labels_on_each_output(gcs_bucket: str):
    from google.cloud import storage  # pyright: ignore[reportMissingTypeStubs]

    task = _Pair(workspace_directory=f'gs://{gcs_bucket}')
    task.dump({'count': 2, 'name': 'sample'}, custom_labels={'owner': 'sample'})
    bucket = storage.Client().bucket(gcs_bucket)
    for target in task.output().values():
        blob = bucket.get_blob(Path(target.path()).name)
        assert blob is not None
        assert blob.metadata is not None
        assert blob.metadata['owner'] == 'sample'


def test_pandas_type_config_applies_to_each_value(tmp_path: Path):
    from gokart.pandas_type_config import PandasTypeConfig, PandasTypeError

    class ColumnTypes(PandasTypeConfig):
        task_namespace = __name__

        @classmethod
        def type_dict(cls):
            return {'count': int}

    task = _Files(workspace_directory=str(tmp_path))
    with pytest.raises(PandasTypeError, match='count'):
        task.dump({'first': 1, 'last': pd.DataFrame({'count': ['two']})})
    assert not any(target.exists() for target in task.output().values())


@pytest.mark.parametrize('values, extra', [({'z': 1, 'a': 2}, "['a', 'z']"), ({'z': 1, 2: 2, 'a': 3}, "['a', 'z', 2]")])
def test_key_error_orders_missing_and_extra_keys(tmp_path: Path, values, extra):
    task = _Files(workspace_directory=str(tmp_path))
    with pytest.raises(ValueError) as error:
        task.dump(values)
    assert str(error.value) == f"dump keys must match output keys: missing=['first', 'last'], extra={extra}"


def test_gcs_labels_are_lazy_and_shared_within_one_dump(gcs_bucket: str):
    from google.cloud import storage  # pyright: ignore[reportMissingTypeStubs]

    serialized: list[str] = []
    upstream = _Pair(workspace_directory=f'gs://{gcs_bucket}')

    class Region(luigi.Parameter):
        def serialize(self, x):
            serialized.append(x)
            return super().serialize(x)

    class MemoryOutput(InMemoryTarget):
        def dump(self, obj, **kwargs):
            assert kwargs['task_params'] is None
            assert kwargs['required_task_outputs'] is None
            super().dump(obj, **kwargs)

    class Mixed(gokart.TaskOnKart[dict[str, int]]):
        task_namespace = __name__
        region: Region = Region()
        include_data = False

        def requires(self):
            return upstream

        def output(self):
            memory = MemoryOutput(f'gs://{gcs_bucket}/memory.pkl')
            log = self.make_target('log/task_log/info.pkl', use_unique_id=False)
            if not self.include_data:
                return {'memory': memory, 'log': log}
            return {
                'a': self.make_target('a.pkl', use_unique_id=False),
                'memory': memory,
                'log': log,
                'b': self.make_target('b.pkl', use_unique_id=False),
            }

    task = Mixed(region='west', workspace_directory=f'gs://{gcs_bucket}')
    with in_memory_scope():
        acquire_repository()
        before = len(serialized)
        for expected in range(3):
            task.include_data = expected > 0
            targets = task.output()
            task.dump(dict.fromkeys(targets, expected))
            assert len(serialized) - before == expected
            assert upstream.calls == expected
            assert targets['memory'].load() == expected
    bucket = storage.Client().bucket(gcs_bucket)
    log = bucket.get_blob('log/task_log/info.pkl')
    assert log is not None and not log.metadata
    for name in ('a.pkl', 'b.pkl'):
        blob = bucket.get_blob(name)
        assert blob is not None and blob.metadata is not None
        assert blob.metadata['region'] == 'west'
        assert '__required_task_outputs' in blob.metadata
