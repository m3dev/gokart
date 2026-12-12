from __future__ import annotations

from pathlib import Path

import pytest

import gokart


class _LoggedTask(gokart.TaskOnKart[str]):
    def run(self):
        self.dump('done')


@pytest.mark.parametrize(
    ('kind', 'extension'),
    [('task_log', 'pkl'), ('random_seed', 'pkl'), ('task_params', 'pkl'), ('processing_time', 'pkl'), ('module_versions', 'txt')],
)
def test_build_dumps_each_kind_under_the_log_directory(tmp_path: Path, kind: str, extension: str) -> None:
    task = _LoggedTask(workspace_directory=str(tmp_path))
    gokart.build(task, reset_register=False)

    assert [f.name for f in (tmp_path / 'log' / kind).glob('*')] == [f'_LoggedTask_{task.make_unique_id()}.{extension}']


def test_getters_read_back_the_dumped_logs(tmp_path: Path) -> None:
    task = _LoggedTask(workspace_directory=str(tmp_path))
    gokart.build(task, reset_register=False)

    fresh = _LoggedTask(workspace_directory=str(tmp_path))
    assert [Path(p).name for p in fresh.get_task_log()['file_path']] == [f'_LoggedTask_{task.make_unique_id()}.pkl']
    assert fresh.get_task_params() == task.to_str_params(only_significant=True)
    assert fresh.get_processing_time() != 'unknown'


def test_getters_return_defaults_before_anything_is_dumped(tmp_path: Path) -> None:
    task = _LoggedTask(workspace_directory=str(tmp_path))

    assert task.get_task_log() == {}
    assert task.get_task_params() == {}
    assert task.get_processing_time() == 'unknown'


def test_get_task_log_prefers_the_in_memory_task_log(tmp_path: Path) -> None:
    task = _LoggedTask(workspace_directory=str(tmp_path))
    task.task_log['key'] = 'value'

    assert task.get_task_log() == {'key': 'value'}


def test_nothing_is_dumped_when_supplementary_log_files_are_disabled(tmp_path: Path) -> None:
    task = _LoggedTask(workspace_directory=str(tmp_path), should_dump_supplementary_log_files=False)
    gokart.build(task, reset_register=False)

    assert not (tmp_path / 'log').exists()
