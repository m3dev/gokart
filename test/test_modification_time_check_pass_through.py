import os
from pathlib import Path
from typing import cast

import luigi

import gokart
from gokart.target import TargetOnKart

_runs: list[str] = []


class _Up(gokart.TaskOnKart[str]):
    task_namespace = __name__
    name: luigi.Parameter[str] = luigi.Parameter()

    def run(self):
        self.dump(self.name)


class _PassThrough(gokart.TaskOnKart[str]):
    """Returns one of its inputs as its output and writes nothing, like `def output(self): return self.input()['a']`."""

    task_namespace = __name__

    def requires(self):
        workspace = self.workspace_directory
        return {'a': _Up(name='a', workspace_directory=workspace), 'b': _Up(name='b', workspace_directory=workspace)}

    def output(self):
        return self.input()['a']  # pyright: ignore[reportIndexIssue, reportCallIssue, reportArgumentType]

    def run(self):
        _runs.append('pass_through')


class _Down(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def requires(self):
        return _PassThrough(workspace_directory=self.workspace_directory, modification_time_check=True)

    def run(self):
        _runs.append('down')
        self.dump('down')


def test_pass_through_task_is_complete_and_does_not_break_downstream(tmp_path: Path) -> None:
    _runs.clear()
    workspace = str(tmp_path)
    a = _Up(name='a', workspace_directory=workspace)
    b = _Up(name='b', workspace_directory=workspace)
    gokart.build(a, reset_register=False, return_value=False)
    gokart.build(b, reset_register=False, return_value=False)
    # b is newer than a, which the pass-through task returns as its output
    os.utime(cast(TargetOnKart, a.output()).path(), (1_000, 1_000))
    os.utime(cast(TargetOnKart, b.output()).path(), (2_000, 2_000))

    pass_through = _PassThrough(workspace_directory=workspace, modification_time_check=True)
    assert pass_through.complete()

    gokart.build(_Down(workspace_directory=workspace), reset_register=False, return_value=False)
    assert _runs == ['down']
