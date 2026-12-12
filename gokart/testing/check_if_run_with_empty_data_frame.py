from __future__ import annotations

import logging
import sys
from typing import Any, cast

import luigi
from luigi.cmdline_parser import CmdlineParser

from gokart.run import run
from gokart.task import TaskOnKart
from gokart.utils import flatten

test_logger = logging.getLogger(__name__)
test_logger.addHandler(logging.StreamHandler())
test_logger.setLevel(logging.INFO)


class test_run(TaskOnKart[Any]):
    pandas: luigi.BoolParameter = luigi.BoolParameter()
    namespace: luigi.OptionalStrParameter = luigi.OptionalStrParameter(
        default=None, description='When task namespace is not defined explicitly, please use "__not_user_specified".'
    )


class _TestStatus:
    def __init__(self, task: TaskOnKart[Any]) -> None:
        self.namespace = task.task_namespace
        self.name = type(task).__name__
        self.task_id = task.make_unique_id()
        self.status = 'OK'
        self.message: Exception | None = None

    def format(self) -> str:
        s = f'status={self.status}; namespace={self.namespace}; name={self.name}; id={self.task_id};'
        if self.message:
            s += f' message={type(self.message)}: {", ".join(map(str, self.message.args))}'
        return s

    def fail(self) -> bool:
        return self.status != 'OK'


def _get_all_tasks(task: TaskOnKart[Any]) -> list[TaskOnKart[Any]]:
    result = [task]
    for o in flatten(task.requires()):
        result.extend(_get_all_tasks(o))
    return result


def _run_with_test_status(task: TaskOnKart[Any]) -> _TestStatus:
    test_message = _TestStatus(task)
    try:
        task.run()
    except Exception as e:
        test_message.status = 'NG'
        test_message.message = e
    return test_message


def _test_run_with_empty_data_frame(cmdline_args: list[str], test_run_params: test_run) -> None:
    from unittest.mock import patch

    try:
        run(cmdline_args=cmdline_args)
    except SystemExit as e:
        if e.code != 0:
            raise RuntimeError(f'original workflow does not run properly. It exited with error code {e}.') from e

    with cast(Any, CmdlineParser).global_instance(cmdline_args) as cp:
        all_tasks = _get_all_tasks(cast(TaskOnKart[Any], cp.get_task_obj()))

    if test_run_params.namespace is not None:
        all_tasks = [t for t in all_tasks if t.task_namespace == test_run_params.namespace]

    def _noop_dump(*args: Any, **kwargs: Any) -> None:
        return None

    with patch.object(TaskOnKart, 'dump', new=_noop_dump):
        test_status_list = [_run_with_test_status(t) for t in all_tasks]

    test_logger.info('gokart test results:\n' + '\n'.join(s.format() for s in test_status_list))
    if any(s.fail() for s in test_status_list):
        sys.exit(1)


def try_to_run_test_for_empty_data_frame(cmdline_args: list[str]) -> None:
    with cast(Any, CmdlineParser).global_instance(cmdline_args):
        test_run_params = test_run()

    if test_run_params.pandas:
        cmdline_args = [a for a in cmdline_args if not a.startswith('--test-run-')]
        _test_run_with_empty_data_frame(cmdline_args=cmdline_args, test_run_params=test_run_params)
        sys.exit(0)
