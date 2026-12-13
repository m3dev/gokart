from typing import Any

import pytest

import gokart
from gokart.testing.check_if_run_with_empty_data_frame import _test_run_with_empty_data_frame, test_run


class _FailingTask(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise RuntimeError('fail on purpose')


def test_a_failing_original_workflow_raises_an_exception_rather_than_an_assert():
    # Not an assert, which python -O would drop and then go on to report the empty data frame test as passed.
    with pytest.raises(RuntimeError, match='original workflow does not run properly'):
        _test_run_with_empty_data_frame(
            cmdline_args=[f'{__name__}._FailingTask', '--local-scheduler', '--no-lock', '--log-level=CRITICAL'],
            test_run_params=test_run(pandas=True),
        )
