from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

from gokart._pandas import import_pandas
from gokart.target import make_target
from gokart.task import TaskOnKart
from gokart.tree.task_info_formatter import format_task_info_tree, make_task_info_tree, make_tree_info_table_list

if TYPE_CHECKING:
    import pandas as pd


def make_task_info_as_tree_str(task: TaskOnKart[Any], details: bool = False, abbr: bool = True, ignore_task_names: list[str] | None = None) -> str:
    """
    Return a string representation of the tasks, their statuses/parameters in a dependency tree format

    Parameters
    ----------
    - task: TaskOnKart
        Root task.
    - details: bool
        Whether or not to output details.
    - abbr: bool
        Whether or not to simplify tasks information that has already appeared.
    - ignore_task_names: list[str] | None
        List of task names to ignore.

    Returns
    -------
    - tree_info : str
        Formatted task dependency tree.
    """
    return format_task_info_tree(task, ignore_task_names, details=details, abbr=abbr)


def make_task_info_as_table(task: TaskOnKart[Any], ignore_task_names: list[str] | None = None) -> pd.DataFrame:
    """Return a table containing information about dependent tasks.

    Parameters
    ----------
    - task: TaskOnKart
        Root task.
    - ignore_task_names: list[str] | None
        List of task names to ignore.

    Returns
    -------
    - task_info_table : pandas.DataFrame
        Formatted task dependency table.
    """

    # WHY: checked before building the tree, which calls complete() and reads logs of every dependent task (possibly on remote storage), so a missing pandas fails fast.
    pd = import_pandas()
    task_info = make_task_info_tree(task, ignore_task_names=ignore_task_names)
    task_info_table = pd.DataFrame(make_tree_info_table_list(task_info=task_info, visited_tasks=set()))

    return task_info_table


def dump_task_info_table(task: TaskOnKart[Any], task_info_dump_path: str, ignore_task_names: list[str] | None = None) -> None:
    """Dump a table containing information about dependent tasks.

    Parameters
    ----------
    - task: TaskOnKart
        Root task.
    - task_info_dump_path: str
        Output target file path. Path destination can be `local`, `S3`, or `GCS`.
        The table is a pandas DataFrame, so use an extension whose file processor can write a DataFrame, e.g. `.csv` or `.pkl`.
        An extension without a registered file processor (e.g. `.pickle`) raises ValueError, and some processors (e.g. `.png`) cannot write a DataFrame.
        See `TaskOnKart.make_target module <https://gokart.readthedocs.io/en/latest/task_on_kart.html#taskonkart-make-target>` for details.
    - ignore_task_names: list[str] | None
        List of task names to ignore.

    Returns
    -------
    None
    """
    task_info_table = make_task_info_as_table(task=task, ignore_task_names=ignore_task_names)

    unique_id = task.make_unique_id()

    task_info_target = make_target(file_path=task_info_dump_path, unique_id=unique_id)
    task_info_target.dump(obj=task_info_table)


def dump_task_info_tree(task: TaskOnKart[Any], task_info_dump_path: str, ignore_task_names: list[str] | None = None, use_unique_id: bool = True) -> None:
    """Dump the task info tree object (TaskInfo) to a pickle file.

    Parameters
    ----------
    - task: TaskOnKart
        Root task.
    - task_info_dump_path: str
        Output target file path. Path destination can be `local`, `S3`, or `GCS`.
        File extension must be '.pkl'.
    - ignore_task_names: list[str] | None
        List of task names to ignore.
    - use_unique_id: bool = True
        Whether to use unique id to dump target file. Default is True.

    Returns
    -------
    None
    """
    extension = os.path.splitext(task_info_dump_path)[1]
    if extension != '.pkl':
        raise ValueError(f'File extention must be `.pkl`, not `{extension}`.')

    task_info_tree = make_task_info_tree(task, ignore_task_names=ignore_task_names)

    unique_id = task.make_unique_id() if use_unique_id else None

    task_info_target = make_target(file_path=task_info_dump_path, unique_id=unique_id)
    task_info_target.dump(obj=task_info_tree)
