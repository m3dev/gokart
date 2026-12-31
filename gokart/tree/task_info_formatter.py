from __future__ import annotations

import typing
import warnings
from dataclasses import dataclass
from typing import Any, NamedTuple, cast

from gokart.target import optional_target_path
from gokart.task import TaskOnKart
from gokart.utils import FlattenableItems, flatten


@dataclass
class TaskInfo:
    name: str
    unique_id: str
    output_paths: list[str]
    params: dict[str, Any]
    processing_time: str
    is_complete: str
    task_log: dict[str, Any]
    requires: FlattenableItems[RequiredTask]
    children_task_infos: list[TaskInfo]

    def get_task_id(self) -> str:
        return f'{self.name}_{self.unique_id}'

    def get_task_title(self) -> str:
        return f'({self.is_complete}) {self.name}[{self.unique_id}]'

    def get_task_detail(self) -> str:
        return f'(parameter={self.params}, output={self.output_paths}, time={self.processing_time}, task_log={self.task_log})'

    def task_info_dict(self):
        return {
            'name': self.name,
            'unique_id': self.unique_id,
            'output_paths': self.output_paths,
            'params': self.params,
            'processing_time': self.processing_time,
            'is_complete': self.is_complete,
            'task_log': self.task_log,
            'requires': self.requires,
        }


class RequiredTask(NamedTuple):
    name: str
    unique_id: str


def _make_requires_info(requires: Any) -> FlattenableItems[RequiredTask]:
    if requires is None:
        return []
    if isinstance(requires, TaskOnKart):
        task = cast(TaskOnKart[Any], requires)
        return RequiredTask(name=type(task).__name__, unique_id=task.make_unique_id())
    elif isinstance(requires, dict):
        return {key: _make_requires_info(requires=item) for key, item in cast(dict[str, Any], requires).items()}
    elif isinstance(requires, typing.Iterable):
        return [_make_requires_info(requires=item) for item in cast(typing.Iterable[Any], requires)]

    raise TypeError(f'`requires` has unexpected type {type(requires)}. Must be `TaskOnKart`, `Iterarble[TaskOnKart]`, or `Dict[str, TaskOnKart]`')


def make_task_info_tree(task: TaskOnKart[Any], ignore_task_names: list[str] | None = None, cache: dict[str, TaskInfo] | None = None) -> TaskInfo:
    return _make_task_info_tree(task, ignore_task_names, cache={} if cache is None else cache, details=True)


def format_task_info_tree(task: TaskOnKart[Any], ignore_task_names: list[str] | None, *, details: bool, abbr: bool) -> str:
    task_info = _make_task_info_tree(task, ignore_task_names, cache={}, details=details)
    return make_tree_info(task_info=task_info, indent='', last=True, details=details, abbr=abbr, visited_tasks=set())


def _make_task_info_tree(task: TaskOnKart[Any], ignore_task_names: list[str] | None, cache: dict[str, TaskInfo], *, details: bool) -> TaskInfo:
    name = task.__class__.__name__
    unique_id = task.make_unique_id()

    # Look up before complete(): it hits remote storage and recurses into requires, and a shared task would repeat both.
    cache_id = f'{name}_{unique_id}'
    if cache_id in cache:
        return cache[cache_id]

    with warnings.catch_warnings():
        warnings.filterwarnings(action='ignore', message='Task .* without outputs has no custom complete() method')
        is_task_complete = task.complete()

    if details:
        output_paths = [path for t in flatten(task.output()) if (path := optional_target_path(t)) is not None]
        params = task.get_info(only_significant=True)
        processing_time = task.get_processing_time()
        if isinstance(processing_time, float):
            processing_time = str(processing_time) + 's'
        task_log = dict(task.get_task_log())
        requires: FlattenableItems[RequiredTask] = _make_requires_info(task.requires())
    else:
        # This TaskInfo is only for simple display, so leave details empty to avoid remote log reads.
        output_paths = []
        params = {}
        processing_time = ''
        task_log = {}
        requires = []

    children = flatten(task.requires())
    children_task_infos: list[TaskInfo] = []
    for child in children:
        if ignore_task_names is None or child.__class__.__name__ not in ignore_task_names:
            children_task_infos.append(_make_task_info_tree(child, ignore_task_names, cache, details=details))
    task_info = TaskInfo(
        name=name,
        unique_id=unique_id,
        output_paths=output_paths,
        params=params,
        processing_time=processing_time,
        is_complete='COMPLETE' if is_task_complete else 'PENDING',
        task_log=task_log,
        requires=requires,
        children_task_infos=children_task_infos,
    )
    cache[cache_id] = task_info
    return task_info


def make_tree_info(task_info: TaskInfo, indent: str, last: bool, details: bool, abbr: bool, visited_tasks: set[str]) -> str:
    result = '\n' + indent
    if last:
        result += '└─-'
        indent += '   '
    else:
        result += '|--'
        indent += '|  '
    result += task_info.get_task_title()

    if abbr:
        task_id = task_info.get_task_id()
        if task_id not in visited_tasks:
            visited_tasks.add(task_id)
        else:
            result += f'\n{indent}└─- ...'
            return result

    if details:
        result += task_info.get_task_detail()

    children = task_info.children_task_infos
    for index, child in enumerate(children):
        result += make_tree_info(child, indent, (index + 1) == len(children), details=details, abbr=abbr, visited_tasks=visited_tasks)
    return result


def make_tree_info_table_list(task_info: TaskInfo, visited_tasks: set[str]) -> list[dict[str, typing.Any]]:
    task_id = task_info.get_task_id()
    if task_id in visited_tasks:
        return []
    visited_tasks.add(task_id)

    result = [task_info.task_info_dict()]

    children = task_info.children_task_infos
    for child in children:
        result += make_tree_info_table_list(task_info=child, visited_tasks=visited_tasks)
    return result
