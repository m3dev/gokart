from __future__ import annotations

from typing import TYPE_CHECKING, Any, NamedTuple

from gokart.target import TargetOnKart, is_persistent_target
from gokart.utils import flatten

if TYPE_CHECKING:
    from gokart.task import TaskOnKart


class SupplementaryLogKind(NamedTuple):
    """A kind of supplementary log file, stored as ``log/<name>/<task class name>.<extension>`` in the workspace."""

    name: str
    extension: str


TASK_LOG = SupplementaryLogKind('task_log', 'pkl')
RANDOM_SEED = SupplementaryLogKind('random_seed', 'pkl')
TASK_PARAMS = SupplementaryLogKind('task_params', 'pkl')
PROCESSING_TIME = SupplementaryLogKind('processing_time', 'pkl')
MODULE_VERSIONS = SupplementaryLogKind('module_versions', 'txt')


class SupplementaryLogs:
    """Locates the supplementary log files of a task and decides whether they are dumped."""

    def __init__(self, task: TaskOnKart[Any]) -> None:
        self._task = task
        self._has_only_in_memory_outputs: bool | None = None

    def target(self, kind: SupplementaryLogKind) -> TargetOnKart:
        return self._task.make_target(f'log/{kind.name}/{type(self._task).__name__}.{kind.extension}')

    def has_only_in_memory_outputs(self) -> bool:
        if self._has_only_in_memory_outputs is None:
            outputs = flatten(self._task.output())
            self._has_only_in_memory_outputs = bool(outputs) and not any(map(is_persistent_target, outputs))
        return self._has_only_in_memory_outputs

    def should_dump(self) -> bool:
        # WHY: in-memory outputs are meant to avoid I/O to the workspace, so the log files of such tasks are not dumped either.
        return bool(self._task.should_dump_supplementary_log_files) and not self.has_only_in_memory_outputs()
