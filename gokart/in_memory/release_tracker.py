from __future__ import annotations

import collections

from gokart.in_memory.target import InMemoryTarget


class OutputReleaseTracker:
    """Remove the in-memory outputs that no unfinished task requires anymore.

    A task that no task requires (the root task of gokart.build) is never released, so that its output can be returned.
    """

    def __init__(self) -> None:
        # The InMemoryTarget outputs of each task, the tasks that output each in-memory key and have not been released yet,
        # the dependencies of each task, and the tasks that require each task and have not finished yet.
        self._targets: dict[str, list[InMemoryTarget]] = {}
        self._key_holders: dict[str, set[str]] = collections.defaultdict(set)
        self._dependencies: dict[str, set[str]] = collections.defaultdict(set)
        self._unfinished_dependents: dict[str, set[str]] = collections.defaultdict(set)
        self._early_release = True

    def register(self, task_id: str, targets: list[InMemoryTarget]) -> None:
        self._targets[task_id] = targets
        for target in targets:
            self._key_holders[target.path()].add(task_id)

    def add_dependencies(self, task_id: str, dependency_ids: list[str]) -> None:
        self._dependencies[task_id].update(dependency_ids)
        for dependency_id in dependency_ids:
            self._unfinished_dependents[dependency_id].add(task_id)

    def disable_early_release(self) -> None:
        self._early_release = False

    def finish(self, task_id: str) -> list[str]:
        """Release the outputs that `task_id` was the last unfinished task to require, and return the ids of the tasks they belong to."""
        if not self._early_release:
            return []
        released: list[str] = []
        for dependency_id in self._dependencies.pop(task_id, set()):
            dependents = self._unfinished_dependents[dependency_id]
            dependents.discard(task_id)
            if dependents or dependency_id not in self._targets:
                continue
            for target in self._targets[dependency_id]:
                holders = self._key_holders[target.path()]
                holders.discard(dependency_id)
                # WHY: another task may output the same key (e.g. one that returns its input as its output) and still be needed.
                if not holders:
                    target.remove()
            released.append(dependency_id)
        return released
