from __future__ import annotations

import heapq
from collections import defaultdict
from graphlib import TopologicalSorter
from typing import Any, cast

from luigi.scheduler import Scheduler
from luigi.task_status import DONE, PENDING, RUNNING


class IncrementalScheduler(Scheduler):
    def __init__(self) -> None:
        cast(Any, super()).__init__(record_task_history=False, stable_done_cooldown_secs=0)
        self._ready: list[tuple[float, float, str]] = []
        self._pending: set[str] = set()
        self._dependents: dict[str, set[str]] = defaultdict(set)
        self._changed: set[str] = set()
        self._worker_bound = False
        self._yielded: dict[str, set[str]] = defaultdict(set)

    def bind_worker(self) -> None:
        if self._worker_bound:
            raise ValueError('The incremental scheduler supports only one local worker')
        self._worker_bound = True

    def _enqueue(self, task: Any) -> None:
        if task.id in self._pending and not task.deps:
            heapq.heappush(self._ready, (-task.priority, task.time, task.id))

    def _update_priority(self, task: Any, prio: float, worker: str) -> None:
        task.priority = max(task.priority, prio)
        stack = [task]
        while stack:
            parent = stack.pop()
            for dependency in parent.deps:
                child = cast(Any, self)._state.get_task(dependency)
                if parent.priority > child.priority:
                    child.priority = parent.priority
                    self._enqueue(child)
                    stack.append(child)

    def is_done(self, task_id: str) -> bool:
        return cast(Any, self)._state.get_task(task_id).status == DONE

    def _check_cycles(self) -> None:
        graph = TopologicalSorter[str]()
        seen: set[str] = set()
        while self._changed:
            task_id = self._changed.pop()
            seen.add(task_id)
            deps = cast(Any, self)._state.get_task(task_id).deps
            graph.add(task_id, *deps)
            self._changed.update(dep for dep in deps if dep not in seen)
        graph.prepare()

    def add_task(self, *args: Any, **kwargs: Any) -> None:
        if kwargs.get('resources'):
            raise ValueError('The incremental scheduler does not support resources')
        policy = kwargs.get('retry_policy_dict')
        if policy and any(value is not None for value in policy.values()):
            raise ValueError('The incremental scheduler does not support task retry policies')
        cast(Any, super()).add_task(*args, **kwargs)
        state = cast(Any, self)._state
        task = state.get_task(kwargs['task_id'])
        if task.status == DONE:
            self._yielded.pop(task.id, None)
            for parent_id in self._dependents.pop(task.id, ()):
                parent = state.get_task(parent_id)
                parent.deps.remove(task.id)
                self._enqueue(parent)
        elif task.status == PENDING and kwargs['worker'] in task.workers:
            self._pending.add(task.id)
            task.deps = {dep for dep in task.deps if state.get_task(dep).status != DONE}
            if task.deps:
                self._changed.add(task.id)
                for dep in task.deps:
                    self._dependents[dep].add(task.id)
            if new_deps := kwargs.get('new_deps'):
                previous = self._yielded[task.id]
                if previous.issuperset(new_deps):
                    raise ValueError(f'Yielded dependencies made no progress for {task.id}')
                previous.update(new_deps)
            self._enqueue(task)

    def get_work(
        self, host: str | None = None, assistant: bool = False, current_tasks: list[str] | None = None, worker: str | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        if self._changed:
            self._check_cycles()
        chosen = None
        while self._ready:
            priority, _, task_id = heapq.heappop(self._ready)
            task = cast(Any, self)._state.get_task(task_id)
            if task_id in self._pending and -priority == task.priority:
                self._pending.remove(task_id)
                chosen = task_id
                self.add_task(task_id=chosen, status=RUNNING, worker=worker, runnable=False)
                break
        return {
            'task_id': chosen,
            'running_tasks': [],
            'n_pending_tasks': len(self._pending),
            'n_unique_pending': len(self._pending),
            'n_pending_last_scheduled': len(self._pending),
        }
