from __future__ import annotations

import heapq
from collections import defaultdict
from graphlib import TopologicalSorter
from typing import Any, cast

from luigi.scheduler import Scheduler
from luigi.task_status import DONE, PENDING, RUNNING

from gokart.scheduler.protocol import WorkReply


class LocalDispatch:
    name: str

    def __init__(self) -> None:
        self._ready: list[tuple[float, float, str]] = []
        self._remaining: dict[str, int] = {}
        self._dependents: dict[str, set[str]] = defaultdict(set)
        self._changed: set[str] = set()
        self._worker_bound = False

    def bind_worker(self) -> None:
        if self._worker_bound:
            raise ValueError(f'The {self.name} scheduler supports only one local worker')
        self._worker_bound = True

    def _enqueue(self, task: Any) -> None:
        if self._remaining.get(task.id) == 0:
            heapq.heappush(self._ready, (-task.priority, task.time, task.id))

    def _remove_pending(self, task: Any) -> None:
        del self._remaining[task.id]
        for dep in task.deps:
            self._dependents[dep].remove(task.id)

    def _update_priority(self, task: Any, prio: float, worker: str) -> None:
        task.priority = max(task.priority, prio)
        stack = [task]
        while stack:
            parent = stack.pop()
            for dependency in parent.deps:
                child = self._lookup(dependency)
                if parent.priority > child.priority:
                    child.priority = parent.priority
                    self._enqueue(child)
                    stack.append(child)

    def is_done(self, task_id: str) -> bool:
        return self._lookup(task_id).status == DONE

    def _check_cycles(self) -> None:
        graph = TopologicalSorter[str]()
        seen: set[str] = set()
        while self._changed:
            task_id = self._changed.pop()
            seen.add(task_id)
            deps = self._lookup(task_id).deps
            graph.add(task_id, *deps)
            self._changed.update(dep for dep in deps if dep not in seen)
        graph.prepare()

    def _lookup(self, task_id: str) -> Any:
        raise NotImplementedError

    def _store(self, *args: Any, **kwargs: Any) -> None:
        raise NotImplementedError

    def _update(self, *args: Any, **kwargs: Any) -> None:
        if kwargs.get('resources'):
            raise ValueError(f'The {self.name} scheduler does not support resources')
        policy = kwargs.get('retry_policy_dict')
        if policy and any(value is not None for value in policy.values()):
            raise ValueError(f'The {self.name} scheduler does not support task retry policies')
        task_id = kwargs['task_id']
        existing = self._lookup(task_id)
        was_done = existing is not None and existing.status == DONE
        if task_id in self._remaining:
            self._remove_pending(existing)
        self._store(*args, **kwargs)
        task = self._lookup(task_id)
        done = task.status == DONE
        if was_done != done:
            for parent_id in self._dependents.get(task_id, ()):
                self._remaining[parent_id] += -1 if done else 1
                self._enqueue(self._lookup(parent_id))
        if task.status == PENDING and kwargs['worker'] in task.workers:
            self._remaining[task_id] = sum(not self.is_done(dep) for dep in task.deps)
            if task.deps:
                self._changed.add(task_id)
                for dep in task.deps:
                    self._dependents[dep].add(task_id)
            self._enqueue(task)

    def get_work(
        self, host: str | None = None, assistant: bool = False, current_tasks: list[str] | None = None, worker: str | None = None, **kwargs: Any
    ) -> WorkReply:
        if self._changed:
            self._check_cycles()
        chosen = None
        while self._ready:
            priority, _, task_id = heapq.heappop(self._ready)
            task = self._lookup(task_id)
            if self._remaining.get(task_id) == 0 and -priority == task.priority:
                self._remove_pending(task)
                task.deps.clear()
                chosen = task_id
                self._update(task_id=chosen, status=RUNNING, worker=worker, runnable=False)
                break
        return {
            'task_id': chosen,
            'running_tasks': [],
            'n_pending_tasks': len(self._remaining),
            'n_unique_pending': len(self._remaining),
            'n_pending_last_scheduled': len(self._remaining),
        }


class IncrementalScheduler(LocalDispatch, Scheduler):
    name = 'incremental'

    def __init__(self) -> None:
        LocalDispatch.__init__(self)
        # A yielded task whose output disappeared must be able to leave DONE immediately.
        cast(Any, Scheduler).__init__(self, record_task_history=False, stable_done_cooldown_secs=0)

    def _lookup(self, task_id: str) -> Any:
        return cast(Any, self)._state.get_task(task_id)

    def _store(self, *args: Any, **kwargs: Any) -> None:
        # Priority propagation relies on Luigi creating dependency records in _state before calling _update_priority.
        cast(Any, Scheduler).add_task(self, *args, **kwargs)

    def add_task(self, *args: Any, **kwargs: Any) -> None:
        self._update(*args, **kwargs)
