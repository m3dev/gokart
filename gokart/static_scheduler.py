from __future__ import annotations

import heapq
from graphlib import TopologicalSorter
from typing import Any, cast

from luigi.scheduler import Scheduler
from luigi.task_status import DONE, FAILED, PENDING, RUNNING


class StaticScheduler(Scheduler):
    def __init__(self) -> None:
        cast(Any, super()).__init__(record_task_history=False)
        self._graph = TopologicalSorter[str]()
        self._ready: list[tuple[int, float, str]] = []
        self._worker_bound = False
        self._started = False
        self._pending = 0

    def bind_worker(self) -> None:
        if self._worker_bound:
            raise ValueError('The static scheduler supports only one local worker')
        self._worker_bound = True

    def add_task(self, *args: Any, **kwargs: Any) -> None:
        status = kwargs.get('status', PENDING)
        if kwargs.get('resources'):
            raise ValueError('The static scheduler does not support resources')
        policy = kwargs.get('retry_policy_dict')
        if policy and any(value is not None for value in policy.values()):
            raise ValueError('The static scheduler does not support task retry policies')
        if self._started and status not in (RUNNING, DONE, FAILED):
            raise ValueError('The static scheduler cannot change dependencies or reschedule tasks')
        cast(Any, super()).add_task(*args, **kwargs)
        if self._started and status == DONE:
            self._graph.done(kwargs['task_id'])

    def get_work(
        self, host: str | None = None, assistant: bool = False, current_tasks: list[str] | None = None, worker: str | None = None, **kwargs: Any
    ) -> dict[str, Any]:
        state = cast(Any, self)._state
        if not self._started:
            for task in state.get_active_tasks():
                if task.status != DONE:
                    self._graph.add(task.id, *(dep for dep in task.deps if state.get_task(dep).status != DONE))
                    if task.status == PENDING and worker in task.workers:
                        self._pending += 1
            self._graph.prepare()
            self._started = True

        for task_id in self._graph.get_ready():
            task = state.get_task(task_id)
            if task.status == PENDING and worker in task.workers:
                heapq.heappush(self._ready, (-task.priority, task.time, task.id))

        chosen = None
        if self._ready:
            _, _, chosen = heapq.heappop(self._ready)
            self._pending -= 1
            self.add_task(task_id=chosen, status=RUNNING, worker=worker, runnable=False)
        return {
            'task_id': chosen,
            'running_tasks': [],
            'n_pending_tasks': self._pending,
            'n_unique_pending': self._pending,
            'n_pending_last_scheduled': self._pending,
        }
