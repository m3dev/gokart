from dataclasses import dataclass, field
from typing import Any, Unpack

from luigi import LuigiStatusCode
from luigi.task_status import DONE, FAILED, PENDING, RUNNING, UNKNOWN

from gokart.scheduler.incremental import LocalDispatch
from gokart.scheduler.protocol import PendingReply, PingReply, TaskUpdate


@dataclass
class _Task:
    id: str
    time: int
    priority: float = float('-inf')
    status: str | None = None
    deps: set[str] = field(default_factory=set[str])
    workers: set[str] = field(default_factory=set[str])


class NativeScheduler(LocalDispatch):
    name = 'native'

    def __init__(self) -> None:
        super().__init__()
        self._tasks: dict[str, _Task] = {}

    def _lookup(self, task_id: str) -> _Task:
        if task_id not in self._tasks:
            self._tasks[task_id] = _Task(task_id, len(self._tasks))
        return self._tasks[task_id]

    def add_task(self, *, runnable: bool | None = True, **kwargs: Unpack[TaskUpdate]) -> None:
        self._update(runnable=runnable, **kwargs)

    def _store(self, *args: Any, **kwargs: Any) -> None:
        task = self._lookup(kwargs['task_id'])
        if task.status in (FAILED, UNKNOWN):
            return
        task.status = kwargs['status']
        worker = kwargs['worker']
        if kwargs['runnable']:
            task.workers.add(worker)
        elif kwargs['runnable'] is False and task.status != RUNNING:
            task.workers.discard(worker)
        # get_work clears the previous dependencies, so a yield supplies the entire next set.
        task.deps = set(kwargs.get('deps') or kwargs.get('new_deps') or ())
        self._update_priority(task, kwargs.get('priority', task.priority), worker)

    def result(self, root: str) -> LuigiStatusCode:
        failed = any(task.status == FAILED for task in self._tasks.values())
        if any(task.status == UNKNOWN for task in self._tasks.values()):
            return LuigiStatusCode.FAILED_AND_SCHEDULING_FAILED if failed else LuigiStatusCode.SCHEDULING_FAILED
        if failed:
            return LuigiStatusCode.FAILED
        if any(task.status == PENDING and not task.workers for task in self._tasks.values()):
            return LuigiStatusCode.MISSING_EXT
        return LuigiStatusCode.SUCCESS if self._tasks[root].status == DONE else LuigiStatusCode.NOT_RUN

    def add_worker(self, worker: str, info: list[tuple[str, object]] | dict[str, int], /) -> None:
        pass

    def announce_scheduling_failure(self, **kwargs: Any) -> None:
        pass

    def set_task_status_message(self, task_id: str, message: str, /) -> None:
        pass

    def set_task_progress_percentage(self, task_id: str, percentage: float, /) -> None:
        pass

    def decrease_running_task_resources(self, task_id: str, resources: dict[str, int], /) -> None:
        raise ValueError('Native scheduling does not support resources')

    def add_scheduler_message_response(self, task_id: str, message_id: str, response: str, /) -> None:
        raise ValueError('Native scheduling does not support messages')

    def add_task_batcher(self, **kwargs: Any) -> None:
        raise ValueError('Native scheduling does not support batching')

    def count_pending(self, *, worker: str) -> PendingReply:
        raise ValueError('Native scheduling requires one worker')

    def ping(self, *, worker: str) -> PingReply:
        return {'rpc_messages': []}
