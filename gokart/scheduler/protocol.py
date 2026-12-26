from collections.abc import Mapping
from typing import NotRequired, Protocol, Required, TypedDict, TypeVar, Unpack


class RunningTask(TypedDict):
    task_id: str
    worker: str


class PendingReply(TypedDict):
    running_tasks: list[RunningTask]
    n_pending_tasks: int
    n_unique_pending: int
    n_pending_last_scheduled: NotRequired[int]
    worker_state: NotRequired[str]


class WorkReply(PendingReply):
    task_id: str | None
    task_module: NotRequired[str | None]
    task_family: NotRequired[str]
    task_params: NotRequired[dict[str, str | list[str]]]
    batch_id: NotRequired[str]
    batch_task_ids: NotRequired[list[str]]


class RpcMessage(TypedDict):
    name: str
    kwargs: dict[str, object]


class PingReply(TypedDict):
    rpc_messages: list[RpcMessage]


class TaskUpdate(TypedDict, total=False):
    worker: Required[str]
    task_id: Required[str]
    status: Required[str]
    deps: list[str] | None
    new_deps: list[str]
    expl: str
    resources: dict[str, int]
    priority: int
    family: str
    module: str | None
    params: dict[str, str]
    param_visibilities: dict[str, int]
    accepts_messages: bool
    assistant: bool
    tracking_url: str
    batchable: bool
    batch_id: str
    retry_policy_dict: dict[str, int | None]
    owners: list[str]


_Runnable_contra = TypeVar('_Runnable_contra', contravariant=True)
_Pending_co = TypeVar('_Pending_co', covariant=True)
_Ping_co = TypeVar('_Ping_co', covariant=True)


class _Scheduler(Protocol[_Runnable_contra, _Pending_co, _Ping_co]):
    def add_worker(self, worker: str, info: list[tuple[str, object]] | dict[str, int], /) -> None: ...
    def add_task_batcher(self, *, worker: str, task_family: str, batched_args: list[str], max_batch_size: float) -> None: ...
    def announce_scheduling_failure(self, *, worker: str, task_name: str, family: str, params: dict[str, str], expl: str, owners: list[str]) -> None: ...
    def get_work(self, *, worker: str, host: str, assistant: bool, current_tasks: list[str]) -> WorkReply: ...
    def set_task_status_message(self, task_id: str, message: str, /) -> None: ...
    def set_task_progress_percentage(self, task_id: str, percentage: float, /) -> None: ...
    def decrease_running_task_resources(self, task_id: str, resources: dict[str, int], /) -> None: ...
    def add_scheduler_message_response(self, task_id: str, message_id: str, response: str, /) -> None: ...
    def add_task(self, *, runnable: _Runnable_contra = ..., **kwargs: Unpack[TaskUpdate]) -> None: ...
    def count_pending(self, *, worker: str) -> _Pending_co: ...
    def ping(self, *, worker: str) -> _Ping_co: ...


SchedulerProtocol = _Scheduler[bool | None, PendingReply, PingReply]
LuigiScheduler = _Scheduler[bool, Mapping[str, object], Mapping[str, object]]
