from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from luigi import LuigiStatusCode

__all__ = [
    'ChildProcessTaskError',
    'ConditionalConflictError',
    'EmptyDumpError',
    'GokartBuildError',
    'GokartError',
    'InMemoryTargetError',
    'LockLostError',
    'PandasTypeError',
    'UnsupportedConditionalWritesError',
]


class GokartError(Exception):
    """Base class of the exceptions gokart defines, so that they can be caught together."""


class GokartBuildError(GokartError):
    """Raised when ``gokart.build`` failed. This exception contains raised exceptions in the task execution.

    ``raised_exceptions`` holds the exceptions of failed task runs. ``status`` is the ``luigi.LuigiStatusCode`` of the build and is the authoritative signal:
    for ``MISSING_EXT`` / ``NOT_RUN`` / ``SCHEDULING_FAILED`` no task run failed, so ``raised_exceptions`` has nothing for them.
    ``status`` can also be ``SUCCESS_WITH_RETRY``: every failed task succeeded on a retry, but the requested task still did not complete.
    """

    def __init__(self, message: str, raised_exceptions: dict[str, list[Exception]], status: LuigiStatusCode | None = None) -> None:
        super().__init__(message)
        self.raised_exceptions = raised_exceptions
        self.status = status

    def __reduce__(self) -> tuple[Any, ...]:
        # WHY: Exception.__reduce__ rebuilds the error as cls(*self.args), which lacks the required raised_exceptions.
        # Then the error can't be sent back from a multiprocessing worker. __dict__ keeps the other attributes.
        return (self.__class__, (*self.args, self.raised_exceptions), self.__dict__)


class EmptyDumpError(GokartError, ValueError):
    """Raised when the task attempts to dump an empty DataFrame even though it is prohibited (``fail_on_empty_dump`` is set to True)"""


class ChildProcessTaskError(GokartError):
    """Stands in for a task exception that was raised in a worker process and could not be sent back to the parent by pickle.

    It keeps the original exception's type name, message and traceback as strings.
    """

    def __init__(self, type_name: str, message: str, traceback: str) -> None:
        # WHY: all fields go in args so that the default Exception.__reduce__ can pickle this error.
        super().__init__(type_name, message, traceback)
        self.type_name = type_name
        self.message = message
        self.traceback = traceback

    def __str__(self) -> str:
        return f'{self.type_name}: {self.message}'


class PandasTypeError(GokartError):
    """Raised when the type of the pandas DataFrame column is not as expected."""


class InMemoryTargetError(GokartError):
    """Raised when InMemoryTarget is used in an unsupported way."""


class LockLostError(GokartError):
    """Raised when the lock was taken over by someone else or removed before it could be extended."""


class ConditionalConflictError(GokartError):
    """Another conditional write to the same object was in flight and kept conflicting after a retry.

    This is neither "we lost the lock" nor a precondition failure, so a heartbeat keeps its version and tries again, and a waiter stays parked.
    """


class UnsupportedConditionalWritesError(GokartError):
    """Raised when the object store rejects conditional writes (If-Match / If-None-Match)."""
