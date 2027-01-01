from __future__ import annotations

from abc import abstractmethod
from logging import getLogger
from typing import TYPE_CHECKING, Any, cast

import luigi
from luigi.task_register import Register

from gokart._pandas import is_pandas_data_frame

# WHY: these errors moved to gokart.errors; the `X as X` form is an explicit re-export, so the old import path keeps working for pyright too.
from gokart.errors import PandasTypeError as PandasTypeError  # noqa: PLC0414

if TYPE_CHECKING:
    import pandas as pd

logger = getLogger(__name__)


class PandasTypeConfig(luigi.Config):
    @classmethod
    @abstractmethod
    def type_dict(cls) -> dict[str, Any]:
        pass

    @classmethod
    def check(cls, df: pd.DataFrame) -> None:
        # luigi's Register metaclass is not an ABCMeta, so @abstractmethod is not enforced on instantiation.
        # Config classes are never instantiated by gokart (check is a classmethod), so the contract is enforced at the point of use.
        if getattr(cls.type_dict, '__isabstractmethod__', False):
            raise TypeError(f'{cls.__name__} must implement the classmethod type_dict().')
        for column_name, column_type in cls.type_dict().items():
            cls._check_column(df, column_name, column_type)

    @classmethod
    def _check_column(cls, df: pd.DataFrame, column_name: str, column_type: type) -> None:
        if column_name not in df.columns:
            return

        matching = df.columns == column_name
        # Preserve partial-label selection for MultiIndex columns.
        columns = df.loc[:, matching] if matching.any() else df.loc[:, [column_name]]
        for index in range(columns.shape[1]):
            column = columns.iloc[:, index]
            for value in column:
                if not isinstance(value, column_type):
                    raise PandasTypeError(f'expected type is "{column_type}", but "{type(value)}" is passed in column "{column_name}".')


class PandasTypeConfigMap(luigi.Config):
    """To initialize this class only once, this inherits luigi.Config."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        task_names = cast(list[str], Register.task_names())
        task_classes = [cast(type[luigi.Task], cast(Any, Register).get_task_cls(task_name)) for task_name in task_names]
        self._map = {
            task_class.task_namespace: task_class for task_class in task_classes if issubclass(task_class, PandasTypeConfig) and task_class != PandasTypeConfig
        }

    def check(self, obj: Any, task_namespace: str) -> None:
        if is_pandas_data_frame(obj) and task_namespace in self._map:
            self._map[task_namespace].check(obj)
