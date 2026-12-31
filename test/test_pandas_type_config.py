from __future__ import annotations

from datetime import date, datetime
from typing import Any
from unittest import TestCase

import numpy as np
import pandas as pd

from gokart import PandasTypeConfig
from gokart.pandas_type_config import PandasTypeError


class _DummyPandasTypeConfig(PandasTypeConfig):
    @classmethod
    def type_dict(cls) -> dict[str, Any]:
        return {'int_column': int, 'datetime_column': datetime, 'array_column': np.ndarray, 'str_column': str}


class TestPandasTypeConfig(TestCase):
    def test_int_fail(self):
        df = pd.DataFrame({'int_column': ['1']})
        with self.assertRaises(PandasTypeError):
            _DummyPandasTypeConfig().check(df)

    def test_int_success(self):
        df = pd.DataFrame({'int_column': [1]})
        _DummyPandasTypeConfig().check(df)

    def test_datetime_fail(self):
        df = pd.DataFrame({'datetime_column': [date(2019, 1, 12)]})
        with self.assertRaises(PandasTypeError):
            _DummyPandasTypeConfig().check(df)

    def test_datetime_success(self):
        df = pd.DataFrame({'datetime_column': [datetime(2019, 1, 12, 0, 0, 0)]})
        _DummyPandasTypeConfig().check(df)

    def test_array_fail(self):
        df = pd.DataFrame({'array_column': [[1, 2]]})
        with self.assertRaises(PandasTypeError):
            _DummyPandasTypeConfig().check(df)

    def test_array_success(self):
        df = pd.DataFrame({'array_column': [np.array([1, 2])]})
        _DummyPandasTypeConfig().check(df)

    def test_duplicate_integer_columns_accept_valid_values(self):
        df = pd.DataFrame(
            [[1, 2], [3, 4]],
            columns=['int_column', 'int_column'],
        )
        _DummyPandasTypeConfig().check(df)

    def test_duplicate_string_columns_reject_invalid_values(self):
        for values in [['valid', 1], [1, 'valid']]:
            with self.subTest(values=values):
                df = pd.DataFrame(
                    [values],
                    columns=['str_column', 'str_column'],
                )
                with self.assertRaises(PandasTypeError):
                    _DummyPandasTypeConfig().check(df)

    def test_duplicate_string_columns_accept_valid_values(self):
        df = pd.DataFrame(
            [['first', 'second']],
            columns=['str_column', 'str_column'],
        )
        _DummyPandasTypeConfig().check(df)
