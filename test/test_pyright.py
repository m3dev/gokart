import unittest

from test.util import run_pyright


class TestPyrightDataclassTransform(unittest.TestCase):
    """pyright checks parameters annotated with the parameter type through dataclass_transform, without any plugin."""

    def test_no_issue(self):
        test_code = """
import luigi
import gokart


class MyTask(gokart.TaskOnKart[str]):
    foo: luigi.IntParameter = luigi.IntParameter()
    bar: luigi.Parameter = luigi.Parameter()
    baz: gokart.ExplicitBoolParameter = gokart.ExplicitBoolParameter()


MyTask(foo=1, bar='bar', baz=False, complete_check_at_run=False)
"""
        self.assertEqual(run_pyright(test_code), [])

    def test_invalid_arg(self):
        test_code = """
import luigi
import gokart


class MyTask(gokart.TaskOnKart[str]):
    foo: luigi.IntParameter = luigi.IntParameter()
    bar: luigi.Parameter = luigi.Parameter()
    baz: gokart.ExplicitBoolParameter = gokart.ExplicitBoolParameter()


MyTask(foo='1', bar='bar', baz='not bool', complete_check_at_run='not bool')
"""
        self.assertEqual(
            run_pyright(test_code),
            [('reportArgumentType', 'foo'), ('reportArgumentType', 'baz'), ('reportArgumentType', 'complete_check_at_run')],
        )

    def test_missing_parameter(self):
        # pyright requires a luigi.Parameter without a default, although luigi can also fill it from a config file at runtime.
        # Subclasses such as luigi.IntParameter are not field specifiers of luigi.Task's dataclass_transform, so pyright does not require them.
        test_code = """
import luigi
import gokart


class MyTask(gokart.TaskOnKart[str]):
    foo: luigi.Parameter = luigi.Parameter()
    bar: luigi.IntParameter = luigi.IntParameter()


MyTask()
"""
        self.assertEqual(run_pyright(test_code), [('reportCallIssue', 'foo')])


def test_dump_typed_dict():
    code = """
from typing import TypedDict
import gokart

class Outputs(TypedDict):
    count: int
    name: str

class Pair(gokart.TaskOnKart[Outputs]):
    def output(self):
        return {'count': self.make_target('count.pkl'), 'name': self.make_target('name.pkl')}

    def run(self):
        self.dump({'count': 2, 'name': 'sample'})
"""
    assert run_pyright(code) == []
    invalid = """
        self.dump({'count': 2})
        self.dump({'count': 'two', 'name': 'sample'})
        self.dump({'count': 2, 'name': 'sample', 'extra': 3})
"""
    assert run_pyright(code + invalid) == [('reportArgumentType', 'obj')] * 3
