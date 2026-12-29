import datetime
import unittest
from typing import Any

import luigi

import gokart
from gokart import ListTaskInstanceParameter, TaskInstanceParameter, TaskOnKart


class _DummySubTask(TaskOnKart[Any]):
    task_namespace = __name__


class _DummyCorrectSubClassTask(_DummySubTask):
    task_namespace = __name__


class _DummyInvalidSubClassTask(TaskOnKart[Any]):
    task_namespace = __name__


class _DummyDatedSubTask(_DummySubTask):
    day: luigi.DateParameter = luigi.DateParameter()


class _DummyTask(TaskOnKart[Any]):
    task_namespace = __name__
    param: luigi.IntParameter = luigi.IntParameter()
    task: TaskInstanceParameter[_DummySubTask] = TaskInstanceParameter(default=_DummySubTask())


class _DummyListTask(TaskOnKart[Any]):
    task_namespace = __name__
    param: luigi.IntParameter = luigi.IntParameter()
    task: ListTaskInstanceParameter[_DummySubTask] = ListTaskInstanceParameter(default=[_DummySubTask(), _DummySubTask()])


class TaskInstanceParameterTest(unittest.TestCase):
    def test_serialize_and_parse(self):
        original = _DummyTask(param=2)
        s = gokart.TaskInstanceParameter().serialize(original)
        parsed = gokart.TaskInstanceParameter().parse(s)
        self.assertEqual(parsed.task_id, original.task_id)

    def test_parse_dict_preserves_input(self):
        parameter = TaskInstanceParameter[_DummyDatedSubTask]()
        payload: dict[str, Any] = {'type': _DummyDatedSubTask.get_task_family(), 'params': {'day': '2026-12-29'}}
        expected = _DummyDatedSubTask(day=datetime.date(2026, 12, 29))

        self.assertEqual(parameter.parse(payload).task_id, expected.task_id)
        self.assertEqual(parameter.parse(payload).task_id, expected.task_id)
        self.assertEqual(payload['params'], {'day': '2026-12-29'})

    def test_parse_nested_dict_preserves_input(self):
        parameter = TaskInstanceParameter[_DummyTask]()
        nested = {'type': _DummyDatedSubTask.get_task_family(), 'params': {'day': '2026-12-29'}}
        payload: dict[str, Any] = {'type': _DummyTask.get_task_family(), 'params': {'param': '2', 'task': nested}}
        expected = _DummyTask(param=2, task=_DummyDatedSubTask(day=datetime.date(2026, 12, 29)))

        self.assertEqual(parameter.parse(payload).task_id, expected.task_id)
        self.assertEqual(parameter.parse(payload).task_id, expected.task_id)
        self.assertEqual(payload['params'], {'param': '2', 'task': nested})
        self.assertEqual(nested['params'], {'day': '2026-12-29'})

    def test_serialize_and_parse_list_params(self):
        original = _DummyListTask(param=2)
        s = gokart.TaskInstanceParameter().serialize(original)
        parsed = gokart.TaskInstanceParameter().parse(s)
        self.assertEqual(parsed.task_id, original.task_id)

    def test_invalid_class(self):
        self.assertRaises(TypeError, lambda: gokart.TaskInstanceParameter(expected_type=1))  # pyright: ignore[reportArgumentType]

    def test_params_with_correct_param_type(self):
        class _DummyPipelineA(TaskOnKart[Any]):
            task_namespace = __name__
            subtask: gokart.TaskInstanceParameter[_DummySubTask] = gokart.TaskInstanceParameter(expected_type=_DummySubTask)

        task = _DummyPipelineA(subtask=_DummyCorrectSubClassTask())
        self.assertEqual(task.requires()['subtask'], _DummyCorrectSubClassTask())  # pyright: ignore[reportArgumentType, reportCallIssue, reportIndexIssue]

    def test_params_with_invalid_param_type(self):
        class _DummyPipelineB(TaskOnKart[Any]):
            task_namespace = __name__
            subtask: gokart.TaskInstanceParameter[_DummySubTask] = gokart.TaskInstanceParameter(expected_type=_DummySubTask)

        with self.assertRaises(TypeError):
            _DummyPipelineB(subtask=_DummyInvalidSubClassTask())  # pyright: ignore[reportArgumentType]


class ListTaskInstanceParameterTest(unittest.TestCase):
    def test_invalid_class(self):
        self.assertRaises(TypeError, lambda: gokart.ListTaskInstanceParameter(expected_elements_type=1))  # pyright: ignore[reportArgumentType]  # not type instance

    def test_list_params_with_correct_param_types(self):
        class _DummyPipelineC(TaskOnKart[Any]):
            task_namespace = __name__
            subtask: gokart.ListTaskInstanceParameter[_DummySubTask] = gokart.ListTaskInstanceParameter(expected_elements_type=_DummySubTask)

        task = _DummyPipelineC(subtask=[_DummyCorrectSubClassTask()])
        self.assertEqual(task.requires()['subtask'], (_DummyCorrectSubClassTask(),))  # pyright: ignore[reportArgumentType, reportCallIssue, reportIndexIssue]

    def test_list_params_with_invalid_param_types(self):
        class _DummyPipelineD(TaskOnKart[Any]):
            task_namespace = __name__
            subtask: gokart.ListTaskInstanceParameter[_DummySubTask] = gokart.ListTaskInstanceParameter(expected_elements_type=_DummySubTask)

        with self.assertRaises(TypeError):
            _DummyPipelineD(subtask=[_DummyInvalidSubClassTask(), _DummyCorrectSubClassTask()])  # pyright: ignore[reportArgumentType]


if __name__ == '__main__':
    unittest.main()
