from __future__ import annotations

import importlib.metadata
import json
import os
import pathlib
import pickle
import sys
import tempfile
import unittest
import warnings
from collections.abc import Callable
from datetime import datetime
from typing import Any, cast
from unittest.mock import Mock, patch

import fakeredis
import luigi
import pandas as pd
import pytest
from luigi import cmdline_parser, task_register
from luigi.parameter import ParameterVisibility
from luigi.util import inherits

import gokart
from gokart.file_processor import XmlFileProcessor
from gokart.parameter import ListTaskInstanceParameter, TaskInstanceParameter
from gokart.target import ModelTarget, SingleFileTarget, TargetOnKart, make_target
from gokart.task import EmptyDumpError


class _DummyTask(gokart.TaskOnKart[Any]):
    task_namespace = __name__
    param: luigi.IntParameter = luigi.IntParameter(default=1)
    list_param: luigi.ListParameter[tuple[str, ...]] = luigi.ListParameter(default=('a', 'b'))
    bool_param: luigi.BoolParameter = luigi.BoolParameter()

    def output(self):
        return []


class _DummyTaskA(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def output(self):
        return []


@inherits(_DummyTaskA)
class _DummyTaskB(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def output(self):
        return []

    def requires(self):
        return self.clone(_DummyTaskA)


@inherits(_DummyTaskB)
class _DummyTaskC(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def output(self):
        return []

    def requires(self):
        return self.clone(_DummyTaskB)


class _DummyTaskD(gokart.TaskOnKart[Any]):
    task_namespace = __name__


class _DummyTaskWithoutLock(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        pass


class _DummySubTaskWithPrivateParameter(gokart.TaskOnKart[Any]):
    task_namespace = __name__


class _DummyTaskWithPrivateParameter(gokart.TaskOnKart[Any]):
    task_namespace = __name__
    int_param: luigi.IntParameter = luigi.IntParameter()
    private_int_param: luigi.IntParameter = luigi.IntParameter(visibility=ParameterVisibility.PRIVATE)
    task_param: TaskInstanceParameter[Any] = TaskInstanceParameter()
    list_task_param: ListTaskInstanceParameter[Any] = ListTaskInstanceParameter()


class TaskTest(unittest.TestCase):
    def test_complete_without_dependency(self):
        task = _DummyTask()
        self.assertTrue(task.complete(), msg='_DummyTask does not have any output files, so this always must be completed.')

    def test_complete_with_rerun_flag(self):
        task = _DummyTask(rerun=True)
        self.assertFalse(task.complete(), msg='"rerun" flag force tasks rerun once.')
        self.assertTrue(task.complete(), msg='"rerun" flag should be changed.')

    def test_complete_with_uncompleted_input(self):
        uncompleted_target = Mock(spec=TargetOnKart)
        uncompleted_target.exists.return_value = False

        # depends on an uncompleted target.
        task = _DummyTask()
        task.input = Mock(return_value=uncompleted_target)
        self.assertTrue(task.complete(), msg='task does not care input targets.')

        # make a task check its inputs.
        task.strict_check = True
        self.assertFalse(task.complete())

    def test_complete_with_modified_input(self):
        input_target = Mock(spec=TargetOnKart)
        input_target.exists.return_value = True
        input_target.last_modification_time.return_value = datetime(2018, 1, 1, 10, 0, 0)
        output_target = Mock(spec=TargetOnKart)
        output_target.exists.return_value = True
        output_target.last_modification_time.return_value = datetime(2018, 1, 1, 9, 0, 0)

        # depends on an uncompleted target.
        task = _DummyTask()
        task.modification_time_check = False
        task.input = Mock(return_value=input_target)
        task.output = Mock(return_value=output_target)
        self.assertTrue(task.complete(), msg='task does not care modified time')

        # make a task check its inputs.
        task.modification_time_check = True
        self.assertFalse(task.complete())

    def test_complete_when_modification_time_equals_output(self):
        """Test the case that modification time of input equals that of output.
        The case is occurred when input and output targets are same.
        """
        input_target = Mock(spec=TargetOnKart)
        input_target.exists.return_value = True
        input_target.last_modification_time.return_value = datetime(2018, 1, 1, 10, 0, 0)
        output_target = Mock(spec=TargetOnKart)
        output_target.exists.return_value = True
        output_target.last_modification_time.return_value = datetime(2018, 1, 1, 10, 0, 0)

        task = _DummyTask()
        task.modification_time_check = True
        task.input = Mock(return_value=input_target)
        task.output = Mock(return_value=output_target)
        self.assertTrue(task.complete())

    def test_complete_when_input_and_output_equal(self):
        target1 = Mock(spec=TargetOnKart)
        target1.exists.return_value = True
        target1.path.return_value = 'path1.pkl'
        target1.last_modification_time.return_value = datetime(2018, 1, 1, 10, 0, 0)

        target2 = Mock(spec=TargetOnKart)
        target2.exists.return_value = True
        target2.path.return_value = 'path2.pkl'
        target2.last_modification_time.return_value = datetime(2018, 1, 1, 9, 0, 0)

        target3 = Mock(spec=TargetOnKart)
        target3.exists.return_value = True
        target3.path.return_value = 'path3.pkl'
        target3.last_modification_time.return_value = datetime(2018, 1, 1, 9, 0, 0)

        task = _DummyTask()
        task.modification_time_check = True
        task.input = Mock(return_value=[target1, target2])
        task.output = Mock(return_value=[target1, target2])
        self.assertTrue(task.complete())

        task.input = Mock(return_value=[target1, target2])
        task.output = Mock(return_value=[target2, target3])
        self.assertFalse(task.complete())

    @staticmethod
    def _target(exists: bool, path: str, mtime: datetime = datetime(2018, 1, 1, 9, 0, 0)) -> Mock:
        target = Mock(spec=TargetOnKart)
        target.exists.return_value = exists
        target.path.return_value = path
        target.last_modification_time.return_value = mtime
        return target

    def test_complete_stops_checking_outputs_at_first_missing(self):
        missing = self._target(False, 'missing.pkl')
        later = self._target(True, 'later.pkl')

        task = _DummyTask()
        task.output = Mock(return_value=[missing, later])

        self.assertFalse(task.complete())
        missing.exists.assert_called_once()
        later.exists.assert_not_called()

    def test_complete_stops_checking_requirements_at_first_incomplete(self):
        output = self._target(True, 'out.pkl')
        incomplete = Mock(spec=gokart.TaskOnKart)
        incomplete.complete.return_value = False
        later = Mock(spec=gokart.TaskOnKart)
        later.complete.return_value = True

        task = _DummyTask()
        task.strict_check = True
        task.output = Mock(return_value=output)
        task.requires = Mock(return_value=[incomplete, later])
        task.input = Mock(return_value=[])

        self.assertFalse(task.complete())
        incomplete.complete.assert_called_once()
        later.complete.assert_not_called()

    def test_complete_stops_checking_inputs_at_first_missing(self):
        output = self._target(True, 'out.pkl')
        missing = self._target(False, 'missing_in.pkl')
        later = self._target(True, 'later_in.pkl')

        task = _DummyTask()
        task.strict_check = True
        task.output = Mock(return_value=output)
        task.requires = Mock(return_value=[])
        task.input = Mock(return_value=[missing, later])

        self.assertFalse(task.complete())
        missing.exists.assert_called_once()
        later.exists.assert_not_called()

    def test_complete_skips_requirements_and_inputs_when_output_missing(self):
        task = _DummyTask()
        task.strict_check = True
        task.output = Mock(return_value=self._target(False, 'out.pkl'))
        task.requires = Mock(return_value=[])
        task.input = Mock(return_value=[])

        self.assertFalse(task.complete())
        task.requires.assert_not_called()
        task.input.assert_not_called()

    def test_complete_evaluates_input_and_output_once_with_modification_time_check(self):
        task = _DummyTask()
        task.modification_time_check = True
        task.output = Mock(return_value=[self._target(True, 'out.pkl', datetime(2018, 1, 1, 10, 0, 0))])
        task.requires = Mock(return_value=[])
        task.input = Mock(return_value=[self._target(True, 'in.pkl', datetime(2018, 1, 1, 9, 0, 0))])

        self.assertTrue(task.complete())
        task.input.assert_called_once()
        task.output.assert_called_once()

    def test_complete_evaluates_output_once_without_checks(self):
        task = _DummyTask()
        task.output = Mock(return_value=[self._target(True, 'out.pkl')])

        self.assertTrue(task.complete())
        task.output.assert_called_once()

    def test_complete_evaluates_output_once_on_rerun(self):
        output = self._target(True, 'out.pkl')
        task = _DummyTask(rerun=True)
        task.output = Mock(return_value=output)

        self.assertFalse(task.complete())
        task.output.assert_called_once()
        output.remove.assert_called_once()

    def test_default_target(self):
        task = _DummyTaskD()
        default_target = task.output()
        self.assertIsInstance(default_target, SingleFileTarget)
        self.assertEqual(f'_DummyTaskD_{task.task_unique_id}.pkl', pathlib.Path(default_target._target.path).name)  # pyright: ignore[reportAttributeAccessIssue]

    def test_clone_with_special_params(self):
        class _DummyTaskRerun(gokart.TaskOnKart[Any]):
            a: luigi.BoolParameter = luigi.BoolParameter(default=False)

        task = _DummyTaskRerun(a=True, rerun=True)
        cloned = task.clone(_DummyTaskRerun)
        cloned_with_explicit_rerun = task.clone(_DummyTaskRerun, rerun=True)
        self.assertTrue(cloned.a)
        self.assertFalse(cloned.rerun)  # do not clone rerun
        self.assertTrue(cloned_with_explicit_rerun.a)
        self.assertTrue(cloned_with_explicit_rerun.rerun)

    def test_make_target_dumps_and_loads_a_data_frame_as_a_single_pickle(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            target = _DummyTaskD(workspace_directory=tmpdir).make_target('data.pkl')
            df = pd.DataFrame({'a': [1, 2], 'b': ['x', 'y']})

            target.dump(df)

            pd.testing.assert_frame_equal(target.load(), df)

    def test_make_target(self):
        task = _DummyTask()
        target = task.make_target('test.txt')
        self.assertIsInstance(target, SingleFileTarget)

    def test_make_target_without_id(self):
        path = _DummyTask().make_target('test.txt', use_unique_id=False).path()
        self.assertEqual(path, os.path.join(_DummyTask().workspace_directory, 'test.txt'))

    def test_make_target_with_processor(self):
        task = _DummyTask()
        processor = XmlFileProcessor()
        target = task.make_target('test.dummy', processor=processor)
        self.assertIsInstance(target, SingleFileTarget)
        target = cast(SingleFileTarget, target)
        self.assertEqual(target._processor, processor)

    def test_get_own_code(self):
        task = _DummyTask()
        task_scripts = 'def output(self):\nreturn []\n'
        self.assertEqual(task.get_own_code().replace(' ', ''), task_scripts.replace(' ', ''))

    def test_make_unique_id_with_own_code(self):
        # Redeclare the same class name to check that only the code change affects the unique id.
        class _MyDummyTaskA(gokart.TaskOnKart[str]):  # pyright: ignore[reportRedeclaration]
            _visible_in_registry = False

            def run(self):
                self.dump('Hello, world!')

        task_unique_id = _MyDummyTaskA(serialized_task_definition_check=False).make_unique_id()
        task_with_code_unique_id = _MyDummyTaskA(serialized_task_definition_check=True).make_unique_id()
        self.assertNotEqual(task_unique_id, task_with_code_unique_id)

        class _MyDummyTaskA(gokart.TaskOnKart[str]):
            _visible_in_registry = False

            def run(self):
                modified_code = 'modify!!'
                self.dump(modified_code)

        task_modified_unique_id = _MyDummyTaskA(serialized_task_definition_check=False).make_unique_id()
        task_modified_with_code_unique_id = _MyDummyTaskA(serialized_task_definition_check=True).make_unique_id()
        self.assertEqual(task_modified_unique_id, task_unique_id)
        self.assertNotEqual(task_modified_with_code_unique_id, task_with_code_unique_id)

    def test_compare_targets_of_different_tasks(self):
        path1 = _DummyTask(param=1).make_target('test.txt').path()
        path2 = _DummyTask(param=2).make_target('test.txt').path()
        self.assertNotEqual(path1, path2, msg='different tasks must generate different targets.')

    def test_make_model_target(self):
        task = _DummyTask()
        target = task.make_model_target('test.zip', save_function=Mock(), load_function=Mock())
        self.assertIsInstance(target, ModelTarget)

    def test_load_with_single_target(self):
        task = _DummyTask()
        target = Mock(spec=TargetOnKart)
        target.load.return_value = 1
        task.input = Mock(return_value=target)

        data = task.load()
        target.load.assert_called_once()
        self.assertEqual(data, 1)

    def test_load_with_single_dict_target(self):
        task = _DummyTask()
        target = Mock(spec=TargetOnKart)
        target.load.return_value = 1
        task.input = Mock(return_value={'target_key': target})

        data = task.load()
        target.load.assert_called_once()
        self.assertEqual(data, {'target_key': 1})

    def test_load_with_keyword(self):
        task = _DummyTask()
        target = Mock(spec=TargetOnKart)
        target.load.return_value = 1
        task.input = Mock(return_value={'target_key': target})

        data = task.load('target_key')
        target.load.assert_called_once()
        self.assertEqual(data, 1)

    def test_load_tuple(self):
        task = _DummyTask()
        target1 = Mock(spec=TargetOnKart)
        target1.load.return_value = 1
        target2 = Mock(spec=TargetOnKart)
        target2.load.return_value = 2
        task.input = Mock(return_value=(target1, target2))

        data = task.load()
        target1.load.assert_called_once()
        target2.load.assert_called_once()
        self.assertEqual(data[0], 1)
        self.assertEqual(data[1], 2)

    def test_load_dictionary_at_once(self):
        task = _DummyTask()
        target1 = Mock(spec=TargetOnKart)
        target1.load.return_value = 1
        target2 = Mock(spec=TargetOnKart)
        target2.load.return_value = 2
        task.input = Mock(return_value={'target_key_1': target1, 'target_key_2': target2})

        data = task.load()
        target1.load.assert_called_once()
        target2.load.assert_called_once()
        self.assertEqual(data['target_key_1'], 1)
        self.assertEqual(data['target_key_2'], 2)

    def test_load_with_task_on_kart(self):
        task = _DummyTask()

        task2 = Mock(spec=gokart.TaskOnKart)
        task2.make_unique_id.return_value = 'task2'
        task2_output = Mock(spec=TargetOnKart)
        task2.output.return_value = task2_output
        task2_output.load.return_value = 1

        # task2 should be in requires' return values
        task.requires = lambda: {'task2': task2}

        actual = task.load(task2)
        self.assertEqual(actual, 1)

    def test_load_with_task_on_kart_should_fail_when_task_on_kart_is_not_in_requires(self):
        """
        if load args is not in requires, it should raise an error.
        """
        task = _DummyTask()

        task2 = Mock(spec=gokart.TaskOnKart)
        task2_output = Mock(spec=TargetOnKart)
        task2.output.return_value = task2_output
        task2_output.load.return_value = 1

        with self.assertRaisesRegex(ValueError, 'should be in requires method'):
            task.load(task2)

    def test_load_with_task_on_kart_list(self):
        task = _DummyTask()

        task2 = Mock(spec=gokart.TaskOnKart)
        task2.make_unique_id.return_value = 'task2'
        task2_output = Mock(spec=TargetOnKart)
        task2.output.return_value = task2_output
        task2_output.load.return_value = 1

        task3 = Mock(spec=gokart.TaskOnKart)
        task3.make_unique_id.return_value = 'task3'
        task3_output = Mock(spec=TargetOnKart)
        task3.output.return_value = task3_output
        task3_output.load.return_value = 2

        # task2 should be in requires' return values
        task.requires = lambda: {'tasks': [task2, task3]}

        load_args: list[gokart.TaskOnKart[int]] = [task2, task3]
        actual = task.load(load_args)
        self.assertEqual(actual, [1, 2])

    def test_load_generator_with_single_target(self):
        task = _DummyTask()
        target = Mock(spec=TargetOnKart)
        target.load.return_value = [1, 2]
        task.input = Mock(return_value=target)
        data = [x for x in task.load_generator()]
        self.assertEqual(data, [[1, 2]])

    def test_load_generator_with_keyword(self):
        task = _DummyTask()
        target = Mock(spec=TargetOnKart)
        target.load.return_value = [1, 2]
        task.input = Mock(return_value={'target_key': target})
        data = [x for x in task.load_generator('target_key')]
        self.assertEqual(data, [[1, 2]])

    def test_load_generator_with_list_task_on_kart(self):
        task = _DummyTask()

        task2 = Mock(spec=gokart.TaskOnKart)
        task2.make_unique_id.return_value = 'task2'
        task2_output = Mock(spec=TargetOnKart)
        task2.output.return_value = task2_output
        task2_output.load.return_value = 1

        task3 = Mock(spec=gokart.TaskOnKart)
        task3.make_unique_id.return_value = 'task3'
        task3_output = Mock(spec=TargetOnKart)
        task3.output.return_value = task3_output
        task3_output.load.return_value = 2

        # task2 should be in requires' return values
        task.requires = lambda: {'tasks': [task2, task3]}

        load_args: list[gokart.TaskOnKart[int]] = [task2, task3]
        actual = [x for x in task.load_generator(load_args)]
        self.assertEqual(actual, [1, 2])

    def test_load_generator_with_dict_targets(self):
        task = _DummyTask()
        target1 = Mock(spec=TargetOnKart)
        target1.load.return_value = 1
        target2 = Mock(spec=TargetOnKart)
        target2.load.return_value = 2
        task.input = Mock(return_value={'a': target1, 'b': target2})
        data = [x for x in task.load_generator()]
        self.assertEqual(data, [1, 2])

    def test_load_generator_with_nested_dict_targets(self):
        task = _DummyTask()
        targets = []
        for i in range(3):
            t = Mock(spec=TargetOnKart)
            t.load.return_value = i
            targets.append(t)
        task.input = Mock(return_value={'a': [targets[0], targets[1]], 'b': {'c': targets[2]}})
        data = [x for x in task.load_generator()]
        self.assertEqual(data, [0, 1, 2])

    def test_dump(self):
        task = _DummyTask()
        target = Mock(spec=TargetOnKart)
        target.path.return_value = 'dummy.pkl'
        task.output = Mock(return_value=target)

        task.dump(1)
        target.dump.assert_called_once()

    @staticmethod
    def _make_required_task() -> Mock:
        required_task = Mock()
        required_task.get_task_family.return_value = 'RequiredTask'
        required_task.output.return_value.path.return_value = 'gs://bucket/required.pkl'
        return required_task

    def test_dump_computes_labels_for_gcs_target(self):
        task = _DummyTask()
        required_task = self._make_required_task()
        task.requires = Mock(return_value=required_task)
        target = Mock(spec=TargetOnKart)
        target.path.return_value = 'gs://bucket/path/data.pkl'
        task.output = Mock(return_value=target)

        task.dump(1)

        required_task.output.assert_called_once()
        kwargs = target.dump.call_args.kwargs
        self.assertIsNotNone(kwargs['task_params'])
        self.assertIsNotNone(kwargs['required_task_outputs'])
        self.assertEqual(kwargs['task_params']['param'], '1')

    def test_dump_skips_label_computation_for_non_gcs_target(self):
        for path in ['s3://bucket/data.pkl', '/tmp/data.pkl', 'in_memory_key', 'gs://bucket/log/task_log/x.pkl']:
            with self.subTest(path=path):
                task = _DummyTask()
                required_task = self._make_required_task()
                task.requires = Mock(return_value=required_task)
                target = Mock(spec=TargetOnKart)
                target.path.return_value = path
                task.output = Mock(return_value=target)

                with patch.object(luigi.Task, 'to_str_params', autospec=True, side_effect=luigi.Task.to_str_params) as to_str_params:
                    task.dump(1)

                self.assertFalse([c for c in to_str_params.call_args_list if c.args[0] is task])
                required_task.output.assert_not_called()
                kwargs = target.dump.call_args.kwargs
                self.assertIsNone(kwargs['task_params'])
                self.assertIsNone(kwargs['required_task_outputs'])

    def test_dump_model_target_skips_label_computation_for_local_path(self):
        task = _DummyTask()
        with tempfile.TemporaryDirectory() as tmp:
            target = ModelTarget(
                file_path=os.path.join(tmp, 'model.zip'),
                temporary_directory=tmp,
                load_function=lambda path: pathlib.Path(path).read_text(),
                save_function=lambda obj, path: pathlib.Path(path).write_text(obj),
            )
            task.output = Mock(return_value=target)
            required_task = self._make_required_task()
            task.requires = Mock(return_value=required_task)

            task.dump('model')

            required_task.output.assert_not_called()
            self.assertTrue(target.exists())

    def test_dump_tolerates_target_whose_path_is_not_stubbed(self):
        task = _DummyTask()
        target = Mock(spec=TargetOnKart)
        task.output = Mock(return_value=target)

        task.dump(1)

        kwargs = target.dump.call_args.kwargs
        self.assertIsNone(kwargs['task_params'])
        self.assertIsNone(kwargs['required_task_outputs'])

    def test_fail_on_empty_dump(self):
        # do not fail
        task = _DummyTask(fail_on_empty_dump=False)
        target = Mock(spec=TargetOnKart)
        target.path.return_value = 'dummy.pkl'
        task.output = Mock(return_value=target)
        task.dump(pd.DataFrame())
        target.dump.assert_called_once()

        # fail
        task = _DummyTask(fail_on_empty_dump=True)
        self.assertRaises(EmptyDumpError, lambda: task.dump(pd.DataFrame()))

    def test_fail_on_empty_dump_with_polars(self):
        try:
            import polars as pl
        except ImportError:
            self.skipTest('polars not installed')

        for empty in [pl.DataFrame(), pl.DataFrame({'a': []})]:
            with self.subTest(empty=empty):
                task = _DummyTask(fail_on_empty_dump=False)
                target = Mock(spec=TargetOnKart)
                target.path.return_value = 'dummy.pkl'
                task.output = Mock(return_value=target)
                task.dump(empty)
                target.dump.assert_called_once()

                with self.assertRaises(EmptyDumpError):
                    _DummyTask(fail_on_empty_dump=True).dump(empty)

        task = _DummyTask(fail_on_empty_dump=True)
        target = Mock(spec=TargetOnKart)
        target.path.return_value = 'dummy.pkl'
        task.output = Mock(return_value=target)
        task.dump(pl.DataFrame({'a': [1]}))
        target.dump.assert_called_once()

    def test_fail_on_empty_dump_does_not_need_polars(self):
        # polars is an optional dependency, so checking for an empty DataFrame must work when it is not installed.
        task = _DummyTask(fail_on_empty_dump=True)
        target = Mock(spec=TargetOnKart)
        target.path.return_value = 'dummy.pkl'
        task.output = Mock(return_value=target)
        with patch.dict('sys.modules', {'polars': None}):
            task.dump(1)
        target.dump.assert_called_once()

    @patch('luigi.configuration.get_config')
    def test_add_configuration(self, mock_config: Mock) -> None:
        mock_config.return_value = {'_DummyTask': {'list_param': '["c", "d"]', 'param': '3', 'bool_param': 'True'}}
        kwargs: dict[str, Any] = {}
        _DummyTask._add_configuration(kwargs, '_DummyTask')
        self.assertEqual(3, kwargs['param'])
        self.assertEqual(['c', 'd'], list(kwargs['list_param']))
        self.assertEqual(True, kwargs['bool_param'])

    @patch('luigi.cmdline_parser.CmdlineParser.get_instance')
    def test_add_cofigureation_evaluation_order(self, mock_cmdline: Mock) -> None:
        """
        in case TaskOnKart._add_configuration will break evaluation order
        @see https://luigi.readthedocs.io/en/stable/parameters.html#parameter-resolution-order
        """

        class DummyTaskAddConfiguration(gokart.TaskOnKart[Any]):
            aa = luigi.IntParameter()

        luigi.configuration.get_config().set('DummyTaskAddConfiguration', 'aa', '3')
        mock_cmdline.return_value = cmdline_parser.CmdlineParser(['DummyTaskAddConfiguration'])
        self.assertEqual(DummyTaskAddConfiguration().aa, 3)

        mock_cmdline.return_value = cmdline_parser.CmdlineParser(['DummyTaskAddConfiguration', '--DummyTaskAddConfiguration-aa', '2'])
        self.assertEqual(DummyTaskAddConfiguration().aa, 2)

    def test_use_rerun_with_inherits(self):
        # All tasks are completed.
        task_c = _DummyTaskC()
        self.assertTrue(task_c.complete())
        self.assertTrue(task_c.requires().complete())  # This is an instance of TaskB.
        self.assertTrue(task_c.requires().requires().complete())  # This is an instance of TaskA.

        luigi.configuration.get_config().set(f'{__name__}._DummyTaskB', 'rerun', 'True')
        task_c = _DummyTaskC()
        self.assertTrue(task_c.complete())
        self.assertFalse(task_c.requires().complete())  # This is an instance of _DummyTaskB.
        self.assertTrue(task_c.requires().requires().complete())  # This is an instance of _DummyTaskA.

        # All tasks are not completed, because _DummyTaskC.rerun = True.
        task_c = _DummyTaskC(rerun=True)
        self.assertFalse(task_c.complete())
        self.assertTrue(task_c.requires().complete())  # This is an instance of _DummyTaskB.
        self.assertTrue(task_c.requires().requires().complete())  # This is an instance of _DummyTaskA.

    def test_significant_flag(self) -> None:
        def _make_task(significant: bool, has_required_task: bool) -> gokart.TaskOnKart[Any]:
            class _MyDummyTaskA(gokart.TaskOnKart[Any]):
                task_namespace = f'{__name__}_{significant}_{has_required_task}'

            class _MyDummyTaskB(gokart.TaskOnKart[Any]):
                task_namespace = f'{__name__}_{significant}_{has_required_task}'

                def requires(self):
                    if has_required_task:
                        return _MyDummyTaskA(significant=significant)
                    return []

            return _MyDummyTaskB()

        x_task = _make_task(significant=True, has_required_task=True)
        y_task = _make_task(significant=False, has_required_task=True)
        z_task = _make_task(significant=False, has_required_task=False)

        self.assertNotEqual(x_task.make_unique_id(), y_task.make_unique_id())
        self.assertEqual(y_task.make_unique_id(), z_task.make_unique_id())

    def test_default_requires(self):
        class _WithoutTaskInstanceParameter(gokart.TaskOnKart[Any]):
            task_namespace = __name__

        class _WithTaskInstanceParameter(gokart.TaskOnKart[Any]):
            task_namespace = __name__
            a_task: gokart.TaskInstanceParameter[Any] = gokart.TaskInstanceParameter()

        without_task = _WithoutTaskInstanceParameter()
        self.assertListEqual(without_task.requires(), [])  # pyright: ignore[reportArgumentType]

        with_task = _WithTaskInstanceParameter(a_task=without_task)
        self.assertEqual(with_task.requires()['a_task'], without_task)  # pyright: ignore[reportArgumentType, reportCallIssue, reportIndexIssue]

    def test_repr(self):
        task = _DummyTaskWithPrivateParameter(
            int_param=1,
            private_int_param=1,
            task_param=_DummySubTaskWithPrivateParameter(),
            list_task_param=[_DummySubTaskWithPrivateParameter(), _DummySubTaskWithPrivateParameter()],
        )
        task_id = task.make_unique_id()
        sub_task_id = _DummySubTaskWithPrivateParameter().make_unique_id()
        expected = (
            f'{__name__}._DummyTaskWithPrivateParameter[{task_id}](int_param=1, private_int_param=1, task_param={__name__}._DummySubTaskWithPrivateParameter({sub_task_id}), '
            f'list_task_param=[{__name__}._DummySubTaskWithPrivateParameter({sub_task_id}), {__name__}._DummySubTaskWithPrivateParameter({sub_task_id})])'
        )
        self.assertEqual(expected, repr(task))

    def test_str(self):
        task = _DummyTaskWithPrivateParameter(
            int_param=1,
            private_int_param=1,
            task_param=_DummySubTaskWithPrivateParameter(),
            list_task_param=[_DummySubTaskWithPrivateParameter(), _DummySubTaskWithPrivateParameter()],
        )
        task_id = task.make_unique_id()
        sub_task_id = _DummySubTaskWithPrivateParameter().make_unique_id()
        expected = (
            f'{__name__}._DummyTaskWithPrivateParameter[{task_id}](int_param=1, task_param={__name__}._DummySubTaskWithPrivateParameter({sub_task_id}), '
            f'list_task_param=[{__name__}._DummySubTaskWithPrivateParameter({sub_task_id}), {__name__}._DummySubTaskWithPrivateParameter({sub_task_id})])'
        )
        self.assertEqual(expected, str(task))

    def test_is_task_on_kart(self):
        self.assertEqual(True, gokart.TaskOnKart.is_task_on_kart(gokart.TaskOnKart()))
        self.assertEqual(False, gokart.TaskOnKart.is_task_on_kart(1))
        self.assertEqual(False, gokart.TaskOnKart.is_task_on_kart([]))
        self.assertEqual(True, gokart.TaskOnKart.is_task_on_kart((gokart.TaskOnKart(), gokart.TaskOnKart())))

    def test_serialize_and_deserialize_default_values(self):
        task: gokart.TaskOnKart[Any] = gokart.TaskOnKart()
        deserialized: gokart.TaskOnKart[Any] = task_register.load_task(None, task.get_task_family(), task.to_str_params())
        self.assertDictEqual(task.to_str_params(), deserialized.to_str_params())

    def test_to_str_params_changes_on_values_and_flags(self):
        class _DummyTaskWithParams(gokart.TaskOnKart[Any]):
            task_namespace = __name__
            param: luigi.Parameter = luigi.Parameter()

        t1 = _DummyTaskWithParams(param='a')
        self.assertEqual(t1.to_str_params(), t1.to_str_params())  # cache
        self.assertEqual(t1.to_str_params(), _DummyTaskWithParams(param='a').to_str_params())  # same value
        self.assertNotEqual(t1.to_str_params(), _DummyTaskWithParams(param='b').to_str_params())  # different value
        self.assertNotEqual(t1.to_str_params(), t1.to_str_params(only_significant=True))

    def test_pickle_round_trip(self):
        # WHY: parallel_scheduling sends tasks to a multiprocessing.Pool, which pickles them.
        task = _DummyTask(param=2)
        task.to_str_params()

        restored = pickle.loads(pickle.dumps(task))

        self.assertEqual(restored, task)
        self.assertEqual(restored.to_str_params(), task.to_str_params())

    def test_get_task_params_reads_dumped_task_params(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            task = _DummyTask(param=2, workspace_directory=tmpdir)
            task.task_log['dummy'] = 'log'
            task._dump_task_log()
            task._dump_task_params()

            self.assertEqual(task.get_task_params(), task.to_str_params(only_significant=True))

    def test_get_module_versions_contains_imported_modules(self):
        module_versions = _DummyTask()._get_module_versions().split('\n')

        self.assertIn(f'luigi=={luigi.__version__}', module_versions)

    def test_get_module_versions_omits_pandas_imported_by_caller(self):
        self.assertIs(sys.modules['pandas'], pd)
        module_versions = _DummyTask()._get_module_versions().split('\n')

        self.assertFalse(any(line.startswith('pandas==') for line in module_versions))

    def test_get_module_versions_omits_unloaded_pandas(self):
        with patch.dict(sys.modules), patch('importlib.metadata.version', wraps=importlib.metadata.version) as version:
            sys.modules.pop('pandas')
            module_versions = _DummyTask()._get_module_versions().split('\n')

            self.assertNotIn('pandas', sys.modules)
            self.assertFalse(any(line.startswith('pandas==') for line in module_versions))
            version.assert_not_called()

    @pytest.mark.usefixtures('_redis_lock_url')
    def test_should_lock_run_does_not_override_run(self):
        class _DummyTaskWithLock(gokart.TaskOnKart[str]):
            def run(self):
                self.dump('hello')

        # The run lock is taken by the gokart worker, not by wrapping `run`. https://github.com/m3dev/gokart/issues/524
        task = _DummyTaskWithLock(should_lock_run=True, complete_check_at_run=False)
        self.assertNotIn('run', vars(task))

    @pytest.mark.usefixtures('_redis_lock_url')
    def test_should_lock_run_warns_that_no_lock_is_taken_without_gokart_worker(self):
        # No Redis server listens on this port: dump() must not connect to it.
        task = _DummyTaskWithLockRun(should_lock_run=True)

        with self.assertWarnsRegex(UserWarning, 'should_lock_run=True, but it is not run by the gokart worker, so no lock is taken'):
            self.assertTrue(luigi.build([task], local_scheduler=True))

        self.assertEqual(cast(TargetOnKart, task.output()).load(), 'hello')

    @pytest.mark.usefixtures('_redis_lock_url')
    def test_should_lock_run_does_not_warn_with_gokart_worker(self):
        task = _DummyTaskWithLockRun(should_lock_run=True)

        with patch('redis.Redis', side_effect=fakeredis.FakeRedis), warnings.catch_warnings():
            warnings.filterwarnings('error', message='.*should_lock_run.*')
            self.assertEqual(gokart.build(task, reset_register=False), 'hello')


@pytest.fixture
def _redis_lock_url(lock_config: Callable[..., None]) -> None:
    lock_config(url='redis://0.0.0.0:12399')


class _DummyTaskWithLockRun(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def run(self):
        self.dump('hello')


class _TaskWithListInputAndOutput(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def requires(self):
        return [_DummyTask()]

    def output(self):
        return [self.make_target('a.pkl'), self.make_target('b.pkl')]


class _TaskWithNonTargetOutput(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def output(self):
        return {'a': [self.make_target('a.pkl')]}


class TestMisuseRaisesAnExceptionRatherThanAnAssert:
    """Not asserts, which python -O would drop."""

    # 'model.gzip' and 'modelzip' end with 'zip' but are not zip files.
    @pytest.mark.parametrize('relative_file_path', ['model.pkl', 'model.gzip', 'modelzip', 'model.ZIP'])
    def test_make_model_target_requires_a_zip_file(self, relative_file_path: str):
        with pytest.raises(ValueError, match='extension must be zip'):
            _DummyTask().make_model_target(relative_file_path, save_function=lambda obj, path: None, load_function=lambda path: None)

    def test_load_by_name_requires_a_dict_input(self):
        with pytest.raises(TypeError, match=r'input must be dict\[str, TargetOnKart\]'):
            _TaskWithListInputAndOutput().load('a')

    def test_dump_without_a_target_requires_a_single_output(self):
        with pytest.raises(TypeError, match='output must be TargetOnKart'):
            _TaskWithListInputAndOutput().dump(1)

    def test_dump_by_name_requires_a_dict_output(self):
        with pytest.raises(TypeError, match=r'output must be dict\[str, TargetOnKart\]'):
            _TaskWithListInputAndOutput().dump(1, 'a')

    def test_dump_by_name_requires_a_target_under_the_name(self):
        with pytest.raises(TypeError, match=r"output\['a'\] is <class 'list'>"):
            _TaskWithNonTargetOutput().dump(1, 'a')


def test_empty_dump_error_is_a_value_error_rather_than_an_assertion_error():
    # An empty DataFrame is a value that dump() does not accept with fail_on_empty_dump=True.
    assert issubclass(EmptyDumpError, ValueError)
    assert not issubclass(EmptyDumpError, AssertionError)


class _LoadSource(gokart.TaskOnKart[int]):
    task_namespace = __name__
    value: luigi.IntParameter = luigi.IntParameter()


class _LoadReader(gokart.TaskOnKart[Any]):
    task_namespace = __name__
    sources: tuple[_LoadSource, ...] = ()
    requires_calls = 0

    def requires(self):
        self.requires_calls += 1
        return {'sources': self.sources}


class LoadTaskListTest(unittest.TestCase):
    def test_load_checks_dependencies_once_per_call(self):
        self._check_dependencies('load')

    def test_load_generator_checks_dependencies_once_per_call(self):
        self._check_dependencies('load_generator')

    def _check_dependencies(self, api: str):
        with tempfile.TemporaryDirectory() as workspace:
            first = _LoadSource(value=1, workspace_directory=workspace)
            second = _LoadSource(value=2, workspace_directory=workspace)
            first.dump(1)
            second.dump(2)
            reader = _LoadReader(workspace_directory=workspace)
            reader.sources = (first, second)
            load = getattr(reader, api)

            self.assertEqual(list(load([])), [])
            self.assertEqual(reader.requires_calls, 0)
            self.assertEqual(list(load([second, first, second])), [2, 1, 2])
            self.assertEqual(reader.requires_calls, 1)

            reader.sources = (first,)
            with self.assertRaisesRegex(ValueError, 'should be in requires method'):
                load([first, second])
            self.assertEqual(reader.requires_calls, 2)


class _GCSMetadataRequiredTask(gokart.TaskOnKart[int]):
    task_namespace = __name__
    gcs_bucket: luigi.Parameter[str] = luigi.Parameter()

    def output(self):
        return make_target(file_path=f'gs://{self.gcs_bucket}/required.pkl')


class _GCSMetadataTask(gokart.TaskOnKart[int]):
    task_namespace = __name__
    gcs_bucket: luigi.Parameter[str] = luigi.Parameter()
    case: luigi.Parameter[str] = luigi.Parameter()

    def requires(self) -> Any:
        required_task = _GCSMetadataRequiredTask(gcs_bucket=self.gcs_bucket)
        return {
            'none': None,
            'all_missing': {'optional': [None, {'inner': None}]},
            'mixed': {'optional': None, 'required': [None, required_task]},
            'present': {'required': [required_task]},
        }[self.case]

    def output(self):
        return make_target(file_path=f'gs://{self.gcs_bucket}/result.pkl')


def _expected_gcs_requirement_metadata(gcs_bucket: str) -> dict[str, Any]:
    return {
        'required': [
            {
                '__gokart_task_name': _GCSMetadataRequiredTask.get_task_family(),
                '__gokart_output_path': f'gs://{gcs_bucket}/required.pkl',
            }
        ]
    }


@pytest.mark.parametrize(
    ('case', 'expected_metadata'),
    [
        pytest.param('none', None, id='none'),
        pytest.param('all_missing', None, id='all_missing'),
        pytest.param('mixed', _expected_gcs_requirement_metadata, id='mixed'),
        pytest.param('present', _expected_gcs_requirement_metadata, id='present'),
    ],
)
def test_dump_gcs_with_optional_requirements(gcs_bucket, case, expected_metadata):
    from google.cloud import storage  # pyright: ignore[reportMissingTypeStubs]

    task = _GCSMetadataTask(gcs_bucket=gcs_bucket, case=case)

    if expected_metadata is not None:
        _GCSMetadataRequiredTask(gcs_bucket=gcs_bucket).dump(1)

    task.dump(42)

    assert task.output().load() == 42

    blob = storage.Client().bucket(gcs_bucket).get_blob('result.pkl')
    assert blob is not None
    metadata = blob.metadata or {}

    if expected_metadata is None:
        assert '__required_task_outputs' not in metadata
    else:
        assert json.loads(metadata['__required_task_outputs']) == expected_metadata(gcs_bucket)


if __name__ == '__main__':
    unittest.main()
