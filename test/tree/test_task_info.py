from __future__ import annotations

import unittest
from typing import Any
from unittest.mock import patch

import luigi
from luigi import setup_logging
from luigi.mock import MockFileSystem, MockTarget

import gokart
from gokart.tree.task_info import dump_task_info_table, dump_task_info_tree, make_task_info_as_tree_str, make_task_info_tree


class _SubTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    param: luigi.IntParameter = luigi.IntParameter()

    def output(self):
        return self.make_target('sub_task.txt')

    def run(self):
        self.dump(f'task uid = {self.make_unique_id()}')


class _Task(gokart.TaskOnKart[str]):
    task_namespace = __name__
    param: luigi.IntParameter = luigi.IntParameter(default=10)
    sub: gokart.TaskInstanceParameter[_SubTask] = gokart.TaskInstanceParameter(default=_SubTask(param=20))

    def requires(self):
        return self.sub

    def output(self):
        return self.make_target('task.txt')

    def run(self):
        self.dump(f'task uid = {self.make_unique_id()}')


class _DoubleLoadSubTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    sub1: gokart.TaskInstanceParameter[gokart.TaskOnKart[Any]] = gokart.TaskInstanceParameter()
    sub2: gokart.TaskInstanceParameter[gokart.TaskOnKart[Any]] = gokart.TaskInstanceParameter()

    def output(self):
        return self.make_target('sub_task.txt')

    def run(self):
        self.dump(f'task uid = {self.make_unique_id()}')


def test_simple_tree_abbreviates_shared_task() -> None:
    leaf = _SubTask(param=2)
    shared = _Task(param=1, sub=leaf)
    root = _DoubleLoadSubTask(sub1=shared, sub2=shared)

    assert gokart.make_task_info_as_tree_str(root) == (
        f'\n└─-(PENDING) _DoubleLoadSubTask[{root.make_unique_id()}]'
        f'\n   |--(PENDING) _Task[{shared.make_unique_id()}]'
        f'\n   |  └─-(PENDING) _SubTask[{leaf.make_unique_id()}]'
        f'\n   └─-(PENDING) _Task[{shared.make_unique_id()}]'
        '\n      └─- ...'
    )


class TestInfo(unittest.TestCase):
    def setUp(self) -> None:
        MockFileSystem().clear()
        setup_logging.DaemonLogging._configured = False
        setup_logging.InterfaceLogging._configured = False

    def tearDown(self) -> None:
        setup_logging.DaemonLogging._configured = False
        setup_logging.InterfaceLogging._configured = False

    @patch('luigi.LocalTarget', new=lambda path, **kwargs: MockTarget(path, **kwargs))
    def test_make_tree_info_pending(self):
        task = _Task(param=1, sub=_SubTask(param=2))

        # check before running
        tree = make_task_info_as_tree_str(task)
        expected = r"""
└─-\(PENDING\) _Task\[[a-z0-9]*\]
   └─-\(PENDING\) _SubTask\[[a-z0-9]*\]$"""
        self.assertRegex(tree, expected)

    @patch('luigi.LocalTarget', new=lambda path, **kwargs: MockTarget(path, **kwargs))
    def test_make_tree_info_complete(self):
        task = _Task(param=1, sub=_SubTask(param=2))

        # check after sub task runs
        gokart.build(task, reset_register=False)
        tree = make_task_info_as_tree_str(task)
        expected = r"""
└─-\(COMPLETE\) _Task\[[a-z0-9]*\]
   └─-\(COMPLETE\) _SubTask\[[a-z0-9]*\]$"""
        self.assertRegex(tree, expected)

    @patch('luigi.LocalTarget', new=lambda path, **kwargs: MockTarget(path, **kwargs))
    def test_make_tree_info_abbreviation(self):
        task = _DoubleLoadSubTask(
            sub1=_Task(param=1, sub=_SubTask(param=2)),
            sub2=_Task(param=1, sub=_SubTask(param=2)),
        )

        # check after sub task runs
        gokart.build(task, reset_register=False)
        tree = make_task_info_as_tree_str(task)
        expected = r"""
└─-\(COMPLETE\) _DoubleLoadSubTask\[[a-z0-9]*\]
   \|--\(COMPLETE\) _Task\[[a-z0-9]*\]
   \|  └─-\(COMPLETE\) _SubTask\[[a-z0-9]*\]
   └─-\(COMPLETE\) _Task\[[a-z0-9]*\]
      └─- \.\.\.$"""
        self.assertRegex(tree, expected)

    @patch('luigi.LocalTarget', new=lambda path, **kwargs: MockTarget(path, **kwargs))
    def test_make_tree_info_not_compress(self):
        task = _DoubleLoadSubTask(
            sub1=_Task(param=1, sub=_SubTask(param=2)),
            sub2=_Task(param=1, sub=_SubTask(param=2)),
        )

        # check after sub task runs
        gokart.build(task, reset_register=False)
        tree = make_task_info_as_tree_str(task, abbr=False)
        expected = r"""
└─-\(COMPLETE\) _DoubleLoadSubTask\[[a-z0-9]*\]
   \|--\(COMPLETE\) _Task\[[a-z0-9]*\]
   \|  └─-\(COMPLETE\) _SubTask\[[a-z0-9]*\]
   └─-\(COMPLETE\) _Task\[[a-z0-9]*\]
      └─-\(COMPLETE\) _SubTask\[[a-z0-9]*\]$"""
        self.assertRegex(tree, expected)

    @patch('luigi.LocalTarget', new=lambda path, **kwargs: MockTarget(path, **kwargs))
    def test_make_tree_info_not_compress_ignore_task(self):
        task = _DoubleLoadSubTask(
            sub1=_Task(param=1, sub=_SubTask(param=2)),
            sub2=_Task(param=1, sub=_SubTask(param=2)),
        )

        # check after sub task runs
        gokart.build(task, reset_register=False)
        tree = make_task_info_as_tree_str(task, abbr=False, ignore_task_names=['_Task'])
        expected = r"""
└─-\(COMPLETE\) _DoubleLoadSubTask\[[a-z0-9]*\]$"""
        self.assertRegex(tree, expected)

    @patch('luigi.LocalTarget', new=lambda path, **kwargs: MockTarget(path, **kwargs))
    def test_make_tree_info_with_cache(self):
        task = _DoubleLoadSubTask(
            sub1=_Task(param=1, sub=_SubTask(param=2)),
            sub2=_Task(param=1, sub=_SubTask(param=2)),
        )

        # check child task_info is the same object
        tree = make_task_info_tree(task)
        self.assertTrue(tree.children_task_infos[0] is tree.children_task_infos[1])


class _TaskInfoExampleTaskA(gokart.TaskOnKart[Any]):
    task_namespace = __name__


class _TaskInfoExampleTaskB(gokart.TaskOnKart[Any]):
    task_namespace = __name__


class _TaskInfoExampleTaskC(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def requires(self):
        return {'taskA': _TaskInfoExampleTaskA(), 'taskB': _TaskInfoExampleTaskB()}

    def run(self):
        self.dump('DONE')


class TestTaskInfoTable(unittest.TestCase):
    def test_dump_task_info_table(self):
        with patch('gokart.target.SingleFileTarget.dump') as mock_obj:
            dump_task_info_table(task=_TaskInfoExampleTaskC(), task_info_dump_path='path.csv', ignore_task_names=['_TaskInfoExampleTaskB'])
            dumped_data = mock_obj.call_args.kwargs['obj']

            self.assertEqual(set(dumped_data['name']), {'_TaskInfoExampleTaskA', '_TaskInfoExampleTaskC'})
            self.assertEqual(
                set(dumped_data.columns), {'name', 'unique_id', 'output_paths', 'params', 'processing_time', 'is_complete', 'task_log', 'requires'}
            )


class TestTaskInfoTree(unittest.TestCase):
    def test_dump_task_info_tree(self):
        with patch('gokart.target.SingleFileTarget.dump') as mock_obj:
            dump_task_info_tree(task=_TaskInfoExampleTaskC(), task_info_dump_path='path.pkl', ignore_task_names=['_TaskInfoExampleTaskB'])
            dumped_data = mock_obj.call_args.kwargs['obj']

            self.assertEqual(dumped_data.name, '_TaskInfoExampleTaskC')
            self.assertEqual(dumped_data.children_task_infos[0].name, '_TaskInfoExampleTaskA')

            self.assertEqual(dumped_data.requires.keys(), {'taskA', 'taskB'})
            self.assertEqual(dumped_data.requires['taskA'].name, '_TaskInfoExampleTaskA')
            self.assertEqual(dumped_data.requires['taskB'].name, '_TaskInfoExampleTaskB')

    def test_dump_task_info_tree_with_invalid_path_extention(self):
        with patch('gokart.target.SingleFileTarget.dump') as mock_obj:
            self.dumped_data = None

            def _side_effect(obj):
                self.dumped_data = obj

            mock_obj.side_effect = _side_effect
            with self.assertRaisesRegex(ValueError, r'must be `\.pkl`'):
                dump_task_info_tree(task=_TaskInfoExampleTaskC(), task_info_dump_path='path.csv', ignore_task_names=['_TaskInfoExampleTaskB'])
