import tempfile
import unittest
from collections import Counter
from typing import Any

import luigi

import gokart
from gokart.tree.task_info import make_task_info_as_tree_str
from gokart.tree.task_info_formatter import RequiredTask, _make_requires_info, make_task_info_tree


class _RequiredTaskExampleTaskA(gokart.TaskOnKart[Any]):
    task_namespace = __name__


class TestMakeRequiresInfo(unittest.TestCase):
    def test_make_requires_info_with_task_on_kart(self):
        requires = _RequiredTaskExampleTaskA()
        resulted = _make_requires_info(requires=requires)
        expected = RequiredTask(name=requires.__class__.__name__, unique_id=requires.make_unique_id())
        self.assertEqual(resulted, expected)

    def test_make_requires_info_with_list(self):
        requires = [_RequiredTaskExampleTaskA()]
        resulted = _make_requires_info(requires=requires)
        expected = [RequiredTask(name=require.__class__.__name__, unique_id=require.make_unique_id()) for require in requires]
        self.assertEqual(resulted, expected)

    def test_make_requires_info_with_generator(self):
        def _requires_gen():
            return (_RequiredTaskExampleTaskA() for _ in range(2))

        resulted = _make_requires_info(requires=_requires_gen())
        expected = [RequiredTask(name=require.__class__.__name__, unique_id=require.make_unique_id()) for require in _requires_gen()]
        self.assertEqual(resulted, expected)

    def test_make_requires_info_with_dict(self):
        requires = {'taskA': _RequiredTaskExampleTaskA()}
        resulted = _make_requires_info(requires=requires)
        expected = {key: RequiredTask(name=require.__class__.__name__, unique_id=require.make_unique_id()) for key, require in requires.items()}
        self.assertEqual(resulted, expected)

    def test_make_requires_info_with_none(self):
        self.assertEqual(_make_requires_info(None), [])
        self.assertEqual(_make_requires_info({'optional': None}), {'optional': []})

    def test_make_requires_info_with_invalid(self):
        requires = [1, 2]
        with self.assertRaises(TypeError):
            _make_requires_info(requires=requires)


class _NoDependenciesTask(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def requires(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return None
     
    def output(self):
        return self.make_target('output.pkl')

    def run(self):
        self.dump('ok')


_detail_calls: Counter[str] = Counter()
_complete_calls: Counter[str] = Counter()


class _CountingTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    name: luigi.Parameter = luigi.Parameter()
    dependencies: luigi.ListParameter = luigi.ListParameter(default=())

    def requires(self):
        return [_CountingTask(name=dep, workspace_directory=self.workspace_directory, dependencies=_DIAMOND[dep]) for dep in self.dependencies]

    def output(self):
        return self.make_target(f'{self.name}.pkl')

    def complete(self) -> bool:
        _complete_calls[self.name] += 1
        return super().complete()

    def get_info(self, only_significant: bool = False):
        _detail_calls['params'] += 1
        return super().get_info(only_significant)

    def get_processing_time(self):
        _detail_calls['time'] += 1
        return super().get_processing_time()

    def get_task_log(self):
        _detail_calls['log'] += 1
        return super().get_task_log()

    def run(self):
        self.dump(self.name)


# A -> B, C -> D (shared leaf)
_DIAMOND: dict[str, tuple[str, ...]] = {'A': ('B', 'C'), 'B': ('D',), 'C': ('D',), 'D': ()}


class TestMakeTaskInfoTree(unittest.TestCase):
    def setUp(self) -> None:
        _complete_calls.clear()
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def _diamond_root(self) -> _CountingTask:
        return _CountingTask(name='A', dependencies=_DIAMOND['A'], workspace_directory=self._tmp.name)

    def test_tree_accepts_none_dependencies(self):
        task = _NoDependenciesTask(workspace_directory=self._tmp.name)
        self.assertEqual(gokart.build(task), 'ok')

        info = make_task_info_tree(task)

        self.assertEqual(info.requires, [])
        self.assertEqual(info.children_task_infos, [])

    def test_tree_only_reads_details_when_requested(self):
        root = self._diamond_root()
        _detail_calls.clear()
        make_task_info_as_tree_str(root, abbr=False)
        self.assertEqual(_detail_calls, {})
        self.assertEqual(_complete_calls, {'A': 1, 'B': 1, 'C': 1, 'D': 1})

        tree = make_task_info_as_tree_str(root, details=True)
        self.assertEqual(_detail_calls, {'params': 4, 'time': 4, 'log': 4})
        self.assertEqual(tree.count('time=unknown, task_log={}'), 4)

    def test_complete_is_called_once_per_task_in_diamond_dependency(self):
        make_task_info_tree(self._diamond_root())
        self.assertEqual(dict(_complete_calls), {'A': 1, 'B': 1, 'C': 1, 'D': 1})

    def test_task_info_reflects_completion_state(self):
        root = self._diamond_root()
        _CountingTask(name='D', workspace_directory=self._tmp.name).run()
        _complete_calls.clear()

        info = make_task_info_tree(root)

        self.assertEqual(info.is_complete, 'PENDING')
        b, c = info.children_task_infos
        self.assertEqual([b.name, c.name], ['_CountingTask', '_CountingTask'])
        self.assertEqual([b.is_complete, c.is_complete], ['PENDING', 'PENDING'])
        self.assertEqual(b.children_task_infos[0].is_complete, 'COMPLETE')
        self.assertEqual(c.children_task_infos[0].is_complete, 'COMPLETE')

    def test_shared_task_is_the_same_task_info(self):
        info = make_task_info_tree(self._diamond_root())
        b, c = info.children_task_infos
        self.assertIs(b.children_task_infos[0], c.children_task_infos[0])

    def test_rerun_task_is_completed_check_once_and_pending(self):
        leaf = _CountingTask(name='D', workspace_directory=self._tmp.name)
        leaf.run()
        rerun_leaf = _CountingTask(name='D', workspace_directory=self._tmp.name, rerun=True)
        _complete_calls.clear()

        info = make_task_info_tree(rerun_leaf)

        self.assertEqual(info.is_complete, 'PENDING')
        self.assertEqual(_complete_calls['D'], 1)
        self.assertFalse(leaf.output().exists())
