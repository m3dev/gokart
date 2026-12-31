from __future__ import annotations

import contextlib
import inspect
import io
import logging
import multiprocessing
import os
import pickle
import tempfile
import unittest
from concurrent.futures import ProcessPoolExecutor
from copy import copy
from typing import Any, assert_type, cast, get_overloads
from unittest.mock import patch

import luigi
import luigi.mock
from luigi import setup_logging
from luigi.task_register import Register

import gokart
from gokart.build import GokartBuildError, LoggerConfig, TaskDumpConfig, TaskDumpMode, TaskDumpOutputType, _collect_output_paths, process_task_info
from gokart.build import logger as build_logger
from gokart.errors import ChildProcessTaskError
from gokart.target import make_target
from gokart.tree.task_info import make_task_info_as_table
from gokart.utils import add_config


class _DummyTask(gokart.TaskOnKart[str]):
    task_namespace = __name__
    param: luigi.Parameter = luigi.Parameter()

    def output(self):
        return self.make_target('./test/dummy.pkl')

    def run(self):
        self.dump(self.param)


class _DummyTaskTwoOutputs(gokart.TaskOnKart[dict[str, str]]):
    task_namespace = __name__
    param1: luigi.Parameter = luigi.Parameter()
    param2: luigi.Parameter = luigi.Parameter()

    def output(self):
        return {'out1': self.make_target('./test/dummy1.pkl'), 'out2': self.make_target('./test/dummy2.pkl')}

    def run(self):
        self.dump(self.param1, 'out1')
        self.dump(self.param2, 'out2')


class _DummyFailedTask(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise RuntimeError


class _ParallelRunner(gokart.TaskOnKart[str]):
    def requires(self):
        return [_DummyTask(param=str(i)) for i in range(10)]

    def run(self):
        self.dump('done')


class _LoadRequires(gokart.TaskOnKart[str]):
    task: gokart.TaskInstanceParameter[gokart.TaskOnKart[str]] = gokart.TaskInstanceParameter()

    def requires(self):
        return self.task

    def run(self):
        s = self.load(self.task)
        self.dump(s)


class RunTest(unittest.TestCase):
    def setUp(self):
        setup_logging.DaemonLogging._configured = False
        setup_logging.InterfaceLogging._configured = False
        luigi.configuration.LuigiConfigParser._instance = None
        self.config_paths = copy(luigi.configuration.LuigiConfigParser._config_paths)
        luigi.mock.MockFileSystem().clear()
        environ_patcher = patch.dict(os.environ, clear=True)
        environ_patcher.start()
        self.addCleanup(environ_patcher.stop)

    def tearDown(self):
        luigi.configuration.LuigiConfigParser._config_paths = self.config_paths
        setup_logging.DaemonLogging._configured = False
        setup_logging.InterfaceLogging._configured = False

    def test_build(self):
        text = 'test'
        output = gokart.build(_DummyTask(param=text), reset_register=False)
        self.assertEqual(output, text)

    def test_build_parallel(self):
        output = gokart.build(_ParallelRunner(), reset_register=False, workers=20)
        self.assertEqual(output, 'done')

    def test_build_with_parallel_scheduling(self):
        output = gokart.build(_ParallelRunner(), reset_register=False, parallel_scheduling=True)
        self.assertEqual(output, 'done')

    def test_build_with_parallel_scheduling_reruns_dependency(self):
        # WHY: complete() of a rerun task changes its state. With parallel_scheduling it runs on a pickled copy,
        #      and the dependency used to be removed again at run time of the downstream task, which failed until retries got it through.
        with tempfile.TemporaryDirectory() as tmpdir, self.assertNoLogs('gokart.worker', level=logging.ERROR):
            task = _LoadRequires(task=_DummyTask(param='new', rerun=True, workspace_directory=tmpdir), workspace_directory=tmpdir)
            output = gokart.build(task, reset_register=False, parallel_scheduling=True)
        self.assertEqual(output, 'new')

    def test_read_config(self):
        class _DummyTask(gokart.TaskOnKart[Any]):
            task_namespace = 'test_read_config'
            param: luigi.Parameter = luigi.Parameter()

            def run(self):
                self.dump(self.param)

        os.environ.setdefault('test_param', 'test')
        config_file_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'config', 'test_config.ini')
        add_config(config_file_path)
        # param is read from the config file.
        output = gokart.build(_DummyTask(), reset_register=False)  # pyright: ignore[reportCallIssue]
        self.assertIsInstance(output, str)
        self.assertEqual(output, 'test')

    def test_build_dict_outputs(self):
        param_dict = {
            'out1': 'test1',
            'out2': 'test2',
        }
        output = gokart.build(_DummyTaskTwoOutputs(param1=param_dict['out1'], param2=param_dict['out2']), reset_register=False)
        assert_type(output, dict[str, str])
        self.assertEqual(output, param_dict)

    def test_failed_task(self):
        with self.assertRaises(GokartBuildError):
            gokart.build(_DummyFailedTask(), reset_register=False, log_level=logging.CRITICAL)

    def test_load_requires(self):
        text = 'test'
        output = gokart.build(_LoadRequires(task=_DummyTask(param=text)), reset_register=False)
        self.assertEqual(output, text)

    def test_build_with_child_task_error(self):
        class CheckException(Exception):
            pass

        class FailTask(gokart.TaskOnKart[Any]):
            def run(self):
                raise CheckException()

        t = FailTask()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(t, reset_register=False, log_level=logging.CRITICAL)
        e = cm.exception
        self.assertEqual(len(e.raised_exceptions), 1)
        self.assertIsInstance(e.raised_exceptions[t.make_unique_id()][0], CheckException)

    def test_build_does_not_leak_failure_event_handlers(self):
        def count_failure_handlers() -> int:
            return len(gokart.TaskOnKart._event_callbacks.get(gokart.TaskOnKart, {}).get(luigi.Event.FAILURE, set()))

        before = count_failure_handlers()
        gokart.build(_DummyTask(param='test'), reset_register=False)
        with self.assertRaises(GokartBuildError):
            gokart.build(_DummyFailedTask(), reset_register=False, log_level=logging.CRITICAL)
        self.assertEqual(count_failure_handlers(), before)


class LoggerConfigTest(unittest.TestCase):
    def test_logger_config(self):
        for level, enable_expected, disable_expected in (
            (logging.INFO, logging.INFO, logging.DEBUG),
            (logging.DEBUG, logging.DEBUG, logging.NOTSET),
            (logging.CRITICAL, logging.CRITICAL, logging.ERROR),
        ):
            with self.subTest(level=level, enable_expected=enable_expected, disable_expected=disable_expected), LoggerConfig(level) as lc:
                self.assertTrue(lc.logger.isEnabledFor(enable_expected))
                self.assertTrue(not lc.logger.isEnabledFor(disable_expected))

    def test_logger_config_restores_previous_disable_level(self):
        original_disable = logging.root.manager.disable
        self.addCleanup(logging.disable, original_disable)
        logging.disable(logging.WARNING)

        with LoggerConfig(logging.ERROR):
            pass

        self.assertEqual(logging.root.manager.disable, logging.WARNING)


class ProcessTaskInfoTest(unittest.TestCase):
    def test_process_task_info(self):
        task = _DummyTask(param='test')
        for config in (
            TaskDumpConfig(mode=TaskDumpMode.TREE, output_type=TaskDumpOutputType.PRINT),
            TaskDumpConfig(mode=TaskDumpMode.TABLE, output_type=TaskDumpOutputType.PRINT),
        ):
            with LoggerConfig(level=logging.INFO):
                from gokart.build import logger

                log_stream = io.StringIO()
                handler = logging.StreamHandler(log_stream)

                handler.setLevel(logging.INFO)
                logger.addHandler(handler)
                process_task_info(task, config)
                logger.removeHandler(handler)
                handler.close()
                self.assertIn(member=str(task.make_unique_id()), container=log_stream.getvalue())

    def test_process_task_info_dump_tree_writes_under_task_workspace_directory(self):
        with tempfile.TemporaryDirectory() as workspace, tempfile.TemporaryDirectory() as cwd:
            task = _DummyTask(param='test', workspace_directory=os.path.join(workspace, 'custom') + '/')

            with _chdir(cwd):
                process_task_info(task, TaskDumpConfig(mode=TaskDumpMode.TREE, output_type=TaskDumpOutputType.DUMP))

            dumped = task.make_target(f'log/task_info/{type(task).__name__}.txt').load()
            # WHY: a .txt target loads back as a list of lines.
            self.assertEqual(gokart.make_task_info_as_tree_str(task).split('\n'), dumped)
            self.assertTrue(os.path.exists(task.make_target(f'log/task_info/{type(task).__name__}.txt').path()))
            self.assertFalse(os.path.exists(os.path.join(cwd, 'resources')))

    def test_process_task_info_dump_table_writes_under_task_workspace_directory(self):
        with tempfile.TemporaryDirectory() as workspace, tempfile.TemporaryDirectory() as cwd:
            task = _DummyTask(param='test', workspace_directory=os.path.join(workspace, 'custom') + '/')

            with _chdir(cwd):
                process_task_info(task, TaskDumpConfig(mode=TaskDumpMode.TABLE, output_type=TaskDumpOutputType.DUMP))

            dumped = task.make_target(f'log/task_info/{type(task).__name__}.pkl').load()
            self.assertEqual(make_task_info_as_table(task).shape, dumped.shape)
            self.assertTrue(os.path.exists(task.make_target(f'log/task_info/{type(task).__name__}.pkl').path()))
            self.assertFalse(os.path.exists(os.path.join(cwd, 'resources')))


class _NonPersistentByDefaultTask(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def make_target(self, relative_file_path=None, use_unique_id=True, processor=None, persist=False):
        return super().make_target(relative_file_path, use_unique_id=use_unique_id, processor=processor, persist=persist)

    def output(self):
        return self.make_target('non_persistent.pkl')

    def run(self):
        self.dump('done')


class _DumpPathCollidingTask(gokart.TaskOnKart[str]):
    """Its default-style output lives exactly where the dump of its own task info would be written."""

    task_namespace = __name__
    suffix = 'pkl'

    def output(self):
        return self.make_target(f'log/task_info/{type(self).__name__}.{self.suffix}', persist=True)

    def run(self):
        self.dump('expected')


class _DumpTxtPathCollidingTask(_DumpPathCollidingTask):
    suffix = 'txt'


class ProcessTaskInfoDumpSafetyTest(unittest.TestCase):
    def test_dump_does_not_use_in_memory_target_when_make_target_defaults_to_non_persistent(self):
        for mode in (TaskDumpMode.TREE, TaskDumpMode.TABLE):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as workspace:
                task = _NonPersistentByDefaultTask(workspace_directory=workspace + '/')

                gokart.build(
                    task,
                    reset_register=False,
                    log_level=logging.CRITICAL,
                    task_dump_config=TaskDumpConfig(mode=mode, output_type=TaskDumpOutputType.DUMP),
                )

                dumped_files = [f for _, _, files in os.walk(os.path.join(workspace, 'log', 'task_info')) for f in files]
                self.assertEqual(1, len(dumped_files))

    def test_dump_refuses_to_overwrite_a_task_output_that_has_not_run_yet(self):
        for mode, task_cls in ((TaskDumpMode.TABLE, _DumpPathCollidingTask), (TaskDumpMode.TREE, _DumpTxtPathCollidingTask)):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as workspace:
                task = task_cls(workspace_directory=workspace + '/')

                with self.assertRaisesRegex(ValueError, 'task_info'):
                    gokart.build(
                        task,
                        reset_register=False,
                        log_level=logging.CRITICAL,
                        task_dump_config=TaskDumpConfig(mode=mode, output_type=TaskDumpOutputType.DUMP),
                    )

                self.assertFalse(task.output().exists())

    def test_dump_refuses_to_overwrite_a_cached_task_output(self):
        with tempfile.TemporaryDirectory() as workspace:
            task = _DumpPathCollidingTask(workspace_directory=workspace + '/')
            task.output().dump('cached')

            with self.assertRaisesRegex(ValueError, 'task_info'):
                gokart.build(
                    task,
                    reset_register=False,
                    log_level=logging.CRITICAL,
                    task_dump_config=TaskDumpConfig(mode=TaskDumpMode.TABLE, output_type=TaskDumpOutputType.DUMP),
                )

            self.assertEqual('cached', task.output().load())


class _AbsoluteOutputTask(gokart.TaskOnKart[str]):
    """Its output is the file the dump reaches through the (relative) workspace_directory, but spelled as an absolute path."""

    task_namespace = __name__

    def output(self):
        dump_path = os.path.join(os.path.abspath(self.workspace_directory), 'log', 'task_info', f'{type(self).__name__}_{self.make_unique_id()}.pkl')
        return make_target(dump_path)

    def run(self):
        self.dump('expected')


class _SharedTaskIdDep(gokart.TaskOnKart[str]):
    """Instances differing only in the insignificant workspace_directory and output_relative_path share a task_id."""

    task_namespace = __name__
    output_relative_path: luigi.Parameter[str] = luigi.Parameter(significant=False)

    def output(self):
        return self.make_target(self.output_relative_path, use_unique_id=False)

    def run(self):
        self.dump('dep')


class _TwoWorkspaceDepsRoot(gokart.TaskOnKart[str]):
    task_namespace = __name__
    first_workspace: luigi.Parameter[str] = luigi.Parameter(significant=False)
    colliding_relative_path: luigi.Parameter[str] = luigi.Parameter(significant=False)

    def requires(self):
        return [
            _SharedTaskIdDep(workspace_directory=self.first_workspace, output_relative_path='first.pkl'),
            _SharedTaskIdDep(workspace_directory=self.workspace_directory, output_relative_path=self.colliding_relative_path),
        ]

    def run(self):
        self.dump('root')


class _LocalTargetDep(gokart.TaskOnKart[str]):
    task_namespace = __name__
    path: luigi.Parameter[str] = luigi.Parameter()

    def output(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return luigi.LocalTarget(self.path)

    def run(self):
        with self.output().open('w') as f:
            f.write('x')


class _LocalTargetDepRoot(gokart.TaskOnKart[str]):
    task_namespace = __name__
    dep_path: luigi.Parameter[str] = luigi.Parameter()

    def requires(self):
        return _LocalTargetDep(path=self.dep_path)

    def run(self):
        self.dump('root')


# WHY: a leaf is only skipped when Python reuses a freed leaf's id, which needs many branches to happen reliably.
_INSTANCE_CACHE_BRANCHES = 150


class _InstanceCacheLeaf(gokart.TaskOnKart[str]):
    task_namespace = __name__
    output_relative_path: luigi.Parameter[str] = luigi.Parameter(significant=False)

    def output(self):
        return self.make_target(self.output_relative_path, use_unique_id=False)

    def run(self):
        self.dump('leaf')


class _InstanceCacheBranch(gokart.TaskOnKart[str]):
    """Builds its leaf lazily, so the leaf is freed as soon as the traversal leaves this branch."""

    task_namespace = __name__
    index: luigi.IntParameter = luigi.IntParameter()
    leaf_relative_path: luigi.Parameter[str] = luigi.Parameter(significant=False)

    def requires(self):
        return _InstanceCacheLeaf(workspace_directory=self.workspace_directory, output_relative_path=self.leaf_relative_path)

    def run(self):
        self.dump('branch')


class _InstanceCacheRoot(gokart.TaskOnKart[str]):
    task_namespace = __name__
    colliding_relative_path: luigi.Parameter[str] = luigi.Parameter(significant=False)
    colliding_index: luigi.IntParameter = luigi.IntParameter(significant=False)

    def requires(self):
        return [
            _InstanceCacheBranch(
                index=i,
                leaf_relative_path=self.colliding_relative_path if i == self.colliding_index else f'leaf_{i}.pkl',
                workspace_directory=self.workspace_directory,
            )
            for i in range(_INSTANCE_CACHE_BRANCHES)
        ]

    def run(self):
        self.dump('root')


class _PathlessTarget(luigi.Target):
    def exists(self) -> bool:  # pyright: ignore[reportIncompatibleMethodOverride]
        return True


class _PathlessTargetDep(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def output(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return _PathlessTarget()

    def run(self):
        pass


class _PathlessTargetDepRoot(gokart.TaskOnKart[str]):
    task_namespace = __name__

    def requires(self):
        return _PathlessTargetDep()

    def run(self):
        self.dump('root')


class ProcessTaskInfoDumpEdgeCasesTest(unittest.TestCase):
    def test_dump_detects_collision_between_absolute_output_and_relative_dump_path(self):
        with tempfile.TemporaryDirectory() as cwd, _chdir(cwd):
            task = _AbsoluteOutputTask(workspace_directory='ws/')
            task.output().dump('cached')

            with self.assertRaisesRegex(ValueError, 'task_info'):
                process_task_info(task, TaskDumpConfig(mode=TaskDumpMode.TABLE, output_type=TaskDumpOutputType.DUMP))

            self.assertEqual('cached', task.output().load())

    def test_dump_visits_every_task_instance_even_when_task_ids_match(self):
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as workspace:
            probe = _TwoWorkspaceDepsRoot(first_workspace=first + '/', colliding_relative_path='unused', workspace_directory=workspace + '/')
            colliding = f'log/task_info/_TwoWorkspaceDepsRoot_{probe.make_unique_id()}.pkl'
            task = _TwoWorkspaceDepsRoot(first_workspace=first + '/', colliding_relative_path=colliding, workspace_directory=workspace + '/')
            first_dep, second_dep = task.requires()
            self.assertEqual(first_dep.task_id, second_dep.task_id)
            second_dep.output().dump('cached')

            with self.assertRaisesRegex(ValueError, 'task_info'):
                process_task_info(task, TaskDumpConfig(mode=TaskDumpMode.TABLE, output_type=TaskDumpOutputType.DUMP))

            self.assertEqual('cached', second_dep.output().load())

    def test_dump_visits_every_task_instance_when_luigi_instance_cache_is_disabled(self):
        # WHY: a leaf is freed once its branch is done, so Python may give its id to a later leaf; the collision check must not skip that one.
        Register.disable_instance_cache()
        try:
            with tempfile.TemporaryDirectory() as workspace:
                task = _InstanceCacheRoot(colliding_relative_path='unused.pkl', colliding_index=-1, workspace_directory=workspace + '/')
                visited: dict[int, gokart.TaskOnKart[Any]] = {}
                output_paths: set[str] = set()

                _collect_output_paths(task, visited, output_paths)

                expected = {os.path.realpath(os.path.join(workspace, f'leaf_{i}.pkl')) for i in range(_INSTANCE_CACHE_BRANCHES)}
                self.assertEqual(set(), expected - output_paths)
        finally:
            Register.clear_instance_cache()

    def test_dump_skips_dependency_outputs_that_are_not_files(self):
        with tempfile.TemporaryDirectory() as workspace:
            task = _PathlessTargetDepRoot(workspace_directory=workspace + '/')

            gokart.build(
                task,
                reset_register=False,
                log_level=logging.CRITICAL,
                task_dump_config=TaskDumpConfig(mode=TaskDumpMode.TREE, output_type=TaskDumpOutputType.DUMP),
            )

            dumped_files = [f for _, _, files in os.walk(os.path.join(workspace, 'log', 'task_info')) for f in files]
            self.assertEqual(1, len(dumped_files))

    def test_dump_accepts_dependency_returning_plain_luigi_local_target(self):
        for mode in (TaskDumpMode.TREE, TaskDumpMode.TABLE):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as workspace:
                task = _LocalTargetDepRoot(dep_path=os.path.join(workspace, 'dep.txt'), workspace_directory=workspace + '/')

                gokart.build(
                    task,
                    reset_register=False,
                    log_level=logging.CRITICAL,
                    task_dump_config=TaskDumpConfig(mode=mode, output_type=TaskDumpOutputType.DUMP),
                )

                dumped_files = [f for _, _, files in os.walk(os.path.join(workspace, 'log', 'task_info')) for f in files]
                self.assertEqual(1, len(dumped_files))


@contextlib.contextmanager
def _chdir(path: str):
    previous = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(previous)


class TestBuildHasNoLockRetry(unittest.TestCase):
    def test_build_passes_the_removed_lock_retry_arguments_to_luigi(self):
        with self.assertRaises(luigi.parameter.UnknownParameterException):
            gokart.build(_DummyTask(param='a'), reset_register=False, log_level=logging.CRITICAL, task_lock_exception_max_tries=1)
        with self.assertRaises(luigi.parameter.UnknownParameterException):
            gokart.build(_DummyTask(param='a'), reset_register=False, log_level=logging.CRITICAL, task_lock_exception_max_wait_seconds=1)


class TestBuildTaskDumpConfig(unittest.TestCase):
    def test_build_returns_output_with_task_dump_config(self):
        task = _DummyTask(param='a')
        config = TaskDumpConfig(mode=TaskDumpMode.TREE, output_type=TaskDumpOutputType.PRINT)
        with self.assertLogs('gokart.build', level=logging.INFO) as logs:
            output = gokart.build(task, reset_register=False, log_level=logging.INFO, task_dump_config=config)
        assert_type(output, str)
        self.assertEqual(output, 'a')
        self.assertIn(task.make_unique_id(), '\n'.join(logs.output))
        self.assertIsNone(gokart.build(task, return_value=False, reset_register=False, task_dump_config=config))

    def test_build_raises_on_unsupported_task_dump_config(self):
        handlers_before = list(build_logger.handlers)
        with self.assertRaises(ValueError):
            # WHY: the ignore checks that the overloads take task_dump_config and check its type; it is an error if the type is not checked.
            gokart.build(_DummyTask(param='a'), reset_register=False, task_dump_config='tree')  # pyright: ignore[reportArgumentType]
        self.assertEqual(build_logger.handlers, handlers_before)


class TestBuildOverloads(unittest.TestCase):
    def test_overloads_take_the_same_parameters_as_the_implementation(self):
        # WHY: the overloads repeat the parameters of build; a parameter missing from them falls into **env_params and loses its type check.
        def parameters(f: Any) -> list[str]:
            return list(inspect.signature(f).parameters)

        overloads = get_overloads(gokart.build)
        self.assertEqual(len(overloads), 2)
        for overload in overloads:
            self.assertEqual(parameters(overload), parameters(gokart.build))


class TestBuildFailedAndSchedulingFailed(unittest.TestCase):
    def test_build_raises_exception_on_failed_and_scheduling_failed(self):
        """Test that build() raises GokartBuildError when FAILED_AND_SCHEDULING_FAILED occurs"""

        # Create a mock result object with FAILED_AND_SCHEDULING_FAILED status
        class MockResult:
            def __init__(self):
                self.status = luigi.LuigiStatusCode.FAILED_AND_SCHEDULING_FAILED
                self.summary_text = 'Task failed and scheduling failed'

        # Mock luigi.build to return FAILED_AND_SCHEDULING_FAILED status
        with patch('luigi.build') as mock_luigi_build:
            mock_luigi_build.return_value = MockResult()

            # This should now raise GokartBuildError after the fix
            with self.assertRaises(GokartBuildError):
                gokart.build(_DummyTask(param='test'), reset_register=False, log_level=logging.CRITICAL)

    def test_build_not_raises_exception_on_scheduling_failed_only(self):
        """Test that build() raises GokartBuildError when SCHEDULING_FAILED occurs"""

        # Create a mock result object with SCHEDULING_FAILED status
        class MockResult:
            def __init__(self):
                self.status = luigi.LuigiStatusCode.SCHEDULING_FAILED
                self.summary_text = 'Task scheduling failed'

        # Mock luigi.build to return SCHEDULING_FAILED status
        with patch('luigi.build') as mock_luigi_build:
            mock_luigi_build.return_value = MockResult()

            # This should raise GokartBuildError after the fix
            with self.assertRaises(GokartBuildError):
                gokart.build(_DummyTask(param='test'), reset_register=False, log_level=logging.CRITICAL)


class _MissingExternalTask(luigi.ExternalTask):
    task_namespace = __name__
    path: luigi.Parameter = luigi.Parameter()

    def output(self) -> Any:
        return luigi.LocalTarget(self.path)


class _DependsOnMissingExternal(gokart.TaskOnKart[int]):
    task_namespace = __name__
    path: luigi.Parameter = luigi.Parameter()

    def requires(self) -> Any:
        return _MissingExternalTask(path=self.path)

    def run(self):
        self.dump(1)


class _NeedsUnavailableResource(gokart.TaskOnKart[int]):
    task_namespace = __name__

    # WHY: luigi treats an unconfigured resource as having 1 unit, so asking for 2 is never satisfiable; the odd name keeps a developer's luigi.cfg out of it
    def process_resources(self) -> dict[str, int]:
        return {'_gokart_test_not_run': 2}

    def run(self):
        self.dump(1)


class TestBuildMissingExternal(unittest.TestCase):
    def test_build_raises_when_external_dependency_is_missing(self):
        """MISSING_EXT must not look like a success (the task never ran)."""
        for return_value in (True, False):
            with self.subTest(return_value=return_value), tempfile.TemporaryDirectory() as d:
                task = _DependsOnMissingExternal(path=os.path.join(d, 'missing'))
                with self.assertRaises(GokartBuildError) as cm:
                    gokart.build(task, return_value=return_value, reset_register=False, log_level=logging.CRITICAL)
                self.assertEqual(cm.exception.status, luigi.LuigiStatusCode.MISSING_EXT)
                self.assertEqual(cm.exception.raised_exceptions, {})


class TestBuildNotRun(unittest.TestCase):
    def test_build_raises_when_task_cannot_run(self):
        """NOT_RUN: the task needs more of an unconfigured resource (1 unit) than the scheduler has, so it is never run."""
        with tempfile.TemporaryDirectory() as d:
            task = _NeedsUnavailableResource(workspace_directory=d)
            with self.assertRaises(GokartBuildError) as cm:
                gokart.build(task, return_value=False, reset_register=False, log_level=logging.CRITICAL)
            self.assertEqual(cm.exception.status, luigi.LuigiStatusCode.NOT_RUN)
            self.assertEqual(cm.exception.raised_exceptions, {})


class _FailsOnce(gokart.TaskOnKart[int]):
    """Fails on its first run and succeeds on the retry. The marker file works with workers > 1, where runs happen in forked processes."""

    task_namespace = __name__

    def run(self):
        marker = os.path.join(self.workspace_directory, 'failed_once')
        if not os.path.exists(marker):
            open(marker, 'w').close()
            raise ValueError('first run fails')
        self.dump(1)


class _CompleteRaises(luigi.Task):
    task_namespace = __name__

    def complete(self) -> bool:
        raise RuntimeError('complete() failed')


class _RootWithRetriedDependency(gokart.TaskOnKart[int]):
    """Requires a task that succeeds on a retry, so luigi reports SUCCESS_WITH_RETRY whatever happens to the other dependency."""

    task_namespace = __name__
    other: luigi.Parameter = luigi.Parameter()
    path: luigi.Parameter = luigi.Parameter(default='')

    def requires(self) -> Any:
        others: dict[str, Any] = {
            'none': [],
            'missing_external': _MissingExternalTask(path=self.path),
            'complete_raises': _CompleteRaises(),
            'resource_never_granted': _NeedsUnavailableResource(workspace_directory=self.workspace_directory),
        }
        return [_FailsOnce(workspace_directory=self.workspace_directory), others[self.other]]

    def run(self):
        self.dump(1)


class TestBuildRootTaskNotComplete(unittest.TestCase):
    """#690: luigi reports SUCCESS_WITH_RETRY when every failed task succeeded on a retry, even if the root task never ran."""

    def setUp(self):
        self.config_paths = copy(luigi.configuration.LuigiConfigParser._config_paths)
        self.addCleanup(self._restore_config)
        tmp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(tmp_dir.cleanup)
        self.tmp_dir = tmp_dir.name
        config_path = os.path.join(self.tmp_dir, 'luigi.cfg')
        with open(config_path, 'w') as f:
            # WHY: luigi disables a task once it has failed retry_count times, so 2 allows one retry.
            #      The retry needs keep_alive and no retry delay; the idle limit lets the worker stop while the root task stays blocked.
            #      wait_jitter defaults to 5.0, which adds a random sleep of up to 5 seconds on every keep-alive wait and slows the test down.
            f.write(
                '[scheduler]\nretry_count=2\nretry_delay=0\n[gokart_worker]\nkeep_alive=true\nwait_interval=0.1\nwait_jitter=0\nmax_keep_alive_idle_duration=1 second\n'
            )
        luigi.configuration.LuigiConfigParser._instance = None
        add_config(config_path)

    def _restore_config(self):
        luigi.configuration.LuigiConfigParser._config_paths = self.config_paths
        luigi.configuration.LuigiConfigParser._instance = None

    def test_build_raises_when_root_task_did_not_complete(self):
        for other in ('missing_external', 'complete_raises', 'resource_never_granted'):
            for return_value in (True, False):
                with self.subTest(other=other, return_value=return_value), tempfile.TemporaryDirectory() as workspace:
                    task = _RootWithRetriedDependency(other=other, path=os.path.join(self.tmp_dir, 'missing'), workspace_directory=workspace)
                    with self.assertRaises(GokartBuildError) as cm:
                        gokart.build(task, return_value=return_value, reset_register=False, log_level=logging.CRITICAL)
                    self.assertEqual(cm.exception.status, luigi.LuigiStatusCode.SUCCESS_WITH_RETRY)
                    self.assertIn(f'{task.get_task_family()}[{task.make_unique_id()}] did not complete.', str(cm.exception))
                    self.assertEqual(list(cm.exception.raised_exceptions), [_FailsOnce(workspace_directory=workspace).make_unique_id()])

    def test_build_returns_output_when_root_task_completed_after_retry(self):
        for workers in (1, 2):
            with self.subTest(workers=workers), tempfile.TemporaryDirectory() as workspace:
                task = _RootWithRetriedDependency(other='none', workspace_directory=workspace)
                self.assertEqual(gokart.build(task, reset_register=False, log_level=logging.CRITICAL, workers=workers), 1)

    def test_build_returns_output_when_root_task_is_already_done(self):
        with tempfile.TemporaryDirectory() as workspace:
            task = _RootWithRetriedDependency(other='none', workspace_directory=workspace)
            gokart.build(task, reset_register=False, log_level=logging.CRITICAL)
            self.assertEqual(gokart.build(task, reset_register=False, log_level=logging.CRITICAL), 1)


class TestGokartBuildErrorStatus(unittest.TestCase):
    def test_status_defaults_to_none(self):
        self.assertIsNone(GokartBuildError('msg', raised_exceptions={}).status)

    def test_failed_task_has_failed_status(self):
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(_DummyFailedTask(), reset_register=False, log_level=logging.CRITICAL)
        self.assertEqual(cm.exception.status, luigi.LuigiStatusCode.FAILED)


def _raise_gokart_build_error() -> None:
    raise GokartBuildError('build failed', raised_exceptions={'Task(a=1)': [ValueError('boom')]}, status=luigi.LuigiStatusCode.FAILED)


class TestGokartBuildErrorPickle(unittest.TestCase):
    def test_pickle_round_trip_keeps_message_and_attributes(self):
        error = GokartBuildError('build failed', raised_exceptions={'Task(a=1)': [ValueError('boom')]}, status=luigi.LuigiStatusCode.MISSING_EXT)
        error.extra = 'kept'  # type: ignore[attr-defined]

        restored = pickle.loads(pickle.dumps(error))

        self.assertIsInstance(restored, GokartBuildError)
        self.assertEqual(str(restored), 'build failed')
        self.assertEqual(restored.args, ('build failed',))
        self.assertEqual(list(restored.raised_exceptions), ['Task(a=1)'])
        self.assertEqual([repr(e) for e in restored.raised_exceptions['Task(a=1)']], [repr(ValueError('boom'))])
        self.assertEqual(restored.status, luigi.LuigiStatusCode.MISSING_EXT)
        self.assertEqual(restored.extra, 'kept')

    def test_error_raised_in_child_process_reaches_parent(self):
        with ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context('spawn')) as executor, self.assertRaises(GokartBuildError) as cm:
            executor.submit(_raise_gokart_build_error).result(timeout=60)
        self.assertEqual(str(cm.exception), 'build failed')
        self.assertEqual(list(cm.exception.raised_exceptions), ['Task(a=1)'])
        self.assertEqual(cm.exception.status, luigi.LuigiStatusCode.FAILED)


class _ErrorWithRequiredArgument(Exception):
    def __init__(self, message: str, code: int) -> None:
        super().__init__(message)
        self.code = code


class _FailWithValueError(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise ValueError('boom')


_raised_in_run: list[BaseException] = []


class _FailWithRecordedError(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        error = ValueError('recorded')
        _raised_in_run.append(error)
        raise error


class _FailWithSystemExit(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise SystemExit(3)


class _FailWithUnpicklableError(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise _ErrorWithRequiredArgument('cannot be unpickled', code=1)


_TEST_PROCESS_ID = os.getpid()


def _rebuild_only_in_child_process(message: str) -> _ErrorOnlyLoadableInChildProcess:
    if os.getpid() == _TEST_PROCESS_ID:
        raise ModuleNotFoundError('the module of this exception is importable only in the worker process')
    return _ErrorOnlyLoadableInChildProcess(message)


class _ErrorOnlyLoadableInChildProcess(Exception):
    """Unpickling works in the worker process but fails in the parent, like an exception class imported only in run()."""

    def __reduce__(self) -> tuple[Any, ...]:
        return (_rebuild_only_in_child_process, self.args)


class _FailWithErrorOnlyLoadableInChildProcess(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise _ErrorOnlyLoadableInChildProcess('loadable only in the child')


class _ErrorWithReduceDroppingState(Exception):
    """Like many library exceptions, its __reduce__ rebuilds it from args only, so attributes such as __notes__ are not pickled."""

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), self.args)


class _FailWithErrorWithReduceDroppingState(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise _ErrorWithReduceDroppingState('state is dropped by pickle')


class _FailWithGokartBuildError(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        # WHY: like a task that calls gokart.build itself and lets its GokartBuildError propagate.
        raise GokartBuildError('nested build failed', raised_exceptions={'Inner': [ValueError('inner')]}, status=luigi.LuigiStatusCode.FAILED)


class _UnprintableError(Exception):
    def __str__(self) -> str:
        raise RuntimeError('__str__ is broken')


class _FailWithUnprintableError(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise _UnprintableError()


def _rebuild_as_non_exception(message: str) -> str:
    return message


class _ErrorReducedToNonException(Exception):
    def __reduce__(self) -> tuple[Any, ...]:
        return (_rebuild_as_non_exception, self.args)


class _FailWithErrorReducedToNonException(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise _ErrorReducedToNonException('not an exception after unpickling')


class _FailWithBrokenOnFailure(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def run(self):
        raise ValueError('original failure')

    def on_failure(self, exception: BaseException) -> str:
        raise RuntimeError('on_failure is broken')


class _PlainLuigiFailTask(luigi.Task):
    task_namespace = __name__

    def run(self):
        raise ValueError('plain luigi task failed')


class _RequirePlainLuigiFailTask(gokart.TaskOnKart[Any]):
    task_namespace = __name__

    def requires(self) -> Any:
        return _PlainLuigiFailTask()

    def run(self):
        self.dump('done')


class TestBuildRaisedExceptionsWithMultipleWorkers(unittest.TestCase):
    """With workers > 1, a task runs and fails in a forked process, so its exception has to be sent back to the parent."""

    def test_raised_exceptions_has_exception_of_failed_task(self):
        task = _FailWithValueError()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        exceptions = cm.exception.raised_exceptions[task.make_unique_id()]
        self.assertEqual(len(exceptions), 1)
        self.assertIsInstance(exceptions[0], ValueError)
        self.assertEqual(str(exceptions[0]), 'boom')
        self.assertIn("raise ValueError('boom')", '\n'.join(exceptions[0].__notes__))
        # WHY: pickle drops __traceback__, which is why the note carries the child's traceback.
        self.assertIsNone(exceptions[0].__traceback__)

    def test_single_worker_keeps_the_raised_exception_without_note(self):
        # WHY: pins the difference from workers > 1: in-process, the same object arrives with its traceback and no note.
        _raised_in_run.clear()
        task = _FailWithRecordedError()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=1, log_level=logging.CRITICAL)

        exceptions = cm.exception.raised_exceptions[task.make_unique_id()]
        self.assertEqual(len(exceptions), 1)
        self.assertIs(exceptions[0], _raised_in_run[0])
        self.assertIsNotNone(exceptions[0].__traceback__)
        self.assertFalse(hasattr(exceptions[0], '__notes__'))

    def test_base_exception_is_collected_as_with_a_single_worker(self):
        for workers in (1, 2):
            with self.subTest(workers=workers):
                task = _FailWithSystemExit()
                with self.assertRaises(GokartBuildError) as cm:
                    gokart.build(task, reset_register=False, workers=workers, log_level=logging.CRITICAL)

                exceptions = cm.exception.raised_exceptions[task.make_unique_id()]
                self.assertEqual(len(exceptions), 1)
                self.assertIsInstance(exceptions[0], SystemExit)
                self.assertEqual(cast(SystemExit, exceptions[0]).code, 3)

    def test_exception_that_cannot_be_unpickled_becomes_child_process_task_error(self):
        task = _FailWithUnpicklableError()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        exceptions = cm.exception.raised_exceptions[task.make_unique_id()]
        self.assertEqual(len(exceptions), 1)
        error = exceptions[0]
        self.assertIsInstance(error, ChildProcessTaskError)
        assert isinstance(error, ChildProcessTaskError)
        self.assertEqual(error.type_name, f'{__name__}._ErrorWithRequiredArgument')
        self.assertEqual(error.message, 'cannot be unpickled')
        self.assertIn("raise _ErrorWithRequiredArgument('cannot be unpickled', code=1)", error.traceback)
        self.assertIn(error.traceback, '\n'.join(error.__notes__))

    def test_exception_that_the_parent_cannot_unpickle_becomes_child_process_task_error(self):
        task = _FailWithErrorOnlyLoadableInChildProcess()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        error = cm.exception.raised_exceptions[task.make_unique_id()][0]
        self.assertIsInstance(error, ChildProcessTaskError)
        assert isinstance(error, ChildProcessTaskError)
        self.assertEqual(error.type_name, f'{__name__}._ErrorOnlyLoadableInChildProcess')
        self.assertEqual(error.message, 'loadable only in the child')

    def test_traceback_note_is_kept_when_reduce_drops_the_exception_state(self):
        task = _FailWithErrorWithReduceDroppingState()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        error = cm.exception.raised_exceptions[task.make_unique_id()][0]
        self.assertIsInstance(error, _ErrorWithReduceDroppingState)
        self.assertIn("raise _ErrorWithReduceDroppingState('state is dropped by pickle')", '\n'.join(getattr(error, '__notes__', [])))

    def test_gokart_build_error_raised_in_task_is_sent_back_as_is(self):
        task = _FailWithGokartBuildError()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        error = cm.exception.raised_exceptions[task.make_unique_id()][0]
        self.assertIsInstance(error, GokartBuildError)
        assert isinstance(error, GokartBuildError)
        self.assertEqual(str(error), 'nested build failed')
        self.assertEqual([repr(e) for e in error.raised_exceptions['Inner']], [repr(ValueError('inner'))])
        self.assertEqual(error.status, luigi.LuigiStatusCode.FAILED)
        self.assertIn('Traceback in the worker process', '\n'.join(error.__notes__))

    def test_exception_whose_str_raises_is_sent_back(self):
        task = _FailWithUnprintableError()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        self.assertIsInstance(cm.exception.raised_exceptions[task.make_unique_id()][0], _UnprintableError)

    def test_unpickled_object_that_is_not_an_exception_becomes_child_process_task_error(self):
        task = _FailWithErrorReducedToNonException()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        error = cm.exception.raised_exceptions[task.make_unique_id()][0]
        self.assertIsInstance(error, ChildProcessTaskError)
        assert isinstance(error, ChildProcessTaskError)
        self.assertEqual(error.message, 'not an exception after unpickling')

    def test_exception_is_sent_back_even_if_on_failure_raises(self):
        task = _FailWithBrokenOnFailure()
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(task, reset_register=False, workers=2, log_level=logging.CRITICAL)

        exceptions = cm.exception.raised_exceptions[task.make_unique_id()]
        self.assertEqual([str(e) for e in exceptions], ['original failure'])

    def test_failure_of_non_gokart_task_raises_gokart_build_error(self):
        # WHY: the FAILURE handler of gokart.build is registered on TaskOnKart, so a plain luigi task is not collected.
        with self.assertRaises(GokartBuildError) as cm:
            gokart.build(_RequirePlainLuigiFailTask(), reset_register=False, workers=2, log_level=logging.CRITICAL)
        self.assertEqual(cm.exception.raised_exceptions, {})

    def test_failure_handler_runs_only_once(self):
        # WHY: the handler runs in the forked child, so the count lives in shared memory to be visible here.
        calls = multiprocessing.get_context('fork').Value('i', 0)

        def count_failure(task: Any, exception: Exception) -> None:
            with calls.get_lock():
                calls.value += 1

        _FailWithValueError.event_handler(luigi.Event.FAILURE)(count_failure)
        self.addCleanup(_FailWithValueError.remove_event_handler, luigi.Event.FAILURE, count_failure)

        with self.assertRaises(GokartBuildError):
            gokart.build(_FailWithValueError(), reset_register=False, workers=2, log_level=logging.CRITICAL)
        self.assertEqual(calls.value, 1)


if __name__ == '__main__':
    unittest.main()
