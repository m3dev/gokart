import os
import unittest
from typing import Any
from unittest.mock import patch

import luigi
import luigi.mock

import gokart


class _DummyTask(gokart.TaskOnKart[Any]):
    task_namespace = __name__
    param: luigi.StrParameter = luigi.StrParameter()


class RunTest(unittest.TestCase):
    output: str

    def setUp(self):
        luigi.configuration.LuigiConfigParser._instance = None
        luigi.mock.MockFileSystem().clear()
        environ_patcher = patch.dict(os.environ, clear=True)
        environ_patcher.start()
        self.addCleanup(environ_patcher.stop)

    @patch('sys.argv', new=['main', f'{__name__}._DummyTask', '--param', 'test', '--log-level=CRITICAL', '--local-scheduler'])
    def test_run(self):
        config_file_path = os.path.join(os.path.dirname(__name__), 'config', 'test_config.ini')
        luigi.configuration.LuigiConfigParser.add_config_path(config_file_path)
        os.environ.setdefault('test_param', 'test')
        with self.assertRaises(SystemExit) as exit_code:
            gokart.run()
        self.assertEqual(exit_code.exception.code, 0)

    @patch('sys.argv', new=['main', f'{__name__}._DummyTask', '--log-level=CRITICAL', '--local-scheduler'])
    def test_run_with_undefined_environ(self):
        config_file_path = os.path.join(os.path.dirname(__name__), 'config', 'test_config.ini')
        luigi.configuration.LuigiConfigParser.add_config_path(config_file_path)
        with self.assertRaises(luigi.parameter.MissingParameterException):
            gokart.run()

    @patch(
        'sys.argv',
        new=[
            'main',
            '--tree-info-mode=simple',
            '--tree-info-output-path=tree.txt',
            f'{__name__}._DummyTask',
            '--param',
            'test',
            '--log-level=CRITICAL',
            '--local-scheduler',
        ],
    )
    @patch('luigi.LocalTarget', new=lambda path, **kwargs: luigi.mock.MockTarget(path, **kwargs))
    def test_run_tree_info(self):
        config_file_path = os.path.join(os.path.dirname(__name__), 'config', 'test_config.ini')
        luigi.configuration.LuigiConfigParser.add_config_path(config_file_path)
        os.environ.setdefault('test_param', 'test')
        tree_info = gokart.tree_info(mode='simple', output_path='tree.txt')
        with self.assertRaises(SystemExit):
            gokart.run()
        # WHY: a .txt target loads back as a list of lines.
        self.assertEqual(gokart.make_task_info_as_tree_str(_DummyTask(param='test')).split('\n'), tree_info.output().load())


if __name__ == '__main__':
    unittest.main()
