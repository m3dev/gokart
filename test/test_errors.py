import ast
import importlib
import pickle
import typing
from pathlib import Path

import pytest

import gokart
import gokart.errors
from test.util import run_pyright

_ERROR_NAMES = [
    'GokartBuildError',
    'EmptyDumpError',
    'ChildProcessTaskError',
    'PandasTypeError',
    'InMemoryTargetError',
    'LockLostError',
    'ConditionalConflictError',
    'UnsupportedConditionalWritesError',
]

_LEGACY_IMPORT_PATHS = [
    ('gokart.build', 'GokartBuildError'),
    ('gokart.task', 'EmptyDumpError'),
    ('gokart.worker', 'ChildProcessTaskError'),
    ('gokart.pandas_type_config', 'PandasTypeError'),
    ('gokart.in_memory.repository', 'InMemoryTargetError'),
    ('gokart.conflict_prevention_lock.object_storage_lock', 'LockLostError'),
    ('gokart.conflict_prevention_lock.object_storage_lock', 'ConditionalConflictError'),
    ('gokart.conflict_prevention_lock.s3_lock_store', 'UnsupportedConditionalWritesError'),
]


@pytest.mark.parametrize('name', _ERROR_NAMES)
def test_every_error_is_importable_from_gokart_errors_and_is_a_gokart_error(name: str):
    error = getattr(gokart.errors, name)

    assert issubclass(error, gokart.errors.GokartError)
    assert name in gokart.errors.__all__


def test_gokart_error_is_an_exception():
    assert issubclass(gokart.errors.GokartError, Exception)


def test_empty_dump_error_is_still_a_value_error():
    assert issubclass(gokart.errors.EmptyDumpError, ValueError)


@pytest.mark.parametrize('name', [n for n in _ERROR_NAMES if n != 'EmptyDumpError'])
def test_other_errors_do_not_gain_value_error(name: str):
    assert not issubclass(getattr(gokart.errors, name), ValueError)


@pytest.mark.parametrize(('module_name', 'name'), _LEGACY_IMPORT_PATHS)
def test_legacy_import_path_is_the_same_class(module_name: str, name: str):
    assert getattr(importlib.import_module(module_name), name) is getattr(gokart.errors, name)


def test_gokart_errors_does_not_import_other_gokart_modules():
    # `import gokart.errors` always runs gokart/__init__.py, so sys.modules cannot show this; check the source instead.
    tree = ast.parse((Path(gokart.errors.__file__)).read_text())
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)
        elif isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)

    assert [m for m in imported if m.split('.')[0] == 'gokart'] == []


def test_child_process_task_error_pickle_round_trip():
    original = gokart.errors.ChildProcessTaskError('mod.Foo', 'boom', 'Traceback ...')

    restored = pickle.loads(pickle.dumps(original))

    assert isinstance(restored, gokart.errors.ChildProcessTaskError)
    assert (restored.type_name, restored.message, restored.traceback) == ('mod.Foo', 'boom', 'Traceback ...')
    assert str(restored) == 'mod.Foo: boom'


def test_gokart_build_error_type_hints_resolve_at_runtime():
    # Annotations are strings (`from __future__ import annotations`), so every name they use must exist in the module at runtime.
    hints = typing.get_type_hints(gokart.errors.GokartBuildError.__init__)

    assert 'status' in hints


def test_legacy_import_paths_are_explicit_re_exports_for_pyright():
    # reportPrivateImportUsage flags `from gokart.build import GokartBuildError` when the re-export is implicit; an identity test cannot see that.
    code = ''.join(f'from {module_name} import {name}\n' for module_name, name in _LEGACY_IMPORT_PATHS)

    assert run_pyright(code) == []
