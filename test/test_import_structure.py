import ast
import importlib.util
import pkgutil
import subprocess
import sys
from pathlib import Path

import pytest

import gokart

_PACKAGE_DIR = Path(gokart.__file__).parent


def _submodule_names() -> list[str]:
    return sorted(m.name for m in pkgutil.walk_packages([str(_PACKAGE_DIR)], prefix='gokart.'))


@pytest.mark.parametrize('module_name', _submodule_names())
def test_submodule_can_be_imported_alone(module_name: str):
    # A fresh interpreter (-I) so that modules already imported by pytest cannot hide a circular import.
    result = subprocess.run([sys.executable, '-I', '-c', f'import {module_name}'], check=False, capture_output=True, text=True)

    assert result.returncode == 0, result.stderr


def test_submodule_list_is_not_empty():
    assert 'gokart.task' in _submodule_names()
    assert importlib.util.find_spec('gokart.parameter') is not None


@pytest.mark.parametrize(
    'path', sorted(p for p in _PACKAGE_DIR.rglob('*.py') if p != _PACKAGE_DIR / '__init__.py'), ids=lambda p: str(p.relative_to(_PACKAGE_DIR))
)
def test_submodule_does_not_import_top_level_package(path: Path):
    # `import gokart` makes name resolution (`gokart.TaskOnKart`) depend on the import order of gokart/__init__.py.
    tree = ast.parse(path.read_text())
    bare_imports = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Import) and any(alias.name == 'gokart' for alias in node.names)]
    from_imports = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module == 'gokart' and node.level == 0]

    assert bare_imports + from_imports == []
