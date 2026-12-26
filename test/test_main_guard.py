import ast
from pathlib import Path


def test_main_guard_is_last_in_test_modules():
    for path in Path(__file__).parent.rglob('test_*.py'):
        body = ast.parse(path.read_text(encoding='utf-8')).body
        for node in body[:-1]:
            if isinstance(node, ast.If):
                assert ast.unparse(node.test) != "__name__ == '__main__'", f'{path}:{node.lineno}'
