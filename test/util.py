import json
import os
import subprocess
import sys
import tempfile
import uuid

import luigi


# TODO: use pytest.fixture to share this functionality with other tests
def _get_temporary_directory():
    _uuid = str(uuid.uuid4())
    return os.path.abspath(os.path.join(os.path.dirname(__name__), f'temporary-{_uuid}'))


class PlainLuigiTask(luigi.Task):
    """A plain luigi.Task (not a TaskOnKart) that succeeds by writing to `path`."""

    task_namespace = __name__
    path: luigi.Parameter[str] = luigi.Parameter()

    def output(self):  # pyright: ignore[reportIncompatibleMethodOverride]
        return luigi.LocalTarget(self.path)

    def run(self):
        with self.output().open('w') as f:
            f.write('ok')


def run_pyright(code: str) -> list[tuple[str, str]]:
    """Type-checks `code` with pyright and returns (rule, first line of message) of each diagnostic."""
    with tempfile.TemporaryDirectory() as tmpdir:
        path = os.path.join(tmpdir, 'test_code.py')
        with open(path, 'w') as f:
            f.write(code)
        # cwd is tmpdir so that pyright does not pick up the strict settings in this repository's pyproject.toml.
        # --outputjson also skips pyright-python's check for a newer version on PyPI.
        result = subprocess.run(
            [sys.executable, '-m', 'pyright', '--outputjson', '--pythonpath', sys.executable, path],
            check=False,
            cwd=tmpdir,
            capture_output=True,
            text=True,
        )
    # pyright exits with 1 when it reports diagnostics, and with other codes when it fails to run.
    assert result.returncode in (0, 1), result.stdout + result.stderr
    output = json.loads(result.stdout)
    # Some diagnostics, such as syntax errors, have no rule.
    return [(d.get('rule', ''), d['message'].splitlines()[0]) for d in output['generalDiagnostics']]
