import json
import os
import re
import subprocess
import sys
import tempfile
import uuid
from collections.abc import Callable
from typing import Any

import luigi
import luigi.configuration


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


class LuigiConfig:
    """Changes luigi's config for one test, and restores every section it touched as written.

    A section is saved before it is first changed, so a section from the developer's luigi.cfg survives the test.
    """

    def __init__(self) -> None:
        self._config = luigi.configuration.get_config()
        self._saved: dict[str, dict[str, str] | None] = {}

    def _save(self, section: str) -> None:
        if section in self._saved:
            return
        if not self._config.has_section(section):
            self._saved[section] = None
            return
        defaults = self._config.defaults()
        # raw, so that a `${ENV}` reference is restored as written. items() also returns the [DEFAULT] values, which are
        # not options of the section; an option that the section sets to the same value as [DEFAULT] is dropped too, which
        # keeps its effective value.
        self._saved[section] = {name: value for name, value in self._config.items(section, raw=True) if defaults.get(name) != value}

    def set(self, section: str, name: str, value: str) -> None:
        self._save(section)
        # luigi's parser adds a missing section on set
        self._config.set(section, name, value)

    def section(self, section: str) -> Callable[..., None]:
        """Empty the section, so that the developer's options do not leak into the test, and return a setter for it."""
        self._save(section)
        self._config.remove_section(section)
        self._config.add_section(section)

        def _set(**values: str) -> None:
            for name, value in values.items():
                self.set(section, name, value)

        return _set

    def restore(self) -> None:
        # Restore every section even if one fails, so that the others do not leak into later tests.
        errors: list[Exception] = []
        for section, options in self._saved.items():
            try:
                self._config.remove_section(section)
                if options is not None:
                    self._config.add_section(section)
                    for name, value in options.items():
                        self._config.set(section, name, value)
            except Exception as e:
                e.add_note(f'while restoring the luigi config section [{section}]')
                errors.append(e)
        if len(errors) == 1:
            raise errors[0]
        if errors:
            raise ExceptionGroup('failed to restore the luigi config', errors)


def run_pyright(code: str) -> list[tuple[str, str]]:
    """Type-checks `code` with pyright and returns (rule, parameter name) of each diagnostic.

    The parameter name is taken from the message, so that the tests do not depend on pyright's wording, which changes between releases.
    The first line of the message is returned instead when it names no parameter.
    """
    with tempfile.TemporaryDirectory() as tmpdir:
        path = os.path.join(tmpdir, 'test_code.py')
        with open(path, 'w') as f:
            f.write(code)
        # pyright looks for a config file from cwd upwards, so an empty one in tmpdir keeps it from picking up the strict settings
        # in this repository's pyproject.toml, or any other config above the temporary directory.
        with open(os.path.join(tmpdir, 'pyrightconfig.json'), 'w') as f:
            f.write('{}')
        # --outputjson also skips pyright-python's check for a newer version on PyPI.
        # pyright translates its messages by the locale in LC_ALL, LC_MESSAGES, LANG or LANGUAGE (e.g. ja), so force English, which _rule_and_parameter parses.
        result = subprocess.run(
            [sys.executable, '-m', 'pyright', '--outputjson', '--pythonpath', sys.executable, path],
            check=False,
            cwd=tmpdir,
            env={**os.environ, 'VSCODE_NLS_CONFIG': json.dumps({'locale': 'en'})},
            capture_output=True,
            text=True,
        )
    # pyright exits with 1 when it reports diagnostics, and with other codes when it fails to run.
    assert result.returncode in (0, 1), result.stdout + result.stderr
    output = json.loads(result.stdout)
    return [_rule_and_parameter(d) for d in output['generalDiagnostics']]


def _rule_and_parameter(diagnostic: dict[str, Any]) -> tuple[str, str]:
    message = diagnostic['message'].splitlines()[0]
    match = re.search(r'parameter "(\w+)"', message)
    # Some diagnostics, such as syntax errors, have no rule.
    return diagnostic.get('rule', ''), match.group(1) if match else message
