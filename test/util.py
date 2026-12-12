import os
import uuid
from collections.abc import Callable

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
        # raw, so that a `${ENV}` reference is restored as written; [DEFAULT] values are not options of the section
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
        for section, options in self._saved.items():
            self._config.remove_section(section)
            if options is not None:
                self._config.add_section(section)
                for name, value in options.items():
                    self._config.set(section, name, value)
