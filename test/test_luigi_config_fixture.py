"""The luigi_config fixture in conftest.py must leave a developer's luigi.cfg as it was."""

from __future__ import annotations

from collections.abc import Iterator
from configparser import ConfigParser
from typing import Any

import luigi.configuration
import pytest

from test.util import LuigiConfig

_SECTION = 'gokart_test_luigi_config_fixture'
# an environment variable reference, which must be restored as written rather than resolved
_DEVELOPER_OPTIONS = {'name': '1', 'path': '${HOME}/locks'}


@pytest.fixture
def developer_section() -> Iterator[None]:
    """A section that a developer's luigi.cfg already has. The tests get luigi_config after it, with request.getfixturevalue."""
    config = luigi.configuration.get_config()
    config.add_section(_SECTION)
    for name, value in _DEVELOPER_OPTIONS.items():
        config.set(_SECTION, name, value)
    yield
    left = dict(config.items(_SECTION, raw=True)) if config.has_section(_SECTION) else None
    # restore before asserting, so that a failure does not leak the section into later tests
    config.remove_section(_SECTION)
    assert left == _DEVELOPER_OPTIONS


@pytest.fixture
def missing_section() -> Iterator[None]:
    """Checks that a section that did not exist before the test is removed again."""
    yield
    config = luigi.configuration.get_config()
    existed = config.has_section(_SECTION)
    config.remove_section(_SECTION)
    assert not existed


def test_section_starts_empty_and_restores_the_developer_section(developer_section: None, request: pytest.FixtureRequest):
    set_option = request.getfixturevalue('luigi_config').section(_SECTION)
    set_option(other='2')
    config = luigi.configuration.get_config()
    assert dict(config.items(_SECTION, raw=True)) == {'other': '2'}


def test_config_option_keeps_the_rest_of_the_developer_section(developer_section: None, request: pytest.FixtureRequest):
    config_option: Any = request.getfixturevalue('config_option')
    config_option(_SECTION, 'name', '3')
    config = luigi.configuration.get_config()
    assert dict(config.items(_SECTION, raw=True)) == {**_DEVELOPER_OPTIONS, 'name': '3'}


def test_a_new_section_is_removed_afterwards(missing_section: None, request: pytest.FixtureRequest):
    request.getfixturevalue('config_option')(_SECTION, 'name', '1')


_DEFAULT_OPTION = 'gokart_test_luigi_config_fixture_default'


@pytest.fixture
def developer_default_option() -> Iterator[None]:
    """A [DEFAULT] option of the developer's luigi.cfg, which every section sees but must not get as its own option on restore."""
    config = luigi.configuration.get_config()
    # luigi's set() cannot write [DEFAULT], because it tries to add the section
    ConfigParser.set(config, 'DEFAULT', _DEFAULT_OPTION, 'x')
    yield
    config.remove_option('DEFAULT', _DEFAULT_OPTION)
    assert not config.has_option(_SECTION, _DEFAULT_OPTION)


def test_a_default_option_is_not_copied_into_the_section(developer_section: None, developer_default_option: None, request: pytest.FixtureRequest):
    """The check is in the teardown of developer_default_option, which runs after luigi_config has restored the section."""
    request.getfixturevalue('luigi_config').section(_SECTION)


def _fail_to_restore(monkeypatch: pytest.MonkeyPatch, sections: tuple[str, ...]) -> None:
    config = luigi.configuration.get_config()
    real_set = config.set

    def set_failing_for_some_sections(section: str, option: str, value: str | None = None) -> None:
        if section in sections:
            raise ValueError(f'cannot restore {section}')
        real_set(section, option, value)

    monkeypatch.setattr(config, 'set', set_failing_for_some_sections)


@pytest.mark.parametrize('failing_count', [1, 2])
def test_restore_restores_the_other_sections_when_some_fail(monkeypatch: pytest.MonkeyPatch, failing_count: int):
    config = luigi.configuration.get_config()
    # the failing sections come first, so that restore() reaches the other section only after a failure
    failing = tuple(f'{_SECTION}_failing{i}' for i in range(failing_count))
    other = f'{_SECTION}_other'
    sections = (*failing, other)
    try:
        for section in sections:
            config.add_section(section)
            config.set(section, 'name', '1')
        luigi_config = LuigiConfig()
        for section in sections:
            luigi_config.set(section, 'name', '2')

        _fail_to_restore(monkeypatch, failing)
        with pytest.raises(Exception) as e:
            luigi_config.restore()
        # a single failure is raised as it is, so that its traceback is not wrapped in a group
        assert isinstance(e.value, ExceptionGroup) == (failing_count > 1)
        errors = e.value.exceptions if isinstance(e.value, ExceptionGroup) else (e.value,)
        assert [str(error) for error in errors] == [f'cannot restore {section}' for section in failing]
        assert config.get(other, 'name') == '1'
    finally:
        monkeypatch.undo()
        for section in sections:
            config.remove_section(section)
