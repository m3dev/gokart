from __future__ import annotations

import warnings
from collections.abc import Callable, Iterator
from typing import Any, cast

import luigi
import luigi.configuration
import pytest

import gokart
from gokart.conflict_prevention_lock.lock_config import (
    parse_lock_url,
    parse_object_storage_lock_url,
    redis_connection_kwargs,
    resolve_redis_lock_settings,
)
from gokart.conflict_prevention_lock.task_lock import make_task_lock_params_for_run


class _Task(gokart.TaskOnKart[Any]):
    task_namespace = __name__


@pytest.fixture
def config_option() -> Iterator[Callable[[str, str, str], None]]:
    """Set an option of any config section for one test, and restore the config afterwards."""
    config = luigi.configuration.get_config()
    saved: list[tuple[str, str, bool, str | None]] = []

    def _set(section: str, name: str, value: str) -> None:
        existed = config.has_section(section)
        if not existed:
            config.add_section(section)
        previous = cast(str, config.get(section, name, raw=True)) if existed and config.has_option(section, name) else None
        saved.append((section, name, existed, previous))
        config.set(section, name, value)

    yield _set
    for section, name, existed, previous in reversed(saved):
        if not existed:
            config.remove_section(section)
        elif previous is None:
            config.remove_option(section, name)
        else:
            config.set(section, name, previous)


class TestRemovedRedisOptionsInConfig:
    """Options left in a config file would otherwise be ignored silently, and the run lock would move to `url` of [gokart_lock]."""

    @pytest.mark.parametrize('name', ['redis_host', 'redis_port', 'redis_timeout'])
    def test_an_option_in_the_task_on_kart_section_is_rejected(self, config_option: Callable[[str, str, str], None], name: str):
        config_option('TaskOnKart', name, '1')
        with pytest.raises(ValueError, match=rf'{name} of \[TaskOnKart\] was removed in gokart 2\.0\.0.*\[gokart_lock\]'):
            _Task(should_lock_run=True)

    def test_an_option_in_the_section_of_the_task_is_rejected(self, config_option: Callable[[str, str, str], None]):
        family = _Task.get_task_family()
        config_option(family, 'redis_host', 'localhost')
        with warnings.catch_warnings():
            # luigi warns that the option is not consumed by the task
            warnings.simplefilter('ignore')
            with pytest.raises(ValueError, match=rf'redis_host of \[{family}\] was removed in gokart 2\.0\.0'):
                _Task(should_lock_run=True)

    def test_a_dash_style_option_is_rejected(self, config_option: Callable[[str, str, str], None]):
        config_option('TaskOnKart', 'redis-port', '6379')
        with warnings.catch_warnings():
            # luigi warns that dash-style options are deprecated
            warnings.simplefilter('ignore')
            with pytest.raises(ValueError, match=r'redis_port of \[TaskOnKart\]'):
                _Task(should_lock_run=True)

    def test_a_task_without_should_lock_run_is_not_rejected(self, config_option: Callable[[str, str, str], None]):
        # Only the run lock used the options after the dump, load and remove locks were removed.
        config_option('TaskOnKart', 'redis_host', 'localhost')
        _Task()

    def test_a_task_with_should_lock_run_and_other_options_is_created(self, config_option: Callable[[str, str, str], None], lock_config: Any):
        lock_config(url='gs://my-bucket/locks')
        config_option('TaskOnKart', 'fail_on_empty_dump', 'false')
        _Task(should_lock_run=True)

    def test_a_parameter_of_the_task_with_the_same_name_is_not_rejected(self, config_option: Callable[[str, str, str], None], lock_config: Any):
        # Since gokart 2.0.0 the names are free, so a task may declare e.g. the host of the Redis it writes to.
        lock_config(url='redis://localhost:6379')
        config_option(_TaskWithRedisHost.get_task_family(), 'redis_host', 'cache.example.com')
        assert _TaskWithRedisHost(should_lock_run=True).redis_host == 'cache.example.com'  # pyright: ignore[reportCallIssue]


class _TaskWithRedisHost(gokart.TaskOnKart[Any]):
    task_namespace = __name__
    redis_host: luigi.Parameter[str] = luigi.Parameter()


class TestParseLockUrl:
    def test_host_and_port(self):
        assert parse_lock_url('redis://example.com:6380') == ('example.com', 6380, 0, False)

    def test_port_defaults_to_6379(self):
        assert parse_lock_url('redis://example.com') == ('example.com', 6379, 0, False)

    def test_db_number(self):
        assert parse_lock_url('redis://example.com:6380/2') == ('example.com', 6380, 2, False)

    def test_trailing_slash_means_db_zero(self):
        assert parse_lock_url('redis://example.com/') == ('example.com', 6379, 0, False)

    def test_rediss_enables_tls(self):
        assert parse_lock_url('rediss://example.com:6380/1') == ('example.com', 6380, 1, True)

    @pytest.mark.parametrize('url', ['gs://bucket/prefix', 's3://bucket/prefix', 'http://example.com', 'localhost:6379'])
    def test_unsupported_scheme_is_rejected(self, url: str):
        with pytest.raises(ValueError, match='Unsupported lock backend URL'):
            parse_lock_url(url)

    @pytest.mark.parametrize(
        'url',
        [
            'redis://',
            'redis://host:6379/abc',
            'redis://host:6379/1/2',
            'redis://host:6379?x=1',
            'redis://host:abc',
            'redis://host:99999',
            'redis://host/\u0663',
        ],
    )
    def test_malformed_url_is_rejected(self, url: str):
        with pytest.raises(ValueError, match='Unsupported lock backend URL'):
            parse_lock_url(url)

    def test_port_zero_is_kept_rather_than_replaced_by_the_default(self):
        assert parse_lock_url('redis://example.com:0') == ('example.com', 0, 0, False)

    @pytest.mark.parametrize('url', ['redis://:pass@host:6379', 'redis://user:pass@host:6379', 'rediss://user@host'])
    def test_credentials_in_the_url_are_rejected_in_favour_of_the_environment_variable(self, url: str):
        with pytest.raises(ValueError, match='GOKART_REDIS_PASSWORD'):
            parse_lock_url(url)


class TestResolveRedisLockSettings:
    # lock_config empties [gokart_lock], which the developer's luigi.cfg may set.
    @pytest.mark.usefixtures('lock_config')
    def test_nothing_configured_disables_the_lock(self):
        settings = resolve_redis_lock_settings()
        assert (settings.host, settings.port, settings.timeout) == (None, None, 180)

    def test_url_and_timeout_are_read_from_gokart_lock_section(self, lock_config: Any):
        lock_config(url='redis://lock-host:6380', timeout='60')
        settings = resolve_redis_lock_settings()
        assert (settings.host, settings.port, settings.timeout) == ('lock-host', 6380, 60)

    def test_db_and_tls_are_taken_from_the_url(self, lock_config: Any):
        lock_config(url='rediss://lock-host:6380/3')
        settings = resolve_redis_lock_settings()
        assert (settings.db, settings.ssl) == (3, True)


class TestTaskIntegration:
    @pytest.mark.parametrize('name', ['redis_host', 'redis_port', 'redis_timeout'])
    def test_task_level_redis_parameters_are_removed(self, name: str):
        # Removed in gokart 2.0.0: use `url` and `timeout` of the [gokart_lock] section.
        assert name not in dict(_Task.get_params())

    def test_run_lock_params_carry_db_and_tls_but_not_the_password(self, lock_config: Any, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv('GOKART_REDIS_PASSWORD', 'secret-value')
        lock_config(url='rediss://lock-host:6380/3')
        params = make_task_lock_params_for_run(task_self=_Task(should_lock_run=True))
        assert (params.redis_db, params.redis_ssl) == (3, True)
        assert 'secret-value' not in repr(params)

    def test_run_lock_params_use_the_config(self, lock_config: Any):
        lock_config(url='redis://lock-host:6380', timeout='60')
        params = make_task_lock_params_for_run(task_self=_Task(should_lock_run=True))
        assert (params.redis_host, params.redis_port, params.redis_timeout, params.should_task_lock) == ('lock-host', 6380, 60, True)

    # lock_config empties [gokart_lock], which the developer's luigi.cfg may set.
    @pytest.mark.usefixtures('lock_config')
    def test_should_lock_run_without_any_backend_fails(self):
        with pytest.raises(AssertionError, match='gokart_lock'):
            _Task(should_lock_run=True)


class TestRedisConnectionKwargs:
    def test_only_non_default_options_are_passed(self):
        assert redis_connection_kwargs('h', 1, 0, False) == {'host': 'h', 'port': 1}

    def test_db_and_ssl_are_passed_when_set(self):
        assert redis_connection_kwargs('h', 1, 2, True) == {'host': 'h', 'port': 1, 'db': 2, 'ssl': True}

    def test_port_zero_is_kept(self):
        assert redis_connection_kwargs('h', 0, 0, False)['port'] == 0

    def test_defaults_for_missing_host_and_port(self):
        assert redis_connection_kwargs(None, None, 0, False) == {'host': 'localhost', 'port': 6379}

    def test_password_is_read_from_the_fixed_environment_variable(self, monkeypatch: pytest.MonkeyPatch):
        monkeypatch.setenv('GOKART_REDIS_PASSWORD', 'secret-value')
        assert redis_connection_kwargs('h', 1, 0, False)['password'] == 'secret-value'

    @pytest.mark.parametrize('value', [None, ''])
    def test_unset_or_empty_password_variable_means_no_password(self, monkeypatch: pytest.MonkeyPatch, value: str | None):
        monkeypatch.delenv('GOKART_REDIS_PASSWORD', raising=False)
        if value is not None:
            monkeypatch.setenv('GOKART_REDIS_PASSWORD', value)
        assert 'password' not in redis_connection_kwargs('h', 1, 0, False)


class TestParseGcsLockUrl:
    def test_bucket_and_prefix(self):
        assert parse_object_storage_lock_url('gs://my-bucket/gokart-locks', 'gs') == ('my-bucket', 'gokart-locks')

    def test_nested_prefix_and_trailing_slash(self):
        assert parse_object_storage_lock_url('gs://my-bucket/a/b/', 'gs') == ('my-bucket', 'a/b')

    def test_prefix_is_optional(self):
        assert parse_object_storage_lock_url('gs://my-bucket', 'gs') == ('my-bucket', '')

    @pytest.mark.parametrize('url', ['gs://', 'redis://host', 'gs://bucket/prefix?x=1'])
    def test_invalid_url_is_rejected(self, url: str):
        with pytest.raises(ValueError, match='Unsupported lock backend URL'):
            parse_object_storage_lock_url(url, 'gs')


class TestObjectStorageUrlWhitespace:
    @pytest.mark.parametrize('url', ['gs://my-bucket/gokart-locks  ; or s3://my-bucket/gokart-locks', 's3://my-bucket/a b'])
    def test_whitespace_such_as_an_inline_comment_is_rejected(self, url: str):
        # luigi's config parser does not strip inline comments, so they would silently become part of the prefix
        with pytest.raises(ValueError, match='Unsupported lock backend URL'):
            parse_object_storage_lock_url(url, url.split(':')[0])


class TestGcsBackendUrl:
    def test_gs_url_leaves_the_redis_settings_empty(self, lock_config: Any):
        lock_config(url='gs://my-bucket/locks', timeout='60')
        settings = resolve_redis_lock_settings()
        assert (settings.host, settings.port, settings.timeout) == (None, None, 60)

    def test_should_lock_run_accepts_a_gs_url(self, lock_config: Any):
        lock_config(url='gs://my-bucket/locks')
        _Task(should_lock_run=True)

    def test_s3_url_leaves_the_redis_settings_empty(self, lock_config: Any):
        lock_config(url='s3://my-bucket/locks', timeout='60')
        settings = resolve_redis_lock_settings()
        assert (settings.host, settings.port, settings.timeout) == (None, None, 60)

    def test_should_lock_run_accepts_an_s3_url(self, lock_config: Any):
        lock_config(url='s3://my-bucket/locks')
        _Task(should_lock_run=True)

    def test_unknown_scheme_is_rejected(self, lock_config: Any):
        lock_config(url='ftp://my-bucket/locks')
        with pytest.raises(ValueError, match='Unsupported lock backend URL'):
            resolve_redis_lock_settings()

    @pytest.mark.parametrize('timeout', ['50', '15', '10', '5'])
    def test_should_lock_run_rejects_a_timeout_that_a_slow_heartbeat_could_exceed(self, lock_config: Any, timeout: str):
        # heartbeat interval 10 s + request timeout 10 s + retry deadline 30 s
        lock_config(url='gs://my-bucket/locks', timeout=timeout)
        with pytest.raises(ValueError, match='heartbeat interval'):
            _Task(should_lock_run=True)

    def test_should_lock_run_accepts_a_timeout_above_the_worst_case_heartbeat_duration(self, lock_config: Any):
        lock_config(url='gs://my-bucket/locks', timeout='51')
        _Task(should_lock_run=True)

    @pytest.mark.parametrize('timeout', ['10', '2'])
    def test_should_lock_run_rejects_a_redis_timeout_that_expires_between_heartbeats(self, lock_config: Any, timeout: str):
        lock_config(url='redis://localhost:6379', timeout=timeout)
        with pytest.raises(ValueError, match='heartbeat interval'):
            _Task(should_lock_run=True)

    def test_redis_timeout_is_not_checked_without_should_lock_run(self, lock_config: Any):
        # Only the run lock uses the timeout.
        lock_config(url='redis://localhost:6379', timeout='2')
        _Task()

    def test_should_lock_run_rejects_a_negative_skew_margin(self, lock_config: Any):
        lock_config(url='gs://my-bucket/locks', skew_margin='-1')
        with pytest.raises(ValueError, match='skew_margin'):
            _Task(should_lock_run=True)

    def test_skew_margin_is_configurable(self, lock_config: Any):
        from gokart.conflict_prevention_lock.lock_config import gokart_lock

        assert gokart_lock().skew_margin == 30.0
        lock_config(skew_margin='5')
        assert gokart_lock().skew_margin == 5.0


class TestParseS3LockUrl:
    def test_bucket_and_prefix(self):
        assert parse_object_storage_lock_url('s3://my-bucket/gokart-locks/', 's3') == ('my-bucket', 'gokart-locks')

    @pytest.mark.parametrize('url', ['s3://', 'gs://bucket/prefix', 's3://bucket/prefix?x=1'])
    def test_invalid_url_is_rejected(self, url: str):
        with pytest.raises(ValueError, match='Unsupported lock backend URL'):
            parse_object_storage_lock_url(url, 's3')
