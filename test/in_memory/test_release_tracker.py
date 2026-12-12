from collections.abc import Generator

import pytest

from gokart.in_memory import InMemoryTarget
from gokart.in_memory.release_tracker import OutputReleaseTracker
from gokart.in_memory.repository import InMemoryCacheRepository, acquire_repository, in_memory_scope


@pytest.fixture
def repository() -> Generator[InMemoryCacheRepository]:
    with in_memory_scope():
        yield acquire_repository()


def _target(repository: InMemoryCacheRepository, key: str) -> InMemoryTarget:
    repository.register(key)
    repository.set_value(key, key)
    return InMemoryTarget(key)


class TestOutputReleaseTracker:
    def test_releases_output_after_all_dependents_finish(self, repository: InMemoryCacheRepository) -> None:
        tracker = OutputReleaseTracker()
        tracker.register('dep', [_target(repository, 'dep_key')])
        tracker.add_dependencies('a', ['dep'])
        tracker.add_dependencies('b', ['dep'])

        assert tracker.finish('a') == []
        assert repository.has('dep_key')

        assert tracker.finish('b') == ['dep']
        assert not repository.has('dep_key')

    def test_returns_only_released_dependencies(self, repository: InMemoryCacheRepository) -> None:
        tracker = OutputReleaseTracker()
        tracker.register('dep1', [_target(repository, 'key1')])
        tracker.register('dep2', [_target(repository, 'key2')])
        tracker.add_dependencies('a', ['dep1', 'dep2'])
        tracker.add_dependencies('b', ['dep2'])

        assert tracker.finish('a') == ['dep1']
        assert repository.has('key2')
        assert not repository.has('key1')

    def test_root_task_is_never_released(self, repository: InMemoryCacheRepository) -> None:
        tracker = OutputReleaseTracker()
        tracker.register('root', [_target(repository, 'root_key')])
        tracker.register('dep', [_target(repository, 'dep_key')])
        tracker.add_dependencies('root', ['dep'])

        assert tracker.finish('root') == ['dep']
        assert tracker.finish('root') == []
        assert repository.has('root_key')

    def test_keeps_key_while_another_task_holding_it_is_unreleased(self, repository: InMemoryCacheRepository) -> None:
        tracker = OutputReleaseTracker()
        tracker.register('first', [_target(repository, 'shared')])
        tracker.register('second', [InMemoryTarget('shared')])
        tracker.add_dependencies('a', ['first'])
        tracker.add_dependencies('b', ['second'])

        assert tracker.finish('a') == ['first']
        assert repository.has('shared')

        assert tracker.finish('b') == ['second']
        assert not repository.has('shared')

    def test_dependency_without_in_memory_output_is_not_returned(self) -> None:
        tracker = OutputReleaseTracker()
        tracker.add_dependencies('a', ['file_task'])

        assert tracker.finish('a') == []

    def test_dependency_added_later_by_dynamic_yield_is_tracked(self, repository: InMemoryCacheRepository) -> None:
        tracker = OutputReleaseTracker()
        tracker.register('dep', [_target(repository, 'dep_key')])
        tracker.add_dependencies('a', ['dep'])
        tracker.add_dependencies('b', ['dep'])
        tracker.add_dependencies('a', ['dep'])

        assert tracker.finish('a') == []
        assert tracker.finish('b') == ['dep']

    def test_disable_early_release_keeps_outputs(self, repository: InMemoryCacheRepository) -> None:
        tracker = OutputReleaseTracker()
        tracker.register('dep', [_target(repository, 'dep_key')])
        tracker.add_dependencies('a', ['dep'])
        tracker.disable_early_release()

        assert tracker.finish('a') == []
        assert repository.has('dep_key')
