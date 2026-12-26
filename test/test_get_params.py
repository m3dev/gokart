import cProfile
import hashlib
from typing import Any, ClassVar, cast

import luigi
from luigi.parameter import ParameterVisibility
from luigi.task import task_id_str
from luigi.task_register import Register

from gokart import TaskOnKart
from gokart.parameter import ByteSizeParameter, OptionalByteSizeParameter, ZonedDateSecondParameter
from gokart.task import _parameter_candidates


def test_repeated_calls_reuse_candidate_names():
    class CandidateTask(TaskOnKart[int]):
        class Schema:
            pass

        columns: ClassVar[list[str]] = ['a', 'b']
        number = luigi.IntParameter()
        date = luigi.DateParameter()
        option = luigi.OptionalIntParameter()
        size = ByteSizeParameter()
        limit = OptionalByteSizeParameter()
        timestamp = ZonedDateSecondParameter()

    CandidateTask.get_params()

    before = _parameter_candidates.cache_info()
    profile = cProfile.Profile()
    params = profile.runcall(CandidateTask.get_params)
    assert params == luigi.Task.get_params.__func__(CandidateTask)
    assert all(entry.code is not luigi.Task.get_params.__func__.__code__ for entry in profile.getstats())
    after = _parameter_candidates.cache_info()
    assert after.misses == before.misses
    assert after.hits > before.hits


def test_custom_list_and_metaclass_descriptors_use_luigi():
    parameter = luigi.IntParameter()

    class Columns(list[str]):
        def __get__(self, instance, owner):
            return parameter

    class Meta(type):
        def __get__(cls, instance, owner):
            return parameter

    class Schema(metaclass=Meta):
        pass

    class AttributeTask(TaskOnKart[int]):
        attribute: object = None

    for value in (Columns(), Schema):
        AttributeTask.attribute = value
        profile = cProfile.Profile()
        params = profile.runcall(AttributeTask.get_params)
        assert any(entry.code is luigi.Task.get_params.__func__.__code__ for entry in profile.getstats())
        assert dict(params)['attribute'] is parameter


def test_inherited_parameters_follow_class_changes():
    class ParameterBase(TaskOnKart[int]):
        z = luigi.IntParameter()

    class ParameterChild(ParameterBase):
        a = ParameterBase.z

    def check():
        expected = luigi.Task.get_params.__func__(ParameterChild)
        actual = ParameterChild.get_params()
        assert actual == expected
        actual.clear()
        assert ParameterChild.get_params() == expected

    check()
    name = 'late'
    setattr(ParameterBase, name, luigi.Parameter())
    check()
    setattr(ParameterBase, name, luigi.Parameter(significant=False))
    check()
    setattr(ParameterChild, name, None)
    check()
    delattr(ParameterChild, name)
    check()
    delattr(ParameterBase, name)
    check()


def test_descriptor_is_resolved_on_every_call():
    class Meta(type):
        def __eq__(cls, other):
            return True

    class Descriptor(metaclass=Meta):
        def __get__(self, instance, owner):
            return current

    class DescriptorTask(TaskOnKart[int]):
        value = Descriptor()
        wrapped = staticmethod(cast(Any, luigi.IntParameter()))

    current = None
    assert dict(DescriptorTask.get_params())['wrapped'] is DescriptorTask.wrapped
    assert 'value' not in dict(DescriptorTask.get_params())
    current = luigi.IntParameter()
    assert dict(DescriptorTask.get_params())['value'] is current


def test_custom_dir():
    class Meta(Register):
        def __dir__(cls):
            return ['visible']

    class CustomDirTask(TaskOnKart[int], metaclass=Meta):
        visible = luigi.IntParameter()
        hidden: luigi.IntParameter = luigi.IntParameter()

    assert CustomDirTask.get_params() == [('visible', CustomDirTask.visible)]


def test_custom_params_visibility_and_ids():
    class CustomParamsTask(TaskOnKart[int]):
        public: luigi.IntParameter = luigi.IntParameter()
        hidden: luigi.IntParameter = luigi.IntParameter(visibility=ParameterVisibility.HIDDEN)
        private: luigi.IntParameter = luigi.IntParameter(visibility=ParameterVisibility.PRIVATE)
        omitted: luigi.IntParameter = luigi.IntParameter()

        @classmethod
        def get_params(cls) -> list[tuple[str, luigi.Parameter[Any]]]:
            return [(name, param) for name, param in super().get_params() if name != 'omitted']

    task = CustomParamsTask(public=1, hidden=2, private=3)
    assert task.to_str_params(only_significant=True) == {'public': '1', 'hidden': '2'}
    assert task.task_id == task_id_str(CustomParamsTask.get_task_family(), {'public': '1'})
    assert task.make_unique_id() == hashlib.md5(b"[{'public': '1', 'hidden': '2'}, 'CustomParamsTask']").hexdigest()


def test_cooperative_get_params():
    class OtherTask(luigi.Task):
        @classmethod
        def get_params(cls):
            return [(name, param) for name, param in super().get_params() if name != 'excluded']

    class CombinedTask(TaskOnKart[int], OtherTask):  # pyright: ignore[reportIncompatibleMethodOverride]
        excluded = luigi.IntParameter()

    assert 'excluded' not in dict(CombinedTask.get_params())


def test_descriptor_can_replace_a_later_attribute():
    class Replace:
        def __get__(self, instance, owner):
            owner.later = luigi.IntParameter()

    class ReplacingTask(TaskOnKart[int]):
        earlier = Replace()
        later = None

    assert 'later' in dict(ReplacingTask.get_params())


def test_constructed_task_avoids_full_scan():
    class ConstructedTask(TaskOnKart[int]):
        number: luigi.IntParameter = luigi.IntParameter()

    task = ConstructedTask(number=1)
    profile = cProfile.Profile()
    profile.runcall(task.get_params)
    assert all(entry.code is not luigi.Task.get_params.__func__.__code__ for entry in profile.getstats())


def test_classmethod_wrapping_descriptor():
    class WrappedTask(TaskOnKart[int]):
        @classmethod
        @property
        def earlier(cls):  # pyright: ignore[reportDeprecated]
            cls.later = luigi.IntParameter()

        later = None

    actual = WrappedTask.get_params()
    assert [name for name, _ in actual] == [name for name, _ in luigi.Task.get_params.__func__(WrappedTask)]


def test_task_namespace_can_change_later_parameter():
    class NamespaceTask(TaskOnKart[int]):
        z = None

        @classmethod
        def get_task_namespace(cls):
            cls.z = luigi.IntParameter()
            return __name__

    assert 'z' in dict(NamespaceTask.get_params())
