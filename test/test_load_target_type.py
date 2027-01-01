from pathlib import Path
from typing import Any

import luigi
import pytest

import gokart


class _PlainSource(luigi.ExternalTask):
    task_namespace = __name__
    file_path: luigi.Parameter[str] = luigi.Parameter()

    def output(self) -> list[luigi.LocalTarget]:
        return [luigi.LocalTarget(str(self.file_path))]


class _LoadableLocalTarget(luigi.LocalTarget):
    def load(self):
        return Path(self.path).read_text(encoding='utf-8')


class _LoadableSource(_PlainSource):
    def output(self) -> list[luigi.LocalTarget]:
        return [_LoadableLocalTarget(str(self.file_path))]


class _Reader(gokart.TaskOnKart[Any]):
    task_namespace = __name__
    dependencies: Any = None

    def requires(self) -> Any:
        return self.dependencies


@pytest.mark.parametrize('api', ['load', 'load_generator'])
@pytest.mark.parametrize('selection', [None, 'plain'], ids=['all', 'named'])
def test_plain_luigi_target_load_error(tmp_path, api, selection):
    file_path = tmp_path / 'plain.txt'
    file_path.write_text('plain', encoding='utf-8')

    reader = _Reader()
    reader.dependencies = {'plain': [_PlainSource(file_path=str(file_path))]}

    with pytest.raises(TypeError, match=r'input target must provide a callable load'):
        result = getattr(reader, api)(selection)
        if api == 'load_generator':
            list(result)


def test_loadable_luigi_target_remains_supported(tmp_path):
    file_path = tmp_path / 'custom.txt'
    file_path.write_text('custom', encoding='utf-8')

    reader = _Reader()
    reader.dependencies = {'custom': _LoadableSource(file_path=str(file_path))}

    assert reader.load('custom') == ['custom']
    assert list(reader.load_generator()) == ['custom']
