from __future__ import annotations

import pytest

from gokart.file_processor import FileProcessor
from gokart.pandas_type_config import PandasTypeConfig
from gokart.zip_client import ZipClient
from test.util import run_pyright


class TestAbstractContractIsEnforced:
    def test_file_processor_without_dump_cannot_be_instantiated(self):
        class _NoDump(FileProcessor):
            def format(self):
                raise NotImplementedError

            def load(self, file):
                raise NotImplementedError

        with pytest.raises(TypeError):
            _NoDump()  # pyright: ignore[reportAbstractUsage]

    def test_zip_client_without_remove_cannot_be_instantiated(self):
        class _NoRemove(ZipClient):
            def exists(self) -> bool:
                return False

            def make_archive(self, metadata=None) -> None: ...

            def unpack_archive(self) -> None: ...

            @property
            def path(self) -> str:
                return ''

        with pytest.raises(TypeError):
            _NoRemove()  # pyright: ignore[reportAbstractUsage]

    def test_pandas_type_config_without_type_dict_fails_to_check(self):
        class _NoTypeDict(PandasTypeConfig):
            pass

        with pytest.raises(TypeError, match='type_dict'):
            _NoTypeDict.check(None)  # pyright: ignore[reportArgumentType]


class TestProtocolConformance:
    def test_duck_typed_processor_and_zip_client_satisfy_protocols(self):
        code = """
import luigi.format
from gokart.file_processor import FileProcessorProtocol, make_file_processor
from gokart.target import make_target
from gokart.utils import ReadableFileLike, WritableFileLike
from gokart.zip_client import LocalZipClient, ZipClientProtocol
from gokart.s3_zip_client import S3ZipClient
from gokart.gcs_zip_client import GCSZipClient


class DuckProcessor:
    def format(self) -> luigi.format.Format:
        return luigi.format.Nop

    def load(self, file: ReadableFileLike) -> object:
        return file.read()

    def dump(self, obj: object, file: WritableFileLike) -> None: ...


p: FileProcessorProtocol = DuckProcessor()
q: FileProcessorProtocol = make_file_processor('a.csv')
make_target('a.pkl', processor=DuckProcessor())
z: ZipClientProtocol = LocalZipClient('a', 'b')
z2: ZipClientProtocol = S3ZipClient('a', 'b')
z3: ZipClientProtocol = GCSZipClient('a', 'b')
"""
        assert run_pyright(code) == []

    def test_format_must_return_luigi_format(self):
        code = """
from gokart.file_processor import FileProcessorProtocol


class Bad:
    def format(self) -> int:
        return 1

    def load(self, file) -> object: ...

    def dump(self, obj, file) -> None: ...


p: FileProcessorProtocol = Bad()
"""
        assert run_pyright(code) != []


class TestReviewRegressions:
    def test_factory_return_types_are_the_concrete_base_classes(self):
        code = """
from gokart.file_processor import FileProcessor, make_file_processor
from gokart.object_storage import ObjectStorage
from gokart.zip_client import ZipClient
from gokart.zip_client_util import make_zip_client

a: FileProcessor = make_file_processor('a.csv')
b: ZipClient = make_zip_client('a.zip', 'dir')
c: ZipClient = ObjectStorage.get_zip_client('s3://a/b.zip', 'dir')
"""
        assert run_pyright(code) == []

    def test_decode_on_text_or_binary_reader_is_rejected_by_pyright(self):
        code = """
from typing import Any
from gokart.file_processor import FileProcessor
from gokart.utils import ReadableFileLike


class Decoding(FileProcessor):
    def format(self) -> None:
        return None

    def load(self, file: ReadableFileLike) -> Any:
        return file.read().decode()

    def dump(self, obj: Any, file: Any) -> None: ...
"""
        assert run_pyright(code) != []

    @pytest.mark.parametrize('fmt', ['none', 'nop'])
    def test_round_trip_through_local_target(self, tmp_path, fmt):
        import luigi.format

        from gokart.target import make_target

        class _Processor:
            def format(self):
                return None if fmt == 'none' else luigi.format.Nop

            def load(self, file):
                data = file.read()
                return data if isinstance(data, str) else data.decode()

            def dump(self, obj, file):
                file.write(obj if fmt == 'none' else obj.encode())

        target = make_target(str(tmp_path / 'a.txt'), processor=_Processor())
        target.dump('hello')
        assert target.load() == 'hello'
