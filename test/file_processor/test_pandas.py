"""Tests for pandas-specific file processors."""

from __future__ import annotations

import tempfile
import unittest
import warnings

import numpy as np
import pandas as pd
import pytest
from luigi import LocalTarget

from gokart.file_processor import CsvFileProcessor, FeatherFileProcessor, JsonFileProcessor, NdjsonFileProcessor


class TestCsvFileProcessor(unittest.TestCase):
    def test_dump_csv_with_utf8(self):
        df = pd.DataFrame({'あ': [1, 2, 3], 'い': [4, 5, 6]})
        processor = CsvFileProcessor()

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            # read with utf-8 to check if the file is dumped with utf8
            loaded_df = pd.read_csv(temp_path, encoding='utf-8')
            pd.testing.assert_frame_equal(df, loaded_df)

    def test_dump_csv_with_cp932(self):
        df = pd.DataFrame({'あ': [1, 2, 3], 'い': [4, 5, 6]})
        processor = CsvFileProcessor(encoding='cp932')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            # read with cp932 to check if the file is dumped with cp932
            loaded_df = pd.read_csv(temp_path, encoding='cp932')
            pd.testing.assert_frame_equal(df, loaded_df)

    def test_load_csv_with_utf8(self):
        df = pd.DataFrame({'あ': [1, 2, 3], 'い': [4, 5, 6]})
        processor = CsvFileProcessor()

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'
            df.to_csv(temp_path, encoding='utf-8', index=False)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                # read with utf-8 to check if the file is dumped with utf8
                loaded_df = processor.load(f)
                pd.testing.assert_frame_equal(df, loaded_df)

    def test_load_csv_with_cp932(self):
        df = pd.DataFrame({'あ': [1, 2, 3], 'い': [4, 5, 6]})
        processor = CsvFileProcessor(encoding='cp932')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.csv'
            df.to_csv(temp_path, encoding='cp932', index=False)

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('r') as f:
                # read with cp932 to check if the file is dumped with cp932
                loaded_df = processor.load(f)
                pd.testing.assert_frame_equal(df, loaded_df)


class TestJsonFileProcessor:
    @pytest.mark.parametrize(
        'orient,input_data,expected_json',
        [
            pytest.param(
                None,
                pd.DataFrame({'A': [1, 2, 3], 'B': [4, 5, 6]}),
                '{"A":{"0":1,"1":2,"2":3},"B":{"0":4,"1":5,"2":6}}',
                id='With Default Orient for DataFrame',
            ),
            pytest.param(None, {'A': [1, 2, 3], 'B': [4, 5, 6]}, '{"A":{"0":1,"1":2,"2":3},"B":{"0":4,"1":5,"2":6}}', id='With Default Orient for Dict'),
            pytest.param(None, {}, '{}', id='With Default Orient for Empty Dict'),
        ],
    )
    def test_dump_and_load_json(self, orient, input_data, expected_json):
        processor = JsonFileProcessor(orient=orient)

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'
            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(input_data, f)
            with local_target.open('r') as f:
                loaded_df = processor.load(f)
                f.seek(0)
                loaded_json = f.read().decode('utf-8')

        assert loaded_json == expected_json

        df_input = pd.DataFrame(input_data)
        pd.testing.assert_frame_equal(df_input, loaded_df)

    @pytest.mark.parametrize(
        'input_data,expected_json',
        [
            pytest.param(pd.DataFrame({'A': [1, 2, 3], 'B': [4, 5, 6]}), '[{"A":1,"B":4},{"A":2,"B":5},{"A":3,"B":6}]', id='DataFrame'),
            pytest.param({'A': [1, 2, 3], 'B': [4, 5, 6]}, '[{"A":1,"B":4},{"A":2,"B":5},{"A":3,"B":6}]', id='Dict'),
            pytest.param({}, '[]', id='Empty Dict'),
        ],
    )
    def test_records_orient_reads_and_writes_json_array(self, input_data, expected_json):
        with warnings.catch_warnings():
            warnings.simplefilter('error')
            processor = JsonFileProcessor(orient='records')

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.json'
            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(input_data, f)
            with local_target.open('r') as f:
                loaded_df = processor.load(f)
                f.seek(0)
                loaded_json = f.read().decode('utf-8')

        assert loaded_json == expected_json
        pd.testing.assert_frame_equal(pd.DataFrame(input_data), loaded_df)


class TestNdjsonFileProcessor:
    @pytest.mark.parametrize(
        'input_data,expected_json',
        [
            pytest.param(pd.DataFrame({'A': [1, 2, 3], 'B': [4, 5, 6]}), '{"A":1,"B":4}\n{"A":2,"B":5}\n{"A":3,"B":6}\n', id='DataFrame'),
            pytest.param({'A': [1, 2, 3], 'B': [4, 5, 6]}, '{"A":1,"B":4}\n{"A":2,"B":5}\n{"A":3,"B":6}\n', id='Dict'),
            pytest.param({}, '\n', id='Empty Dict'),
        ],
    )
    def test_dump_and_load_ndjson(self, input_data, expected_json):
        processor = NdjsonFileProcessor()

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.ndjson'
            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(input_data, f)
            with local_target.open('r') as f:
                loaded_df = processor.load(f)
                f.seek(0)
                loaded_json = f.read().decode('utf-8')

        assert loaded_json == expected_json
        pd.testing.assert_frame_equal(pd.DataFrame(input_data), loaded_df)

    def test_load_empty_file(self):
        processor = NdjsonFileProcessor()

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.ndjson'
            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                f.write(b'')
            with local_target.open('r') as f:
                loaded_df = processor.load(f)

        pd.testing.assert_frame_equal(pd.DataFrame(), loaded_df)


class TestFeatherFileProcessor(unittest.TestCase):
    def test_feather_should_return_same_dataframe(self):
        df = pd.DataFrame({'a': [1]})
        processor = FeatherFileProcessor(store_index_in_feather=True)

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            pd.testing.assert_frame_equal(df, loaded_df)

    def test_feather_should_save_index_name(self):
        df = pd.DataFrame({'a': [1]}, index=pd.Index([1], name='index_name'))
        processor = FeatherFileProcessor(store_index_in_feather=True)

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f:
                processor.dump(df, f)

            with local_target.open('r') as f:
                loaded_df = processor.load(f)

            pd.testing.assert_frame_equal(df, loaded_df)

    def test_feather_should_raise_error_index_name_is_None(self):
        df = pd.DataFrame({'a': [1]}, index=pd.Index([1], name='None'))
        processor = FeatherFileProcessor(store_index_in_feather=True)

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = f'{temp_dir}/temp.feather'

            local_target = LocalTarget(path=temp_path, format=processor.format())
            with local_target.open('w') as f, self.assertRaisesRegex(ValueError, 'index name is "None"'):
                processor.dump(df, f)

    def test_feather_should_raise_error_when_the_index_column_name_already_exists(self):
        processor = FeatherFileProcessor(store_index_in_feather=True)
        df = pd.DataFrame({'__feather_gokart_index__idx': [1]}, index=pd.Index([1], name='idx'))

        with tempfile.TemporaryDirectory() as temp_dir:
            local_target = LocalTarget(path=f'{temp_dir}/temp.feather', format=processor.format())
            with local_target.open('w') as f, self.assertRaisesRegex(ValueError, 'already exists in dump_obj'):
                processor.dump(df, f)


class TestFeatherFileProcessorDoesNotMutateInput:
    @pytest.mark.parametrize('store_index_in_feather', [True, False])
    def test_dump_should_not_modify_the_original_dataframe(self, tmp_path, store_index_in_feather):
        index = pd.Index([0, 1, 2], name='idx') if store_index_in_feather else pd.RangeIndex(3)
        df = pd.DataFrame({'a': [1, 2, 3], 'b': ['x', 'y', 'z']}, index=index)
        expected = df.copy(deep=True)
        processor = FeatherFileProcessor(store_index_in_feather=store_index_in_feather)

        local_target = LocalTarget(path=str(tmp_path / 'temp.feather'), format=processor.format())
        with local_target.open('w') as f:
            processor.dump(df, f)

        pd.testing.assert_frame_equal(expected, df)
        assert list(df.columns) == ['a', 'b']

    def test_dump_should_round_trip_non_default_index(self, tmp_path):
        df = pd.DataFrame({'a': [1, 2, 3]}, index=pd.Index([10, 20, 30], name='idx'))
        processor = FeatherFileProcessor(store_index_in_feather=True)

        local_target = LocalTarget(path=str(tmp_path / 'temp.feather'), format=processor.format())
        with local_target.open('w') as f:
            processor.dump(df, f)
        with local_target.open('r') as f:
            loaded_df = processor.load(f)

        pd.testing.assert_frame_equal(df, loaded_df)

    @pytest.mark.parametrize('store_index_in_feather', [True, False])
    def test_dump_should_not_deep_copy_the_dataframe(self, tmp_path, store_index_in_feather):
        import tracemalloc

        df = pd.DataFrame(np.zeros((500_000, 10)), columns=[f'c{i}' for i in range(10)])  # 40MB
        processor = FeatherFileProcessor(store_index_in_feather=store_index_in_feather)
        local_target = LocalTarget(path=str(tmp_path / 'temp.feather'), format=processor.format())

        tracemalloc.start()
        try:
            with local_target.open('w') as f:
                processor.dump(df, f)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        # Without a deep copy the peak is ~8MB (materialized RangeIndex) and with one it is 40MB+, so half the size sits between them with margin on both sides.
        assert peak < df.memory_usage(deep=True).sum() / 2
