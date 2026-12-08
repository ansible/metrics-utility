"""Test suite for collector utility helper functions."""

from datetime import date, datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

from metrics_utility.library.collectors.util import (
    _copy_table_files,
    _copy_table_pandas,
    as_int,
    as_int_list,
    as_list,
    date_where,
    ensure_functions,
)
from metrics_utility.test.util import utcdt


class TestEnsureFunctions:
    """Test ensure_functions helper."""

    def test_executes_yaml_json_functions(self):
        """Test that SQL for custom functions is executed."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = (False, False)

        ensure_functions(mock_db)

        # Verify the existence check and function creation were executed.
        assert mock_cursor.execute.call_count == 2

        # Verify the SQL contains function definitions
        sql_arg = mock_cursor.execute.call_args_list[1][0][0]
        assert 'metrics_utility_parse_yaml_field' in sql_arg
        assert 'metrics_utility_is_valid_json' in sql_arg

    def test_creates_parse_yaml_field(self):
        """Test that parse_yaml_field function is created."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = (False, False)

        ensure_functions(mock_db)

        sql_arg = mock_cursor.execute.call_args_list[1][0][0]
        assert 'CREATE FUNCTION metrics_utility_parse_yaml_field' in sql_arg
        assert 'RETURNS text' in sql_arg

    def test_creates_is_valid_json(self):
        """Test that is_valid_json function is created."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = (False, False)

        ensure_functions(mock_db)

        sql_arg = mock_cursor.execute.call_args_list[1][0][0]
        assert 'CREATE FUNCTION metrics_utility_is_valid_json' in sql_arg
        assert 'returns boolean' in sql_arg

    def test_cursor_cleanup(self):
        """Test that cursor context manager is used properly."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = (False, False)

        ensure_functions(mock_db)

        # Verify context manager was used
        mock_db.cursor.assert_called_once()
        mock_db.cursor.return_value.__enter__.assert_called_once()
        mock_db.cursor.return_value.__exit__.assert_called_once()

    def test_does_not_replace_existing_functions(self):
        """Existing Controller implementations must not be overwritten."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = (True, True)

        ensure_functions(mock_db)

        assert mock_cursor.execute.call_count == 1
        assert 'CREATE FUNCTION' not in mock_cursor.execute.call_args[0][0]

    def test_only_creates_missing_function(self):
        """The legacy fallback is installed independently for each helper."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = (True, False)

        ensure_functions(mock_db)

        sql_arg = mock_cursor.execute.call_args_list[1][0][0]
        assert 'CREATE FUNCTION metrics_utility_is_valid_json' in sql_arg
        assert 'CREATE FUNCTION metrics_utility_parse_yaml_field' not in sql_arg


class TestCopyTableFiles:
    """Test _copy_table_files function."""

    def test_creates_csv_files(self, tmp_path):
        """Test that CSV files are created."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_copy = MagicMock()

        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.copy.return_value.__enter__ = MagicMock(return_value=mock_copy)
        mock_cursor.copy.return_value.__exit__ = MagicMock(return_value=False)

        # Simulate data reading
        csv_data = b'id,name\n1,Alice\n2,Bob\n'
        mock_copy.read.side_effect = [csv_data, None]

        filespec = str(tmp_path / 'test_output')
        result = _copy_table_files(mock_db, 'SELECT * FROM users', filespec)

        # Should return list of files
        assert isinstance(result, list)

    def test_uses_csv_splitter(self, tmp_path):
        """Test that CsvFileSplitter is used correctly."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_copy = MagicMock()

        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.copy.return_value.__enter__ = MagicMock(return_value=mock_copy)
        mock_cursor.copy.return_value.__exit__ = MagicMock(return_value=False)

        mock_copy.read.return_value = None

        with patch('metrics_utility.library.collectors.util.CsvFileSplitter') as MockSplitter:
            mock_splitter_instance = MagicMock()
            MockSplitter.return_value = mock_splitter_instance
            mock_splitter_instance.file_list.return_value = ['file1.csv']

            filespec = str(tmp_path / 'test')
            _copy_table_files(mock_db, 'SELECT id FROM test', filespec)

            # Verify CsvFileSplitter was created with filespec
            MockSplitter.assert_called_once_with(filespec=filespec)

            # Verify file_list was called with keep_empty=True
            mock_splitter_instance.file_list.assert_called_once_with(keep_empty=True)

    def test_returns_file_list(self, tmp_path):
        """Test that function returns file list from CsvFileSplitter."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_copy = MagicMock()

        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.copy.return_value.__enter__ = MagicMock(return_value=mock_copy)
        mock_cursor.copy.return_value.__exit__ = MagicMock(return_value=False)

        mock_copy.read.return_value = None

        with patch('metrics_utility.library.collectors.util.CsvFileSplitter') as MockSplitter:
            expected_files = ['file1.csv', 'file2.csv', 'file3.csv']
            mock_splitter_instance = MagicMock()
            MockSplitter.return_value = mock_splitter_instance
            mock_splitter_instance.file_list.return_value = expected_files

            result = _copy_table_files(mock_db, 'SELECT * FROM test', '/tmp/test')

            assert result == expected_files

    def test_copy_query_format(self):
        """Test that COPY query is formatted correctly."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_copy = MagicMock()

        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.copy.return_value.__enter__ = MagicMock(return_value=mock_copy)
        mock_cursor.copy.return_value.__exit__ = MagicMock(return_value=False)

        mock_copy.read.return_value = None

        query = 'SELECT id, name FROM users WHERE active = true'
        _copy_table_files(mock_db, query, '/tmp/test')

        # Verify cursor.copy was called with correct COPY command
        copy_call_arg = mock_cursor.copy.call_args[0][0]
        assert copy_call_arg == f'COPY ({query}) TO STDOUT WITH CSV HEADER'

    def test_keeps_empty_files(self, tmp_path):
        """Test that keep_empty=True is passed to file_list."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_copy = MagicMock()

        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.copy.return_value.__enter__ = MagicMock(return_value=mock_copy)
        mock_cursor.copy.return_value.__exit__ = MagicMock(return_value=False)

        mock_copy.read.return_value = None

        with patch('metrics_utility.library.collectors.util.CsvFileSplitter') as MockSplitter:
            mock_splitter_instance = MagicMock()
            MockSplitter.return_value = mock_splitter_instance
            mock_splitter_instance.file_list.return_value = []

            _copy_table_files(mock_db, 'SELECT * FROM empty', '/tmp/test')

            # Verify keep_empty=True was passed
            mock_splitter_instance.file_list.assert_called_once_with(keep_empty=True)


class TestCopyTablePandas:
    """Test _copy_table_pandas function."""

    def test_returns_dataframe(self):
        """Test that function returns pandas DataFrame."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)

        mock_cursor.description = [('col1',), ('col2',)]
        mock_cursor.fetchall.return_value = [('val1', 'val2')]

        result = _copy_table_pandas(mock_db, 'SELECT * FROM test')

        assert isinstance(result, pd.DataFrame)

    def test_correct_column_names(self):
        """Test that DataFrame has correct column names from cursor.description."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)

        mock_cursor.description = [('id',), ('username',), ('email',)]
        mock_cursor.fetchall.return_value = [(1, 'alice', 'alice@example.com')]

        result = _copy_table_pandas(mock_db, 'SELECT * FROM users')

        assert list(result.columns) == ['id', 'username', 'email']

    def test_correct_row_data(self):
        """Test that DataFrame contains correct row data from cursor.fetchall."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)

        mock_cursor.description = [('id',), ('value',)]
        mock_cursor.fetchall.return_value = [
            (1, 'first'),
            (2, 'second'),
            (3, 'third'),
        ]

        result = _copy_table_pandas(mock_db, 'SELECT * FROM test')

        assert len(result) == 3
        assert result.iloc[0]['id'] == 1
        assert result.iloc[0]['value'] == 'first'
        assert result.iloc[1]['id'] == 2
        assert result.iloc[1]['value'] == 'second'
        assert result.iloc[2]['id'] == 3
        assert result.iloc[2]['value'] == 'third'

    def test_empty_result(self):
        """Test that empty query result returns empty DataFrame."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)

        mock_cursor.description = [('col1',), ('col2',)]
        mock_cursor.fetchall.return_value = []

        result = _copy_table_pandas(mock_db, 'SELECT * FROM empty_table')

        assert isinstance(result, pd.DataFrame)
        assert len(result) == 0
        assert list(result.columns) == ['col1', 'col2']

    def test_cursor_cleanup(self):
        """Test that cursor context manager is used properly."""
        mock_db = MagicMock()
        mock_cursor = MagicMock()
        mock_db.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.cursor.return_value.__exit__ = MagicMock(return_value=False)

        mock_cursor.description = [('id',)]
        mock_cursor.fetchall.return_value = [(1,)]

        _copy_table_pandas(mock_db, 'SELECT id FROM test')

        # Verify context manager was used
        mock_db.cursor.assert_called_once()
        mock_db.cursor.return_value.__enter__.assert_called_once()
        mock_db.cursor.return_value.__exit__.assert_called_once()


class TestDateWhere:
    """Test date_where function."""

    def test_both_since_and_until(self):
        """Test date_where with both since and until produces range condition."""
        since = utcdt('2024-01-01')
        until = utcdt('2024-12-31T23:59:59')

        result = date_where('created_at', since, until)

        assert 'created_at >=' in result
        assert 'AND created_at <' in result
        assert since.isoformat() in result
        assert until.isoformat() in result

    def test_only_since(self):
        """Test date_where with only since produces >= condition."""
        since = utcdt('2024-06-01T12:00:00')

        result = date_where('modified_date', since, None)

        assert 'modified_date >=' in result
        assert since.isoformat() in result
        assert 'AND' not in result

    def test_only_until(self):
        """Test date_where with only until produces < condition."""
        until = utcdt('2024-03-15T18:30:00')

        result = date_where('timestamp', None, until)

        assert 'timestamp <' in result
        assert until.isoformat() in result
        assert '>=' not in result

    def test_neither_since_nor_until(self):
        """Test date_where with neither since nor until returns 'true'."""
        result = date_where('date_field', None, None)

        assert result == 'true'

    def test_sql_server_empty_window_uses_a_valid_predicate(self):
        assert date_where('date_field', None, None, vendor='microsoft') == '1=1'

    def test_sql_server_window_is_normalized_to_utc(self):
        eastern = timezone(timedelta(hours=-5))
        since = datetime(2026, 10, 9, 7, tzinfo=eastern)
        until = datetime(2026, 10, 9, 8, tzinfo=eastern)
        assert date_where('finished', since, until, vendor='microsoft') == (
            "( finished >= '2026-10-09T12:00:00+00:00' AND finished < '2026-10-09T13:00:00+00:00' )"
        )

    def test_rejects_naive_since(self):
        with pytest.raises(ValueError, match='since must be timezone-aware'):
            date_where('field', datetime(2024, 1, 1), None)

    def test_rejects_naive_until(self):
        with pytest.raises(ValueError, match='until must be timezone-aware'):
            date_where('field', None, datetime(2024, 1, 1))

    def test_rejects_non_datetime_since(self):
        with pytest.raises(TypeError, match='since must be a datetime, got str'):
            date_where('field', '2024-01-01', None)

    def test_rejects_non_datetime_until(self):
        with pytest.raises(TypeError, match='until must be a datetime, got date'):
            date_where('field', None, date(2024, 1, 1))

    def test_dotted_table_column_reference(self):
        """Test that table.column references work correctly (not broken by quoting)."""
        since = utcdt('2024-01-01')
        until = utcdt('2024-12-31')

        result = date_where('main_host.created', since, until)

        assert 'main_host.created >=' in result
        assert 'main_host.created <' in result
        # must NOT be quoted as "main_host.created" — PostgreSQL would treat that as a single identifier
        assert '"main_host.created"' not in result


class TestAsList:
    """as_list accepts flat iterables of values and rejects inputs that would iterate over something else."""

    @pytest.mark.parametrize(
        'values',
        [
            [4, 5],
            (4, 5),
            np.array([4, 5]),
            pd.Series([4, 5]),
            pd.Series([4, 5], index=['columns', 'id']),
            pd.DataFrame({'id': [4, 5]})['id'],
            (v for v in (4, 5)),
        ],
        ids=['list', 'tuple', 'ndarray', 'series', 'series_with_columns_label', 'dataframe_column', 'generator'],
    )
    def test_accepts_iterables(self, values):
        assert as_list(values, 'ids') == [4, 5]

    @pytest.mark.parametrize(
        'values, type_name',
        [
            ('4,5', 'str'),
            (b'45', 'bytes'),
            (bytearray(b'45'), 'bytearray'),
            (memoryview(b'45'), 'memoryview'),
            ({4: 'a'}, 'dict'),
            (pd.DataFrame({'id': [4, 5]}), 'DataFrame'),
            (np.array(4), 'ndarray'),  # 0-d array: claims to be iterable but cannot be iterated
            (4, 'int'),
            (None, 'NoneType'),
        ],
        ids=['str', 'bytes', 'bytearray', 'memoryview', 'dict', 'dataframe', 'zero_dimensional_array', 'int', 'none'],
    )
    def test_rejects_non_lists_naming_only_the_type(self, values, type_name):
        with pytest.raises(ValueError) as error:
            as_list(values, 'ids', 'an iterable of integers')
        assert str(error.value) == f'ids must be an iterable of integers, got {type_name}'

    def test_default_description(self):
        with pytest.raises(ValueError) as error:
            as_list('4,5', 'ids')
        assert str(error.value) == 'ids must be an iterable, got str'

    def test_errors_raised_while_iterating_propagate(self):
        def failing():
            yield 4
            raise TypeError('boom')

        with pytest.raises(TypeError, match='boom'):
            as_list(failing(), 'ids')


class TestAsInt:
    @pytest.mark.parametrize('value', [5, np.int64(5)])
    def test_accepts_integers(self, value):
        assert as_int(value, 'after_id') == 5

    @pytest.mark.parametrize('value', [True, np.True_, 1.5, '5', None])
    def test_rejects_non_integers(self, value):
        with pytest.raises(ValueError) as error:
            as_int(value, 'after_id')
        assert str(error.value) == f'after_id must be an integer, got {value!r}'


class TestAsIntList:
    def test_accepts_integers(self):
        assert as_int_list([np.int64(4), 5], 'job_ids') == [4, 5]

    @pytest.mark.parametrize('values', [[True], [1.5], ['1'], [2**63]])
    def test_rejects_non_integers_and_out_of_range(self, values):
        with pytest.raises(ValueError, match=r'^job_ids must contain integers'):
            as_int_list(values, 'job_ids')


class TestDecodeSqlServerArrayColumns:
    """SQL Server emits PostgreSQL array text; DataFrame output must match PostgreSQL arrays."""

    def test_decodes_array_text_into_integer_list(self):
        from metrics_utility.library.collectors.util import decode_sql_server_array_columns

        frame = pd.DataFrame({'nodes': ['{2,3}'], 'empty': [None]})
        result = decode_sql_server_array_columns(frame, ('nodes', 'empty'))

        assert result.iloc[0]['nodes'] == [2, 3]
        assert result.iloc[0]['empty'] is None

    def test_empty_array_text_decodes_to_empty_list(self):
        from metrics_utility.library.collectors.util import decode_sql_server_array_columns

        frame = pd.DataFrame({'nodes': ['{}']})

        assert decode_sql_server_array_columns(frame, ('nodes',)).iloc[0]['nodes'] == []

    def test_rejects_text_that_is_not_array_text(self):
        from metrics_utility.library.collectors.util import decode_sql_server_array_columns

        frame = pd.DataFrame({'nodes': ['[2,3]']})

        with pytest.raises(ValueError, match='unexpected SQL Server array text'):
            decode_sql_server_array_columns(frame, ('nodes',))

    def test_leaves_csv_file_paths_untouched(self):
        from metrics_utility.library.collectors.util import decode_sql_server_array_columns

        files = ['/tmp/a.csv']

        assert decode_sql_server_array_columns(files, ('nodes',)) == files
