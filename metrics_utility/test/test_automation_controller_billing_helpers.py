from unittest.mock import MagicMock, patch

import pytest

from django.db import DatabaseError

from metrics_utility.automation_controller_billing.helpers import (
    _datetime_hook,
    get_last_entries_from_db,
)
from metrics_utility.test.util import utcdt


class TestGetLastEntriesFromDb:
    """Test cases for get_last_entries_from_db function"""

    @patch('metrics_utility.automation_controller_billing.helpers.connection')
    def test_successful_entries_retrieval(self, mock_connection):
        """Test successful last entries retrieval"""
        # Setup
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value.__enter__.return_value = mock_cursor
        test_json = '"{\\"config\\": \\"2024-01-01T00:00:00Z\\", \\"hosts\\": \\"2024-01-03T00:00:00Z\\", \\"jobs\\": \\"2024-01-02T00:00:00Z\\"}"'
        mock_cursor.fetchone.return_value = (test_json,)
        # Execute
        result = get_last_entries_from_db()

        # Assert - _datetime_hook parses datetime strings to datetime objects
        expected_result = {
            'config': utcdt('2024-01-01'),
            'hosts': utcdt('2024-01-03'),
            'jobs': utcdt('2024-01-02'),
        }
        assert result == expected_result
        mock_cursor.execute.assert_called_once()
        # Verify correct SQL query
        sql_call = mock_cursor.execute.call_args[0][0]
        assert 'AUTOMATION_ANALYTICS_LAST_ENTRIES' in sql_call

    @patch('metrics_utility.automation_controller_billing.helpers.connection')
    def test_no_entries_or_empty_value(self, mock_connection):
        """Test when no entries found or value is empty"""
        # Setup
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value.__enter__.return_value = mock_cursor
        mock_cursor.fetchone.return_value = None  # Could be no row or (None,)

        # Execute
        result = get_last_entries_from_db()

        # Assert
        assert result == {}

    @patch('metrics_utility.automation_controller_billing.helpers.logger')
    @patch('metrics_utility.automation_controller_billing.helpers.connection')
    def test_database_error_handling(self, mock_connection, mock_logger):
        """Test error handling when database query fails"""
        # Setup
        mock_connection.cursor.side_effect = DatabaseError('Query failed')

        # Execute
        result = get_last_entries_from_db()

        # Assert
        assert result == {}
        mock_logger.error.assert_called_once()
        assert 'Error getting AUTOMATION_ANALYTICS_LAST_ENTRIES from database' in str(mock_logger.error.call_args)


class TestGetLastEntriesFromDbStrict:
    """Strict mode: missing row bootstraps, unreadable row raises"""

    @staticmethod
    def _set_cursor_row(mock_connection, row):
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value.__enter__.return_value = mock_cursor
        mock_cursor.fetchone.return_value = row

    @pytest.mark.parametrize(
        ('row', 'expected'),
        [
            pytest.param(None, {}, id='missing-row-bootstraps'),
            pytest.param(
                ('"{\\"config\\": \\"2024-01-01T00:00:00Z\\"}"',),
                {'config': utcdt('2024-01-01')},
                id='valid-row-returns-entries',
            ),
        ],
    )
    @patch('metrics_utility.automation_controller_billing.helpers.connection')
    def test_strict_valid_rows(self, mock_connection, row, expected):
        self._set_cursor_row(mock_connection, row)

        assert get_last_entries_from_db(strict=True) == expected

    @pytest.mark.parametrize(
        ('row', 'side_effect', 'exc'),
        [
            pytest.param(('',), None, ValueError, id='empty-value-row'),
            pytest.param(('not-json{',), None, ValueError, id='malformed-json-row'),
            pytest.param(('"[1, 2, 3]"',), None, ValueError, id='non-dict-payload'),
            pytest.param(None, DatabaseError('Query failed'), DatabaseError, id='database-error'),
        ],
    )
    @patch('metrics_utility.automation_controller_billing.helpers.connection')
    def test_strict_unreadable_rows_raise(self, mock_connection, row, side_effect, exc):
        if side_effect is not None:
            mock_connection.cursor.side_effect = side_effect
        else:
            self._set_cursor_row(mock_connection, row)

        with pytest.raises(exc):
            get_last_entries_from_db(strict=True)

    @patch('metrics_utility.automation_controller_billing.helpers.connection')
    def test_non_strict_empty_value_row_stays_lenient(self, mock_connection):
        self._set_cursor_row(mock_connection, ('',))

        assert get_last_entries_from_db() == {}


class TestDatetimeHook:
    """Test cases for _datetime_hook function"""

    def test_empty_dict_handling(self):
        """Test handling of empty dictionary"""
        # Execute
        result = _datetime_hook({})

        # Assert
        assert result == {}

    def test_multiple_datetime_fields(self):
        """Test parsing multiple collector timestamps in one dict"""
        # Setup - realistic collector function names with timestamps
        test_data = {
            'config': '2024-01-01T10:00:00Z',
            'jobs': '2024-01-02T15:30:00Z',
            'hosts': '2024-01-03T08:45:00Z',
        }

        # Execute
        result = _datetime_hook(test_data)

        # Assert
        assert 'config' in result
        assert 'jobs' in result
        assert 'hosts' in result
        # All collector timestamps should be parsed
        assert str(result['config']).startswith('2024-01-01')
        assert str(result['jobs']).startswith('2024-01-02')
        assert str(result['hosts']).startswith('2024-01-03')


class TestIntegration:
    """Integration tests for helper functions working together"""

    @patch('metrics_utility.automation_controller_billing.helpers.connection')
    def test_functions_work_with_real_data(self, mock_connection):
        """Test that all helper functions work with realistic data"""
        # Setup realistic database responses
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value.__enter__.return_value = mock_cursor

        test_json = '"{\\"config\\": \\"2024-01-01T00:00:00Z\\", \\"jobs\\": \\"2024-01-02T00:00:00Z\\"}"'  # Last entries result
        mock_cursor.fetchone.return_value = (test_json,)

        # Execute
        entries = get_last_entries_from_db()

        # Assert all return expected realistic data
        # _datetime_hook parses datetime strings to datetime objects
        expected_entries = {
            'config': utcdt('2024-01-01'),
            'jobs': utcdt('2024-01-02'),
        }
        assert entries == expected_entries
