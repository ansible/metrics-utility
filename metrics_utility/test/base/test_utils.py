"""Test suite for base.utils module."""

import logging

from unittest.mock import patch

import pytest

from metrics_utility.base.utils import bool_from_env, get_max_gather_period_days, get_optional_collectors


class TestBoolFromEnv:
    """Test bool_from_env utility function."""

    @pytest.mark.parametrize(
        ('value', 'kwargs', 'expected', 'warns'),
        [
            ('1', {}, True, False),
            ('true', {}, True, False),
            ('TRUE', {}, True, False),
            ('TrUe', {}, True, False),
            ('0', {}, False, False),
            ('false', {}, False, False),
            ('FALSE', {}, False, False),
            ('FaLsE', {}, False, False),
            ('no', {}, False, False),
            ('NO', {}, False, False),
            ('No', {}, False, False),
            ('nO', {}, False, False),
            ('off', {}, False, False),
            ('OFF', {}, False, False),
            ('Off', {}, False, False),
            ('oFF', {}, False, False),
            ('', {}, False, False),
            ('random', {}, False, True),
            (None, {}, None, False),
            (None, {'default': None}, None, False),
            (None, {'default': False}, False, False),
            (None, {'default': True}, True, False),
        ],
    )
    def test_bool_from_env(self, value, kwargs, expected, warns, caplog):
        """Test recognized values, the unrecognized-value warning, and unset defaults."""
        name = 'MISSING_VAR' if value is None else 'TEST_VAR'
        env = {} if value is None else {'TEST_VAR': value}
        with caplog.at_level(logging.WARNING, logger='metrics_utility.logger'):
            with patch.dict('os.environ', env, clear=value is None):
                assert bool_from_env(name, **kwargs) is expected
        if warns:
            self.assert_unrecognized_warning(caplog, value)
        elif value is not None:
            assert caplog.records == []

    @staticmethod
    def assert_unrecognized_warning(caplog, value):
        """Assert that one warning identifies the variable, value, and False fallback."""
        assert len(caplog.records) == 1
        record = caplog.records[0]
        assert record.levelno == logging.WARNING
        message = record.getMessage()
        assert 'TEST_VAR' in message
        assert repr(value) in message
        assert 'treating it as False' in message


class TestGetMaxGatherPeriodDays:
    """Test get_max_gather_period_days utility function."""

    def test_returns_default_28_when_env_not_set(self):
        with patch.dict('os.environ', {}, clear=True):
            assert get_max_gather_period_days() == 28

    def test_returns_int_from_env_var(self):
        with patch.dict('os.environ', {'METRICS_UTILITY_MAX_GATHER_PERIOD_DAYS': '14'}):
            assert get_max_gather_period_days() == 14

    def test_returns_1_when_set_to_1(self):
        with patch.dict('os.environ', {'METRICS_UTILITY_MAX_GATHER_PERIOD_DAYS': '1'}):
            assert get_max_gather_period_days() == 1

    def test_raises_on_non_integer_value(self):
        with patch.dict('os.environ', {'METRICS_UTILITY_MAX_GATHER_PERIOD_DAYS': 'not_a_number'}), pytest.raises(ValueError):
            get_max_gather_period_days()


class TestGetOptionalCollectors:
    """Test get_optional_collectors utility function."""

    def test_returns_default_main_jobevent_when_env_not_set(self):
        with patch.dict('os.environ', {}, clear=True):
            assert get_optional_collectors() == ['main_jobevent']

    def test_returns_single_value(self):
        with patch.dict('os.environ', {'METRICS_UTILITY_OPTIONAL_COLLECTORS': 'main_host'}):
            assert get_optional_collectors() == ['main_host']

    def test_returns_multiple_comma_separated_values(self):
        with patch.dict('os.environ', {'METRICS_UTILITY_OPTIONAL_COLLECTORS': 'main_host,main_jobevent'}):
            assert get_optional_collectors() == ['main_host', 'main_jobevent']

    def test_strips_leading_trailing_whitespace_from_whole_string(self):
        """The function strips the whole string but not individual element whitespace."""
        with patch.dict('os.environ', {'METRICS_UTILITY_OPTIONAL_COLLECTORS': ' main_host,main_jobevent '}):
            result = get_optional_collectors()
            assert 'main_host' in result
            assert 'main_jobevent' in result

    def test_empty_string_returns_empty_list(self):
        with patch.dict('os.environ', {'METRICS_UTILITY_OPTIONAL_COLLECTORS': ''}):
            assert get_optional_collectors() == []

    def test_filters_empty_segments_from_trailing_comma(self):
        with patch.dict('os.environ', {'METRICS_UTILITY_OPTIONAL_COLLECTORS': 'main_host,'}):
            result = get_optional_collectors()
            assert '' not in result
            assert 'main_host' in result
