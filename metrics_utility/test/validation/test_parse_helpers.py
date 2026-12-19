import datetime
import os
import time

from unittest.mock import patch

import pytest

from metrics_utility.exceptions import MetricsException
from metrics_utility.management.validation import (
    now,
    parse_date_param,
    parse_number_of_days,
)


def test_parse_date_param():
    assert parse_date_param(None) is None
    assert parse_date_param('1d') is not None
    assert parse_date_param('1days') is not None
    assert parse_date_param('2mo') is not None
    assert parse_date_param('2months') is not None
    assert parse_date_param('3m') is not None
    assert parse_date_param('3minutes') is not None
    assert parse_date_param('2024-01-01') == datetime.datetime(2024, 1, 1, 0, 0, tzinfo=datetime.UTC)
    assert parse_date_param('2024-01-01T12:31:00Z') == datetime.datetime(2024, 1, 1, 12, 31, tzinfo=datetime.UTC)

    # patch now() to be 2024-02-29 13:59:00 (w/o tz)
    with patch('metrics_utility.management.validation.now') as mock:
        mock.return_value = datetime.datetime(2024, 2, 29, 13, 59, 0)

        assert parse_date_param('1d') == datetime.datetime(2024, 2, 29, 0, 0, tzinfo=datetime.UTC)
        assert parse_date_param('2mo') == datetime.datetime(2023, 12, 29, 0, 0, tzinfo=datetime.UTC)
        assert parse_date_param('3m') == datetime.datetime(2024, 2, 29, 13, 56, tzinfo=datetime.UTC)

    # ensure timezone
    assert parse_date_param('2mo').tzinfo == datetime.UTC
    assert parse_date_param('3m').tzinfo == datetime.UTC
    assert parse_date_param('2024-01-01').tzinfo == datetime.UTC

    # bare number invalid
    with pytest.raises(MetricsException):
        parse_date_param('3')

    # unknown suffix
    with pytest.raises(MetricsException):
        parse_date_param('4x')


@pytest.mark.skipif(not hasattr(time, 'tzset'), reason='time.tzset not available on this platform')
def test_parse_date_param_naive_iso_is_utc_regardless_of_host_tz():
    previous_tz = os.environ.get('TZ')
    try:
        os.environ['TZ'] = 'America/New_York'
        time.tzset()
        assert parse_date_param('2024-01-01') == datetime.datetime(2024, 1, 1, 0, 0, tzinfo=datetime.UTC)
    finally:
        if previous_tz is None:
            del os.environ['TZ']
        else:
            os.environ['TZ'] = previous_tz
        time.tzset()


def test_parse_date_param_aware_offset_converted_to_utc():
    assert parse_date_param('2024-01-01T00:00:00+02:00') == datetime.datetime(2023, 12, 31, 22, 0, tzinfo=datetime.UTC)


def test_now_returns_aware_utc():
    current = now()
    assert current.tzinfo is datetime.UTC
    assert current.utcoffset() == datetime.timedelta(0)


def test_parse_number_of_days():
    assert parse_number_of_days(None) is None
    assert parse_number_of_days('1d') == 1
    assert parse_number_of_days('2mo') == 60

    # bare number invalid
    with pytest.raises(MetricsException):
        parse_number_of_days('3')

    # unknown suffix
    with pytest.raises(MetricsException):
        parse_number_of_days('4x')
