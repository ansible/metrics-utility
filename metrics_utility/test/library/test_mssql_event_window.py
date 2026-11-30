import datetime
import time

from contextlib import contextmanager

import pandas as pd
import pytest

from metrics_utility.library.collectors.controller.main_jobevent_service import (
    _build_timestamp_where,
    main_jobevent_service,
)


@pytest.fixture
def non_utc_timezone(monkeypatch):
    if not hasattr(time, 'tzset'):
        pytest.skip('requires time.tzset')
    with monkeypatch.context() as env:
        env.setenv('TZ', 'UTC+05')
        time.tzset()
        try:
            yield
        finally:
            env.undo()
            time.tzset()


def test_mssql_event_window_uses_naive_database_timestamps_as_utc(non_utc_timezone):
    class Cursor:
        def execute(self, query, params):
            assert 'uj.finished >= %s' in query
            assert 'uj.finished < %s' in query
            assert params == [
                datetime.datetime(2026, 10, 9, 12, tzinfo=datetime.UTC),
                datetime.datetime(2026, 10, 9, 13, tzinfo=datetime.UTC),
            ]

        def fetchall(self):
            return [(101, datetime.datetime(2026, 10, 9, 12, 5))]

    class Database:
        vendor = 'microsoft'

        @contextmanager
        def cursor(self):
            yield Cursor()

    class Output:
        def sql(self, db, query, params=None):
            assert "e.job_created >= '2026-10-09T12:00:00+00:00'" in query
            assert "e.job_created < '2026-10-09T13:00:00+00:00'" in query
            assert 'e.job_id IN (101)' in query
            return pd.DataFrame({'id': [1]})

    eastern = datetime.timezone(datetime.timedelta(hours=-5))
    result = main_jobevent_service(
        db=Database(),
        since=datetime.datetime(2026, 10, 9, 7, tzinfo=eastern),
        until=datetime.datetime(2026, 10, 9, 8, tzinfo=eastern),
        job_limit=1_000,  # sampling is opt-in since the unsampled default; pass explicitly to exercise it
        output=Output(),
    ).gather()

    assert result['id'].tolist() == [1]


def test_mssql_event_window_converts_aware_values_to_utc(non_utc_timezone):
    eastern = datetime.timezone(datetime.timedelta(hours=-5))
    ranges = [(datetime.datetime(2026, 10, 9, 7, tzinfo=eastern), datetime.datetime(2026, 10, 9, 8, tzinfo=eastern))]
    assert _build_timestamp_where(ranges, vendor='microsoft') == (
        "(e.job_created >= '2026-10-09T12:00:00+00:00' AND e.job_created < '2026-10-09T13:00:00+00:00')"
    )


def test_postgresql_event_window_preserves_original_timestamp_offsets(non_utc_timezone):
    eastern = datetime.timezone(datetime.timedelta(hours=-5))
    ranges = [(datetime.datetime(2026, 10, 9, 7, tzinfo=eastern), datetime.datetime(2026, 10, 9, 8, tzinfo=eastern))]
    assert _build_timestamp_where(ranges, vendor='postgresql') == (
        "(e.job_created >= '2026-10-09T07:00:00-05:00'::timestamptz AND e.job_created < '2026-10-09T08:00:00-05:00'::timestamptz)"
    )
