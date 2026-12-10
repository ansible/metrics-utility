import csv
import os

from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from django.db import connection, transaction

from metrics_utility.library.collectors.controller.events_table import (
    _window as events_window,
)
from metrics_utility.library.collectors.controller.events_table import (
    events_table,
)
from metrics_utility.library.collectors.util import CollectionOutput


SINCE = datetime(2024, 1, 1, tzinfo=UTC)
UNTIL = datetime(2024, 2, 1, tzinfo=UTC)
START_WITH_OFFSET = '2024-01-02 03:04:05.120000+05:30'
END_WITH_OFFSET = '2024-01-02 03:05:10+05:30'
UTC_CSV_TIMESTAMPS = [{'start': '2024-01-01 21:34:05.12+00', 'end': '2024-01-01 21:35:10+00'}]


def _mock_db():
    db = MagicMock()
    cursor = MagicMock()
    db.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
    db.cursor.return_value.__exit__ = MagicMock(return_value=False)
    return db


@pytest.mark.parametrize(
    'window',
    [events_window],
)
@pytest.mark.parametrize(
    ('since', 'until', 'error'),
    [
        ('not a datetime', UNTIL, TypeError),
        (SINCE, 'not a datetime', TypeError),
        (datetime(2024, 1, 1), UNTIL, ValueError),
        (SINCE, datetime(2024, 2, 1), ValueError),
        (None, UNTIL, ValueError),
        (SINCE, None, ValueError),
    ],
)
def test_events_windows_validate_bounds(window, since, until, error):
    with pytest.raises(error):
        window(since, until)


@patch('metrics_utility.library.collectors.util._copy_table_pandas')
def test_events_table_uses_direct_modified_exclusive_inclusive_window(copy_table):
    copy_table.return_value = pd.DataFrame()

    events_table(db=_mock_db(), since=SINCE, until=UNTIL).gather()

    query = copy_table.call_args.args[1]
    assert 'FROM main_jobevent' in query
    assert 'main_jobevent.modified >' in query
    assert 'main_jobevent.modified <=' in query
    assert 'AS event_data' not in query
    assert 'playbook_on_stats' in query
    assert 'warnings' in query
    assert 'deprecations' in query


def test_sql_server_events_use_json_projection_and_exclude_artifacts():
    class QueryOutput:
        def sql(self, db, query, params=None):
            return query

    query = events_table(db=SimpleNamespace(vendor='microsoft'), since=SINCE, until=UNTIL, output=QueryOutput()).gather()
    assert 'OPENJSON' in query
    assert "CONCAT(properties.[key], N'.') <> N'artifact_data.'" in query
    assert 'CONVERT(datetimeoffset, x.start_value) AS start' in query
    assert 'CONVERT(datetimeoffset, x.end_value) AS [end]' in query
    assert '::jsonb' not in query
    assert 'jsonb_to_record' not in query


def test_sql_server_events_restore_postgresql_json_value_shapes():
    class Output:
        def sql(self, db, query, params=None):
            return pd.DataFrame({'warnings': ['["one"]', '"scalar"', 'null', None], 'deprecations': ['[]'] * 4})

    result = events_table(db=SimpleNamespace(vendor='microsoft'), since=SINCE, until=UNTIL, output=Output()).gather()
    assert result['warnings'].tolist() == [['one'], 'scalar', None, None]
    assert result['deprecations'].tolist() == [[], [], [], []]


def test_sql_server_events_csv_normalizes_start_and_end_to_utc(tmp_path):
    db = _mock_db()
    db.vendor = 'microsoft'
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.description = [('start',), ('end',)]
    cursor.fetchmany.side_effect = [[(datetime.fromisoformat(START_WITH_OFFSET), datetime.fromisoformat(END_WITH_OFFSET))], []]

    paths = events_table(db=db, since=SINCE, until=UNTIL, output=CollectionOutput(str(tmp_path))).gather()

    with Path(paths[0]).open(encoding='utf-8', newline='') as stream:
        assert list(csv.DictReader(stream)) == UTC_CSV_TIMESTAMPS


@pytest.mark.skipif(not os.getenv('METRICS_UTILITY_DB_HOST'), reason='Requires the configured PostgreSQL test database')
def test_postgresql_copy_renders_timestamptz_in_utc(tmp_path):
    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute("SET LOCAL TIME ZONE 'UTC'")
            cursor.execute("SET LOCAL DateStyle TO 'ISO, MDY'")
        paths = CollectionOutput(str(tmp_path)).sql(
            connection,
            'SELECT %s::timestamptz AS start, %s::timestamptz AS "end"',
            (START_WITH_OFFSET, END_WITH_OFFSET),
        )

    with Path(paths[0]).open(encoding='utf-8', newline='') as stream:
        assert list(csv.DictReader(stream)) == UTC_CSV_TIMESTAMPS
