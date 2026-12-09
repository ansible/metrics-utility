"""DB-free coverage of task-execution collection across database vendors."""

import csv
import importlib

from datetime import UTC, datetime, timedelta, timezone

import pytest

from metrics_utility.anonymized_rollups.task_executions_anonymized_rollup import TaskExecutionsAnonymizedRollup
from metrics_utility.library.collectors.service.task_executions_service import task_executions_service
from metrics_utility.library.collectors.util import CollectionOutput


class Cursor:
    description = [('started_at',), ('completed_at',), ('collector_type',)]

    def __init__(self, rows):
        self.rows = rows
        self.query = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, query, params=None):
        self.query = query
        # Model the SQL Server cursor projection so feeding native values to the
        # fake cannot hide an accidental reintroduction of preformatted SQL text.
        for index, (column,) in enumerate(self.description[:2]):
            if f'CONVERT(varchar(27), {column}, 126)' in query:
                self.rows = [
                    (*row[:index], row[index].isoformat() + '+00:00' if row[index] is not None else None, *row[index + 1 :]) for row in self.rows
                ]

    def fetchall(self):
        return self.rows

    def fetchmany(self, size):
        rows, self.rows = self.rows[:size], self.rows[size:]
        return rows


class Database:
    def __init__(self, vendor, rows=()):
        self.vendor = vendor
        self.current_cursor = Cursor(rows)

    def cursor(self):
        return self.current_cursor


def test_sql_server_query_extracts_json_without_losing_null_or_long_values():
    db = Database('microsoft')
    since = datetime(2025, 6, 13, 2, 30, tzinfo=timezone(timedelta(hours=2, minutes=30)))
    until = datetime(2025, 6, 14, 2, 30, tzinfo=timezone(timedelta(hours=2, minutes=30)))

    result = task_executions_service(db=db, since=since, until=until).gather()

    query = db.current_cursor.query
    assert list(result.columns) == ['started_at', 'completed_at', 'collector_type']
    assert 'OPENJSON' in query
    assert "result_data->'collector_type'" not in query
    assert 'STRING_ESCAPE' in query
    assert "REPLACE(STRING_ESCAPE(j.[value], 'json'), '\\/', '/')" in query
    assert 'started_at,\n' in query
    assert 'completed_at,\n' in query
    assert "N'collector_type'" in query
    assert 'DATALENGTH' in query
    assert 'COLLATE Latin1_General_100_BIN2' in query
    assert 'WHEN 0' in query
    assert 'ISJSON(result_data)' in query
    assert "'null'" in query
    assert "started_at >= '2025-06-13T00:00:00'" in query
    assert "started_at < '2025-06-14T00:00:00'" in query
    assert query.lstrip().upper().startswith('SELECT')
    assert 'ORDER BY collector_type' in query


@pytest.mark.parametrize(
    ('since', 'until', 'start_sql', 'end_sql'),
    [
        (None, None, '2025-06-12T00:00:00', '2025-06-13T00:00:00'),
        (datetime(2025, 6, 10, tzinfo=UTC), None, '2025-06-10T00:00:00', '2025-06-13T00:00:00'),
        (None, datetime(2025, 6, 15, tzinfo=UTC), '2025-06-12T00:00:00', '2025-06-15T00:00:00'),
    ],
)
def test_sql_server_defaults_missing_window_bounds_to_utc_day(monkeypatch, since, until, start_sql, end_sql):
    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2025, 6, 13, 18, 45, tzinfo=tz)

    module = importlib.import_module('metrics_utility.library.collectors.service.task_executions_service')
    monkeypatch.setattr(module, 'datetime', FixedDatetime)
    db = Database('microsoft')
    task_executions_service(db=db, since=since, until=until).gather()
    assert f"started_at >= '{start_sql}'" in db.current_cursor.query
    assert f"started_at < '{end_sql}'" in db.current_cursor.query


def test_sql_server_dataframe_preserves_json_text_and_feeds_rollup():
    started = datetime(2025, 6, 13, 1, 0, tzinfo=UTC)
    stored = started.replace(tzinfo=None)
    db = Database('microsoft', [(stored, stored + timedelta(seconds=5), '"unified_jobs"')])
    data = task_executions_service(db=db, since=started, until=started + timedelta(days=1)).gather()

    assert str(data['started_at'].dtype) == str(data['completed_at'].dtype) == 'datetime64[us, UTC]'
    assert data.to_dict('records') == [{'started_at': started, 'completed_at': started + timedelta(seconds=5), 'collector_type': '"unified_jobs"'}]
    assert TaskExecutionsAnonymizedRollup().prepare(data) == [
        {
            'collector_type': 'unified_jobs',
            'executions_total': 1,
            'executions_missing_total': 23,
            'execution_duration_total_seconds': 5.0,
            'execution_duration_minimum_seconds': 5.0,
            'execution_duration_maximum_seconds': 5.0,
        }
    ]


@pytest.mark.parametrize(
    'json_text',
    ['null', 'true', '17', '[1, 2]', '{"x": 1}', '"a\\"b"', '"a/b"'],
)
def test_sql_server_dataframe_preserves_json_text(json_text):
    db = Database('microsoft', [(None, None, json_text)])
    data = task_executions_service(db=db).gather()
    assert data['collector_type'].iloc[0] == json_text
    assert data['started_at'].dt.tz == data['completed_at'].dt.tz == UTC


@pytest.mark.parametrize(('json_text', 'rollup_type'), [('"a\\"b"', 'a\\"b'), ('null', 'null')])
def test_sql_server_and_django_postgres_produce_same_rollup_key(json_text, rollup_type):
    started = datetime(2025, 6, 13, 1, 0)
    completed = started + timedelta(seconds=5)
    mssql = task_executions_service(db=Database('microsoft', [(started, completed, json_text)])).gather()
    postgres = task_executions_service(db=Database('postgresql', [(started.replace(tzinfo=UTC), completed.replace(tzinfo=UTC), json_text)])).gather()
    processor = TaskExecutionsAnonymizedRollup()
    assert processor.prepare(mssql) == processor.prepare(postgres)
    assert processor.prepare(mssql)[0]['collector_type'] == rollup_type


def test_sql_server_csv_matches_copy_timestamps_and_preserves_json_text(tmp_path):
    started = datetime(2025, 6, 13, microsecond=120000)
    db = Database('microsoft', [(started, started + timedelta(seconds=5), '"unified_jobs"'), (started, None, '"unified_jobs"')])
    files = task_executions_service(db=db, output=CollectionOutput(str(tmp_path))).gather()
    with open(files[0], newline='') as stream:
        rows = list(csv.reader(stream))
    assert rows == [
        ['started_at', 'completed_at', 'collector_type'],
        ['2025-06-13 00:00:00.12+00', '2025-06-13 00:00:05.12+00', '"unified_jobs"'],
        ['2025-06-13 00:00:00.12+00', '', '"unified_jobs"'],
    ]


def test_postgres_query_and_native_json_values_remain_unchanged():
    db = Database('postgresql', [(None, None, 'unified_jobs')])
    since = datetime(2025, 6, 13, tzinfo=UTC)
    until = datetime(2025, 6, 14, tzinfo=UTC)
    result = task_executions_service(db=db, since=since, until=until).gather()
    query = db.current_cursor.query

    assert "result_data->'collector_type' AS collector_type" in query
    assert "result_data->'collector_type' IS NOT NULL" in query
    assert "started_at >= '2025-06-13T00:00:00+00:00'" in query
    assert "started_at < '2025-06-14T00:00:00+00:00'" in query
    assert result['collector_type'].tolist() == ['unified_jobs']
