"""SQL Server datetime2 output preserves Django's UTC timestamp semantics."""

import csv

from contextlib import contextmanager
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from metrics_utility.library.collectors.util import CollectionOutput, DataframeOutput


NAIVE = datetime(2026, 1, 2, 3, 4, 5, 123456)
AWARE = datetime(2026, 1, 2, 3, 4, 5, 654321, tzinfo=timezone(timedelta(hours=5, minutes=30)))
COLUMNS = [
    ('id', int, None, 10, 10, 0, False),
    ('created', datetime, None, 27, 27, 6, True),
    ('updated', datetime, None, 27, 27, 6, True),
    ('offset_time', datetime, None, 34, 34, 6, True),
    ('day', date, None, 10, 10, 0, True),
    ('clock', time, None, 16, 16, 6, True),
    ('amount', Decimal, None, 10, 10, 2, True),
    ('text', str, None, 40, 40, 0, True),
    ('private', str, None, 40, 40, 0, True),
]
ROWS = [
    (1, NAIVE, None, AWARE, date(2026, 1, 2), time(3, 4, 5, 123456), Decimal('1.25'), '2026-01-02', 'secret'),
    (2, None, NAIVE.replace(microsecond=0), NAIVE.replace(tzinfo=UTC), date(2026, 1, 3), time(6, 7), Decimal('2.50'), '123456', 'secret'),
]


@pytest.fixture
def database():
    class Cursor:
        description = COLUMNS

        def execute(self, query, params=None):
            marker, limit = params or (None, None)
            rows = [row for row in ROWS if marker is None or row[0] > marker]
            self.rows = iter(rows[:limit] if limit is not None else rows)

        def fetchall(self):
            return list(self.rows)

        def fetchmany(self, size):
            return [row for _, row in zip(range(size), self.rows, strict=False)]

    class Database:
        vendor = 'microsoft'

        @contextmanager
        def cursor(self):
            yield Cursor()

    return Database()


def build_page(marker, limit):
    return 'SELECT fixture', (marker, limit)


@pytest.mark.parametrize('mapped', [False, True])
@pytest.mark.parametrize('paginated', [False, True])
def test_dataframe_restores_utc_for_sql_server_datetime2(database, mapped, paginated):
    output = DataframeOutput()
    if mapped and paginated:
        result = output.sql_keyset_mapped(database, build_page, lambda row: row['id'], lambda row: row, private_columns=('private',), page_size=1)
    elif mapped:
        result = output.sql_mapped(database, 'SELECT fixture', lambda row: row, private_columns=('private',))
    elif paginated:
        result = output.sql_keyset(database, build_page, lambda row: row['id'], page_size=1)
    else:
        result = output.sql(database, 'SELECT fixture')

    assert result.loc[0, 'created'].isoformat() == '2026-01-02T03:04:05.123456+00:00'
    assert result.loc[1, 'updated'].isoformat() == '2026-01-02T03:04:05+00:00'
    assert pd.isna(result.loc[0, 'updated']) and pd.isna(result.loc[1, 'created'])
    assert result.loc[0, 'offset_time'].isoformat() == '2026-01-02T03:04:05.654321+05:30'
    assert result.loc[0, 'day'] == date(2026, 1, 2)
    assert result.loc[0, 'clock'] == time(3, 4, 5, 123456)
    assert result.loc[0, 'amount'] == Decimal('1.25')
    assert result.loc[0, 'text'] == '2026-01-02'


@pytest.mark.parametrize('mapped', [False, True])
@pytest.mark.parametrize('paginated', [False, True])
def test_sql_server_csv_matches_utc_copy_timestamps(database, tmp_path, mapped, paginated):
    output = CollectionOutput(str(tmp_path))
    if mapped and paginated:
        paths = output.sql_keyset_mapped(database, build_page, lambda row: row['id'], lambda row: row, private_columns=('private',), page_size=1)
    elif mapped:
        paths = output.sql_mapped(database, 'SELECT fixture', lambda row: row, private_columns=('private',))
    elif paginated:
        paths = output.sql_keyset(database, build_page, lambda row: row['id'], page_size=1)
    else:
        paths = output.sql(database, 'SELECT fixture')

    with Path(paths[0]).open(encoding='utf-8', newline='') as stream:
        rows = list(csv.DictReader(stream))
    assert rows[0]['created'] == '2026-01-02 03:04:05.123456+00'
    assert rows[1]['updated'] == '2026-01-02 03:04:05+00'
    assert rows[0]['updated'] == '' and rows[1]['created'] == ''
    assert rows[0]['offset_time'] == '2026-01-01 21:34:05.654321+00'
    assert rows[1]['offset_time'] == '2026-01-02 03:04:05.123456+00'
    assert rows[0]['day'] == '2026-01-02'
    assert rows[0]['clock'] == '03:04:05.123456'
    assert rows[0]['amount'] == '1.25'
    assert rows[0]['text'] == '2026-01-02'


@pytest.mark.parametrize('vendor', ['postgresql', None])
@pytest.mark.parametrize('mapped', [False, True])
def test_non_sql_server_dataframe_does_not_assume_utc(database, vendor, mapped):
    database.vendor = vendor
    output = DataframeOutput()
    result = (
        output.sql_mapped(database, 'SELECT fixture', lambda row: row, private_columns=('private',))
        if mapped
        else output.sql(database, 'SELECT fixture')
    )
    assert result.loc[0, 'created'] == NAIVE
    assert result.loc[0, 'created'].tzinfo is None
    assert result.loc[0, 'offset_time'] == AWARE


@pytest.mark.parametrize('vendor', ['postgresql', None])
def test_non_sql_server_mapped_csv_does_not_assume_utc(database, tmp_path, vendor):
    database.vendor = vendor
    paths = CollectionOutput(str(tmp_path)).sql_mapped(database, 'SELECT fixture', lambda row: row, private_columns=('private',))
    with Path(paths[0]).open(encoding='utf-8', newline='') as stream:
        rows = list(csv.DictReader(stream))
    assert rows[0]['created'] == '2026-01-02 03:04:05.123456'
    assert rows[0]['offset_time'] == '2026-01-02 03:04:05.654321+05:30'
