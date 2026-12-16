"""Exercise SQL Server host-metric comparisons using a read-only SQLite model."""

import csv
import importlib
import re
import sqlite3
import unicodedata

from contextlib import contextmanager

import pandas as pd
import pytest

from metrics_utility.library.collectors.controller.main_hostmetric import _host_metric_query, main_hostmetric
from metrics_utility.library.collectors.util import CollectionOutput


def _compare(left, right, *, insensitive=False):
    if insensitive:

        def normalize(value):
            return ''.join(c for c in unicodedata.normalize('NFD', value).casefold() if not unicodedata.combining(c))

        left, right = normalize(left), normalize(right)
    # SQL Server pads the shorter operand with spaces, even under BIN2.
    width = max(len(left), len(right))
    left, right = left.ljust(width), right.ljust(width)
    return (left > right) - (left < right)


class Cursor:
    def __init__(self, cursor):
        self.cursor = cursor

    def execute(self, query, params=None):
        params = list(params or [])
        if re.search(r'SELECT\s+TOP\s*\(%s\)', query, re.IGNORECASE):
            query = re.sub(r'SELECT\s+TOP\s*\(%s\)', 'SELECT', query, count=1, flags=re.IGNORECASE)
            query += ' LIMIT %s'
            params.append(params.pop(0))
        # SQLite has no NVARCHAR(MAX); strings in this model are already Unicode.
        query = re.sub(r'CAST\((main_\w+\.\w+|%s) AS NVARCHAR\(MAX\)\)', r'\1', query, flags=re.IGNORECASE)
        # CONCAT inherits SQL Server's default collation, unlike a SQLite function.
        query = query.replace("CONCAT(main_host.name, '.') =", "CONCAT(main_host.name, '.') COLLATE SQLSERVER_DEFAULT =")
        self.cursor.execute(query.replace('%s', '?'), params)
        return self

    def __getattr__(self, name):
        return getattr(self.cursor, name)


@pytest.fixture
def database():
    connection = sqlite3.connect(':memory:')
    connection.create_collation('SQLSERVER_DEFAULT', lambda left, right: _compare(left, right, insensitive=True))
    connection.create_collation('Latin1_General_100_BIN2', _compare)
    connection.create_function('CONCAT', 2, lambda left, right: (left or '') + (right or ''))
    connection.create_function('DATALENGTH', 1, lambda value: None if value is None else len(value.encode('utf-16-le')))
    connection.executescript("""
        CREATE TABLE main_host (id INTEGER, name TEXT COLLATE SQLSERVER_DEFAULT, variables TEXT, ansible_facts TEXT);
        CREATE TABLE main_hostmetric (
            id INTEGER, hostname TEXT COLLATE SQLSERVER_DEFAULT, first_automation TEXT, last_automation TEXT,
            automated_counter INTEGER, deleted_counter INTEGER, last_deleted TEXT, deleted INTEGER, used_in_inventories INTEGER
        );
    """)

    class Database:
        vendor = 'microsoft'

        @contextmanager
        def cursor(self):
            cursor = connection.cursor()
            try:
                yield Cursor(cursor)
            finally:
                cursor.close()

    try:
        yield Database(), connection
    finally:
        connection.close()


def test_join_matches_only_exact_names(database):
    db, connection = database
    connection.executemany(
        'INSERT INTO main_hostmetric (id, hostname) VALUES (?, ?)',
        [
            (1, 'node'),
            (2, 'NODE'),
            (3, 'nóde'),
            (4, 'node '),
            (5, 'cafe\u0301'),
            (6, 'node😀'),
        ],
    )
    connection.executemany(
        'INSERT INTO main_host VALUES (?, ?, ?, ?)',
        [
            (10, 'node', '{"ansible_host":"exact"}', '{}'),
            (11, 'Node', '{"ansible_host":"wrong-case"}', '{}'),
            (12, 'nóde', '{"ansible_host":"accent"}', '{}'),
            (13, 'node ', '{"ansible_host":"space"}', '{}'),
            (14, 'café', '{"ansible_host":"composed"}', '{}'),
            (15, 'cafe\u0301', '{"ansible_host":"decomposed"}', '{}'),
            (16, 'node😀', '{"ansible_host":"emoji"}', '{}'),
        ],
    )
    connection.execute('PRAGMA query_only = ON')
    rows = main_hostmetric(db=db).gather()
    assert sorted((row.id, row.host_id, None if pd.isna(row.ansible_host_variable) else row.ansible_host_variable) for row in rows.itertuples()) == [
        (1, 10, 'exact'),
        (2, 0, None),
        (3, 12, 'accent'),
        (4, 13, 'space'),
        (5, 15, 'decomposed'),
        (6, 16, 'emoji'),
    ]


def test_one_row_pages_preserve_case_accent_space_and_duplicate_ties(database, monkeypatch):
    db, connection = database
    module = importlib.import_module('metrics_utility.library.collectors.controller.main_hostmetric')
    monkeypatch.setattr(module, 'PAGE_SIZE', 1)
    connection.executemany(
        'INSERT INTO main_hostmetric (id, hostname) VALUES (?, ?)',
        [
            (1, 'a'),
            (2, 'A'),
            (3, 'á'),
            (4, 'a '),
            (5, 'a  '),
            (6, 'a'),
            (7, 'a !'),
        ],
    )
    connection.executemany(
        'INSERT INTO main_host VALUES (?, ?, ?, ?)',
        [
            (10, 'a', '{}', '{}'),
            (11, 'a', '{}', '{}'),
            (12, 'A', '{}', '{}'),
        ],
    )
    connection.execute('PRAGMA query_only = ON')
    rows = main_hostmetric(db=db).gather()
    assert sorted(zip(rows.id, rows.host_id)) == [
        (1, 10),
        (1, 11),
        (2, 12),
        (3, 0),
        (4, 0),
        (5, 0),
        (6, 10),
        (6, 11),
        (7, 0),
    ]


def test_length_comparisons_use_same_unicode_type_for_columns_and_bound_marker():
    query, params = _host_metric_query(vendor='microsoft', marker=('node ', 1, 2), limit=1)
    assert 'DATALENGTH(CAST(main_host.name AS NVARCHAR(MAX)))' in query
    assert 'DATALENGTH(CAST(main_hostmetric.hostname AS NVARCHAR(MAX)))' in query
    assert 'DATALENGTH(CAST(%s AS NVARCHAR(MAX)))' in query
    assert params[0] == 1


def test_csv_join_preserves_case_and_trailing_space_boundaries(database, tmp_path):
    db, connection = database
    connection.executemany('INSERT INTO main_hostmetric (id, hostname) VALUES (?, ?)', [(1, 'node'), (2, 'NODE'), (3, 'node ')])
    connection.executemany(
        'INSERT INTO main_host VALUES (?, ?, ?, ?)',
        [
            (10, 'node', '{"ansible_host":"exact","secret":"private"}', '{}'),
            (11, 'node ', '{"ansible_host":"space"}', '{}'),
        ],
    )
    connection.execute('PRAGMA query_only = ON')
    files = main_hostmetric(db=db, output=CollectionOutput(str(tmp_path))).gather()
    with open(files[0], encoding='utf-8', newline='') as stream:
        content = stream.read()
    rows = list(csv.DictReader(content.splitlines()))
    assert sorted((row['id'], row['host_id'], row['ansible_host_variable']) for row in rows) == [
        ('1', '10', 'exact'),
        ('2', '0', ''),
        ('3', '11', 'space'),
    ]
    assert 'private' not in content
