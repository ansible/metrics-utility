"""Regression tests for SQL Server collector CSV output."""

import csv
import sqlite3

from contextlib import contextmanager
from pathlib import Path

import pytest

from metrics_utility.library.collectors import util
from metrics_utility.library.collectors.controller.workflow_job_node_table import workflow_job_node_table
from metrics_utility.library.collectors.controller.workflow_job_template_node_table import workflow_job_template_node_table


class Cursor:
    def __init__(self, columns, rows, *, fail_after=None):
        self.description = [(column,) for column in columns]
        self.rows = iter(rows)
        self.fail_after = fail_after
        self.fetches = 0
        self.executed = None
        self.closed = False

    def execute(self, query, params=None):
        self.executed = (query, params)

    def fetchmany(self, size):
        assert 0 < size <= 1000
        if self.fail_after is not None and self.fetches >= self.fail_after:
            raise RuntimeError('synthetic fetch failure')
        self.fetches += 1
        return [row for _, row in zip(range(size), self.rows, strict=False)]


class Database:
    vendor = 'microsoft'

    def __init__(self, cursor):
        self.connection_cursor = cursor

    @contextmanager
    def cursor(self):
        try:
            yield self.connection_cursor
        finally:
            self.connection_cursor.closed = True


def test_sql_server_streams_csv_with_parameters_and_postgres_value_semantics(tmp_path):
    cursor = Cursor(
        ['id', 'text', 'nullable', 'empty', 'enabled', 'disabled'],
        [(1, 'a,"b"\nline', None, '', True, False), (2, 'normal', 'value', '', False, True)],
    )
    query = 'SELECT id, text, nullable, empty, enabled, disabled FROM sample WHERE id >= %s'
    files = util.CollectionOutput(str(tmp_path)).sql(Database(cursor), query, [1])

    assert cursor.executed == (query, [1])
    assert cursor.closed
    assert len(files) == 1
    content = Path(files[0]).read_text(encoding='utf-8')
    assert list(csv.reader(content.splitlines(keepends=True))) == [
        ['id', 'text', 'nullable', 'empty', 'enabled', 'disabled'],
        ['1', 'a,"b"\nline', '', '', 't', 'f'],
        ['2', 'normal', 'value', '', 'f', 't'],
    ]
    # A NULL is unquoted but an empty string is quoted, as in PostgreSQL COPY CSV.
    assert ',,""' in content


@pytest.mark.parametrize(
    ('collector', 'columns'),
    [
        (
            workflow_job_node_table,
            [
                'id',
                'created',
                'modified',
                'job_id',
                'unified_job_template_id',
                'workflow_job_id',
                'inventory_id',
                'success_nodes',
                'failure_nodes',
                'always_nodes',
                'do_not_run',
                'all_parents_must_converge',
            ],
        ),
        (
            workflow_job_template_node_table,
            [
                'id',
                'created',
                'modified',
                'unified_job_template_id',
                'workflow_job_template_id',
                'inventory_id',
                'success_nodes',
                'failure_nodes',
                'always_nodes',
                'all_parents_must_converge',
            ],
        ),
    ],
)
def test_sql_server_workflow_edges_csv_matches_postgres_array_text(tmp_path, collector, columns):
    """Edge arrays must be written in PostgreSQL's array text on both backends.

    The shipped CSV files feed a consumer outside these repositories that has only
    ever received PostgreSQL COPY output, so `{2,3}`/NULL is the contract; the
    SQL Server aggregate must not leak its own `[2,3]` bracket form.
    """
    row = dict.fromkeys(columns)
    row.update({'id': 1, 'success_nodes': '{2,3}', 'failure_nodes': None, 'always_nodes': '{7}'})
    cursor = Cursor(columns, [tuple(row[column] for column in columns)])

    files = collector(db=Database(cursor), output=util.CollectionOutput(str(tmp_path))).gather()

    rows = list(csv.reader(Path(files[0]).read_text(encoding='utf-8').splitlines()))
    assert rows[0] == columns
    written = dict(zip(rows[0], rows[1], strict=True))
    assert written['success_nodes'] == '{2,3}'
    assert written['failure_nodes'] == ''
    assert written['always_nodes'] == '{7}'
    assert "'{' + STRING_AGG" in cursor.executed[0]


def test_sql_server_empty_result_keeps_header(tmp_path):
    cursor = Cursor(['id', 'name'], [])
    files = util.CollectionOutput(str(tmp_path)).sql(Database(cursor), 'SELECT id, name FROM sample')
    assert len(files) == 1
    assert list(csv.reader(Path(files[0]).read_text(encoding='utf-8').splitlines())) == [['id', 'name']]


def test_sql_server_keyset_uses_full_query_and_splits_on_rows(tmp_path, monkeypatch):
    class SmallSplitter(util.CsvFileSplitter):
        def __init__(self, filespec):
            super().__init__(filespec=filespec, max_file_size=35)

    monkeypatch.setattr(util, 'CsvFileSplitter', SmallSplitter)
    cursor = Cursor(['id', 'value'], [(i, f'row-{i:04d}') for i in range(30)])

    def build_page(marker, limit):
        assert marker is None and limit is None
        return 'SELECT id, value FROM sample', None

    files = util.CollectionOutput(str(tmp_path)).sql_keyset(Database(cursor), build_page, lambda _: None, page_size=2)
    assert len(files) > 1
    rows = []
    for file in files:
        with open(file, encoding='utf-8', newline='') as stream:
            reader = csv.reader(stream)
            assert next(reader) == ['id', 'value']
            rows.extend(reader)
    assert rows == [[str(i), f'row-{i:04d}'] for i in range(30)]
    assert cursor.fetches >= 3


def test_sql_server_fetch_failure_closes_and_removes_partial_output(tmp_path, monkeypatch):
    created = []

    class TrackingSplitter(util.CsvFileSplitter):
        def __init__(self, filespec):
            super().__init__(filespec=filespec)
            created.append(self)

    monkeypatch.setattr(util, 'CsvFileSplitter', TrackingSplitter)
    cursor = Cursor(['data'], [('synthetic-private-value',)] * 1001, fail_after=1)
    with pytest.raises(RuntimeError, match='synthetic fetch failure'):
        util.CollectionOutput(str(tmp_path)).sql(Database(cursor), 'SELECT data FROM sample')
    assert cursor.closed
    assert created[0].currentfile.closed
    assert list(tmp_path.iterdir()) == []


def test_mapped_csv_distinguishes_null_and_empty_without_exposing_private_values(tmp_path):
    cursor = Cursor(['nullable', 'empty', 'enabled', 'private'], [(None, '', True, 'synthetic-private-value')])
    files = util.CollectionOutput(str(tmp_path)).sql_mapped(
        Database(cursor), 'SELECT nullable, empty, enabled, private FROM sample', lambda row: row, private_columns=('private',)
    )
    content = Path(files[0]).read_text(encoding='utf-8')
    assert ',"",' in content
    assert content.splitlines()[1].startswith(',"",')
    assert list(csv.reader(content.splitlines())) == [['nullable', 'empty', 'enabled'], ['', '', 't']]
    assert 'synthetic-private-value' not in content


def test_postgres_keyset_keeps_copy_and_parameters(tmp_path):
    class Copy:
        def __init__(self):
            self.chunks = iter([b'id,value\n1,""\n2,\n', b''])

        def read(self):
            return next(self.chunks)

    class PostgresCursor:
        @contextmanager
        def copy(self, query, params):
            assert query == 'COPY (SELECT id, value FROM sample WHERE id >= %s) TO STDOUT WITH CSV HEADER'
            assert params == [1]
            yield Copy()

    db = Database(PostgresCursor())
    db.vendor = 'postgresql'
    files = util.CollectionOutput(str(tmp_path)).sql_keyset(
        db, lambda marker, limit: ('SELECT id, value FROM sample WHERE id >= %s', [1]), lambda _: None
    )
    assert Path(files[0]).read_text(encoding='utf-8') == 'id,value\n1,""\n2,\n'


def test_sql_server_reads_sqlite_select_and_single_column_null(tmp_path):
    connection = sqlite3.connect(':memory:')

    class SQLiteDatabase:
        vendor = 'microsoft'

        @contextmanager
        def cursor(self):
            cursor = connection.cursor()
            try:
                yield cursor
            finally:
                cursor.close()

    try:
        files = util.CollectionOutput(str(tmp_path)).sql(SQLiteDatabase(), 'SELECT ? AS value UNION ALL SELECT NULL', [''])
        assert Path(files[0]).read_text(encoding='utf-8') == '"value"\n""\n\n'
    finally:
        connection.close()


@pytest.mark.parametrize('mapped', [False, True])
def test_multiline_quoted_header_survives_file_splits(tmp_path, monkeypatch, mapped):
    class SmallSplitter(util.CsvFileSplitter):
        def __init__(self, filespec):
            super().__init__(filespec=filespec, max_file_size=30)

    monkeypatch.setattr(util, 'CsvFileSplitter', SmallSplitter)
    cursor = Cursor(['head\nline', 'value'], [(i, 'a,"b"\nline') for i in range(5)])
    output = util.CollectionOutput(str(tmp_path))
    if mapped:
        files = output.sql_mapped(Database(cursor), 'SELECT data', lambda row: row, private_columns=())
    else:
        files = output.sql(Database(cursor), 'SELECT data')
    rows = []
    for file in files:
        with open(file, encoding='utf-8', newline='') as stream:
            reader = csv.reader(stream)
            assert next(reader) == ['head\nline', 'value']
            rows.extend(reader)
    assert rows == [[str(i), 'a,"b"\nline'] for i in range(5)]
