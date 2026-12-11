"""Mapped collector output must never expose the private source columns."""

import csv
import importlib
import re
import sqlite3
import tarfile

from contextlib import contextmanager
from pathlib import Path

import pytest

from metrics_utility.base import CollectionCSV, Collector, register
from metrics_utility.library.collectors.controller.host_variables import extract_host_variable
from metrics_utility.library.collectors.util import CollectionOutput, DataframeOutput


@pytest.fixture
def database():
    connection = sqlite3.connect(':memory:')
    connection.execute('CREATE TABLE hosts (id integer, variables text)')
    connection.executemany(
        'INSERT INTO hosts VALUES (?, ?)',
        [
            (1, '{"ansible_host":"first","ansible_host":"second","private":"synthetic-private-marker"}'),
            (2, '{"ansible_host":1e-7,"private":"synthetic-private-marker"}'),
        ],
    )

    class Database:
        @contextmanager
        def cursor(self):
            cursor = connection.cursor()
            try:
                yield cursor
            finally:
                cursor.close()

    try:
        yield Database()
    finally:
        connection.close()


def map_host(row):
    row['ansible_host_variable'] = extract_host_variable(row['_host_variables'], 'ansible_host')
    return row


QUERY = 'SELECT id, NULL AS ansible_host_variable, variables AS _host_variables FROM hosts ORDER BY id'


def test_mapped_dataframe_excludes_private_source_values(database):
    frame = DataframeOutput().sql_mapped(database, QUERY, map_host, private_columns=('_host_variables',))
    assert list(frame.columns) == ['id', 'ansible_host_variable']
    assert frame.to_dict(orient='records') == [
        {'id': 1, 'ansible_host_variable': 'second'},
        {'id': 2, 'ansible_host_variable': '0.0000001'},
    ]
    assert 'synthetic-private-marker' not in frame.to_json()


def test_mapped_csv_excludes_private_source_values(database, tmp_path):
    files = CollectionOutput(str(tmp_path)).sql_mapped(database, QUERY, map_host, private_columns=('_host_variables',))
    assert len(files) == 1
    assert Path(files[0]).parent.parent == tmp_path
    with open(files[0], encoding='utf-8', newline='') as stream:
        rows = list(csv.DictReader(stream))
    assert rows == [{'id': '1', 'ansible_host_variable': 'second'}, {'id': '2', 'ansible_host_variable': '0.0000001'}]
    assert 'synthetic-private-marker' not in open(files[0], encoding='utf-8').read()


def test_empty_mapped_dataframe_retains_public_columns(database):
    frame = DataframeOutput().sql_mapped(database, QUERY + ' LIMIT 0', map_host, private_columns=('_host_variables',))
    assert frame.empty
    assert list(frame.columns) == ['id', 'ansible_host_variable']


def test_mapped_output_rejects_missing_private_columns(database):
    with pytest.raises(ValueError, match='ambiguous or missing private columns'):
        DataframeOutput().sql_mapped(database, 'SELECT id FROM hosts', map_host, private_columns=('_host_variables',))


def test_mapped_csv_does_not_write_private_values_when_mapping_fails(database, tmp_path):
    def fail(_row):
        raise ValueError('invalid JSONB value')

    with pytest.raises(ValueError, match='invalid JSONB value'):
        CollectionOutput(str(tmp_path)).sql_mapped(database, QUERY, fail, private_columns=('_host_variables',))
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize('as_csv', [False, True])
def test_mapped_keyset_output_preserves_pagination_without_exposing_private_values(database, tmp_path, as_csv):
    def build_page(marker, limit):
        query = 'SELECT id, NULL AS ansible_host_variable, variables AS _host_variables FROM hosts'
        params = []
        if marker is not None:
            query += ' WHERE id > ?'
            params.append(marker)
        query += ' ORDER BY id'
        if limit is not None:
            query += ' LIMIT ?'
            params.append(limit)
        return query, params

    output = CollectionOutput(str(tmp_path)) if as_csv else DataframeOutput()
    result = output.sql_keyset_mapped(database, build_page, lambda row: int(row['id']), map_host, private_columns=('_host_variables',), page_size=1)
    if as_csv:
        with open(result[0], encoding='utf-8', newline='') as stream:
            content = stream.read()
        assert 'synthetic-private-marker' not in content
        rows = list(csv.DictReader(content.splitlines()))
        assert [row['id'] for row in rows] == ['1', '2']
    else:
        assert '_host_variables' not in result.columns
        assert result['id'].tolist() == [1, 2]
        assert 'synthetic-private-marker' not in result.to_json()


@pytest.fixture
def controller_database():
    connection = sqlite3.connect(':memory:')
    connection.executescript("""
        CREATE TABLE main_host (id integer, variables text);
        CREATE TABLE main_jobhostsummary (
            id integer, created text, modified text, host_name text, host_id integer, job_id integer,
            changed integer, dark integer, failures integer, ok integer, processed integer,
            skipped integer, failed integer, ignored integer, rescued integer
        );
        CREATE TABLE main_job (unifiedjob_ptr_id integer, inventory_id integer, project_id integer);
        CREATE TABLE main_unifiedjob (id integer, created text, unified_job_template_id integer, name text, organization_id integer);
        CREATE TABLE main_unifiedjobtemplate (id integer, name text);
        CREATE TABLE main_inventory (id integer, name text);
        CREATE TABLE main_organization (id integer, name text);
        INSERT INTO main_jobhostsummary VALUES (1, '2026-01-01', '2026-01-01', 'host', 1, 10, 0, 0, 0, 1, 1, 0, 0, 0, 0);
        INSERT INTO main_unifiedjob VALUES (10, '2026-01-01', NULL, 'job', NULL);
    """)
    connection.execute(
        'INSERT INTO main_host VALUES (?, ?)',
        (1, '{"ansible_host":"first","ansible_host":"second","ansible_connection":"ssh","private":"synthetic-private-marker"}'),
    )

    class Database:
        vendor = 'microsoft'

        @contextmanager
        def cursor(self):
            cursor = connection.cursor()
            try:
                yield cursor
            finally:
                cursor.close()

    try:
        yield Database()
    finally:
        connection.close()


@pytest.mark.parametrize('as_csv', [False, True])
def test_sql_server_job_summary_extracts_selected_variables_without_exposing_the_source(controller_database, tmp_path, as_csv):
    from metrics_utility.library.collectors.controller.job_host_summary import job_host_summary

    output = CollectionOutput(str(tmp_path)) if as_csv else DataframeOutput()
    result = job_host_summary(db=controller_database, output=output).gather()
    if as_csv:
        with open(result[0], encoding='utf-8', newline='') as stream:
            content = stream.read()
        assert 'synthetic-private-marker' not in content
        rows = list(csv.DictReader(content.splitlines()))
    else:
        assert '_host_variables' not in result.columns
        assert 'synthetic-private-marker' not in result.to_json()
        rows = result.to_dict(orient='records')
    assert rows[0]['ansible_host_variable'] == 'second'
    assert rows[0]['ansible_connection_variable'] == 'ssh'


@pytest.mark.parametrize('as_csv', [False, True])
def test_sql_server_host_metrics_paginate_without_leaking_variables(tmp_path, monkeypatch, as_csv):
    from metrics_utility.library.collectors.controller import main_hostmetric as collector

    module = importlib.import_module('metrics_utility.library.collectors.controller.main_hostmetric')
    monkeypatch.setattr(module, 'PAGE_SIZE', 1)
    connection = sqlite3.connect(':memory:')
    connection.create_function('CONCAT', 2, lambda left, right: (left or '') + right)
    connection.create_function('DATALENGTH', 1, lambda value: None if value is None else len(value.encode('utf-16-le')))
    connection.create_collation('Latin1_General_100_BIN2', lambda left, right: (left > right) - (left < right))
    connection.executescript("""
        CREATE TABLE main_host (id integer, name text, variables text, ansible_facts text);
        CREATE TABLE main_hostmetric (
            id integer, hostname text, first_automation text, last_automation text,
            automated_counter integer, deleted_counter integer, last_deleted text, deleted integer, used_in_inventories integer
        );
        INSERT INTO main_hostmetric VALUES (1, 'host', NULL, NULL, 2, 0, NULL, 0, 1);
    """)
    connection.executemany(
        'INSERT INTO main_host VALUES (?, ?, ?, ?)',
        [
            (1, 'host', '{"ansible_host":"first","ansible_host":"second","private":"synthetic-private-marker"}', '{"ansible_machine_id":"id-1"}'),
            (2, 'host', 'ansible_host: node-two\nansible_connection: ssh', '{"ansible_machine_id":"id-2"}'),
        ],
    )

    class Cursor:
        def __init__(self, cursor):
            self.cursor = cursor

        def execute(self, query, params=None):
            params = list(params or [])
            if re.search(r'SELECT\s+TOP\s*\(%s\)', query, re.IGNORECASE):
                query = re.sub(r'SELECT\s+TOP\s*\(%s\)', 'SELECT', query, count=1, flags=re.IGNORECASE)
                query += ' LIMIT %s'
                params.append(params.pop(0))
            query = re.sub(r'CAST\((main_\w+\.\w+|%s) AS NVARCHAR\(MAX\)\)', r'\1', query, flags=re.IGNORECASE)
            self.cursor.execute(query.replace('%s', '?'), params)
            return self

        def __getattr__(self, name):
            return getattr(self.cursor, name)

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
        output = CollectionOutput(str(tmp_path)) if as_csv else DataframeOutput()
        result = collector(db=Database(), output=output).gather()
        if as_csv:
            with open(result[0], encoding='utf-8', newline='') as stream:
                content = stream.read()
            assert 'synthetic-private-marker' not in content
            rows = list(csv.DictReader(content.splitlines()))
        else:
            assert '_host_variables' not in result.columns
            assert '_ansible_facts' not in result.columns
            assert 'synthetic-private-marker' not in result.to_json()
            rows = result.to_dict(orient='records')
        assert [row['ansible_host_variable'] for row in rows] == ['second', 'node-two']
        assert [row['ansible_machine_id'] for row in rows] == ['id-1', 'id-2']
    finally:
        connection.close()


def test_forced_split_exports_survive_packaging_into_real_archives(database, tmp_path, monkeypatch):
    """A forced splitter rotation must leave every split file packaged via CollectionCSV."""
    from metrics_utility.library.collectors import util

    class SmallSplitter(util.CsvFileSplitter):
        def __init__(self, filespec):
            super().__init__(filespec=filespec, max_file_size=20)

    monkeypatch.setattr(util, 'CsvFileSplitter', SmallSplitter)

    collector = Collector()
    collector.gather_dir = tmp_path
    collector.last_gathered_entries = {}

    @register('forced_split', '1', format='csv')
    def forced_split(output, **kwargs):
        return output.sql_mapped(database, QUERY, map_host, private_columns=('_host_variables',))

    collection = CollectionCSV(collector, forced_split)
    collection.gather()

    assert collection.gathering_successful
    assert len(collection.sub_collections) > 1
    assert len({part.target() for part in collection.sub_collections}) == len(collection.sub_collections)

    for index, part in enumerate(collection.sub_collections):
        archive = tmp_path / f'forced-split-{index}.tar.gz'
        with tarfile.open(archive, 'w:gz') as tar:
            part.add_to_tar(tar)
        with tarfile.open(archive, 'r:gz') as tar:
            members = tar.getmembers()
            assert [member.name for member in members] == ['./forced_split.csv']
            payload = tar.extractfile(members[0]).read().decode()
        assert payload == Path(part.target()).read_text(encoding='utf-8')
        assert next(csv.reader(payload.splitlines())) == ['id', 'ansible_host_variable']
        assert 'synthetic-private-marker' not in payload
