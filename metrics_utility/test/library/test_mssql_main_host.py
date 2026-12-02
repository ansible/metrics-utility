"""Read-only SQL Server host collector behavior using a local SQLite stand-in."""

import csv
import json
import re
import sqlite3
import unicodedata

from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone

import pandas as pd
import pytest

from metrics_utility.library.collectors.controller.main_host import main_host, main_host_daily
from metrics_utility.library.collectors.util import CollectionOutput


class ReadOnlyDatabase:
    vendor = 'microsoft'

    def __init__(self, connection):
        self.connection = connection

    @contextmanager
    def cursor(self):
        cursor = self.connection.cursor()
        try:
            yield SQLiteCursor(cursor)
        finally:
            cursor.close()


class SQLiteCursor:
    """Adapt the SQL Server Unicode cast for the local SQLite model."""

    def __init__(self, cursor):
        self.cursor = cursor

    def execute(self, query, *args):
        query = re.sub(r'CAST\((main_\w+\.\w+) AS NVARCHAR\(MAX\)\)', r'\1', query, flags=re.IGNORECASE)
        return self.cursor.execute(query, *args)

    def __getattr__(self, name):
        return getattr(self.cursor, name)


def _compare_strings(left, right):
    return (left > right) - (left < right)


def _default_collation(left, right):
    def normalize(value):
        return ''.join(char for char in unicodedata.normalize('NFD', value).casefold() if not unicodedata.combining(char)).rstrip(' ')

    return _compare_strings(normalize(left), normalize(right))


def _binary_collation(left, right):
    # SQL Server still pads strings under BIN2, so model that behavior here.
    return _compare_strings(left.rstrip(' '), right.rstrip(' '))


@pytest.fixture
def database():
    connection = sqlite3.connect(':memory:')
    connection.create_collation('SQLSERVER_DEFAULT', _default_collation)
    connection.create_collation('Latin1_General_100_BIN2', _binary_collation)
    connection.create_function('DATALENGTH', 1, lambda value: len(value.encode('utf-16-le')) if value is not None else None)
    connection.executescript("""
        CREATE TABLE main_host (id INTEGER, name TEXT, inventory_id INTEGER, enabled INTEGER,
                                created TEXT, modified TEXT, variables TEXT, ansible_facts TEXT);
        CREATE TABLE main_inventory (id INTEGER, name TEXT, organization_id INTEGER);
        CREATE TABLE main_organization (id INTEGER, name TEXT);
        CREATE TABLE main_hostmetric (hostname TEXT COLLATE SQLSERVER_DEFAULT, first_automation TEXT);
        CREATE TABLE main_jobhostsummary (id INTEGER, host_id INTEGER, job_id INTEGER);
        CREATE TABLE main_unifiedjob (id INTEGER, created TEXT);
        INSERT INTO main_organization VALUES (7, 'org');
        INSERT INTO main_inventory VALUES (4, 'inventory', 7);
        INSERT INTO main_host VALUES
          (1, 'alpha', 4, 1, '2025-01-01T00:00:00+00:00', '2025-01-02T00:00:00+00:00',
           '{"ansible_host":"target", "ansible_port":"0022", "ansible_connection":"ssh", "secret":"private-variable"}',
           '{"ansible_product_serial":"serial", "ansible_machine_id":42, "ansible_processor":["x", "y"], "secret":"private-fact"}'),
          (2, 'beta', NULL, 1, '2024-12-30T00:00:00+00:00', '2024-12-31T00:00:00+00:00',
           'ansible_host: "yaml-host"\nansible_port: nope\nansible_connection: local\nsecret: private-variable', NULL),
          (3, 'disabled', 4, 0, '2025-01-01T00:00:00+00:00', '2025-01-01T00:00:00+00:00', '{}', '{}');
        INSERT INTO main_hostmetric VALUES ('alpha', '2024-01-01');
        INSERT INTO main_unifiedjob VALUES (11, 'newer timestamp'), (12, 'latest summary');
        INSERT INTO main_jobhostsummary VALUES (10, 1, 11), (20, 1, 12);
    """)
    connection.execute('PRAGMA query_only = ON')
    try:
        yield ReadOnlyDatabase(connection)
    finally:
        connection.close()


@pytest.mark.parametrize('collector', [main_host, main_host_daily])
def test_hostmetric_join_requires_exact_name_including_case_accent_and_spaces(database, collector):
    database.connection.execute('PRAGMA query_only = OFF')
    database.connection.executemany(
        'INSERT INTO main_hostmetric VALUES (?, ?)',
        [('ALPHA', 'wrong-case'), ('álpha', 'wrong-accent'), ('alpha ', 'wrong-space'), ('beta ', 'wrong-beta')],
    )
    database.connection.execute('PRAGMA query_only = ON')

    rows = collector(db=database).gather()
    assert rows.host_name.tolist() == ['alpha', 'beta']
    assert rows.iloc[0]['first_automation'] == '2024-01-01'
    assert pd.isna(rows.iloc[1]['first_automation'])


def test_hostmetric_join_preserves_exact_unicode_and_trailing_space_matches(database):
    database.connection.execute('PRAGMA query_only = OFF')
    database.connection.executemany(
        'INSERT INTO main_host VALUES (?, ?, NULL, 1, ?, ?, ?, ?)',
        [
            (4, 'café ', '2025-01-01', '2025-01-01', '{}', '{}'),
            (5, 'cafe\u0301', '2025-01-01', '2025-01-01', '{}', '{}'),
            (6, 'node😀', '2025-01-01', '2025-01-01', '{}', '{}'),
        ],
    )
    database.connection.executemany(
        'INSERT INTO main_hostmetric VALUES (?, ?)',
        [('café ', 'accent-space'), ('cafe\u0301', 'combining'), ('node😀', 'supplementary')],
    )
    database.connection.execute('PRAGMA query_only = ON')

    rows = main_host(db=database).gather().set_index('host_name')
    assert rows.loc['café ', 'first_automation'] == 'accent-space'
    assert rows.loc['cafe\u0301', 'first_automation'] == 'combining'
    assert rows.loc['node😀', 'first_automation'] == 'supplementary'


def test_mssql_join_compares_both_names_in_the_same_unicode_representation():
    class QueryOutput:
        def sql_mapped(self, db, query, mapper, *, private_columns):
            return query

    query = main_host(db=ReadOnlyDatabase(None), output=QueryOutput()).gather()
    assert 'CAST(main_hostmetric.hostname AS NVARCHAR(MAX)) COLLATE Latin1_General_100_BIN2' in query
    assert 'CAST(main_host.name AS NVARCHAR(MAX)) COLLATE Latin1_General_100_BIN2' in query
    assert 'DATALENGTH(CAST(main_hostmetric.hostname AS NVARCHAR(MAX)))' in query
    assert 'DATALENGTH(CAST(main_host.name AS NVARCHAR(MAX)))' in query


def test_snapshot_maps_selected_fields_and_latest_summary(database):
    result = main_host(db=database).gather()
    assert list(result.columns) == [
        'host_name',
        'host_id',
        'inventory_remote_id',
        'inventory_name',
        'organization_remote_id',
        'organization_name',
        'last_automation',
        'first_automation',
        'ansible_host_variable',
        'canonical_facts',
        'facts',
    ]
    assert result.host_name.tolist() == ['alpha', 'beta']
    alpha, beta = result.to_dict('records')
    assert alpha['last_automation'] == 'latest summary'
    assert alpha['first_automation'] == '2024-01-01'
    assert alpha['ansible_host_variable'] == 'target'
    assert alpha['canonical_facts'] == (
        '{"host_name": "alpha", "ansible_host": "target", "ansible_port": 22, "ansible_machine_id": "42", "ansible_product_serial": "serial"}'
    )
    assert json.loads(alpha['facts']) == {
        'ansible_connection_variable': 'ssh',
        'ansible_virtualization_type': None,
        'ansible_virtualization_role': None,
        'ansible_system_vendor': None,
        'ansible_product_name': None,
        'ansible_architecture': None,
        'ansible_processor': '["x", "y"]',
        'ansible_form_factor': None,
        'ansible_bios_vendor': None,
        'ansible_bios_version': None,
        'ansible_board_serial': None,
    }
    assert alpha['facts'] == (
        '{"ansible_processor": "[\\"x\\", \\"y\\"]", "ansible_bios_vendor": null, "ansible_form_factor": null, '
        '"ansible_architecture": null, "ansible_bios_version": null, '
        '"ansible_board_serial": null, "ansible_product_name": null, "ansible_system_vendor": null, '
        '"ansible_connection_variable": "ssh", "ansible_virtualization_role": null, "ansible_virtualization_type": null}'
    )
    assert beta['ansible_host_variable'] == 'yaml-host'
    assert json.loads(beta['canonical_facts'])['ansible_port'] is None
    assert json.loads(beta['facts'])['ansible_connection_variable'] == 'local'
    assert pd.isna(beta['last_automation'])
    assert pd.isna(beta['first_automation'])
    assert 'private-variable' not in result.to_string()
    assert 'private-fact' not in result.to_string()


def test_daily_filters_created_or_modified_with_utc_bounds(database):
    offset = timezone(timedelta(hours=2))
    result = main_host_daily(db=database, since=datetime(2025, 1, 1, 2, tzinfo=offset), until=datetime(2025, 1, 2, 2, tzinfo=offset)).gather()
    assert result.host_name.tolist() == ['alpha']
    assert main_host_daily(db=database).gather().host_name.tolist() == ['alpha', 'beta']


def test_daily_includes_modified_hosts_and_excludes_end_boundary(database):
    database.connection.execute('PRAGMA query_only = OFF')
    database.connection.execute("UPDATE main_host SET modified = '2025-01-01T12:00:00+00:00' WHERE id = 2")
    database.connection.execute('PRAGMA query_only = ON')
    result = main_host_daily(db=database, since=datetime(2025, 1, 1, 6, tzinfo=UTC), until=datetime(2025, 1, 2, tzinfo=UTC)).gather()
    assert result.host_name.tolist() == ['beta']


def test_empty_result_has_public_schema(database):
    result = main_host_daily(db=database, since=datetime(2030, 1, 1, tzinfo=UTC)).gather()
    assert result.empty
    assert list(result.columns) == [
        'host_name',
        'host_id',
        'inventory_remote_id',
        'inventory_name',
        'organization_remote_id',
        'organization_name',
        'last_automation',
        'first_automation',
        'ansible_host_variable',
        'canonical_facts',
        'facts',
    ]


@pytest.mark.parametrize(
    ('raw_port', 'expected'),
    [('0', 0), ('0002147483647', 2147483647), ('-1', None), ('22.0', None), ('１２', None)],
)
def test_port_matches_postgresql_integer_conversion(database, raw_port, expected):
    database.connection.execute('PRAGMA query_only = OFF')
    database.connection.execute('UPDATE main_host SET variables = ? WHERE id = 1', (json.dumps({'ansible_port': raw_port}),))
    database.connection.execute('PRAGMA query_only = ON')
    result = main_host(db=database).gather()
    assert json.loads(result.iloc[0]['canonical_facts'])['ansible_port'] == expected


def test_csv_contains_only_public_fields(database, tmp_path):
    paths = main_host(db=database, output=CollectionOutput(str(tmp_path))).gather()
    with open(paths[0], newline='') as file:
        rows = list(csv.DictReader(file))
    assert rows[0]['ansible_host_variable'] == 'target'
    assert json.loads(rows[0]['canonical_facts'])['ansible_port'] == 22
    assert '_host_variables' not in rows[0]
    assert '_ansible_facts' not in rows[0]
    assert 'private-variable' not in str(rows)
    assert 'private-fact' not in str(rows)


def test_integer_port_overflow_raises_without_disclosing_variables(database):
    database.connection.execute('PRAGMA query_only = OFF')
    database.connection.execute('UPDATE main_host SET variables = ? WHERE id = 1', ('{"ansible_port":"2147483648", "secret":"private-variable"}',))
    database.connection.execute('PRAGMA query_only = ON')
    with pytest.raises((ValueError, OverflowError)) as error:
        main_host(db=database).gather()
    assert 'private-variable' not in str(error.value)
