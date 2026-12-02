"""Read-only counts tests with a controlled SQL Server-like database."""

import re
import sqlite3
import unicodedata

from contextlib import contextmanager

import pytest

from metrics_utility.library.collectors.controller.counts import counts


def _compare(left, right):
    return (left > right) - (left < right)


def _default_collation(left, right):
    def normalize(value):
        return ''.join(c for c in unicodedata.normalize('NFD', value).casefold() if not unicodedata.combining(c)).rstrip(' ')

    return _compare(normalize(left), normalize(right))


class Database:
    vendor = 'microsoft'

    def __init__(self, version, permission, edition=3):
        self.connection = sqlite3.connect(':memory:')
        self.connection.create_collation('SQLSERVER_DEFAULT', _default_collation)
        self.connection.create_collation('Latin1_General_100_BIN2', lambda a, b: _compare(a.rstrip(' '), b.rstrip(' ')))
        self.connection.create_function('DATALENGTH', 1, lambda value: len(value.encode('utf-16-le')) if value is not None else None)
        self.connection.create_function('SYSUTCDATETIME', 0, lambda: '2026-01-01 12:00:00')
        self.connection.create_function('DB_ID', 0, lambda: 7)
        self.connection.create_function('SERVERPROPERTY', 1, lambda key: {'EngineEdition': edition, 'ProductMajorVersion': version}[key])
        self.connection.create_function(
            'HAS_PERMS_BY_NAME', 3, lambda securable, scope, name: int(name == permission) if securable is None and scope is None else None
        )
        self.connection.executescript("""
            CREATE TABLE main_organization (id INTEGER);
            CREATE TABLE main_team (id INTEGER);
            CREATE TABLE auth_user (id INTEGER);
            CREATE TABLE main_inventory (id INTEGER, kind TEXT COLLATE SQLSERVER_DEFAULT);
            CREATE TABLE main_credential (id INTEGER);
            CREATE TABLE main_project (id INTEGER);
            CREATE TABLE main_jobtemplate (id INTEGER);
            CREATE TABLE main_workflowjobtemplate (id INTEGER);
            CREATE TABLE main_host (id INTEGER, name TEXT COLLATE SQLSERVER_DEFAULT, inventory_id INTEGER);
            CREATE TABLE main_schedule (id INTEGER);
            CREATE TABLE main_notificationtemplate (id INTEGER);
            CREATE TABLE main_inventorysource (unifiedjobtemplate_ptr_id INTEGER, source TEXT COLLATE SQLSERVER_DEFAULT);
            CREATE TABLE main_host_inventory_sources (host_id INTEGER, inventorysource_id INTEGER);
            CREATE TABLE django_session (session_key TEXT COLLATE SQLSERVER_DEFAULT, expire_date TEXT);
            CREATE TABLE main_usersessionmembership (session_id TEXT COLLATE SQLSERVER_DEFAULT);
            CREATE TABLE main_unifiedjob (launch_type TEXT COLLATE SQLSERVER_DEFAULT, status TEXT COLLATE SQLSERVER_DEFAULT);
            CREATE TABLE sessions (session_id INTEGER, database_id INTEGER, is_user_process INTEGER);
            CREATE TABLE connections (session_id INTEGER, parent_connection_id INTEGER);
            INSERT INTO main_inventory VALUES (1, ''), (2, 'smart'), (3, 'constructed'), (4, 'Constructed'), (5, ' ');
            INSERT INTO main_host VALUES (1, 'Node', 1), (2, 'node', 1), (3, 'nóde', 1),
                (4, 'node ', 1), (5, 'excluded', 3), (6, 'included', 4), (7, 'controller-host', 1),
                (8, 'case-source', 1), (9, 'space-source', 1);
            INSERT INTO main_inventorysource VALUES (1, 'controller'), (2, 'Controller'), (3, 'controller ');
            INSERT INTO main_host_inventory_sources VALUES (7, 1), (8, 2), (9, 3);
            INSERT INTO django_session VALUES ('active', '2026-01-01 12:00:00'), ('anon', '2026-01-02 00:00:00'),
                ('expired', '2026-01-01 11:59:59');
            INSERT INTO main_usersessionmembership VALUES ('active'), ('expired'), ('ACTIVE'), ('active ');
            INSERT INTO main_unifiedjob VALUES ('sync', 'running'), ('Sync', 'running'), ('sync ', 'waiting'),
                ('manual', 'pending'), ('manual', 'Pending'), ('manual', 'running ');
            INSERT INTO sessions VALUES (1, 7, 1), (2, 7, 1), (3, 8, 1), (4, 7, 0), (5, 7, 1);
            INSERT INTO connections VALUES (1, NULL), (1, 1), (2, NULL), (3, NULL);
        """)
        self.connection.execute('PRAGMA query_only = ON')

    @contextmanager
    def cursor(self):
        cursor = self.connection.cursor()
        try:
            yield Cursor(cursor)
        finally:
            cursor.close()


class Cursor:
    def __init__(self, cursor):
        self.cursor = cursor

    def execute(self, query, *args):
        query = re.sub(r'CAST\(([^()]+) AS NVARCHAR\(MAX\)\)', r'\1', query, flags=re.IGNORECASE)
        query = re.sub(r"\bN'", "'", query)
        query = query.replace('sys.dm_exec_sessions', 'sessions')
        query = query.replace('sys.dm_exec_connections', 'connections')
        return self.cursor.execute(query, *args)

    def __getattr__(self, name):
        return getattr(self.cursor, name)


@pytest.mark.parametrize(('version', 'permission'), [(15, 'VIEW SERVER STATE'), (16, 'VIEW SERVER PERFORMANCE STATE')])
def test_server_permission_check_uses_null_securable_and_scope(version, permission):
    db = Database(version, permission)
    try:
        assert counts(db=db).gather()['database_connections'] == 2
    finally:
        db.connection.close()


@pytest.mark.parametrize(('version', 'permission'), [(15, 'VIEW SERVER STATE'), (16, 'VIEW SERVER PERFORMANCE STATE')])
def test_counts_preserve_case_accent_spaces_time_and_database_scope(version, permission):
    db = Database(version, permission)
    try:
        result = counts(db=db).gather()
    finally:
        db.connection.close()

    assert result['inventories'] == {'normal': 1, 'smart': 1, 'constructed': 1, 'Constructed': 1, ' ': 1}
    assert result['active_host_count'] == 6
    assert result['unified_job'] == 5
    assert result['running_jobs'] == 2
    assert result['pending_jobs'] == 1
    assert result['active_sessions'] == 2
    assert result['active_user_sessions'] == 1
    assert result['active_anonymous_sessions'] == 1
    assert result['database_connections'] == 2


@pytest.mark.parametrize(
    ('version', 'wrong_permission', 'needed'),
    [
        (15, None, 'VIEW SERVER STATE'),
        (16, None, 'VIEW SERVER PERFORMANCE STATE'),
        (16, 'VIEW SERVER STATE', 'VIEW SERVER PERFORMANCE STATE'),
    ],
)
def test_missing_version_specific_visibility_fails_closed(version, wrong_permission, needed):
    db = Database(version, wrong_permission)
    try:
        with pytest.raises(RuntimeError, match=needed):
            counts(db=db).gather()
    finally:
        db.connection.close()


@pytest.mark.parametrize(('version', 'permission'), [(15, 'VIEW SERVER STATE'), (16, 'VIEW SERVER PERFORMANCE STATE')])
def test_unknown_server_permission_result_fails_closed(version, permission):
    db = Database(version, permission)
    db.connection.create_function('HAS_PERMS_BY_NAME', 3, lambda *_args: None)
    try:
        with pytest.raises(RuntimeError, match=permission):
            counts(db=db).gather()
    finally:
        db.connection.close()


def test_unsupported_azure_database_fails_closed():
    db = Database(16, 'VIEW SERVER PERFORMANCE STATE', edition=5)
    try:
        with pytest.raises(RuntimeError, match='Azure SQL Database'):
            counts(db=db).gather()
    finally:
        db.connection.close()


def test_managed_instance_version_does_not_imply_sql_server_permission_rules():
    db = Database(12, 'VIEW SERVER STATE', edition=8)
    try:
        with pytest.raises(RuntimeError, match='Managed Instance'):
            counts(db=db).gather()
    finally:
        db.connection.close()
