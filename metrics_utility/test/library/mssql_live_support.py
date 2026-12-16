"""Support for running selected collector queries against a real Microsoft SQL Server.

The companion test module ``test_mssql_live.py`` executes the generated T-SQL behind
the SQL Server collector review findings — JSON ``artifact_data`` exclusion and
timezone-bearing UTC date bounds — against a real SQL Server engine, instead of the
SQLite emulation and mock cursors used by the rest of the SQL Server unit tests.

This module never connects on its own. The companion tests are skipped unless the
caller configures a disposable target server through the environment:

* ``MU_MSSQL_LIVE_SERVER``, ``MU_MSSQL_LIVE_PORT``, ``MU_MSSQL_LIVE_USER`` and
  ``MU_MSSQL_LIVE_PASSWORD`` describe the test server, or ``MU_MSSQL_LIVE_INFO_FILE``
  points at a ``key: value`` file providing the same settings (``server`` or ``host``,
  ``port``, ``username``, ``password``, optional ``encrypt`` and ``trustservercert``).
  No server name, path or credential value belongs in this repository.
* ``MU_MSSQL_LIVE_DATABASE`` names the validation database. It must match
  ``VALIDATION_DATABASE_NAME`` so that the suite can only create and drop databases
  it itself owns.
* ``MU_MSSQL_LIVE_CREATE_DATABASE=1`` is required: the suite always provisions its
  own validation database (collation ``Latin1_General_100_CS_AS``, compatibility
  level 130 — the SQL Server 2019 compatibility floor for ``OPENJSON``), seeds it
  with synthetic rows and drops it at the end of the session unless
  ``MU_MSSQL_LIVE_KEEP_DATABASE=1`` is set. A pre-existing database is never
  modified; set ``MU_MSSQL_LIVE_RECREATE=1`` to drop a matching leftover database
  first.
* ``MU_MSSQL_LIVE_TRUST_SERVER_CERTIFICATE=1`` skips server certificate validation.
  This is only appropriate for test containers with self-signed certificates.
* ``MU_MSSQL_LIVE_DRIVER`` overrides the ODBC driver name (default
  ``ODBC Driver 18 for SQL Server``).

The provisioned schema is a minimal, hand-written AWX-shaped twin. Column types map
the PostgreSQL Controller schema shipped under ``tools/docker/latest.sql`` with the
django-ansible-base SQL Server conventions: ``nvarchar(max)`` for text and JSON
columns, ``datetime2`` for timezone-aware timestamps (Django stores UTC wall-clock
values in ``datetime2`` on SQL Server), ``bit`` for booleans. It is not a migrated
Controller schema — Controller's partitioned ``main_jobevent`` primary key is reduced
to a plain ``id`` primary key because the tested queries never touch partitioning.
"""

import os
import re
import struct
import time

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path


# Recognizable validation database names. The suite refuses to create or drop
# anything outside this pattern, so it can never touch a real Controller database.
VALIDATION_DATABASE_NAME = re.compile(r'metrics_utility_(validation|live)_[0-9a-z_]{1,58}\Z')

# ODBC's SQL_SS_TIMESTAMPOFFSET type code. pyodbc cannot convert the raw wire
# format itself; the runtime path registers the same converter (mssql-django's
# base.py does this for every connection), so the raw pyodbc harness registers
# it too. Source of the decoding: the pyodbc wiki, via mssql-django.
SQL_TIMESTAMP_WITH_TIMEZONE = -155

DEFAULT_PORT = 1433
DEFAULT_DRIVER = 'ODBC Driver 18 for SQL Server'
DATABASE_COLLATION = 'Latin1_General_100_CS_AS'
DATABASE_COMPATIBILITY_LEVEL = 130


class LiveConfigurationError(ValueError):
    """Raised when the live-SQLServer environment is present but unusable."""


@dataclass(frozen=True)
class LiveConfig:
    """Connection settings for the live validation run. Never logging the host or password."""

    host: str = field(repr=False)
    port: int
    user: str
    password: str = field(repr=False)
    database: str
    driver: str = DEFAULT_DRIVER
    encrypt: bool = True
    trust_server_certificate: bool = False
    create_database: bool = False
    recreate_database: bool = False
    keep_database: bool = False

    def connection_string(self, database):
        parts = [
            f'DRIVER={_odbc_value(self.driver)}',
            f'SERVER={_odbc_value(f"tcp:{self.host},{self.port}")}',
            f'UID={_odbc_value(self.user)}',
            f'PWD={_odbc_value(self.password)}',
            f'Encrypt={"yes" if self.encrypt else "no"}',
            f'TrustServerCertificate={"yes" if self.trust_server_certificate else "no"}',
        ]
        if database:
            parts.insert(1, f'DATABASE={_odbc_value(database)}')
        return ';'.join(parts) + ';'


def _odbc_value(value):
    return '{' + value.replace('}', '}}') + '}'


def _environment_flag(name, default=False):
    value = os.environ.get(name)
    if value is None or not value.strip():
        return default
    normalized = value.strip().lower()
    if normalized in {'true', 'yes', '1'}:
        return True
    if normalized in {'false', 'no', '0'}:
        return False
    raise LiveConfigurationError(f'{name} must be a boolean value, got {value.strip()!r}')


def _parse_info_file(path):
    values = {}
    for line in Path(path).read_text(encoding='utf-8').splitlines():
        if not line.strip() or line.lstrip().startswith('#'):
            continue
        key, separator, value = line.partition(':')
        if not separator:
            raise LiveConfigurationError(f'{path}: connection settings must be "key: value" lines')
        key = re.sub(r'[^a-z]', '', key.lower())
        if not key or key in values:
            raise LiveConfigurationError(f'{path}: invalid or duplicate connection setting')
        values[key] = value.strip()
    return values


def read_live_config():
    """Return a validated :class:`LiveConfig`, or None when the environment is unset.

    The environment is treated as present as soon as any ``MU_MSSQL_LIVE_*`` value is
    set: a partially configured environment raises instead of skipping, so that a
    misconfigured CI job cannot pass silently.
    """
    configured = [name for name in os.environ if name.startswith('MU_MSSQL_LIVE_')]
    info_file = os.environ.get('MU_MSSQL_LIVE_INFO_FILE')
    configured = [name for name in configured if name != 'MU_MSSQL_LIVE_INFO_FILE' or not info_file]
    if not configured and not info_file:
        return None

    server = os.environ.get('MU_MSSQL_LIVE_SERVER')
    user = os.environ.get('MU_MSSQL_LIVE_USER')
    password = os.environ.get('MU_MSSQL_LIVE_PASSWORD', '')
    port = os.environ.get('MU_MSSQL_LIVE_PORT', str(DEFAULT_PORT))
    encrypt = True
    trust = _environment_flag('MU_MSSQL_LIVE_TRUST_SERVER_CERTIFICATE')

    if info_file:
        values = _parse_info_file(info_file)
        server = server or values.get('server') or values.get('host')
        user = user or values.get('username')
        password = password or values.get('password', '')
        if 'port' in values:
            port = values['port']
        if 'encrypt' in values:
            encrypt = values['encrypt'].lower() in {'true', 'yes', '1'}
        if values.get('trustservercert') and not os.environ.get('MU_MSSQL_LIVE_TRUST_SERVER_CERTIFICATE'):
            trust = values['trustservercert'].lower() in {'true', 'yes', '1'}

    missing = [
        name for name, value in (('MU_MSSQL_LIVE_SERVER', server), ('MU_MSSQL_LIVE_USER', user), ('MU_MSSQL_LIVE_PASSWORD', password)) if not value
    ]
    if missing:
        raise LiveConfigurationError(f'live SQL Server environment is incomplete: {", ".join(missing)} is not set')

    database = os.environ.get('MU_MSSQL_LIVE_DATABASE', '')
    if not database:
        raise LiveConfigurationError('MU_MSSQL_LIVE_DATABASE is not set')
    if not VALIDATION_DATABASE_NAME.fullmatch(database):
        raise LiveConfigurationError(f'MU_MSSQL_LIVE_DATABASE must look like metrics_utility_validation_<date>, got {database!r}')

    try:
        port = int(port)
    except ValueError:
        raise LiveConfigurationError('MU_MSSQL_LIVE_PORT must be an integer') from None
    if not 1 <= port <= 65535:
        raise LiveConfigurationError('MU_MSSQL_LIVE_PORT is out of range')

    return LiveConfig(
        host=server,
        port=port,
        user=user,
        password=password,
        database=database,
        driver=os.environ.get('MU_MSSQL_LIVE_DRIVER') or DEFAULT_DRIVER,
        encrypt=encrypt,
        trust_server_certificate=trust,
        create_database=_environment_flag('MU_MSSQL_LIVE_CREATE_DATABASE'),
        recreate_database=_environment_flag('MU_MSSQL_LIVE_RECREATE'),
        keep_database=_environment_flag('MU_MSSQL_LIVE_KEEP_DATABASE'),
    )


def _handle_datetimeoffset(dto_value):
    # Format: 6 shorts (year, month, day, hour, minute, second),
    # 1 unsigned int (nanoseconds), 2 shorts (tz offset hours, minutes).
    values = struct.unpack('<6hI2h', dto_value)
    return datetime(
        values[0],
        values[1],
        values[2],
        values[3],
        values[4],
        values[5],
        values[6] // 1000,
        timezone(timedelta(hours=values[7], minutes=values[8])),
    )


def _connect(config, database, *, autocommit=False, attempts=1, delay=2.0):
    """Open a pyodbc connection, retrying transient connection failures."""
    import pyodbc

    last_error = None
    for _ in range(attempts):
        try:
            connection = pyodbc.connect(config.connection_string(database), autocommit=autocommit, timeout=30)
            connection.add_output_converter(SQL_TIMESTAMP_WITH_TIMEZONE, _handle_datetimeoffset)
            return connection
        except pyodbc.Error as error:
            last_error = error
            if attempts > 1:
                time.sleep(delay)
    # Redact the server identity and credential from the surfaced driver error;
    # neither belongs in test logs.
    message = str(last_error).replace(config.host, '<server>').replace(config.password, '<password>')
    raise LiveConfigurationError(f'could not connect to the live SQL Server: {message}') from last_error


class LiveDatabase:
    """Django-connection lookalike that runs collector SQL on a real pyodbc connection.

    Collectors only need ``vendor`` and a ``cursor()`` context manager yielding a
    PEP-249 cursor. At runtime, metrics-service executes them through a Django
    connection whose mssql-django backend keeps Django's ``%s`` parameter style,
    translating it to ODBC ``?`` markers around pyodbc. :class:`QmarkCursor`
    reproduces that translation so the raw pyodbc path can execute the query
    builders' SQL exactly as written.
    """

    vendor = 'microsoft'

    def __init__(self, connection):
        self.connection = connection

    @contextmanager
    def cursor(self):
        cursor = QmarkCursor(self.connection.cursor())
        try:
            yield cursor
        finally:
            # Django's connection.cursor() closes the cursor on exit; closing here
            # frees the ODBC statement handle, without which pyodbc refuses to run
            # a second command over the connection ("connection is busy").
            cursor.close()

    def scalar(self, query, *params):
        with self.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.fetchone()[0]

    def close(self):
        self.connection.close()


def _qmark(query):
    # ODBC uses ? markers; a literal % is doubled in the format style (%%) and
    # must be preserved as-is for ODBC, where % has no special meaning.
    return re.sub(r'(?<!%)%s', '?', query)


class QmarkCursor:
    """PEP-249 cursor adapting Django's ``%s`` parameter style to pyodbc's qmark."""

    def __init__(self, cursor):
        self._cursor = cursor

    def execute(self, query, *parameters):
        if not parameters:
            return self._cursor.execute(query)
        params, *extra = parameters
        if params is None:
            # execute(query, None) means "no parameters", as on the psycopg path
            # the production code normally runs on.
            return self._cursor.execute(query)
        if extra or not isinstance(params, (list, tuple)):
            # individual arguments, as in cursor.execute(sql, value, ...)
            params = list(parameters)
        return self._cursor.execute(_qmark(query), params)

    def __getattr__(self, name):
        return getattr(self._cursor, name)


# A minimal AWX-shaped twin of the Controller tables touched by the tested queries,
# following tools/docker/latest.sql column names mapped to SQL Server types.
SCHEMA_SQL = (
    """
    CREATE TABLE main_unifiedjob (
        id int IDENTITY(1,1) NOT NULL,
        created datetime2 NOT NULL,
        started datetime2 NULL,
        finished datetime2 NULL,
        failed bit NOT NULL,
        ansible_version nvarchar(255) NOT NULL,
        CONSTRAINT main_unifiedjob_pk PRIMARY KEY (id)
    )
    """,
    """
    CREATE TABLE main_jobevent (
        id bigint IDENTITY(1,1) NOT NULL,
        created datetime2 NULL,
        modified datetime2 NOT NULL,
        job_created datetime2 NOT NULL,
        uuid nvarchar(1024) NOT NULL,
        parent_uuid nvarchar(1024) NOT NULL,
        event nvarchar(100) NOT NULL,
        event_data nvarchar(max) NOT NULL,
        failed bit NOT NULL,
        changed bit NOT NULL,
        playbook nvarchar(1024) NOT NULL,
        play nvarchar(1024) NOT NULL,
        task nvarchar(1024) NOT NULL,
        role nvarchar(1024) NOT NULL,
        host_name nvarchar(1024) NOT NULL,
        host_id int NULL,
        job_id int NULL,
        CONSTRAINT main_jobevent_pk PRIMARY KEY (id)
    )
    """,
)

# Synthetic jobs. Every timestamp is a naive UTC datetime, matching the way Django
# stores timezone-aware timestamps in datetime2 columns on SQL Server.
JOBS = (
    # finished exactly at the window start: included by >= since
    (501, datetime(2026, 10, 9, 11, 0), datetime(2026, 10, 9, 11, 5), datetime(2026, 10, 9, 12, 0, 0), False, '2.5.1'),
    # finished inside the window: included
    (502, datetime(2026, 10, 9, 12, 10), datetime(2026, 10, 9, 12, 11), datetime(2026, 10, 9, 12, 45, 0), True, '2.5.1'),
    # finished exactly at the window end: excluded by < until
    (503, datetime(2026, 10, 9, 12, 50), None, datetime(2026, 10, 9, 13, 0, 0), False, '2.5.1'),
    # finished after the window: excluded
    (504, datetime(2026, 10, 9, 14, 0), None, datetime(2026, 10, 9, 13, 30, 0), False, '2.5.1'),
)

# Synthetic events, synthetic data only. Rows probe the date-bound operators of
# events_table (modified > since AND modified <= until), date_where (>= and <), the
# playbook_on_stats artifact_data exclusion of finding 4, and the job-based
# selection of main_jobevent_service.
EVENTS = (
    # (id, created, modified, job_created, event, event_data, job_id)
    (
        11,
        datetime(2026, 10, 9, 11, 0),
        datetime(2026, 10, 9, 11, 59, 59, 999999),
        datetime(2026, 10, 9, 11, 59, 59),
        'window_probe',
        '{"probe": "before-window"}',
        None,
    ),
    (
        12,
        datetime(2026, 10, 9, 11, 0),
        datetime(2026, 10, 9, 12, 0, 0),  # exactly at since: excluded by events_table's strict >, included by date_where's >=
        datetime(2026, 10, 9, 12, 0, 0),
        'window_probe',
        '{"probe": "at-since"}',
        None,
    ),
    (
        13,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 0, 0, 1),
        datetime(2026, 10, 9, 12, 0, 0, 1),
        'window_probe',
        '{"probe": "just-past-since"}',
        None,
    ),
    (
        14,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 30, 0),
        datetime(2026, 10, 9, 12, 30, 0),
        'playbook_on_stats',
        (
            '{"playbook_on_stats": {"plays": 1}, "artifact_data": {"local_path": "/tmp/testing-artifact", "sha256": "deadbeef"},'
            ' "b": 2, "aaa": 1, "a": 3}'
        ),
        None,
    ),
    (
        15,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 13, 0, 0),  # exactly at until: included by events_table's <=, excluded by date_where's <
        datetime(2026, 10, 9, 13, 0, 0),
        'window_probe',
        '{"probe": "at-until"}',
        None,
    ),
    (
        16,
        datetime(2026, 10, 9, 13, 0),
        datetime(2026, 10, 9, 13, 0, 0, 1),
        datetime(2026, 10, 9, 13, 0, 0, 1),
        'window_probe',
        '{"probe": "past-until"}',
        None,
    ),
    (
        17,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 31, 0),
        datetime(2026, 10, 9, 12, 31, 0),
        'playbook_on_stats',
        # Case-distinct key: PostgreSQL jsonb keeps it, and the CS database collation
        # must keep it too.
        '{"Artifact_Data": {"c": 1}, "ok": true}',
        None,
    ),
    (
        18,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 32, 0),
        datetime(2026, 10, 9, 12, 32, 0),
        'playbook_on_stats',
        # artifact_data as the only key: both vendors must produce an empty object.
        '{"artifact_data": 12345}',
        None,
    ),
    (
        19,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 40, 0),
        datetime(2026, 10, 9, 12, 40, 0),
        'runner_on_failed',
        (
            '{"res": {"msg": "boom", "warnings": ["line 1 \\"quoted\\" \\\\ backslash", "caf\\u00e9"],'
            ' "deprecations": null}, "ignore_errors": "false",'
            ' "start": "2026-10-09T12:00:01.5-04:00", "end": "2026-10-09T12:00:03-04:00", "duration": "1.5"}'
        ),
        None,
    ),
    (
        21,
        datetime(2026, 10, 9, 10, 30),
        datetime(2026, 10, 9, 11, 40, 0),  # before the events_table window
        datetime(2026, 10, 9, 11, 30, 0),
        'runner_on_ok',
        '{"start": "2026-10-09T11:30:00-04:00", "end": "2026-10-09T11:30:01-04:00", "ignore_errors": "false", "duration": "1.0"}',
        501,
    ),
    (
        22,
        datetime(2026, 10, 9, 10, 40),
        datetime(2026, 10, 9, 11, 50, 0),
        datetime(2026, 10, 9, 11, 40, 0),
        'playbook_on_stats',  # not a runner or annotation event: excluded by main_jobevent_service
        '{"plays": 1}',
        501,
    ),
    (
        23,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 5, 0),
        datetime(2026, 10, 9, 12, 20, 0),
        'runner_on_failed',
        (
            '{"res": {"msg": "boom", "warnings": ["w1"]}, "ignore_errors": "false",'
            ' "start": "2026-10-09T12:20:00-04:00", "end": "2026-10-09T12:20:02-04:00"}'
        ),
        502,
    ),
    (
        24,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 6, 0),
        datetime(2026, 10, 9, 12, 21, 0),
        'runner_item_on_failed',
        # ignore_errors is read from res._ansible_ignore_errors for item events.
        '{"res": {"_ansible_ignore_errors": "true"}}',
        502,
    ),
    (
        25,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 7, 0),
        datetime(2026, 10, 9, 12, 22, 0),
        'runner_on_ok',
        '{"start": "2026-10-09T12:22:00-04:00", "end": "2026-10-09T12:22:01-04:00", "duration": "1.0"}',
        502,
    ),
    (
        26,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 59, 0),
        datetime(2026, 10, 9, 12, 59, 0),
        'runner_on_ok',  # job 503 is not selected (finished == until): excluded by job filtering
        '{"start": "2026-10-09T12:59:00-04:00"}',
        503,
    ),
    (
        27,
        datetime(2026, 10, 9, 14, 0),
        datetime(2026, 10, 9, 14, 35, 0),  # outside the events_table window too
        datetime(2026, 10, 9, 14, 30, 0),  # job_created outside the merged hour range: excluded by range pruning
        'runner_on_ok',
        '{"start": "2026-10-09T14:30:00-04:00"}',
        502,
    ),
    (
        28,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 8, 0),
        datetime(2026, 10, 9, 12, 23, 0),
        'warning',  # annotation event: included by main_jobevent_service
        '{"res": {"warnings": ["deprecation adjacent"]}, "start": "2026-10-09T12:23:00-04:00"}',
        502,
    ),
    (
        29,
        datetime(2026, 10, 9, 12, 0),
        datetime(2026, 10, 9, 12, 9, 0),
        datetime(2026, 10, 9, 12, 24, 0),
        'overview',  # not a relevant event: excluded by the event filter
        '{"start": "2026-10-09T12:24:00-04:00"}',
        502,
    ),
)


def _quote(name):
    return f'[{name}]'


def create_validation_database(admin_connection, name):
    """Create the validation database with the agreed collation and compatibility level."""
    if not VALIDATION_DATABASE_NAME.fullmatch(name):
        raise LiveConfigurationError(f'refusing to create a database outside the validation namespace: {name!r}')
    admin_connection.execute(f'CREATE DATABASE {_quote(name)} COLLATE {DATABASE_COLLATION}')
    # Compatibility level 130 is the SQL Server 2019-era floor required by OPENJSON.
    admin_connection.execute(f'ALTER DATABASE {_quote(name)} SET COMPATIBILITY_LEVEL = {DATABASE_COMPATIBILITY_LEVEL}')


def drop_validation_database(admin_connection, name):
    """Drop a validation database owned by this suite; never other databases."""
    if not VALIDATION_DATABASE_NAME.fullmatch(name):
        raise LiveConfigurationError(f'refusing to drop a database outside the validation namespace: {name!r}')
    admin_connection.execute(f'ALTER DATABASE {_quote(name)} SET SINGLE_USER WITH ROLLBACK IMMEDIATE')
    admin_connection.execute(f'DROP DATABASE {_quote(name)}')


def database_exists(admin_connection, name):
    cursor = admin_connection.execute('SELECT 1 FROM sys.databases WHERE name = ?', name)
    return cursor.fetchone() is not None


def provision_schema(live_database):
    """Create the AWX-shaped twin tables and seed the synthetic rows."""
    with live_database.cursor() as cursor:
        for statement in SCHEMA_SQL:
            cursor.execute(statement)
        cursor.execute('SET IDENTITY_INSERT main_unifiedjob ON')
        for job_id, created, started, finished, failed, ansible_version in JOBS:
            cursor.execute(
                'INSERT INTO main_unifiedjob (id, created, started, finished, failed, ansible_version) VALUES (?, ?, ?, ?, ?, ?)',
                job_id,
                created,
                started,
                finished,
                failed,
                ansible_version,
            )
        cursor.execute('SET IDENTITY_INSERT main_unifiedjob OFF')
        cursor.execute('SET IDENTITY_INSERT main_jobevent ON')
        for event_id, created, modified, job_created, event, event_data, job_id in EVENTS:
            cursor.execute(
                'INSERT INTO main_jobevent '
                '(id, created, modified, job_created, uuid, parent_uuid, event, event_data, '
                'failed, changed, playbook, play, task, role, host_name, host_id, job_id) '
                'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                event_id,
                created,
                modified,
                job_created,
                f'probe-{event_id}',
                '',
                event,
                event_data,
                False,
                False,
                'demo.yml',
                '',
                '',
                '',
                '',
                None,
                job_id,
            )
        cursor.execute('SET IDENTITY_INSERT main_jobevent OFF')


@contextmanager
def validation_database(config, connect_attempts=1):
    """Manage the validation database lifecycle and yield a :class:`LiveDatabase`.

    Creates the configured validation database from ``master``, asserts the agreed
    collation and compatibility level, provisions the AWX-shaped twin and drops the
    database on exit unless it was configured to be kept. Required semantics:
    ``MU_MSSQL_LIVE_CREATE_DATABASE=1``; a pre-existing database is an error unless
    ``MU_MSSQL_LIVE_RECREATE=1`` is set, and the suite writes nothing to any other
    database.
    """
    if not config.create_database:
        raise LiveConfigurationError('MU_MSSQL_LIVE_CREATE_DATABASE=1 is required: the live suite needs to provision its own validation database')

    admin_connection = _connect(config, 'master', autocommit=True, attempts=connect_attempts)
    try:
        if database_exists(admin_connection, config.database):
            if not config.recreate_database:
                raise LiveConfigurationError(
                    f'database {config.database!r} already exists; set MU_MSSQL_LIVE_RECREATE=1 to replace it or choose a new name'
                )
            drop_validation_database(admin_connection, config.database)
        create_validation_database(admin_connection, config.database)

        live_database = LiveDatabase(_connect(config, config.database, autocommit=True))
        try:
            _assert_database_floor(live_database, config.database)
            provision_schema(live_database)
            yield live_database
        finally:
            live_database.close()
            if not config.keep_database:
                drop_validation_database(admin_connection, config.database)
    finally:
        admin_connection.close()


def _assert_database_floor(live_database, name):
    """Assert the engine and the fresh database satisfy the agreed SQL Server floor.

    The technical floor for the Metrics SQL Server support is SQL Server 2019+
    (ProductMajorVersion 15) with compatibility level 130 for OPENJSON; the Technology
    Preview supported version is SQL Server 2025.
    """
    major_version = live_database.scalar("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int)")
    if major_version < 15:
        raise LiveConfigurationError(f'SQL Server ProductMajorVersion {major_version} is below the 2019 (15) technical floor')
    collation, compatibility_level = (
        live_database.connection.cursor().execute('SELECT collation_name, compatibility_level FROM sys.databases WHERE name = ?', name).fetchone()
    )
    if collation != DATABASE_COLLATION:
        raise LiveConfigurationError(f'database collation is {collation}, expected {DATABASE_COLLATION}')
    if compatibility_level != DATABASE_COMPATIBILITY_LEVEL:
        raise LiveConfigurationError(f'compatibility level is {compatibility_level}, expected {DATABASE_COMPATIBILITY_LEVEL}')


def engine_description(live_database):
    """Return a printable engine description (no connection settings)."""
    version = live_database.scalar('SELECT @@VERSION')
    edition = live_database.scalar("SELECT CAST(SERVERPROPERTY('Edition') AS nvarchar(128))")
    major = live_database.scalar("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS int)")
    return {'major_version': major, 'edition': edition, 'version': version.strip()}
