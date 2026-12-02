"""PostgreSQL host collection with read-only, controlled DB-API cursors."""

import csv
import importlib
import json

import pytest

from metrics_utility.library.collectors.controller.job_host_summary import job_host_summary
from metrics_utility.library.collectors.controller.main_host import main_host, main_host_daily
from metrics_utility.library.collectors.controller.main_hostmetric import main_hostmetric
from metrics_utility.library.collectors.util import CollectionOutput


class ReadOnlyCursor:
    def __init__(self, db):
        self.db = db
        self.description = None
        self.rows = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        self.db.statements.append((sql, params))
        if not sql.lstrip().upper().startswith(('SELECT', 'WITH')):
            raise PermissionError('read-only connection rejected non-SELECT')
        if 'to_regprocedure' in sql:
            self.rows = [self.db.helpers]
            return
        if all(self.db.helpers):
            assert 'metrics_utility_is_valid_json(' in sql
            assert 'metrics_utility_parse_yaml_field(' in sql
            assert '_host_variables' not in sql
            self.description = [('hostname',), ('host_id',), ('ansible_host_variable',)]
            self.rows = [('a', 1, 'node')]
            return
        if '_host_variables' not in sql:
            raise AssertionError('fallback must select private host variables')
        assert 'metrics_utility_is_valid_json(' not in sql
        assert 'metrics_utility_parse_yaml_field(' not in sql
        if 'FROM main_hostmetric\n' in sql:
            columns = [
                'hostname',
                'host_id',
                'ansible_product_serial',
                'ansible_machine_id',
                'ansible_host_variable',
                'ansible_connection_variable',
                '_host_variables',
            ]
            rows = [
                ('a', 1, 'serial', 'machine', None, None, '{"ansible_host":"", "ansible_connection":"ssh", "secret":"hidden"}'),
                ('b', 2, None, None, None, None, 'ansible_host: yaml\nansible_connection: local'),
            ]
            if params and len(params) > 1:
                rows = [row for row in rows if (row[0], row[1]) > (params[0], params[2])]
            if params:
                rows = rows[: params[-1]]
        elif sql.lstrip().startswith('WITH'):
            columns = ['id', 'host_name', 'host_remote_id', 'ansible_host_variable', 'ansible_connection_variable', '_host_variables']
            rows = [(3, 'a', 1, None, None, self.db.variables), (4, 'b', None, None, None, None)]
        else:
            columns = ['host_name', 'host_id', 'ansible_host_variable', 'canonical_facts', 'facts', '_host_variables']
            canonical = {
                'host_name': 'a',
                'ansible_host': None,
                'ansible_port': None,
                'ansible_product_serial': 'serial',
                'ansible_machine_id': 'machine',
            }
            facts = {'ansible_connection_variable': None, 'ansible_processor': '["x", "y"]'}
            if self.db.json_as_text:
                canonical, facts = json.dumps(canonical), json.dumps(facts)
            rows = [('a', 1, None, canonical, facts, self.db.variables)]
        self.description = [(name,) for name in columns]
        self.rows = rows

    def fetchone(self):
        return self.rows.pop(0)

    def fetchall(self):
        return self.rows

    def fetchmany(self, size):
        batch, self.rows = self.rows[:size], self.rows[size:]
        return batch

    def copy(self, sql, params=None):
        assert sql.startswith('COPY (')
        assert 'metrics_utility_is_valid_json(' in sql
        assert 'metrics_utility_parse_yaml_field(' in sql
        assert '_host_variables' not in sql
        self.db.statements.append((sql, params))
        return CopyReader()


class CopyReader:
    def __enter__(self):
        self.data = [b'host_name,ansible_host_variable\na,node\n', b'']
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self.data.pop(0)


class ReadOnlyDatabase:
    def __init__(self, helpers=(False, False), json_as_text=False):
        self.helpers = helpers
        self.json_as_text = json_as_text
        self.statements = []
        self.variables = '{"ansible_host":"", "ansible_port":"0022", "ansible_connection":"ssh", "secret":"hidden"}'

    def cursor(self):
        return ReadOnlyCursor(self)


@pytest.mark.parametrize('collector', [main_host, main_host_daily, main_hostmetric, job_host_summary])
@pytest.mark.parametrize('helpers', [(False, False), (True, False), (False, True)])
@pytest.mark.parametrize('vendor', [None, 'postgresql'])
def test_missing_helpers_collect_read_only_without_exposing_variables(collector, helpers, vendor):
    db = ReadOnlyDatabase(helpers)
    if vendor:
        db.vendor = vendor
    result = collector(db=db).gather()
    assert not result.empty
    assert result.iloc[0]['ansible_host_variable'] == ''
    assert not any(column.startswith('_') for column in result.columns)
    assert 'hidden' not in result.to_string()
    assert all(sql.lstrip().upper().startswith(('SELECT', 'WITH')) for sql, _ in db.statements)


@pytest.mark.parametrize('json_as_text', [False, True])
def test_host_fallback_preserves_jsonb_connection_representation(json_as_text):
    result = main_host(db=ReadOnlyDatabase(json_as_text=json_as_text)).gather().iloc[0]
    canonical, facts = result['canonical_facts'], result['facts']
    assert isinstance(canonical, str if json_as_text else dict)
    if json_as_text:
        canonical, facts = json.loads(canonical), json.loads(facts)
    assert canonical == {
        'host_name': 'a',
        'ansible_host': '',
        'ansible_port': 22,
        'ansible_product_serial': 'serial',
        'ansible_machine_id': 'machine',
    }
    assert facts == {'ansible_connection_variable': 'ssh', 'ansible_processor': '["x", "y"]'}


@pytest.mark.parametrize('json_as_text', [False, True])
def test_host_fallback_csv_keeps_json_and_empty_distinct_from_null(tmp_path, json_as_text):
    db = ReadOnlyDatabase(json_as_text=json_as_text)
    path = main_host(db=db, output=CollectionOutput(str(tmp_path))).gather()[0]
    with open(path, newline='') as stream:
        rows = list(csv.DictReader(stream, quoting=csv.QUOTE_NOTNULL))
    assert rows[0]['ansible_host_variable'] == ''
    assert json.loads(rows[0]['canonical_facts'])['ansible_port'] == 22
    assert json.loads(rows[0]['facts'])['ansible_connection_variable'] == 'ssh'
    assert '_host_variables' not in rows[0]
    assert 'hidden' not in str(rows)


def test_hostmetric_fallback_retains_keyset_pages(monkeypatch):
    module = importlib.import_module('metrics_utility.library.collectors.controller.main_hostmetric')
    monkeypatch.setattr(module, 'PAGE_SIZE', 1)
    db = ReadOnlyDatabase()
    result = main_hostmetric(db=db).gather()
    assert result['hostname'].tolist() == ['a', 'b']
    assert result['ansible_host_variable'].tolist() == ['', 'yaml']
    assert len(db.statements) == 4  # capability check, two rows, empty final page


@pytest.mark.parametrize('collector', [main_host, main_host_daily, main_hostmetric, job_host_summary])
def test_existing_helpers_keep_original_copy_path_without_writes(collector, tmp_path):
    db = ReadOnlyDatabase(helpers=(True, True))
    path = collector(db=db, output=CollectionOutput(str(tmp_path))).gather()[0]
    with open(path, newline='') as stream:
        rows = list(csv.DictReader(stream))
    assert rows == [{'host_name': 'a', 'ansible_host_variable': 'node'}]
    assert len(db.statements) == 2
    assert db.statements[0][0].lstrip().startswith('SELECT')
    assert db.statements[1][0].startswith('COPY (')


@pytest.mark.parametrize('collector', [main_host, main_host_daily, main_hostmetric, job_host_summary])
def test_existing_helpers_keep_original_dataframe_query_without_writes(collector):
    db = ReadOnlyDatabase(helpers=(True, True))
    result = collector(db=db).gather()
    assert result['ansible_host_variable'].tolist() == ['node']
    assert len(db.statements) == 2


@pytest.mark.parametrize('collector', [main_host, main_host_daily, main_hostmetric, job_host_summary])
def test_missing_helpers_csv_excludes_private_columns(collector, tmp_path):
    path = collector(db=ReadOnlyDatabase(), output=CollectionOutput(str(tmp_path))).gather()[0]
    with open(path) as stream:
        contents = stream.read()
    assert '_host_variables' not in contents
    assert 'hidden' not in contents


def test_summary_csv_distinguishes_null_and_empty_without_private_values(tmp_path):
    path = job_host_summary(db=ReadOnlyDatabase(), output=CollectionOutput(str(tmp_path))).gather()[0]
    with open(path, newline='') as stream:
        rows = list(csv.DictReader(stream, quoting=csv.QUOTE_NOTNULL))
    assert rows[0]['ansible_host_variable'] == ''
    # Python 3.12's CSV reader does not yet interpret QUOTE_NOTNULL; inspect wire text.
    with open(path) as stream:
        lines = stream.read().splitlines()
    assert lines[1].endswith(',"","ssh"')
    assert lines[2].endswith(',,,')
    assert '_host_variables' not in rows[0]
    assert 'hidden' not in str(rows)


def test_host_port_overflow_does_not_expose_variable_contents():
    db = ReadOnlyDatabase()
    db.variables = '{"ansible_port":"2147483648", "secret":"hidden"}'
    with pytest.raises(OverflowError) as error:
        main_host(db=db).gather()
    assert 'hidden' not in str(error.value)
