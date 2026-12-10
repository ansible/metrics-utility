import datetime
import json

from unittest.mock import MagicMock, Mock, patch

import numpy as np
import pandas as pd
import pytest

from django.db import connection

from metrics_utility.library.collectors.controller.unified_jobs_dashboard import unified_jobs_dashboard
from metrics_utility.library.collectors.util import CollectionOutput
from metrics_utility.test.library.dashboard import reconcile_data


def _ensure_content_type(cursor, app_label, model):
    cursor.execute(
        'INSERT INTO django_content_type (app_label, model) VALUES (%s, %s) ON CONFLICT (app_label, model) DO NOTHING',
        [app_label, model],
    )
    cursor.execute('SELECT id FROM django_content_type WHERE app_label = %s AND model = %s', [app_label, model])
    row = cursor.fetchone()
    assert row is not None, f'Content type {app_label}.{model} was not found'
    return row[0]


def test_ensure_content_type_missing_raises():
    cursor = Mock()
    cursor.fetchone.return_value = None
    with pytest.raises(AssertionError, match=r'Content type main\.organization was not found'):
        _ensure_content_type(cursor, 'main', 'organization')


def _ansible_id_by_job(frame):
    return {row['id']: (None if pd.isna(row['organization_ansible_id']) else row['organization_ansible_id']) for _, row in frame.iterrows()}


class TestUnifiedJobsDashboard:
    def setup_method(self):
        self.mock_db = None  # sql output adapter, not used directly in query tests
        self.since = datetime.datetime(2024, 1, 1, tzinfo=datetime.UTC)
        self.until = datetime.datetime(2024, 2, 1, tzinfo=datetime.UTC)

    def _get_query(self, mock_copy_pandas):
        return mock_copy_pandas.call_args[0][1]

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_uses_finished_filter(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'main_unifiedjob.finished >=' in query
        assert 'main_unifiedjob.finished <' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_modified_column(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'main_unifiedjob.modified' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_project_id_and_name(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'project_id' in query
        assert 'project_name' in query
        assert 'ujp.name AS project_name' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_launched_by_fields(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'launched_by_id' in query
        assert 'launched_by_username' in query
        assert 'CASE' in query
        assert "'manual'" in query
        assert "'relaunch'" in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_label_ids_subquery(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'label_ids' in query
        assert 'STRING_AGG' in query
        assert 'main_unifiedjob_labels' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_num_hosts_subquery(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'num_hosts' in query
        assert 'COUNT(*)' in query
        assert 'main_jobhostsummary' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_auth_user_join(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'LEFT JOIN auth_user ON auth_user.id = main_unifiedjob.created_by_id' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_ujp_join_for_project_name(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'LEFT JOIN main_unifiedjobtemplate AS ujp' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_includes_base_unified_jobs_columns(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'main_unifiedjob' in query
        assert 'main_unifiedjobtemplate' in query
        assert 'django_content_type' in query
        assert 'main_job' in query
        assert 'main_organization' in query
        assert 'main_executionenvironment' in query
        assert 'main_inventory' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_does_not_filter_by_status(self, mock_copy_pandas):
        """Filtering to terminal states is the caller's responsibility, not the collector's."""
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert "status = 'failed'" not in query
        assert "status = 'successful'" not in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_does_not_exclude_sync_jobs(self, mock_copy_pandas):
        """Sync job filtering is handled by the dashboard task layer, not the collector."""
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert "launch_type != 'sync'" not in query
        assert "launch_type <> 'sync'" not in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_orders_by_id(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'ORDER BY main_unifiedjob.id ASC' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_no_pagination_by_default(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'main_unifiedjob.id >' not in query
        assert 'LIMIT' not in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_cursor_pagination(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until, after_id=41, batch_size=500).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'AND main_unifiedjob.id > 41' in query
        assert query.index('ORDER BY main_unifiedjob.id ASC') < query.index('LIMIT 500')

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_accepts_numpy_integer_after_id(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until, after_id=np.int64(41)).gather()
        assert 'AND main_unifiedjob.id > 41' in self._get_query(mock_copy_pandas)

    @pytest.mark.parametrize('batch_size', [0, -1, '5', True, 1.5])
    def test_rejects_invalid_batch_size(self, batch_size):
        collector = unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until, batch_size=batch_size)
        with pytest.raises(ValueError, match='batch_size'):
            collector.gather()

    @pytest.mark.parametrize('after_id', ['1; DROP TABLE x', True, 1.5])
    def test_rejects_invalid_after_id(self, after_id):
        collector = unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until, after_id=after_id)
        with pytest.raises(ValueError) as error:
            collector.gather()
        assert str(error.value) == f'after_id must be an integer, got {after_id!r}'

    def _get_params(self, mock_copy_pandas):
        return mock_copy_pandas.call_args[0][2]

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_no_job_ids_filter_by_default(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        assert 'ANY(' not in self._get_query(mock_copy_pandas)
        assert self._get_params(mock_copy_pandas) is None

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_job_ids_filter(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, job_ids=[3, 1, 2]).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'AND main_unifiedjob.id = ANY(%s::bigint[])' in query
        assert self._get_params(mock_copy_pandas) == [[3, 1, 2]]
        # IDs are bound as a parameter, never interpolated into the SQL
        assert '3, 1, 2' not in query
        assert 'ORDER BY main_unifiedjob.id ASC' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_job_ids_keep_the_same_columns(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until).gather()
        default_query = self._get_query(mock_copy_pandas)
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until, job_ids=[1]).gather()
        job_ids_query = self._get_query(mock_copy_pandas)
        # The only difference is the ID filter: same columns, joins, subqueries and ordering.
        id_filter = 'AND main_unifiedjob.id = ANY(%s::bigint[])'
        assert job_ids_query.count(id_filter) == 1
        assert ' '.join(job_ids_query.replace(id_filter, '').split()) == ' '.join(default_query.split())

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_job_ids_without_window_select_by_id_only(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, job_ids=[1]).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'main_unifiedjob.finished >=' not in query
        assert 'main_unifiedjob.finished <' not in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_job_ids_combine_with_window_and_pagination(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until, after_id=5, batch_size=10, job_ids=(7, 8)).gather()
        query = self._get_query(mock_copy_pandas)
        assert 'main_unifiedjob.finished >=' in query
        assert 'AND main_unifiedjob.id > 5' in query
        assert 'AND main_unifiedjob.id = ANY(%s::bigint[])' in query
        assert 'LIMIT 10' in query
        assert self._get_params(mock_copy_pandas) == [[7, 8]]

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_accepts_numpy_integer_job_ids(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, job_ids=[np.int64(4), 5]).gather()
        params = self._get_params(mock_copy_pandas)
        assert params == [[4, 5]]
        assert all(type(job_id) is int for job_id in params[0])

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_empty_job_ids_is_valid(self, mock_copy_pandas):
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, job_ids=[]).gather()
        assert self._get_params(mock_copy_pandas) == [[]]

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_accepts_iterable_job_ids(self, mock_copy_pandas):
        """Any iterable as_list accepts; see TestAsList for the full set."""
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, job_ids=pd.Series([4, 5])).gather()
        params = self._get_params(mock_copy_pandas)
        assert params == [[4, 5]]
        assert all(type(job_id) is int for job_id in params[0])

    def test_invalid_job_ids_error_names_only_the_offending_value(self):
        collector = unified_jobs_dashboard(db=self.mock_db, job_ids=[1, 'bad'])
        with pytest.raises(ValueError) as error:
            collector.gather()
        assert str(error.value) == "job_ids must contain integers, got 'bad'"

    def test_rejects_dataframe_job_ids(self):
        """Iterating a DataFrame yields column labels, which would silently fetch the wrong jobs."""
        collector = unified_jobs_dashboard(db=self.mock_db, job_ids=pd.DataFrame({0: [1]}))
        with pytest.raises(ValueError, match='job_ids must be an iterable of integers, got DataFrame'):
            collector.gather()

    def test_non_iterable_job_ids_error_names_only_the_type(self):
        collector = unified_jobs_dashboard(db=self.mock_db, job_ids='1,2')
        with pytest.raises(ValueError) as error:
            collector.gather()
        assert str(error.value) == 'job_ids must be an iterable of integers, got str'

    @pytest.mark.parametrize(
        'job_ids',
        [b'1', 5, [True], [np.True_], [1.5], ['1'], [None], [1, '2; DROP TABLE x'], [2**63], [-(2**63) - 1]],
    )
    def test_rejects_invalid_job_ids(self, job_ids):
        collector = unified_jobs_dashboard(db=self.mock_db, job_ids=job_ids)
        with pytest.raises(ValueError, match='job_ids'):
            collector.gather()

    def test_boolean_mask_is_rejected(self):
        """A comparison mask instead of the ID column must not be read as IDs 0 and 1 (older numpy accepts it)."""
        collector = unified_jobs_dashboard(db=self.mock_db, job_ids=np.array([False, True, True]))
        # The repr of the value differs between numpy versions (np.False_ / False), so only the prefix is checked.
        with pytest.raises(ValueError, match=r'^job_ids must contain integers, got '):
            collector.gather()

    def test_two_argument_output_adapter_works_without_job_ids(self):
        """Output adapters implementing only sql(db, query) keep working when job_ids is not passed."""

        class TwoArgumentOutput:
            def sql(self, db, query):
                return query

        query = unified_jobs_dashboard(db=self.mock_db, since=self.since, until=self.until, output=TwoArgumentOutput()).gather()
        assert 'FROM main_unifiedjob' in query

    @patch('metrics_utility.library.collectors.util._copy_table_pandas')
    def test_accepts_series_with_any_index_labels(self, mock_copy_pandas):
        """A Series whose index labels match DataFrame attributes (e.g. 'columns') is still a list of IDs."""
        mock_copy_pandas.return_value = pd.DataFrame()
        unified_jobs_dashboard(db=self.mock_db, job_ids=pd.Series([4, 6], index=['columns', 'id'])).gather()
        assert self._get_params(mock_copy_pandas) == [[4, 6]]


class TestUnifiedJobsDashboardDatabase:
    """Run the collector against fixed rows inserted into the Controller test database (rolled back afterwards)."""

    def test_job_ids_return_only_those_jobs_with_the_same_columns(self, reconcile_jobs):
        names = ['sync_successful', 'job_running', 'job_successful']
        job_ids = [reconcile_jobs.ids[name] for name in names]

        by_ids = unified_jobs_dashboard(db=connection, job_ids=job_ids).gather()
        by_window = unified_jobs_dashboard(db=connection, since=reconcile_data.SINCE, until=reconcile_data.UNTIL).gather()

        assert list(by_ids['id']) == sorted(job_ids)
        assert list(by_ids.columns) == list(by_window.columns)
        expected = by_window[by_window['id'].isin(job_ids)].reset_index(drop=True)
        pd.testing.assert_frame_equal(by_ids.reset_index(drop=True), expected)
        expected_hosts = {reconcile_jobs.ids['sync_successful']: 0, reconcile_jobs.ids['job_running']: 1, reconcile_jobs.ids['job_successful']: 2}
        assert dict(zip(by_ids['id'], by_ids['num_hosts'])) == expected_hosts

    def test_job_ids_combine_with_window(self, reconcile_jobs):
        job_ids = [reconcile_jobs.ids['job_successful'], reconcile_jobs.ids['job_at_until']]
        result = unified_jobs_dashboard(db=connection, since=reconcile_data.SINCE, until=reconcile_data.UNTIL, job_ids=job_ids).gather()

        assert list(result['id']) == [reconcile_jobs.ids['job_successful']]

    def test_empty_and_unknown_job_ids_return_no_rows_with_the_same_columns(self, reconcile_jobs):
        reference = unified_jobs_dashboard(db=connection, job_ids=[reconcile_jobs.ids['job_successful']]).gather()
        for job_ids in ([], [-1]):
            result = unified_jobs_dashboard(db=connection, job_ids=job_ids).gather()
            assert result.empty
            assert list(result.columns) == list(reference.columns)

    def test_job_ids_on_raw_connection(self, reconcile_jobs):
        """metrics-service passes the raw psycopg connection, not Django's wrapper."""
        job_ids = (reconcile_jobs.ids['job_successful'], reconcile_jobs.ids['sync_successful'])
        result = unified_jobs_dashboard(db=connection.connection, job_ids=job_ids).gather()

        assert list(result['id']) == sorted(job_ids)

    def test_job_ids_with_csv_output(self, reconcile_jobs, tmp_path):
        """The CSV output streams the query through COPY, which must bind the job_ids parameter too."""
        job_ids = [reconcile_jobs.ids['job_successful'], reconcile_jobs.ids['job_failed']]
        files = unified_jobs_dashboard(db=connection, job_ids=job_ids, output=CollectionOutput(str(tmp_path))).gather()

        frames = [pd.read_csv(path) for path in files]
        assert sorted(pd.concat(frames)['id']) == sorted(job_ids)

    def test_organization_ansible_id_only_for_registered_organizations(self, reconcile_jobs):
        """The registry join matches only the ``main.organization`` content type; other types/NULL orgs stay NULL without fanning out rows."""
        registered_uuid = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'
        other_uuid = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'
        unregistered_uuid = 'dddddddd-dddd-dddd-dddd-dddddddddddd'
        service_uuid = 'cccccccc-cccc-cccc-cccc-cccccccccccc'

        with connection.cursor() as cursor:
            cursor.execute(
                "INSERT INTO main_organization (created, modified, description, name, max_hosts) VALUES (now(), now(), '', %s, 0) RETURNING id",
                ['aap-103633-registered'],
            )
            registered_org_id = cursor.fetchone()[0]
            cursor.execute(
                "INSERT INTO main_organization (created, modified, description, name, max_hosts) VALUES (now(), now(), '', %s, 0) RETURNING id",
                ['aap-103633-unregistered'],
            )
            unregistered_org_id = cursor.fetchone()[0]
            org_ct_id = _ensure_content_type(cursor, 'main', 'organization')
            other_ct_id = _ensure_content_type(cursor, 'main', 'unifiedjobtemplate')
            registry_rows = [
                # The proper match: organization content type + the org PK cast to text.
                (str(registered_org_id), registered_uuid, org_ct_id),
                # Same object_id under an unrelated content type: must not match or fan out.
                (str(registered_org_id), other_uuid, other_ct_id),
                # Unrelated content type for the unregistered org: must not match either.
                (str(unregistered_org_id), unregistered_uuid, other_ct_id),
            ]
            for object_id, ansible_id, content_type_id in registry_rows:
                cursor.execute(
                    'INSERT INTO dab_resource_registry_resource '
                    '(object_id, service_id, ansible_id, content_type_id, is_partially_migrated) '
                    'VALUES (%s, %s, %s, %s, false)',
                    [object_id, service_uuid, ansible_id, content_type_id],
                )
            cursor.execute('UPDATE main_unifiedjob SET organization_id = %s WHERE id = %s', [registered_org_id, reconcile_jobs.ids['job_successful']])
            cursor.execute('UPDATE main_unifiedjob SET organization_id = %s WHERE id = %s', [unregistered_org_id, reconcile_jobs.ids['job_failed']])
            # sync_successful keeps organization_id NULL (no-org case).

        window_ids = {reconcile_jobs.ids[name] for name in ('job_successful', 'job_failed', 'sync_successful', 'workflow_at_since', 'job_running')}
        expected_ids = sorted(window_ids)

        window = unified_jobs_dashboard(db=connection, since=reconcile_data.SINCE, until=reconcile_data.UNTIL).gather()
        assert list(window['id']) == expected_ids
        window_by_id = _ansible_id_by_job(window)
        assert window_by_id[reconcile_jobs.ids['job_successful']] == registered_uuid
        for name in ('job_failed', 'sync_successful', 'workflow_at_since', 'job_running'):
            assert window_by_id[reconcile_jobs.ids[name]] is None

        pages = []
        after_id = None
        while True:
            page = unified_jobs_dashboard(
                db=connection, since=reconcile_data.SINCE, until=reconcile_data.UNTIL, after_id=after_id, batch_size=2
            ).gather()
            if page.empty:
                break
            pages.append(page)
            if len(page) < 2:
                break
            after_id = int(page['id'].max())
        paginated = pd.concat(pages, ignore_index=True)
        assert list(paginated['id']) == expected_ids
        assert _ansible_id_by_job(paginated) == window_by_id

    def test_missing_registry_table_yields_null_organization_ansible_id(self, reconcile_jobs):
        """A renamed (absent) registry table must make the collector fall back to a NULL projection. Rolled back by the fixture."""
        with connection.cursor() as cursor:
            cursor.execute('ALTER TABLE dab_resource_registry_resource RENAME TO dab_resource_registry_resource_hidden')

        result = unified_jobs_dashboard(db=connection, job_ids=[reconcile_jobs.ids['job_successful']]).gather()

        assert len(result) == 1
        assert pd.isna(result['organization_ansible_id'].iloc[0])


class QueryOutput:
    """Return the actual query that would be executed by the database output."""

    def sql(self, db, query, params=None):
        return query


def _mssql_query_db(*, registry_present=True):
    """A fake SQL Server connection for query-shape tests; the registry probe answers per *registry_present*."""
    db = MagicMock()
    db.vendor = 'microsoft'
    db.cursor.return_value.__enter__.return_value.fetchone.return_value = ('dab_resource_registry_resource',) if registry_present else (None,)
    return db


def test_sql_server_dashboard_query_has_compatible_pagination_and_aggregates():
    db = _mssql_query_db()
    query = unified_jobs_dashboard(db=db, after_id=41, batch_size=5, output=QueryOutput()).gather()

    assert 'SELECT TOP (5)' in query
    assert 'AND main_unifiedjob.id > 41' in query
    assert 'STRING_AGG(CAST(l.label_id AS NVARCHAR(MAX))' in query
    assert "CONCAT(main_unifiedjob.launch_type, '.') IN ('manual.', 'relaunch.')" in query
    assert '::text' not in query
    assert 'LIMIT' not in query
    assert '1=1' in query
    assert 'LEFT JOIN dab_resource_registry_resource AS org_resource' in query
    assert 'object_id = CAST(main_organization.id AS NVARCHAR(32))' in query
    assert 'org_resource.ansible_id AS organization_ansible_id' in query


def test_sql_server_dashboard_converts_offset_boundaries_to_utc():
    db = _mssql_query_db()
    eastern = datetime.timezone(datetime.timedelta(hours=-5))
    since = datetime.datetime(2026, 10, 9, 7, tzinfo=eastern)
    until = datetime.datetime(2026, 10, 9, 8, tzinfo=eastern)
    query = unified_jobs_dashboard(db=db, since=since, until=until, output=QueryOutput()).gather()

    assert "main_unifiedjob.finished >= '2026-10-09T12:00:00+00:00'" in query
    assert "main_unifiedjob.finished < '2026-10-09T13:00:00+00:00'" in query


def test_sql_server_without_dab_registry_projects_null_organization_ansible_id():
    db = _mssql_query_db(registry_present=False)
    query = unified_jobs_dashboard(db=db, output=QueryOutput()).gather()

    assert 'NULL AS organization_ansible_id' in query
    assert 'org_resource' not in query
    assert 'OBJECT_ID' not in query
    assert '::text' not in query


@pytest.mark.parametrize('job_ids', [[], [7, 3, 7], list(range(2200))], ids=['empty', 'duplicates', 'large'])
def test_sql_server_job_ids_use_bound_json_with_pagination(job_ids):
    class CapturingOutput:
        def sql(self, db, query, params=None):
            return query, params

    db = _mssql_query_db()
    query, params = unified_jobs_dashboard(db=db, job_ids=job_ids, after_id=2, batch_size=5, output=CapturingOutput()).gather()

    assert 'SELECT TOP (5)' in query
    assert 'main_unifiedjob.id > 2' in query
    assert 'main_unifiedjob.id IN (SELECT CAST([value] AS BIGINT) FROM OPENJSON(%s))' in query
    assert 'ANY(' not in query
    assert len(params) == 1
    assert json.loads(params[0]) == job_ids
