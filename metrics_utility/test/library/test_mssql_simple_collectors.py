"""SQL Server query compatibility for Controller configuration collectors."""

from types import SimpleNamespace

import pandas as pd
import pytest

from metrics_utility.library.collectors.controller.controller_version_service import controller_version_service
from metrics_utility.library.collectors.controller.cred_type_counts_org import cred_type_counts_org
from metrics_utility.library.collectors.controller.credentials_service import credentials_service
from metrics_utility.library.collectors.controller.credentials_service_org import credentials_service_org
from metrics_utility.library.collectors.controller.inventory_counts_org import inventory_counts_org
from metrics_utility.library.collectors.controller.main_indirectmanagednodeaudit import main_indirectmanagednodeaudit
from metrics_utility.library.collectors.controller.main_jobevent import main_jobevent
from metrics_utility.library.collectors.controller.projects_by_scm_type_org import projects_by_scm_type_org
from metrics_utility.library.collectors.controller.table_metadata import table_metadata
from metrics_utility.library.collectors.controller.unified_jobs import unified_jobs
from metrics_utility.library.collectors.controller.unified_jobs_org import unified_jobs_org
from metrics_utility.library.collectors.controller.workflow_job_node_table import workflow_job_node_table
from metrics_utility.library.collectors.controller.workflow_job_template_node_table import workflow_job_template_node_table


class QueryOutput:
    def sql(self, db, query, params=None):
        return query


def test_sql_server_controller_versions_use_bit_predicate():
    query = controller_version_service(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert 'enabled = 1' in query
    assert 'enabled = true' not in query


def test_sql_server_credentials_use_bit_predicate_and_allow_no_window():
    query = credentials_service(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert 'main_credentialtype.managed = 1' in query
    assert '1=1' in query


@pytest.mark.parametrize(
    'collector', [cred_type_counts_org, credentials_service_org, inventory_counts_org, projects_by_scm_type_org, unified_jobs_org]
)
def test_sql_server_organization_collectors_sort_nulls_last(collector):
    query = collector(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert 'NULLS LAST' not in query
    assert 'IS NULL THEN 1 ELSE 0 END' in query


def test_sql_server_organization_job_counts_use_bit_and_decimal_aggregation():
    query = unified_jobs_org(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert 'FILTER (WHERE' not in query
    assert 'main_unifiedjob.failed = 1' in query
    assert 'DECIMAL(38, 16)' in query
    assert '1=1' in query


def test_sql_server_organization_credentials_use_bit_predicate():
    query = credentials_service_org(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert 'main_credentialtype.managed = 1' in query
    assert '1=1' in query


@pytest.mark.parametrize('collector', [workflow_job_node_table, workflow_job_template_node_table])
def test_sql_server_workflow_edges_return_postgres_arrays_and_integer_lists(collector):
    class WorkflowOutput:
        def sql(self, db, query, params=None):
            assert 'ARRAY_AGG' not in query
            # Emit PostgreSQL array text so CSV output is backend-independent.
            assert "'{' + STRING_AGG" in query
            return pd.DataFrame({'success_nodes': ['{2,3}'], 'failure_nodes': [None], 'always_nodes': ['{7}']})

    result = collector(db=SimpleNamespace(vendor='microsoft'), output=WorkflowOutput()).gather()
    assert result.iloc[0]['success_nodes'] == [2, 3]
    assert result.iloc[0]['failure_nodes'] is None
    assert result.iloc[0]['always_nodes'] == [7]


@pytest.mark.parametrize('collector', [unified_jobs, main_indirectmanagednodeaudit])
def test_sql_server_job_collectors_allow_unbounded_windows(collector):
    query = collector(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert '1=1' in query


def test_sql_server_table_metadata_uses_visible_database_catalogs():
    query = table_metadata(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert 'sys.partitions' in query
    assert 'sys.allocation_units' in query
    assert 'pg_class' not in query
    assert 'estimated_row_count' in query
    assert 'total_size_bytes' in query


def test_sql_server_event_table_uses_native_json_and_unbounded_predicate():
    query = main_jobevent(db=SimpleNamespace(vendor='microsoft'), output=QueryOutput()).gather()
    assert 'OPENJSON' in query
    assert '::jsonb' not in query
    assert 'CROSS JOIN LATERAL' not in query
    assert '1=1' in query
