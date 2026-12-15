import pytest

from django.db import connection, transaction

from metrics_utility.library.collectors.dashboard.collectors import dashboard_jobs
from metrics_utility.test.library.dashboard.reconcile_data import SINCE, UNTIL


ORG_UUID = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa'


@pytest.fixture
def controller_jobs():
    """Isolate both registry states from the installed Controller schema."""
    with transaction.atomic(), connection.cursor() as cursor:
        cursor.execute('SET LOCAL search_path TO pg_temp, pg_catalog')
        cursor.execute("""
            CREATE TEMP TABLE main_unifiedjob (
                id integer, name text, unified_job_template_id integer, organization_id integer, created_by_id integer,
                started timestamptz, finished timestamptz, created timestamptz, modified timestamptz,
                status text, elapsed numeric, launch_type text
            );
            CREATE TEMP TABLE main_job (unifiedjob_ptr_id integer, project_id integer);
            CREATE TEMP TABLE main_unifiedjobtemplate (id integer, name text);
            CREATE TEMP TABLE auth_user (id integer, username text);
            CREATE TEMP TABLE main_organization (id integer, name text);
            CREATE TEMP TABLE main_unifiedjob_labels (unifiedjob_id integer, label_id integer);
            CREATE TEMP TABLE main_jobhostsummary (id integer, host_name text, host_id integer, job_id integer);
            CREATE TEMP TABLE django_content_type (id integer, app_label text, model text);
            INSERT INTO main_organization VALUES (10, 'Registered'), (20, 'Unregistered');
            INSERT INTO main_job VALUES (1, NULL), (2, NULL);
            INSERT INTO django_content_type VALUES (1, 'main', 'organization'), (2, 'main', 'inventory');
        """)
        cursor.executemany(
            'INSERT INTO main_unifiedjob (id, organization_id, finished, status, launch_type) VALUES (%s, %s, %s, %s, %s)',
            [(1, 10, SINCE, 'successful', 'manual'), (2, 20, SINCE, 'successful', 'manual')],
        )
        try:
            yield cursor
        finally:
            transaction.set_rollback(True)


@pytest.mark.parametrize('registry_present', [True, False], ids=['registered-and-unregistered', 'pre-dab'])
@pytest.mark.parametrize('pagination', [{}, {'after_id': 0, 'batch_size': 10}], ids=['unbatched', 'batched'])
def test_dashboard_jobs_resolves_only_registered_organizations(controller_jobs, registry_present, pagination):
    if registry_present:
        controller_jobs.execute('CREATE TEMP TABLE dab_resource_registry_resource (object_id text, content_type_id integer, ansible_id uuid)')
        controller_jobs.executemany(
            'INSERT INTO dab_resource_registry_resource VALUES (%s, %s, %s)',
            [
                ('10', 1, ORG_UUID),
                ('10', 2, 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'),
                ('20', 2, 'cccccccc-cccc-cccc-cccc-cccccccccccc'),
            ],
        )

    result = dashboard_jobs(db=connection, since=SINCE, until=UNTIL, date_field='finished', **pagination).gather()

    assert result['count'] == 2
    rows = sorted(result['results'], key=lambda row: row['id'])
    assert [(row['id'], row['organization_ansible_id']) for row in rows] == [(1, ORG_UUID if registry_present else None), (2, None)]
