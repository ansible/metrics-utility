"""Collector for unified_jobs extended with dashboard-specific fields."""

import json

from ..util import DataframeOutput, as_int, as_int_list, collector, date_where


def _dab_registry_available(db):
    """Return True if the DAB resource registry table exists (pre-DAB AWX does not have it)."""
    if db is None:
        # No connection to probe; emit the full query so callers/tests can inspect the SQL.
        return True
    with db.cursor() as cursor:
        if getattr(db, 'vendor', None) == 'microsoft':
            cursor.execute("SELECT OBJECT_ID('dab_resource_registry_resource')")
        else:
            cursor.execute("SELECT to_regclass('dab_resource_registry_resource')")
        row = cursor.fetchone()
    return row is not None and row[0] is not None


@collector
def unified_jobs_dashboard(*, db=None, since=None, until=None, after_id=None, batch_size=None, job_ids=None, output=DataframeOutput()):
    """Collect unified job records with additional fields required by the automation-reports dashboard.

    Extends the base ``unified_jobs`` query with project name, launched-by user,
    label IDs, and a host count — columns the dashboard needs to populate
    ``JobData`` and ``JobLabel`` records without a separate DB round-trip.

    Filters by ``finished`` timestamp (consistent with the anonymised rollup
    pipeline). Returns every unified job type and status; filtering is
    intentionally left to the caller so this collector can be reused broadly.

    Emits ``organization_ansible_id`` (text) via a left join to the DAB resource registry
    (NULL on pre-DAB AWX, detected by a ``to_regclass`` probe; skipped when *db* is None).

    Args:
        db: Django database connection.
        since: Inclusive start datetime for the ``finished`` filter.
        until: Exclusive end datetime for the ``finished`` filter.
        after_id: Optional exclusive lower bound on the job ID. Together with
            *batch_size* it enables cursor-based pagination: pass the largest ID of
            the previous page to fetch the next one.
        batch_size: Optional maximum number of rows to return, ordered by job ID.
            A page with fewer rows than *batch_size* is the last one.
        job_ids: Optional iterable of job IDs (list, tuple, set, numpy array, pandas Series). When
            provided, only these jobs are returned, with the same columns as without it (used by the daily
            dashboard reconciliation to fetch missing jobs). It is combined with the other filters; pass no
            *since*/*until* to select by ID only. An empty iterable returns no rows.
        output: Output adapter (defaults to :class:`~..util.DataframeOutput`).

    Returns:
        pandas DataFrame or list of CSV file paths depending on *output*.

    Raises:
        ValueError: If *batch_size* is not a positive integer, *after_id* is not an integer, or
            *job_ids* is a string, bytes (``bytes``, ``bytearray``, ``memoryview``), a mapping, a DataFrame, not
            iterable, or contains a value that is not an integer in the bigint range.
    """
    is_mssql = getattr(db, 'vendor', None) == 'microsoft'
    id_where = ''
    limit = ''
    top = ''
    params = None
    if after_id is not None:
        after_id = as_int(after_id, 'after_id')
        id_where = f'AND main_unifiedjob.id > {after_id}'
    if batch_size is not None:
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
            raise ValueError(f'batch_size must be a positive integer, got {batch_size!r}')
        if is_mssql:
            top = f' TOP ({batch_size})'
        else:
            limit = f'LIMIT {batch_size}'

    if job_ids is not None:
        ids = as_int_list(job_ids, 'job_ids')
        if is_mssql:
            # One JSON parameter avoids SQL Server's 2100-parameter limit, including for empty lists.
            params = [json.dumps(ids)]
            id_where += ' AND main_unifiedjob.id IN (SELECT CAST([value] AS BIGINT) FROM OPENJSON(%s))'
        else:
            # psycopg parses '%' in a parameterized query, so literal percent signs must be escaped as '%%'.
            params = [ids]
            id_where += ' AND main_unifiedjob.id = ANY(%s::bigint[])'

    date_filter = date_where('main_unifiedjob.finished', since, until, vendor=getattr(db, 'vendor', None))
    launch_filter = "main_unifiedjob.launch_type IN ('manual', 'relaunch')"
    label_value = 'l.label_id::text'
    if is_mssql:
        # SQL Server compares strings after padding trailing spaces; the suffix
        # preserves the PostgreSQL launch-type semantics for those values.
        launch_filter = "CONCAT(main_unifiedjob.launch_type, '.') IN ('manual.', 'relaunch.')"
        label_value = 'CAST(l.label_id AS NVARCHAR(MAX))'

    organization_uuid = 'NULL' if is_mssql else 'NULL::text'
    registry_joins = ''
    if _dab_registry_available(db):
        if is_mssql:
            organization_uuid = 'org_resource.ansible_id'
            registry_joins = """
        LEFT JOIN django_content_type AS org_ct ON org_ct.app_label = 'main' AND org_ct.model = 'organization'
        LEFT JOIN dab_resource_registry_resource AS org_resource
            ON org_resource.content_type_id = org_ct.id AND org_resource.object_id = CAST(main_organization.id AS NVARCHAR(32))"""
        else:
            organization_uuid = 'org_resource.ansible_id::text'
            registry_joins = """
        LEFT JOIN django_content_type AS org_ct ON org_ct.app_label = 'main' AND org_ct.model = 'organization'
        LEFT JOIN dab_resource_registry_resource AS org_resource
            ON org_resource.content_type_id = org_ct.id AND org_resource.object_id = main_organization.id::text"""

    query = f"""
        SELECT{top}
            main_unifiedjob.id,
            main_unifiedjob.polymorphic_ctype_id,
            django_content_type.model,
            main_unifiedjob.organization_id,
            main_organization.name AS organization_name,
            main_executionenvironment.image AS execution_environment_image,
            main_job.inventory_id,
            main_inventory.name AS inventory_name,
            main_unifiedjob.execution_environment_id,
            main_unifiedjob.created,
            main_unifiedjob.modified,
            main_unifiedjob.name,
            main_unifiedjob.unified_job_template_id,
            main_unifiedjob.launch_type,
            main_unifiedjob.schedule_id,
            main_unifiedjob.execution_node,
            main_unifiedjob.controller_node,
            main_unifiedjob.cancel_flag,
            main_unifiedjob.status,
            main_unifiedjob.failed,
            main_unifiedjob.started,
            main_unifiedjob.finished,
            main_unifiedjob.elapsed,
            main_unifiedjob.job_explanation,
            main_unifiedjob.instance_group_id,
            main_unifiedjob.installed_collections,
            main_unifiedjob.ansible_version,
            main_job.forks,
            mut.name AS job_template_name,
            main_project.scm_type,
            main_project.unifiedjobtemplate_ptr_id AS project_id,
            ujp.name AS project_name,
            CASE WHEN {launch_filter}
                 THEN auth_user.id ELSE NULL END AS launched_by_id,
            CASE WHEN {launch_filter}
                 THEN auth_user.username ELSE NULL END AS launched_by_username,
            (SELECT STRING_AGG({label_value}, ',')
             FROM main_unifiedjob_labels l
             WHERE l.unifiedjob_id = main_unifiedjob.id) AS label_ids,
            (SELECT COUNT(*)
             FROM main_jobhostsummary
             WHERE job_id = main_unifiedjob.id) AS num_hosts,
            {organization_uuid} AS organization_ansible_id
        FROM main_unifiedjob
        LEFT JOIN django_content_type ON main_unifiedjob.polymorphic_ctype_id = django_content_type.id
        LEFT JOIN main_job ON main_unifiedjob.id = main_job.unifiedjob_ptr_id
        LEFT JOIN main_inventory ON main_job.inventory_id = main_inventory.id
        LEFT JOIN main_organization ON main_organization.id = main_unifiedjob.organization_id{registry_joins}
        LEFT JOIN main_executionenvironment ON main_executionenvironment.id = main_unifiedjob.execution_environment_id
        LEFT JOIN main_project ON main_job.project_id = main_project.unifiedjobtemplate_ptr_id
        LEFT JOIN main_unifiedjobtemplate AS mut ON mut.id = main_unifiedjob.unified_job_template_id
        LEFT JOIN main_unifiedjobtemplate AS ujp ON ujp.id = main_project.unifiedjobtemplate_ptr_id
        LEFT JOIN auth_user ON auth_user.id = main_unifiedjob.created_by_id
        WHERE
            {date_filter}
            {id_where}
        ORDER BY main_unifiedjob.id ASC
        {limit}
    """

    if params is None:
        # Without job_ids the call is unchanged, so output adapters implementing only sql(db, query) keep working.
        return output.sql(db, query)
    return output.sql(db, query, params)
