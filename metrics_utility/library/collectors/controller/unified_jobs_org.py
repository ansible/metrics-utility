"""Collector for unified-job summaries grouped by organization."""

from ..util import DataframeOutput, collector, date_where


@collector
def unified_jobs_org(*, db=None, since=None, until=None, output=DataframeOutput()):
    """Collect job counts and elapsed-time summaries by organization, job type, and status.

    Jobs without an organization remain in a NULL organization group. The time
    window follows :func:`unified_jobs` and filters on ``finished``.
    """
    vendor = getattr(db, 'vendor', None)
    is_mssql = vendor == 'microsoft'
    organization_order = (
        'CASE WHEN main_organization.name IS NULL THEN 1 ELSE 0 END, main_organization.name' if is_mssql else 'organization_name NULLS LAST'
    )
    failure_count = 'SUM(CASE WHEN main_unifiedjob.failed = 1 THEN 1 ELSE 0 END)' if is_mssql else 'COUNT(*) FILTER (WHERE main_unifiedjob.failed)'
    elapsed_average = 'AVG(CAST(main_unifiedjob.elapsed AS DECIMAL(38, 16)))' if is_mssql else 'AVG(main_unifiedjob.elapsed)'
    query = f"""
        SELECT
            main_unifiedjob.organization_id,
            main_organization.name AS organization_name,
            django_content_type.model AS job_type,
            main_unifiedjob.status,
            COUNT(*) AS job_count,
            {failure_count} AS failure_count,
            COALESCE(SUM(main_unifiedjob.elapsed), 0) AS elapsed_total,
            {elapsed_average} AS elapsed_average
        FROM main_unifiedjob
        LEFT JOIN main_organization
            ON main_organization.id = main_unifiedjob.organization_id
        LEFT JOIN django_content_type
            ON django_content_type.id = main_unifiedjob.polymorphic_ctype_id
        WHERE {date_where('main_unifiedjob.finished', since, until, vendor=vendor)}
        GROUP BY
            main_unifiedjob.organization_id,
            main_organization.name,
            django_content_type.model,
            main_unifiedjob.status
        ORDER BY {organization_order}, organization_id, job_type, status
    """

    return output.sql(db, query)
