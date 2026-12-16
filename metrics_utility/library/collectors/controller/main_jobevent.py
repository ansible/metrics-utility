"""Collector for job event records from the Controller database (CCSP variant)."""

from ..util import DataframeOutput, collector, date_where


@collector
def main_jobevent(*, db=None, since=None, until=None, output=DataframeOutput()):
    """Collect job events joined with host-summary data for the CCSP report.

    Filters ``main_jobhostsummary`` by *since*/*until* and then fetches the
    corresponding events from ``main_jobevent`` for the matching jobs/hosts.

    Args:
        db: Django database connection.
        since: Inclusive start datetime for the ``main_jobhostsummary.modified`` filter.
        until: Exclusive end datetime for the same filter.
        output: Output adapter (defaults to :class:`~..util.DataframeOutput`).

    Returns:
        pandas DataFrame with event fields, or list of CSV paths.
    """
    vendor = getattr(db, 'vendor', None)
    if vendor == 'microsoft':
        json_fields = ['ed.task_action', 'ed.resolved_action', 'ed.resolved_role', 'ed.duration']
        json_join = """
            OUTER APPLY OPENJSON(REPLACE(CAST(main_jobevent.event_data AS nvarchar(max)), '\\u', '\\u005cu'))
            WITH (
                task_action nvarchar(max) '$.task_action',
                resolved_action nvarchar(max) '$.resolved_action',
                resolved_role nvarchar(max) '$.resolved_role',
                duration nvarchar(max) '$.duration'
            ) AS ed
        """
    else:
        json_fields = [f"(ed.event_data->>'{field}')::TEXT" for field in ('task_action', 'resolved_action', 'resolved_role', 'duration')]
        json_join = """
            CROSS JOIN LATERAL (
                SELECT replace(main_jobevent.event_data, '\\u', '\\u005cu')::jsonb AS event_data
            ) AS ed
        """
    query = f"""
        WITH job_scope AS (
            SELECT
                main_jobhostsummary.id AS main_jobhostsummary_id,
                main_jobhostsummary.created AS main_jobhostsummary_created,
                main_jobhostsummary.modified AS main_jobhostsummary_modified,
                main_unifiedjob.created AS job_created,
                main_jobhostsummary.job_id AS job_id,
                main_jobhostsummary.host_name
            FROM main_jobhostsummary
            JOIN main_unifiedjob ON main_unifiedjob.id = main_jobhostsummary.job_id
            WHERE {date_where('main_jobhostsummary.modified', since, until, vendor=vendor)}
        )
        SELECT
            job_scope.main_jobhostsummary_id,
            job_scope.main_jobhostsummary_created,
            main_jobevent.id,
            main_jobevent.created,
            main_jobevent.modified,
            main_jobevent.job_created as job_created,
            main_jobevent.event,
            {json_fields[0]} AS task_action,
            {json_fields[1]} AS resolved_action,
            {json_fields[2]} AS resolved_role,
            {json_fields[3]} AS duration,
            main_jobevent.failed,
            main_jobevent.changed,
            main_jobevent.playbook,
            main_jobevent.play,
            main_jobevent.task,
            main_jobevent.role,
            main_jobevent.job_id as job_remote_id,
            main_jobevent.host_id as host_remote_id,
            main_jobevent.host_name
        FROM main_jobevent
        {json_join}
        JOIN job_scope ON
            job_scope.job_created = main_jobevent.job_created
            AND job_scope.job_id = main_jobevent.job_id
            AND job_scope.host_name = main_jobevent.host_name
        WHERE main_jobevent.event IN (
            'runner_on_ok',
            'runner_on_failed',
            'runner_on_unreachable',
            'runner_on_skipped',
            'runner_retry',
            'runner_on_async_ok',
            'runner_item_on_ok',
            'runner_item_on_failed',
            'runner_item_on_skipped'
        )
        """

    return output.sql(db, query)
