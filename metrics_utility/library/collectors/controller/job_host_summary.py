"""Collector for job_host_summary records from the Controller database."""

from ..util import DataframeOutput, collector, date_where, host_functions_available
from .host_variables import extract_host_variables


@collector
def job_host_summary(*, db=None, since=None, until=None, output=DataframeOutput()):
    """Collect job-host-summary records including hostname variable enrichment.

    Uses existing PostgreSQL helper functions when available, otherwise extracts
    selected variables in memory without changing the Controller database.

    Args:
        db: Django database connection.
        since: Inclusive start datetime for the ``modified`` filter.
        until: Exclusive end datetime for the ``modified`` filter.
        output: Output adapter (defaults to :class:`~..util.DataframeOutput`).

    Returns:
        pandas DataFrame or list of CSV file paths depending on *output*.
    """
    vendor = getattr(db, 'vendor', None)
    where = date_where('main_jobhostsummary.modified', since, until, vendor=vendor)
    mapped = vendor == 'microsoft' or not host_functions_available(db)
    if mapped:
        variables = """
            NULL AS ansible_host_variable,
            NULL AS ansible_connection_variable,
            main_host.variables AS _host_variables
        """
        private_column = ', hosts_variables._host_variables'
    else:
        variables = """
            CASE
                WHEN (metrics_utility_is_valid_json(main_host.variables))
                THEN main_host.variables::jsonb->>'ansible_host'
                ELSE metrics_utility_parse_yaml_field(main_host.variables, 'ansible_host' )
            END AS ansible_host_variable,
            CASE
                WHEN (metrics_utility_is_valid_json(main_host.variables))
                THEN main_host.variables::jsonb->>'ansible_connection'
                ELSE metrics_utility_parse_yaml_field(main_host.variables, 'ansible_connection' )
            END AS ansible_connection_variable
        """
        private_column = ''

    # TODO: controler needs to have an index on main_jobhostsummary.modified
    query = f"""
        WITH
            filtered_hosts AS (
                SELECT DISTINCT main_jobhostsummary.host_id
                FROM main_jobhostsummary
                WHERE {where}
            ),
            hosts_variables AS (
                SELECT
                    filtered_hosts.host_id,
                    {variables}
                FROM filtered_hosts
                LEFT JOIN main_host ON main_host.id = filtered_hosts.host_id
            )
        SELECT
            main_jobhostsummary.id,
            main_jobhostsummary.created,
            main_jobhostsummary.modified,
            main_jobhostsummary.host_name,
            main_jobhostsummary.host_id as host_remote_id,
            hosts_variables.ansible_host_variable,
            hosts_variables.ansible_connection_variable,
            main_jobhostsummary.changed,
            main_jobhostsummary.dark,
            main_jobhostsummary.failures,
            main_jobhostsummary.ok,
            main_jobhostsummary.processed,
            main_jobhostsummary.skipped,
            main_jobhostsummary.failed,
            main_jobhostsummary.ignored,
            main_jobhostsummary.rescued,
            main_unifiedjob.created AS job_created,
            main_jobhostsummary.job_id AS job_remote_id,
            main_unifiedjob.unified_job_template_id AS job_template_remote_id,
            main_unifiedjob.name AS job_template_name,
            main_inventory.id AS inventory_remote_id,
            main_inventory.name AS inventory_name,
            main_organization.id AS organization_remote_id,
            main_organization.name AS organization_name,
            main_unifiedjobtemplate_project.id AS project_remote_id,
            main_unifiedjobtemplate_project.name AS project_name
            {private_column}
        FROM main_jobhostsummary
        -- connect to main_job, that has connections into inventory and project
        LEFT JOIN main_job ON main_jobhostsummary.job_id = main_job.unifiedjob_ptr_id
        -- get project name from project_options
        LEFT JOIN main_unifiedjobtemplate AS main_unifiedjobtemplate_project ON main_unifiedjobtemplate_project.id = main_job.project_id
        -- get inventory name from main_inventory
        LEFT JOIN main_inventory ON main_inventory.id = main_job.inventory_id
        -- get job name from main_unifiedjob
        LEFT JOIN main_unifiedjob ON main_unifiedjob.id = main_jobhostsummary.job_id
        -- get organization name from main_organization
        LEFT JOIN main_organization ON main_organization.id = main_unifiedjob.organization_id
        -- get variables from precomputed hosts_variables
        LEFT JOIN hosts_variables ON hosts_variables.host_id = main_jobhostsummary.host_id
        WHERE {where}
        ORDER BY main_jobhostsummary.modified ASC
    """

    if mapped:

        def map_row(row):
            values = extract_host_variables(row['_host_variables'], ('ansible_host', 'ansible_connection'))
            row['ansible_host_variable'] = values['ansible_host']
            row['ansible_connection_variable'] = values['ansible_connection']
            return row

        return output.sql_mapped(db, query, map_row, private_columns=('_host_variables',))

    return output.sql(db, query)
