"""Collector for host metric data from the Controller database."""

from ..util import DataframeOutput, collector, date_where, host_functions_available
from .host_variables import extract_host_variables


# Rows fetched per keyset page when materialising into a DataFrame. COPY-based
# outputs stream the whole result set and ignore this.
PAGE_SIZE = 10000


def _host_metric_query(*, since=None, until=None, marker=None, limit=None, vendor=None, mapped=False):
    """Build the Controller host-metric query and its bound parameters."""
    if vendor == 'microsoft':
        return _mssql_host_metric_query(since=since, until=until, marker=marker, limit=limit)
    automation_where = date_where('main_hostmetric.last_automation', since, until)
    deletion_where = date_where('main_hostmetric.last_deleted', since, until)
    where_sql = 'true' if automation_where == deletion_where == 'true' else f'({automation_where} OR {deletion_where})'
    params = []

    if marker is not None:
        # Multi-column keyset comparison matching the ORDER BY below. The marker
        # values come from a previous result row and must remain bound parameters.
        where_sql += ' AND (main_hostmetric.hostname > %s OR (main_hostmetric.hostname = %s AND COALESCE(main_host.id, 0) > %s))'
        last_hostname, last_host_id = marker
        params.extend([last_hostname, last_hostname, last_host_id])

    limit_sql = ''
    if limit is not None:
        limit_sql = 'LIMIT %s'
        params.append(limit)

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
    if mapped:
        variables = """
            NULL AS ansible_host_variable,
            NULL AS ansible_connection_variable,
            main_host.variables AS _host_variables
        """
    query = f"""
        SELECT
            main_hostmetric.hostname,
            COALESCE(main_host.id, 0) AS host_id,
            main_hostmetric.first_automation,
            main_hostmetric.last_automation,
            main_hostmetric.automated_counter,
            main_hostmetric.deleted_counter,
            main_hostmetric.last_deleted,
            main_hostmetric.deleted,
            main_hostmetric.id,
            main_hostmetric.used_in_inventories,
            main_host.ansible_facts->>'ansible_product_serial'::TEXT AS ansible_product_serial,
            main_host.ansible_facts->>'ansible_machine_id'::TEXT AS ansible_machine_id,
            {variables}

        FROM main_hostmetric
        LEFT JOIN main_host ON main_host.name = main_hostmetric.hostname
        WHERE {where_sql}
        ORDER BY main_hostmetric.hostname ASC, COALESCE(main_host.id, 0) ASC
        {limit_sql}
    """

    return query, params


def _mssql_host_metric_query(*, since=None, until=None, marker=None, limit=None):
    automation = date_where('main_hostmetric.last_automation', since, until, vendor='microsoft')
    deletion = date_where('main_hostmetric.last_deleted', since, until, vendor='microsoft')
    where_sql = '1=1' if automation == deletion == '1=1' else f'({automation} OR {deletion})'
    hostname = 'CAST(main_hostmetric.hostname AS NVARCHAR(MAX))'
    host_name = 'CAST(main_host.name AS NVARCHAR(MAX))'
    marker_name = 'CAST(%s AS NVARCHAR(MAX))'
    binary_hostname = f'{hostname} COLLATE Latin1_General_100_BIN2'
    binary_marker = f'{marker_name} COLLATE Latin1_General_100_BIN2'
    params = []
    top = ''
    if limit is not None:
        top = ' TOP (%s)'
        params.append(limit)
    if marker is not None:
        last_hostname, host_id, metric_id = marker
        # BIN2 still pads trailing spaces for comparisons. Compare Unicode byte
        # lengths as a secondary key, and IDs to break all remaining row ties.
        where_sql += f""" AND (
            {binary_hostname} > {binary_marker} OR
            ({binary_hostname} = {binary_marker} AND (
                DATALENGTH({hostname}) > DATALENGTH({marker_name}) OR
                (DATALENGTH({hostname}) = DATALENGTH({marker_name}) AND (
                    COALESCE(main_host.id, 0) > %s OR
                    (COALESCE(main_host.id, 0) = %s AND main_hostmetric.id > %s)
                ))
            ))
        )"""
        # DataFrame rows may carry numpy integer scalars that DB-API drivers
        # cannot bind as native integer parameters.
        params.extend([last_hostname, last_hostname, last_hostname, last_hostname, int(host_id), int(host_id), int(metric_id)])
    query = f"""
        SELECT{top}
            main_hostmetric.hostname,
            COALESCE(main_host.id, 0) AS host_id,
            main_hostmetric.first_automation,
            main_hostmetric.last_automation,
            main_hostmetric.automated_counter,
            main_hostmetric.deleted_counter,
            main_hostmetric.last_deleted,
            main_hostmetric.deleted,
            main_hostmetric.id,
            main_hostmetric.used_in_inventories,
            NULL AS ansible_product_serial,
            NULL AS ansible_machine_id,
            NULL AS ansible_host_variable,
            NULL AS ansible_connection_variable,
            main_host.variables AS _host_variables,
            main_host.ansible_facts AS _ansible_facts
        FROM main_hostmetric
        LEFT JOIN main_host ON {host_name} COLLATE Latin1_General_100_BIN2 = {binary_hostname}
            AND DATALENGTH({host_name}) = DATALENGTH({hostname})
        WHERE {where_sql}
        ORDER BY {binary_hostname} ASC, DATALENGTH({hostname}) ASC, COALESCE(main_host.id, 0) ASC, main_hostmetric.id ASC
    """
    return query, params


def _map_mssql_host_metric(row):
    variables = extract_host_variables(row['_host_variables'], ('ansible_host', 'ansible_connection'))
    facts = extract_host_variables(row['_ansible_facts'], ('ansible_product_serial', 'ansible_machine_id'))
    row['ansible_product_serial'] = facts['ansible_product_serial']
    row['ansible_machine_id'] = facts['ansible_machine_id']
    row['ansible_host_variable'] = variables['ansible_host']
    row['ansible_connection_variable'] = variables['ansible_connection']
    return row


def _map_postgres_host_metric(row):
    variables = extract_host_variables(row['_host_variables'], ('ansible_host', 'ansible_connection'))
    row['ansible_host_variable'] = variables['ansible_host']
    row['ansible_connection_variable'] = variables['ansible_connection']
    return row


def _next_marker(row):
    """Return the keyset marker (``(hostname, host_id)``) for the given result row."""
    return (row['hostname'], int(row['host_id']))


def _next_mssql_marker(row):
    """Return a unique SQL Server keyset marker for the given result row."""
    return (row['hostname'], row['host_id'], row['id'])


@collector
def main_hostmetric(*, db=None, since=None, until=None, output=DataframeOutput()):
    """Collect host metric records from the Controller database.

    Reads ``main_hostmetric`` LEFT JOIN ``main_host``, filtered by
    ``last_automation`` or ``last_deleted``. Used by the Renewal Guidance report.

    Uses keyset pagination when materialising into a DataFrame; CSV outputs
    stream the whole result set in one query.

    Args:
        db: Django database connection.
        since: Inclusive start datetime for the host-metric change filter.
        until: Exclusive end datetime for the host-metric change filter (pass None
            to avoid an upper bound, as the Renewal Guidance report does).
        output: Output adapter (defaults to :class:`~..util.DataframeOutput`).

    Returns:
        pandas DataFrame with host metric fields, or list of CSV paths.
    """

    vendor = getattr(db, 'vendor', None)

    mapped = vendor != 'microsoft' and not host_functions_available(db)

    def build_page(marker, limit):
        return _host_metric_query(since=since, until=until, marker=marker, limit=limit, vendor=vendor, mapped=mapped)

    if vendor == 'microsoft':
        return output.sql_keyset_mapped(
            db,
            build_page,
            _next_mssql_marker,
            _map_mssql_host_metric,
            private_columns=('_host_variables', '_ansible_facts'),
            page_size=PAGE_SIZE,
        )

    if mapped:
        return output.sql_keyset_mapped(
            db, build_page, _next_marker, _map_postgres_host_metric, private_columns=('_host_variables',), page_size=PAGE_SIZE
        )
    return output.sql_keyset(db, build_page, _next_marker, page_size=PAGE_SIZE)
