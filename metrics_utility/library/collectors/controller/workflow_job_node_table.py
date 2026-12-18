"""Collector for workflow job node run data."""

from ..util import DataframeOutput, collector, date_where, decode_sql_server_array_columns


@collector
def workflow_job_node_table(*, db=None, since=None, until=None, output=DataframeOutput(), controller_export=False):
    """Return workflow job nodes filtered by modified time, with success/failure/always edges."""
    vendor = getattr(db, 'vendor', None)
    aggregate = (
        "'{' + STRING_AGG(CAST(to_workflowjobnode_id AS NVARCHAR(MAX)), ',') + '}'" if vendor == 'microsoft' else 'ARRAY_AGG(to_workflowjobnode_id)'
    )
    predicate = (
        'main_workflowjobnode.modified > %s AND main_workflowjobnode.modified <= %s'
        if controller_export
        else date_where('main_workflowjobnode.modified', since, until, vendor=vendor)
    )
    query = f"""
        SELECT
            main_workflowjobnode.id,
            main_workflowjobnode.created,
            main_workflowjobnode.modified,
            main_workflowjobnode.job_id,
            main_workflowjobnode.unified_job_template_id,
            main_workflowjobnode.workflow_job_id,
            main_workflowjobnode.inventory_id,
            success_nodes.nodes AS success_nodes,
            failure_nodes.nodes AS failure_nodes,
            always_nodes.nodes AS always_nodes,
            main_workflowjobnode.do_not_run,
            main_workflowjobnode.all_parents_must_converge
        FROM main_workflowjobnode
        LEFT JOIN (
            SELECT from_workflowjobnode_id, {aggregate} AS nodes
            FROM main_workflowjobnode_success_nodes
            GROUP BY from_workflowjobnode_id
        ) success_nodes ON main_workflowjobnode.id = success_nodes.from_workflowjobnode_id
        LEFT JOIN (
            SELECT from_workflowjobnode_id, {aggregate} AS nodes
            FROM main_workflowjobnode_failure_nodes
            GROUP BY from_workflowjobnode_id
        ) failure_nodes ON main_workflowjobnode.id = failure_nodes.from_workflowjobnode_id
        LEFT JOIN (
            SELECT from_workflowjobnode_id, {aggregate} AS nodes
            FROM main_workflowjobnode_always_nodes
            GROUP BY from_workflowjobnode_id
        ) always_nodes ON main_workflowjobnode.id = always_nodes.from_workflowjobnode_id
        WHERE {predicate}
        ORDER BY main_workflowjobnode.id ASC
    """
    if controller_export:
        result = output.sql(db, query, (since, until))
    else:
        result = output.sql(db, query)
    return decode_sql_server_array_columns(result, ('success_nodes', 'failure_nodes', 'always_nodes')) if vendor == 'microsoft' else result
