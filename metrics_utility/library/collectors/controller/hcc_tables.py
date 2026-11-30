"""Controller analytics export projections, distinct from enriched BI/renewal datasets."""

from ..util import DataframeOutput, collector


@collector
def unified_jobs_table(*, db, since, until, output=DataframeOutput()):
    """AWX unified_jobs_table v1.4: creation OR completion in (since, until]."""
    return output.sql(
        db,
        """
        SELECT u.id, u.polymorphic_ctype_id, t.model, u.organization_id, o.name AS organization_name,
               e.image AS execution_environment_image, j.inventory_id, i.name AS inventory_name,
               u.created, u.name, u.unified_job_template_id, u.launch_type, u.schedule_id,
               u.execution_node, u.controller_node, u.cancel_flag, u.status, u.failed,
               u.started, u.finished, u.elapsed, u.job_explanation, u.instance_group_id,
               u.installed_collections, u.ansible_version, j.forks
          FROM main_unifiedjob u JOIN django_content_type t ON u.polymorphic_ctype_id=t.id
          LEFT JOIN main_job j ON u.id=j.unifiedjob_ptr_id
          LEFT JOIN main_inventory i ON j.inventory_id=i.id
          LEFT JOIN main_organization o ON u.organization_id=o.id
          LEFT JOIN main_executionenvironment e ON u.execution_environment_id=e.id
         WHERE ((u.created > %s AND u.created <= %s) OR (u.finished > %s AND u.finished <= %s))
           AND u.launch_type != 'sync' ORDER BY u.id
        """,
        (since, until, since, until),
    )


@collector
def host_metric_table(*, db, since, until, output=DataframeOutput()):
    """AWX host_metric_table v1.0: incremental host metrics without inventory enrichment."""
    return output.sql(
        db,
        """
        SELECT id, hostname, first_automation, last_automation, last_deleted, deleted,
               automated_counter, deleted_counter, used_in_inventories
          FROM main_hostmetric
         WHERE (last_automation > %s AND last_automation <= %s)
            OR (last_deleted > %s AND last_deleted <= %s) ORDER BY id
        """,
        (since, until, since, until),
    )
