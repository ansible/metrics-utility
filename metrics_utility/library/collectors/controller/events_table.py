"""Raw AWX automation event analytics collector."""

from datetime import UTC, datetime

from ..util import DataframeOutput, collector, decode_sql_server_json_columns


@collector
def events_table(*, db=None, since=None, until=None, output=DataframeOutput(), ordered=True):
    """Read the exact modified window; bulk Parquet sinks need no database-wide ID sort."""
    since_sql, until_sql = _window(since, until)
    if getattr(db, 'vendor', None) == 'microsoft':
        since_sql, until_sql = _window(since.astimezone(UTC), until.astimezone(UTC))
        result = output.sql(db, _mssql_events_query(since_sql, until_sql))
        return decode_sql_server_json_columns(result, ('warnings', 'deprecations'))
    query = f"""
        SELECT
            main_jobevent.id,
            main_jobevent.created,
            main_jobevent.modified,
            main_jobevent.job_created,
            main_jobevent.uuid,
            main_jobevent.parent_uuid,
            main_jobevent.event,
            x.task_action,
            x.resolved_action,
            x.resolved_role,
            CASE
                WHEN main_jobevent.event = 'playbook_on_stats'
                THEN replace(main_jobevent.event_data, '\\u', '\\u005cu')::jsonb - 'artifact_data'
            END AS playbook_on_stats,
            main_jobevent.failed,
            main_jobevent.changed,
            main_jobevent.playbook,
            main_jobevent.play,
            main_jobevent.task,
            main_jobevent.role,
            main_jobevent.job_id,
            main_jobevent.host_id,
            main_jobevent.host_name,
            CAST(x.start AS TIMESTAMP WITH TIME ZONE) AS start,
            CAST(x."end" AS TIMESTAMP WITH TIME ZONE) AS end,
            x.duration,
            x.res->'warnings' AS warnings,
            x.res->'deprecations' AS deprecations
        FROM main_jobevent,
             jsonb_to_record(
                 replace(main_jobevent.event_data, '\\u', '\\u005cu')::jsonb
             ) AS x(
                 res json,
                 duration text,
                 task_action text,
                 resolved_action text,
                 resolved_role text,
                 start text,
                 "end" text
             )
        WHERE main_jobevent.modified > %s
          AND main_jobevent.modified <= %s
        {'ORDER BY main_jobevent.id ASC' if ordered else ''}
    """
    return output.sql(db, query, (since_sql, until_sql))


def _mssql_events_query(since_sql, until_sql):
    """Project event JSON on SQL Server without returning artifact data.

    *since_sql* and *until_sql* are timezone-aware datetimes (UTC); they are
    inlined as quoted ISO literals because the mssql driver comparison is
    against datetime2 values.
    """
    since_literal = f"'{since_sql.isoformat()}'"
    until_literal = f"'{until_sql.isoformat()}'"
    return f"""
        SELECT
            main_jobevent.id, main_jobevent.created, main_jobevent.modified, main_jobevent.job_created,
            main_jobevent.uuid, main_jobevent.parent_uuid, main_jobevent.event,
            x.task_action, x.resolved_action, x.resolved_role,
            CASE WHEN main_jobevent.event = 'playbook_on_stats' THEN (
                SELECT N'{{' + COALESCE(STRING_AGG(CAST(
                    N'"' + STRING_ESCAPE(properties.[key], 'json') + N'": ' +
                    CASE properties.[type]
                        WHEN 0 THEN N'null'
                        WHEN 1 THEN N'"' + STRING_ESCAPE(properties.[value], 'json') + N'"'
                        ELSE properties.[value]
                    END AS nvarchar(max)), N', '), N'') + N'}}'
                FROM OPENJSON(ed.event_data) properties
                WHERE CONCAT(properties.[key], N'.') <> N'artifact_data.'
            ) END AS playbook_on_stats,
            main_jobevent.failed, main_jobevent.changed, main_jobevent.playbook, main_jobevent.play,
            main_jobevent.task, main_jobevent.role, main_jobevent.job_id, main_jobevent.host_id, main_jobevent.host_name,
            CONVERT(datetimeoffset, x.start_value) AS start,
            CONVERT(datetimeoffset, x.end_value) AS [end],
            x.duration,
            CASE warning_data.[type]
                WHEN 0 THEN N'null'
                WHEN 1 THEN N'"' + STRING_ESCAPE(warning_data.[value], 'json') + N'"'
                ELSE warning_data.[value]
            END AS warnings,
            CASE deprecation_data.[type]
                WHEN 0 THEN N'null'
                WHEN 1 THEN N'"' + STRING_ESCAPE(deprecation_data.[value], 'json') + N'"'
                ELSE deprecation_data.[value]
            END AS deprecations
        FROM main_jobevent
        CROSS APPLY (SELECT REPLACE(CAST(main_jobevent.event_data AS nvarchar(max)), '\\u', '\\u005cu') AS event_data) AS ed
        OUTER APPLY OPENJSON(ed.event_data) WITH (
            task_action nvarchar(max) '$.task_action', resolved_action nvarchar(max) '$.resolved_action',
            resolved_role nvarchar(max) '$.resolved_role', start_value nvarchar(max) '$.start',
            end_value nvarchar(max) '$.end', duration nvarchar(max) '$.duration', res nvarchar(max) '$.res' AS JSON
        ) AS x
        OUTER APPLY (SELECT TOP (1) [value], [type] FROM OPENJSON(x.res) WHERE [key] = N'warnings') AS warning_data
        OUTER APPLY (SELECT TOP (1) [value], [type] FROM OPENJSON(x.res) WHERE [key] = N'deprecations') AS deprecation_data
        WHERE main_jobevent.modified > {since_literal}
          AND main_jobevent.modified <= {until_literal}
        ORDER BY main_jobevent.id ASC
    """


def _window(since, until):
    for name, value in (('since', since), ('until', until)):
        if value is not None and not isinstance(value, datetime):
            raise TypeError(f'events_table: {name} must be a datetime, got {type(value).__name__}')
        if value is not None and value.tzinfo is None:
            raise ValueError(f'events_table: {name} must be timezone-aware')
    if since is None or until is None:
        raise ValueError('events_table requires both since and until')
    if since >= until:
        raise ValueError('events_table requires since < until')
    return since, until
