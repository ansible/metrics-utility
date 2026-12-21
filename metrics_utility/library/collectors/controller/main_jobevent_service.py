from collections import defaultdict
from datetime import UTC, timedelta

from metrics_utility.event_types import RUNNER_EVENTS
from metrics_utility.logger import logger

from ..util import DataframeOutput, collector


_DEFAULT_JOB_LIMIT = 1_000
_DEFAULT_ROW_LIMIT = 200_000

# Job-level annotation events (high signal, low volume). Playbook lifecycle
# events (playbook_on_*) are intentionally excluded — they dominate row volume
# while the rollup only keeps counts that are redundant with jobs/runner data.
_ANNOTATION_EVENTS = [
    'warning',
    'deprecated',
]

_RELEVANT_EVENTS = sorted(RUNNER_EVENTS) + _ANNOTATION_EVENTS


def _normalize_limit(value, default, name):
    """
    Coerce *value* to a usable integer limit.

    - Non-integer / uncastable  → fall back to *default* (warning logged)
    - Negative                  → fall back to *default* (warning logged)
    - Zero                      → None  (means "no limit")
    - Positive                  → used as-is
    """
    if value is None:
        return value
    try:
        value = int(value)
    except (TypeError, ValueError):
        logger.warning(
            'main_jobevent_service: invalid %s %r, falling back to default %d.',
            name,
            value,
            default,
        )
        return default
    if value < 0:
        logger.warning(
            'main_jobevent_service: negative %s %d, falling back to default %d.',
            name,
            value,
            default,
        )
        return default
    return None if value == 0 else value


def _select_jobs_by_partition_density(all_jobs, job_limit):
    """
    Select up to *job_limit* jobs, prioritising partitions (job_created hours)
    with the most jobs.

    Whole partitions are taken in descending order of size until the budget is
    exhausted; if the next partition would exceed the budget, it is partially
    filled with as many jobs as remain.  Partitions with NULL job_created are
    treated as lowest priority.

    Returns the selected list of (job_id, job_created) tuples.
    """
    # Group by job_created hour (= partition key)
    partition_map = defaultdict(list)
    for job_id, job_created in all_jobs:
        hour = job_created.replace(minute=0, second=0, microsecond=0) if job_created else None
        partition_map[hour].append((job_id, job_created))

    # Densest partitions first; NULL hour goes last
    sorted_partitions = sorted(
        partition_map.items(),
        key=lambda kv: (kv[0] is None, -len(kv[1])),
    )

    selected = []
    for _hour, partition_jobs in sorted_partitions:
        if job_limit is not None and len(selected) >= job_limit:
            break
        remaining = (job_limit - len(selected)) if job_limit is not None else len(partition_jobs)
        selected.extend(partition_jobs[:remaining])

    return selected


def _build_job_created_ranges(jobs):
    """
    Return a list of (range_start, range_end) tuples covering all non-NULL
    job_created timestamps, merged into consecutive-hour runs.

    e.g. hours [01, 02, 03, 06, 10] → [(01, 04), (06, 07), (10, 11)]
    """
    hour_boundaries = set()
    for _job_id, job_created in jobs:
        if job_created is None:
            continue
        hour_boundaries.add(job_created.replace(minute=0, second=0, microsecond=0))

    ranges = []
    for hour in sorted(hour_boundaries):
        if ranges and hour == ranges[-1][1]:
            ranges[-1] = (ranges[-1][0], hour + timedelta(hours=1))
        else:
            ranges.append((hour, hour + timedelta(hours=1)))
    return ranges


def _build_timestamp_where(ranges, *, vendor=None):
    """Build a SQL OR-clause for partition pruning from a list of hour ranges."""
    if not ranges:
        return '1=0' if vendor == 'microsoft' else 'FALSE'
    if vendor == 'microsoft':
        # SQL Server datetime2 values are returned as naive UTC, not local time.
        ranges = [
            tuple(value.replace(tzinfo=UTC) if value.utcoffset() is None else value.astimezone(UTC) for value in (start, end))
            for start, end in ranges
        ]
        return ' OR '.join(f"(e.job_created >= '{start.isoformat()}' AND e.job_created < '{end.isoformat()}')" for start, end in ranges)
    clauses = [f"(e.job_created >= '{rs.isoformat()}'::timestamptz AND e.job_created < '{re.isoformat()}'::timestamptz)" for rs, re in ranges]
    return ' OR '.join(clauses)


def _mssql_event_query(where_clause, row_limit):
    """Build the SQL Server equivalent of the event projection."""
    top = f'TOP ({row_limit}) ' if row_limit is not None else ''
    truthy = "'true','t','y','1','yes','on'"
    falsy = "'false','f','n','0','no','off'"
    return f"""
        SELECT {top}
            e.id, e.created, e.modified, e.job_created,
            uj.finished AS job_finished, uj.ansible_version,
            e.uuid, e.parent_uuid, e.event,
            ed.task_action, ed.resolved_action, ed.resolved_role, ed.duration,
            CONVERT(datetimeoffset, ed.start_value) AS start,
            CONVERT(datetimeoffset, ed.end_value) AS [end],
            ed.task_uuid,
            COALESCE(
                CASE WHEN LOWER(LTRIM(RTRIM(ed.ignore_errors))) IN ({truthy}) THEN CAST(1 AS bit)
                     WHEN LOWER(LTRIM(RTRIM(ed.ignore_errors))) IN ({falsy}) THEN CAST(0 AS bit) END,
                CASE WHEN LOWER(LTRIM(RTRIM(ed.item_ignore_errors))) IN ({truthy}) THEN CAST(1 AS bit)
                     WHEN LOWER(LTRIM(RTRIM(ed.item_ignore_errors))) IN ({falsy}) THEN CAST(0 AS bit) END,
                CAST(0 AS bit)
            ) AS ignore_errors,
            e.failed, e.changed, e.playbook, e.play, e.task, e.role,
            e.job_id AS job_remote_id, e.job_id,
            e.host_id AS host_remote_id, e.host_id, e.host_name,
            CASE warning_data.[type]
                WHEN 0 THEN N'null'
                WHEN 1 THEN N'"' + STRING_ESCAPE(warning_data.[value], 'json') + N'"'
                ELSE warning_data.[value]
            END AS warnings,
            CASE deprecation_data.[type]
                WHEN 0 THEN N'null'
                WHEN 1 THEN N'"' + STRING_ESCAPE(deprecation_data.[value], 'json') + N'"'
                ELSE deprecation_data.[value]
            END AS deprecations,
            DATALENGTH(CONVERT(varchar(max), e.event_data COLLATE Latin1_General_100_BIN2_UTF8)) AS event_data_length,
            uj.failed AS job_failed, uj.started AS job_started
        FROM main_jobevent e
        OUTER APPLY OPENJSON(REPLACE(CAST(e.event_data AS nvarchar(max)), '\\u', '\\u005cu'))
        WITH (
            task_action nvarchar(max) '$.task_action',
            resolved_action nvarchar(max) '$.resolved_action',
            resolved_role nvarchar(max) '$.resolved_role',
            duration nvarchar(max) '$.duration',
            start_value nvarchar(max) '$.start',
            end_value nvarchar(max) '$.end',
            task_uuid nvarchar(max) '$.task_uuid',
            ignore_errors nvarchar(max) '$.ignore_errors',
            item_ignore_errors nvarchar(max) '$.res._ansible_ignore_errors',
            res nvarchar(max) '$.res' AS JSON
        ) AS ed
        OUTER APPLY (
            SELECT TOP (1) [value], [type] FROM OPENJSON(ed.res) WHERE [key] = N'warnings'
        ) AS warning_data
        OUTER APPLY (
            SELECT TOP (1) [value], [type] FROM OPENJSON(ed.res) WHERE [key] = N'deprecations'
        ) AS deprecation_data
        LEFT JOIN main_unifiedjob uj ON uj.id = e.job_id
        WHERE {where_clause}
    """


@collector
def main_jobevent_service(*, db=None, since=None, until=None, row_limit=_DEFAULT_ROW_LIMIT, job_limit=_DEFAULT_JOB_LIMIT, output=DataframeOutput()):
    """
    Collects job events for jobs that finished in the given time window.

    Jobs are selected by prioritising job_created partitions with the most jobs
    (densest partitions first), so the event query scans as few partitions as
    possible.  job_limit caps total jobs; row_limit caps total event rows.
    """

    job_limit = _normalize_limit(job_limit, _DEFAULT_JOB_LIMIT, 'job_limit')
    row_limit = _normalize_limit(row_limit, _DEFAULT_ROW_LIMIT, 'row_limit')

    # Fetch ALL jobs in the window — selection/prioritisation is done in Python
    jobs_query = """
        SELECT
            uj.id AS job_id,
            uj.created AS job_created
        FROM main_unifiedjob uj
        WHERE uj.finished >= %(since)s
          AND uj.finished < %(until)s
    """

    vendor = getattr(db, 'vendor', None)
    if vendor == 'microsoft':
        jobs_query = jobs_query.replace('%(since)s', '%s').replace('%(until)s', '%s')
        job_params = [value.astimezone(UTC) if value is not None else None for value in (since, until)]
    else:
        job_params = {'since': since, 'until': until}

    with db.cursor() as cursor:
        cursor.execute(jobs_query, job_params)
        all_jobs = cursor.fetchall()

    # Select jobs prioritising dense job_created partitions to minimise the
    # number of partitions the event query must scan.
    jobs = _select_jobs_by_partition_density(all_jobs, job_limit)

    if job_limit is not None and len(all_jobs) > job_limit:
        logger.info(
            'main_jobevent_service: job limit reached (%d jobs in window, selected %d '
            'from densest partitions). Increase METRICS_SERVICE_JOBEVENT_JOB_LIMIT '
            'if fuller coverage is needed.',
            len(all_jobs),
            len(jobs),
        )

    # Build event query filters
    job_ids_set = {job_id for job_id, _ in jobs}
    job_id_where_clause = f'e.job_id IN ({",".join(str(j) for j in job_ids_set)})' if job_ids_set else ('1=0' if vendor == 'microsoft' else 'FALSE')

    ranges = _build_job_created_ranges(jobs)
    timestamp_where_clause = _build_timestamp_where(ranges, vendor=vendor)

    event_types_str = ','.join(f"'{e}'" for e in _RELEVANT_EVENTS)
    where_clause = f'({timestamp_where_clause}) AND ({job_id_where_clause}) AND (e.event IN ({event_types_str}))'

    limit_clause = f'LIMIT {row_limit}' if row_limit is not None else ''

    query = f"""
        SELECT
            e.id,
            e.created,
            e.modified,
            e.job_created,
            uj.finished as job_finished,
            uj.ansible_version,
            e.uuid,
            e.parent_uuid,
            e.event,

            -- JSON extracted fields. Record as jsonb and use #>> '{{}}' to
            -- preserve the old ->> text semantics for scalars, arrays,
            -- objects, nulls, and missing keys.
            ed.task_action #>> '{{}}'               AS task_action,
            ed.resolved_action #>> '{{}}'           AS resolved_action,
            ed.resolved_role #>> '{{}}'             AS resolved_role,
            ed.duration #>> '{{}}'                  AS duration,
            (ed.start #>> '{{}}')::timestamptz      AS start,
            (ed."end" #>> '{{}}')::timestamptz      AS end,
            ed.task_uuid #>> '{{}}'                 AS task_uuid,

            -- ignore_errors: the awx_display callback only ever writes the
            -- top-level event_data.ignore_errors key for runner_on_failed.
            -- For runner_item_on_failed, ansible-core stashes the per-item
            -- flag at res._ansible_ignore_errors instead (set in
            -- TaskExecutor._run_loop / _execute for each loop item), so we
            -- fall back to that. runner_on_async_failed carries neither --
            -- ansible-core does not expose ignore_errors anywhere in the
            -- async result -- so it will still resolve to false there.
            --
            -- The CASE guards protect against non-boolean strings (e.g.
            -- unrendered Jinja templates like '{{ some_var }}') that would
            -- crash a bare ::boolean cast with InvalidTextRepresentation.
            COALESCE(
                CASE WHEN btrim(lower(ed.ignore_errors #>> '{{}}'))
                          IN ('true','false','t','f','y','n','1','0','yes','no','on','off')
                     THEN (ed.ignore_errors #>> '{{}}')::boolean END,
                CASE WHEN btrim(lower(ed.res->>'_ansible_ignore_errors'))
                          IN ('true','false','t','f','y','n','1','0','yes','no','on','off')
                     THEN (ed.res->>'_ansible_ignore_errors')::boolean END,
                false
            ) AS ignore_errors,
            e.failed,
            e.changed,
            e.playbook,
            e.play,
            e.task,
            e.role,
            e.job_id  AS job_remote_id,
            e.job_id,
            e.host_id AS host_remote_id,
            e.host_id,
            e.host_name,

            -- Warnings and deprecations (json arrays)
            ed.res->'warnings'     AS warnings,
            ed.res->'deprecations' AS deprecations,

            -- Raw stored size of event_data (bytes) for performance modelling
            octet_length(e.event_data) AS event_data_length,

            uj.failed as job_failed,
            uj.started as job_started

        FROM main_jobevent e
        -- Record fields as jsonb and project them with #>> '{{}}' above to
        -- preserve the old ->> text semantics for non-scalar values. The root
        -- guard fast-paths canonical AWX objects and preserves the old ->/->>
        -- tolerance of valid non-object roots (including SQL NULL) instead of
        -- letting jsonb_to_record error. strpos skips the replace() copy when
        -- no \\u escape is present.
        CROSS JOIN LATERAL (
            SELECT *
            FROM jsonb_to_record(
                CASE WHEN left(e.event_data, 1) = '{{'
                          OR left(ltrim(e.event_data, E' \\t\\n\\r'), 1) = '{{'
                     THEN CASE WHEN strpos(e.event_data, '\\u') > 0
                               THEN replace(e.event_data, '\\u', '\\u005cu')
                               ELSE e.event_data
                          END
                     ELSE '{{}}'
                END::jsonb
            ) AS x(
                task_action jsonb, resolved_action jsonb, resolved_role jsonb,
                duration jsonb, start jsonb, "end" jsonb, task_uuid jsonb,
                ignore_errors jsonb, res jsonb
            )
        ) AS ed
        LEFT JOIN main_unifiedjob uj ON uj.id = e.job_id
        WHERE {where_clause}
        {limit_clause}
    """

    if vendor == 'microsoft':
        query = _mssql_event_query(where_clause, row_limit)

    df = output.sql(db, query)

    if row_limit is not None and len(df) >= row_limit:
        logger.info(
            'main_jobevent_service: row limit reached (%d rows). '
            'Events beyond the limit were not collected for this window. '
            'Increase METRICS_SERVICE_JOBEVENT_ROW_LIMIT if fuller coverage is needed.',
            row_limit,
        )

    return df
