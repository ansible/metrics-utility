from datetime import UTC, datetime, timedelta

from ..util import DataframeOutput, collector


@collector
def task_executions_service(*, db=None, since=None, until=None, output=DataframeOutput()):
    """
    Collect task execution statistics from the metrics-service database.

    Gathers observability data about collector task executions from the
    tasks_taskexecution table.

    This is a snapshot-style collector (runs once per day) that provides
    internal observability about how well the collector pipeline is running.

    Args:
        db: Database connection (metrics-service DB).
        since: Start datetime (inclusive). Defaults to start of previous day (UTC).
        until: End datetime (exclusive). Defaults to start of today (UTC).

    Returns:
        DataFrame with columns: started_at, completed_at, collector_type
    """
    if since is None or until is None:
        now = datetime.now(UTC)
        today_midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        since = since if since is not None else today_midnight - timedelta(days=1)
        until = until if until is not None else today_midnight

    if getattr(db, 'vendor', None) == 'microsoft':
        # Django stores SQL Server DateTimeField values in UTC without an offset.
        start = since.astimezone(UTC).replace(tzinfo=None) if since.utcoffset() is not None else since
        end = until.astimezone(UTC).replace(tzinfo=None) if until.utcoffset() is not None else until
        query = f"""
            SELECT
                CONVERT(varchar(27), started_at, 126) + '+00:00' AS started_at,
                CONVERT(varchar(27), completed_at, 126) + '+00:00' AS completed_at,
                CASE j.[type]
                    WHEN 0 THEN 'null'
                    WHEN 1 THEN '"' + REPLACE(STRING_ESCAPE(j.[value], 'json'), '\\/', '/') + '"'
                    ELSE j.[value]
                END AS collector_type
            FROM tasks_taskexecution
            CROSS APPLY OPENJSON(CASE WHEN ISJSON(result_data) = 1 THEN result_data ELSE '{{}}' END) AS j
            WHERE j.[key] COLLATE Latin1_General_100_BIN2 = N'collector_type'
              AND DATALENGTH(j.[key]) = DATALENGTH(N'collector_type')
              AND started_at >= '{start.isoformat()}'
              AND started_at < '{end.isoformat()}'
            ORDER BY collector_type
        """
        # Django-managed psycopg connections return JSONB as text, not decoded
        # Python values. Keep that representation for the service and CSV output.
        result = output.sql(db, query)
        # SQL Server stores naive UTC datetimes; restore timezone information for
        # both DataFrame callers and the serialized CSV representation.
        import pandas as pd

        if isinstance(result, pd.DataFrame):
            for column in ('started_at', 'completed_at'):
                result[column] = pd.to_datetime(result[column], utc=True, format='ISO8601')
        return result

    query = f"""
        SELECT
            started_at,
            completed_at,
            result_data->'collector_type' AS collector_type
        FROM tasks_taskexecution
        WHERE result_data->'collector_type' IS NOT NULL
          AND started_at >= '{since.isoformat()}'
          AND started_at < '{until.isoformat()}'
        ORDER BY collector_type
    """

    return output.sql(db, query)
