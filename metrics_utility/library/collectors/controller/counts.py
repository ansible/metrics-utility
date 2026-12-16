"""Collector for object counts across the Controller database."""

from ..util import DictOutput, collector


_MODEL_TABLES = [
    ('organization', 'main_organization'),
    ('team', 'main_team'),
    ('user', 'auth_user'),
    ('inventory', 'main_inventory'),
    ('credential', 'main_credential'),
    ('project', 'main_project'),
    ('job_template', 'main_jobtemplate'),
    ('workflow_job_template', 'main_workflowjobtemplate'),
    ('host', 'main_host'),
    ('schedule', 'main_schedule'),
    ('notification_template', 'main_notificationtemplate'),
]


def _sql_server_visibility(cursor):
    """Require the effective permission needed to see all server sessions."""
    cursor.execute("SELECT CAST(SERVERPROPERTY('EngineEdition') AS int), CAST(SERVERPROPERTY('ProductMajorVersion') AS int)")
    edition, version = cursor.fetchone()
    if edition == 5:
        raise RuntimeError('Controller counts does not support Azure SQL Database session visibility; use a supported SQL Server instance.')
    if edition == 8:
        raise RuntimeError('Controller counts cannot verify Azure SQL Managed Instance session visibility; use a supported SQL Server instance.')
    if edition not in (1, 2, 3, 4) or not isinstance(version, int) or version < 11:
        raise RuntimeError('Controller counts cannot verify session visibility for this SQL Server edition or version.')

    permission = 'VIEW SERVER PERFORMANCE STATE' if version >= 16 else 'VIEW SERVER STATE'
    cursor.execute(f"SELECT HAS_PERMS_BY_NAME(NULL, NULL, '{permission}')")
    if cursor.fetchone()[0] != 1:
        raise RuntimeError(f'Controller counts requires {permission} on the SQL Server instance to count database connections accurately.')


def _sql_server_equal(field, value):
    """Compare exactly despite SQL Server collation and trailing-space padding."""
    text = f'CAST({field} AS NVARCHAR(MAX))'
    return f"({text} COLLATE Latin1_General_100_BIN2 = N'{value}' AND DATALENGTH({text}) = DATALENGTH(N'{value}'))"


@collector
def counts(*, db=None, output=DictOutput()):
    """Return object counts mirroring AWX's ``counts`` collector."""
    counts = {}

    sql_server = getattr(db, 'vendor', None) == 'microsoft'
    with db.cursor() as cursor:
        if sql_server:
            _sql_server_visibility(cursor)

        # Simple model counts
        for key, table in _MODEL_TABLES:
            cursor.execute(f'SELECT COUNT(*) FROM {table}')
            counts[key] = cursor.fetchone()[0]

        # Inventory breakdown by kind
        inventory_query = """
            SELECT COALESCE(NULLIF(kind, ''), 'normal') AS kind, COUNT(*)
            FROM main_inventory
            GROUP BY kind
        """
        if sql_server:
            inventory_query = """
                SELECT CASE WHEN DATALENGTH(kind) = 0 THEN 'normal' ELSE kind END AS kind, COUNT(*)
                FROM main_inventory
                GROUP BY kind COLLATE Latin1_General_100_BIN2, DATALENGTH(kind), kind
            """
        cursor.execute(inventory_query)
        inv_counts = dict(cursor.fetchall())
        inv_counts.setdefault('normal', 0)
        inv_counts.setdefault('smart', 0)
        counts['inventories'] = inv_counts

        # Unified jobs (exclude implicit project_updates)
        not_sync = f'NOT {_sql_server_equal("launch_type", "sync")}' if sql_server else "launch_type != 'sync'"
        cursor.execute(f"""
            SELECT COUNT(*) FROM main_unifiedjob
            WHERE {not_sync}
        """)
        counts['unified_job'] = cursor.fetchone()[0]

        # Active host count — replicates Django ORM:
        #   .exclude(inventory_sources__source='controller')
        #   .exclude(inventory__kind='constructed')
        #   .values(name_lower=Lower('name')).distinct().count()
        active_host_query = """
            SELECT COUNT(DISTINCT LOWER(main_host.name))
            FROM main_host
            JOIN main_inventory ON main_inventory.id = main_host.inventory_id
            WHERE main_inventory.kind != 'constructed'
                AND NOT EXISTS (
                    SELECT 1
                    FROM main_inventorysource
                    JOIN main_host_inventory_sources
                        ON main_host_inventory_sources.inventorysource_id
                            = main_inventorysource.unifiedjobtemplate_ptr_id
                    WHERE main_host_inventory_sources.host_id = main_host.id
                        AND main_inventorysource.source = 'controller'
                )
        """
        if sql_server:
            constructed = _sql_server_equal('main_inventory.kind', 'constructed')
            controller = _sql_server_equal('main_inventorysource.source', 'controller')
            active_host_query = f"""
                SELECT COUNT(*) FROM (
                    SELECT LOWER(main_host.name) COLLATE Latin1_General_100_BIN2 AS name_lower
                    FROM main_host
                    JOIN main_inventory ON main_inventory.id = main_host.inventory_id
                    WHERE main_host.name IS NOT NULL AND NOT {constructed}
                        AND NOT EXISTS (
                            SELECT 1 FROM main_inventorysource
                            JOIN main_host_inventory_sources
                                ON main_host_inventory_sources.inventorysource_id = main_inventorysource.unifiedjobtemplate_ptr_id
                            WHERE main_host_inventory_sources.host_id = main_host.id AND {controller}
                        )
                    GROUP BY LOWER(main_host.name) COLLATE Latin1_General_100_BIN2, DATALENGTH(LOWER(main_host.name))
                ) AS distinct_hosts
            """
        cursor.execute(active_host_query)
        counts['active_host_count'] = cursor.fetchone()[0]

        # Active sessions
        now = 'SYSUTCDATETIME()' if sql_server else 'NOW()'
        cursor.execute(f"""
            SELECT COUNT(*) FROM django_session
            WHERE expire_date >= {now}
        """)
        active_sessions = cursor.fetchone()[0]

        session_join = 'django_session.session_key = main_usersessionmembership.session_id'
        if sql_server:
            left = 'CAST(django_session.session_key AS NVARCHAR(MAX))'
            right = 'CAST(main_usersessionmembership.session_id AS NVARCHAR(MAX))'
            session_join = f'{left} COLLATE Latin1_General_100_BIN2 = {right} COLLATE Latin1_General_100_BIN2'
            session_join += f' AND DATALENGTH({left}) = DATALENGTH({right})'
        cursor.execute(f"""
            SELECT COUNT(*)
            FROM main_usersessionmembership
            JOIN django_session ON {session_join}
            WHERE django_session.expire_date >= {now}
        """)
        active_user_sessions = cursor.fetchone()[0]

        counts['active_sessions'] = active_sessions
        counts['active_user_sessions'] = active_user_sessions
        counts['active_anonymous_sessions'] = active_sessions - active_user_sessions

        # Running and pending jobs
        running = (
            f'({_sql_server_equal("status", "running")} OR {_sql_server_equal("status", "waiting")})'
            if sql_server
            else "status IN ('running', 'waiting')"
        )
        cursor.execute(f"""
            SELECT COUNT(*) FROM main_unifiedjob
            WHERE {not_sync}
                AND {running}
        """)
        counts['running_jobs'] = cursor.fetchone()[0]

        pending = _sql_server_equal('status', 'pending') if sql_server else "status = 'pending'"
        cursor.execute(f"""
            SELECT COUNT(*) FROM main_unifiedjob
            WHERE {not_sync}
                AND {pending}
        """)
        counts['pending_jobs'] = cursor.fetchone()[0]

        # Database connections
        connection_query = """
            SELECT COUNT(*) FROM pg_stat_activity
            WHERE datname = current_database()
        """
        if sql_server:
            connection_query = """
                SELECT COUNT(*) FROM sys.dm_exec_connections AS connections
                JOIN sys.dm_exec_sessions AS sessions ON sessions.session_id = connections.session_id
                WHERE sessions.database_id = DB_ID() AND sessions.is_user_process = 1
                    AND connections.parent_connection_id IS NULL
            """
        cursor.execute(connection_query)
        counts['database_connections'] = cursor.fetchone()[0]

    return output.dict(counts)
