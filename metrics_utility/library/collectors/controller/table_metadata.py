from ..util import DataframeOutput, collector


@collector
def table_metadata(*, db=None, output=DataframeOutput()):
    """
    Collect row count and size information for main_jobevent (partitioned), main_unifiedjob (regular), and main_jobhostsummary (regular) tables.
    """
    query = """
        -- Partitioned table: sum n_live_tup from all partitions
        SELECT
            'public'::text AS schemaname,
            'main_jobevent'::text AS tablename,
            COALESCE(SUM(st.n_live_tup), 0)::BIGINT AS estimated_row_count,
            COALESCE(SUM(pg_total_relation_size(p.oid)), 0)::BIGINT AS total_size_bytes,
            COALESCE(SUM(pg_relation_size(p.oid)), 0)::BIGINT AS table_size_bytes,
            COALESCE(SUM(pg_indexes_size(p.oid)), 0)::BIGINT AS indexes_size_bytes
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'public'
        LEFT JOIN pg_inherits inh ON inh.inhparent = c.oid
        LEFT JOIN pg_class p ON p.oid = inh.inhrelid AND p.relkind = 'r'
        LEFT JOIN pg_stat_user_tables st ON st.relid = p.oid
        WHERE c.relname = 'main_jobevent'
          AND c.relkind = 'p'
        GROUP BY c.oid, c.relname
        --
        UNION ALL
        --
        -- Regular table: n_live_tup from pg_stat_user_tables
        SELECT
            'public'::text AS schemaname,
            'main_unifiedjob'::text AS tablename,
            COALESCE(st.n_live_tup, 0)::BIGINT AS estimated_row_count,
            pg_total_relation_size(c.oid)::BIGINT AS total_size_bytes,
            pg_relation_size(c.oid)::BIGINT AS table_size_bytes,
            pg_indexes_size(c.oid)::BIGINT AS indexes_size_bytes
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'public'
        LEFT JOIN pg_stat_user_tables st ON st.relid = c.oid
        WHERE c.relname = 'main_unifiedjob'
          AND c.relkind = 'r'
        --
        UNION ALL
        --
        -- Regular table: n_live_tup from pg_stat_user_tables
        SELECT
            'public'::text AS schemaname,
            'main_jobhostsummary'::text AS tablename,
            COALESCE(st.n_live_tup, 0)::BIGINT AS estimated_row_count,
            pg_total_relation_size(c.oid)::BIGINT AS total_size_bytes,
            pg_relation_size(c.oid)::BIGINT AS table_size_bytes,
            pg_indexes_size(c.oid)::BIGINT AS indexes_size_bytes
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'public'
        LEFT JOIN pg_stat_user_tables st ON st.relid = c.oid
        WHERE c.relname = 'main_jobhostsummary'
          AND c.relkind = 'r'
    """

    if getattr(db, 'vendor', None) == 'microsoft':
        # Use catalog views visible to a table reader, without server-wide
        # performance-state permissions. Allocation pages are reserved bytes.
        query = """
            WITH row_counts AS (
                SELECT object_id, SUM(CONVERT(bigint, rows)) AS estimated_row_count
                FROM sys.partitions
                WHERE index_id IN (0, 1)
                GROUP BY object_id
            ), size_counts AS (
                SELECT p.object_id,
                    SUM(CONVERT(bigint, a.total_pages)) * 8192 AS total_size_bytes,
                    SUM(CASE WHEN p.index_id IN (0, 1) THEN CONVERT(bigint, a.total_pages) ELSE 0 END) * 8192 AS table_size_bytes,
                    SUM(CASE WHEN p.index_id > 1 THEN CONVERT(bigint, a.total_pages) ELSE 0 END) * 8192 AS indexes_size_bytes
                FROM sys.partitions p
                LEFT JOIN sys.allocation_units a ON
                    (a.type IN (1, 3) AND a.container_id = p.hobt_id)
                    OR (a.type = 2 AND a.container_id = p.partition_id)
                GROUP BY p.object_id
            )
            SELECT SCHEMA_NAME(t.schema_id) AS schemaname, t.name AS tablename,
                COALESCE(r.estimated_row_count, 0) AS estimated_row_count,
                COALESCE(s.total_size_bytes, 0) AS total_size_bytes,
                COALESCE(s.table_size_bytes, 0) AS table_size_bytes,
                COALESCE(s.indexes_size_bytes, 0) AS indexes_size_bytes
            FROM sys.tables t
            LEFT JOIN row_counts r ON r.object_id = t.object_id
            LEFT JOIN size_counts s ON s.object_id = t.object_id
            WHERE SCHEMA_NAME(t.schema_id) = 'dbo'
                AND t.name IN ('main_jobevent', 'main_unifiedjob', 'main_jobhostsummary')
            ORDER BY CASE t.name WHEN 'main_jobevent' THEN 0 WHEN 'main_unifiedjob' THEN 1 ELSE 2 END
        """

    return output.sql(db, query)
