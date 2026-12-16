"""Collectors for host inventory data from the Controller database."""

import json
import re

from ..util import CollectionOutput, DataframeOutput, collector, date_where, host_functions_available
from .host_variables import extract_host_variables


_FACT_FIELDS = (
    'ansible_virtualization_type',
    'ansible_virtualization_role',
    'ansible_system_vendor',
    'ansible_product_name',
    'ansible_architecture',
    'ansible_processor',
    'ansible_form_factor',
    'ansible_bios_vendor',
    'ansible_bios_version',
    'ansible_board_serial',
)


def _jsonb_object(values):
    """Render an object in the key order and text shape used by PostgreSQL JSONB."""
    keys = sorted(values, key=lambda key: (len(key.encode('utf-8')), key.encode('utf-8')))
    return json.dumps({key: values[key] for key in keys}, ensure_ascii=False)


def _map_host_row(row):
    """Extract only public host values before producing collector output."""
    variables = extract_host_variables(row['_host_variables'], ('ansible_host', 'ansible_port', 'ansible_connection'))
    facts = extract_host_variables(row['_ansible_facts'], ('ansible_product_serial', 'ansible_machine_id', *_FACT_FIELDS))
    port = variables['ansible_port']
    if port is not None and re.fullmatch(r'[0-9]+', port):
        # PostgreSQL casts matching ports to a signed 32-bit integer.
        normalized = port.lstrip('0') or '0'
        if len(normalized) > 10 or (len(normalized) == 10 and normalized > '2147483647'):
            raise OverflowError('ansible_port is out of range for integer')
        port = int(normalized)
    else:
        port = None
    row['ansible_host_variable'] = variables['ansible_host']
    row['canonical_facts'] = _jsonb_object(
        {
            'ansible_product_serial': facts['ansible_product_serial'],
            'ansible_machine_id': facts['ansible_machine_id'],
            'ansible_host': variables['ansible_host'],
            'host_name': row['host_name'],
            'ansible_port': port,
        }
    )
    row['facts'] = _jsonb_object(
        {
            'ansible_connection_variable': variables['ansible_connection'],
            **{field: facts[field] for field in _FACT_FIELDS},
        }
    )
    return row


def _microsoft_main_host_query(where):
    """Build a read-only host query without PostgreSQL-specific syntax."""
    return f"""
        SELECT
            main_host.name AS host_name,
            main_host.id AS host_id,
            main_inventory.id AS inventory_remote_id,
            main_inventory.name AS inventory_name,
            main_organization.id AS organization_remote_id,
            main_organization.name AS organization_name,
            main_unifiedjob.created AS last_automation,
            main_hostmetric.first_automation,
            NULL AS ansible_host_variable,
            NULL AS canonical_facts,
            NULL AS facts,
            main_host.variables AS _host_variables,
            main_host.ansible_facts AS _ansible_facts
        FROM main_host
        LEFT JOIN main_inventory ON main_inventory.id = main_host.inventory_id
        LEFT JOIN main_organization ON main_organization.id = main_inventory.organization_id
        -- BIN2 distinguishes case and accents; DATALENGTH distinguishes trailing spaces.
        LEFT JOIN main_hostmetric
            ON CAST(main_hostmetric.hostname AS NVARCHAR(MAX)) COLLATE Latin1_General_100_BIN2
                = CAST(main_host.name AS NVARCHAR(MAX)) COLLATE Latin1_General_100_BIN2
            AND DATALENGTH(CAST(main_hostmetric.hostname AS NVARCHAR(MAX)))
                = DATALENGTH(CAST(main_host.name AS NVARCHAR(MAX)))
        LEFT JOIN main_jobhostsummary AS latest_job_host_summary
            ON latest_job_host_summary.id = (
                SELECT MAX(summary.id) FROM main_jobhostsummary AS summary
                WHERE summary.host_id = main_host.id
            )
        LEFT JOIN main_unifiedjob ON main_unifiedjob.id = latest_job_host_summary.job_id
        WHERE {where}
        ORDER BY main_host.id ASC
    """


def _collect_microsoft(db, output, where):
    """Collect host data while excluding raw variables and facts from output."""
    return output.sql_mapped(db, _microsoft_main_host_query(where), _map_host_row, private_columns=('_host_variables', '_ansible_facts'))


def _postgres_host_fallback_query(where):
    """Select only public facts and transient variables using the original joins."""
    fact_fields = ',\n'.join(f"'{field}', main_host.ansible_facts->>'{field}'::TEXT" for field in _FACT_FIELDS)
    return f"""
        SELECT
            main_host.name AS host_name,
            main_host.id AS host_id,
            main_inventory.id AS inventory_remote_id,
            main_inventory.name AS inventory_name,
            main_organization.id AS organization_remote_id,
            main_organization.name AS organization_name,
            main_unifiedjob.created AS last_automation,
            main_hostmetric.first_automation,
            NULL AS ansible_host_variable,
            jsonb_build_object(
                'ansible_product_serial', main_host.ansible_facts->>'ansible_product_serial'::TEXT,
                'ansible_machine_id', main_host.ansible_facts->>'ansible_machine_id'::TEXT,
                'ansible_host', NULL, 'host_name', main_host.name, 'ansible_port', NULL
            ) AS canonical_facts,
            jsonb_build_object('ansible_connection_variable', NULL, {fact_fields}) AS facts,
            main_host.variables AS _host_variables
        FROM main_host
        LEFT JOIN main_inventory ON main_inventory.id = main_host.inventory_id
        LEFT JOIN main_organization ON main_organization.id = main_inventory.organization_id
        LEFT JOIN main_hostmetric ON main_hostmetric.hostname = main_host.name
        LEFT JOIN LATERAL (
            SELECT main_jobhostsummary.job_id
            FROM main_jobhostsummary
            WHERE main_jobhostsummary.host_id = main_host.id
            ORDER BY main_jobhostsummary.id DESC
            LIMIT 1
        ) AS latest_job_host_summary ON TRUE
        LEFT JOIN main_unifiedjob ON main_unifiedjob.id = latest_job_host_summary.job_id
        WHERE {where}
        ORDER BY main_host.id ASC
    """


def _map_postgres_host_row(row, *, csv_output):
    """Insert selected variables into SQL-built facts, preserving JSONB loading."""
    variables = extract_host_variables(row['_host_variables'], ('ansible_host', 'ansible_port', 'ansible_connection'))
    port = variables['ansible_port']
    if port is not None and re.fullmatch(r'[0-9]+', port):
        normalized = port.lstrip('0') or '0'
        if len(normalized) > 10 or (len(normalized) == 10 and normalized > '2147483647'):
            raise OverflowError('ansible_port is out of range for integer')
        port = int(normalized)
    else:
        port = None
    row['ansible_host_variable'] = variables['ansible_host']
    for column in ('canonical_facts', 'facts'):
        original = row[column]
        values = json.loads(original) if isinstance(original, str) else dict(original)
        if column == 'canonical_facts':
            values.update(ansible_host=variables['ansible_host'], ansible_port=port)
        else:
            values['ansible_connection_variable'] = variables['ansible_connection']
        row[column] = _jsonb_object(values) if csv_output or isinstance(original, str) else values
    return row


def _collect_postgres(db, output, where):
    if host_functions_available(db):
        return output.sql(db, _main_host_query(where))
    return output.sql_mapped(
        db,
        _postgres_host_fallback_query(where),
        lambda row: _map_postgres_host_row(row, csv_output=isinstance(output, CollectionOutput)),
        private_columns=('_host_variables',),
    )


def _main_host_query(where):
    """Build the host inventory SQL query with the given WHERE clause.

    Args:
        where: SQL WHERE clause fragment (already validated as safe).

    Returns:
        Complete SQL query string selecting host inventory fields.
    """
    return f"""
        SELECT
            main_host.name as host_name,
            main_host.id AS host_id,
            main_inventory.id AS inventory_remote_id,
            main_inventory.name AS inventory_name,
            main_organization.id AS organization_remote_id,
            main_organization.name AS organization_name,
            main_unifiedjob.created AS last_automation,
            main_hostmetric.first_automation,

            CASE
                WHEN (metrics_utility_is_valid_json(main_host.variables))
                THEN main_host.variables::jsonb->>'ansible_host'
                ELSE metrics_utility_parse_yaml_field(main_host.variables, 'ansible_host' )
            END AS ansible_host_variable,

            jsonb_build_object(
                'ansible_product_serial', main_host.ansible_facts->>'ansible_product_serial'::TEXT,
                'ansible_machine_id', main_host.ansible_facts->>'ansible_machine_id'::TEXT,
                'ansible_host',
                CASE
                    WHEN (metrics_utility_is_valid_json(main_host.variables))
                    THEN main_host.variables::jsonb->>'ansible_host'
                    ELSE metrics_utility_parse_yaml_field(main_host.variables, 'ansible_host' )
                END,
                'host_name', main_host.name,
                'ansible_port',
                CASE
                    WHEN (
                        CASE
                            WHEN (metrics_utility_is_valid_json(main_host.variables))
                            THEN main_host.variables::jsonb->>'ansible_port'
                            ELSE metrics_utility_parse_yaml_field(main_host.variables, 'ansible_port' )
                        END
                    ) ~ '^[0-9]+$'
                    THEN (
                        CASE
                            WHEN (metrics_utility_is_valid_json(main_host.variables))
                            THEN main_host.variables::jsonb->>'ansible_port'
                            ELSE metrics_utility_parse_yaml_field(main_host.variables, 'ansible_port' )
                        END
                    )::INTEGER
                    ELSE NULL
                END
            ) AS canonical_facts,

            jsonb_build_object(
                'ansible_connection_variable',
                CASE
                    WHEN (metrics_utility_is_valid_json(main_host.variables))
                    THEN main_host.variables::jsonb->>'ansible_connection'
                    ELSE metrics_utility_parse_yaml_field(main_host.variables, 'ansible_connection' )
                END,
                'ansible_virtualization_type',
                main_host.ansible_facts->>'ansible_virtualization_type'::TEXT,
                'ansible_virtualization_role',
                main_host.ansible_facts->>'ansible_virtualization_role'::TEXT,
                'ansible_system_vendor',
                main_host.ansible_facts->>'ansible_system_vendor'::TEXT,
                'ansible_product_name',
                main_host.ansible_facts->>'ansible_product_name'::TEXT,
                'ansible_architecture',
                main_host.ansible_facts->>'ansible_architecture'::TEXT,
                'ansible_processor',
                main_host.ansible_facts->>'ansible_processor'::TEXT,
                'ansible_form_factor',
                main_host.ansible_facts->>'ansible_form_factor'::TEXT,
                'ansible_bios_vendor',
                main_host.ansible_facts->>'ansible_bios_vendor'::TEXT,
                'ansible_bios_version',
                main_host.ansible_facts->>'ansible_bios_version'::TEXT,
                'ansible_board_serial',
                main_host.ansible_facts->>'ansible_board_serial'::TEXT
            ) AS facts

        FROM main_host
        LEFT JOIN main_inventory ON main_inventory.id = main_host.inventory_id
        LEFT JOIN main_organization ON main_organization.id = main_inventory.organization_id
        LEFT JOIN main_hostmetric ON main_hostmetric.hostname = main_host.name
        LEFT JOIN LATERAL (
            SELECT main_jobhostsummary.job_id
            FROM main_jobhostsummary
            WHERE main_jobhostsummary.host_id = main_host.id
            ORDER BY main_jobhostsummary.id DESC
            LIMIT 1
        ) AS latest_job_host_summary ON TRUE
        LEFT JOIN main_unifiedjob ON main_unifiedjob.id = latest_job_host_summary.job_id
        WHERE {where}
        ORDER BY main_host.id ASC
    """


@collector
def main_host(*, db=None, output=DataframeOutput()):
    """Collect all currently-enabled hosts from the Controller inventory (snapshot).

    Args:
        db: Django database connection.
        output: Output adapter (defaults to :class:`~..util.DataframeOutput`).

    Returns:
        pandas DataFrame with host fields, or list of CSV paths.
    """
    if getattr(db, 'vendor', None) == 'microsoft':
        return _collect_microsoft(db, output, 'main_host.enabled = 1')

    return _collect_postgres(db, output, "enabled='t'")


@collector
def main_host_daily(*, db=None, since=None, until=None, output=DataframeOutput()):
    """Collect enabled hosts created or modified within the given time window.

    Args:
        db: Django database connection.
        since: Inclusive start datetime.
        until: Exclusive end datetime (prefer passing None to avoid skipping recently
            modified hosts).
        output: Output adapter (defaults to :class:`~..util.DataframeOutput`).

    Returns:
        pandas DataFrame with host fields, or list of CSV paths.
    """
    # prefer running with until=None, to not skip hosts that keep being modified

    vendor = getattr(db, 'vendor', None)
    if vendor == 'microsoft':
        where = f"""
            main_host.enabled = 1
            AND ({date_where('main_host.created', since, until, vendor=vendor)}
            OR {date_where('main_host.modified', since, until, vendor=vendor)})
        """
        return _collect_microsoft(db, output, where)

    where = f"""
        enabled='t'
        AND ({date_where('main_host.created', since, until)}
        OR {date_where('main_host.modified', since, until)})
    """
    return _collect_postgres(db, output, where)
