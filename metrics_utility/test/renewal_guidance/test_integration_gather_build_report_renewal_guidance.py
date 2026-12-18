from datetime import UTC, datetime, timedelta

import openpyxl
import pytest

from conftest import validate_cell, validate_sheet_columns, validate_sheet_tab_names
from dateutil.relativedelta import relativedelta
from django.db import connection, transaction

from metrics_utility.test.util import run_build_int


# Get current date and time
now = datetime.now()
diff_months = 2000

# Extract current date components with leading zeros
current_month = f'{now.month:02}'
current_day = f'{now.day:02}'
current_year = str(now.year)

start = now - relativedelta(months=diff_months)

# Extract start date components with leading zeros
start_year = str(start.year)
start_month = f'{start.month:02}'
start_day = f'{start.day:02}'


env_vars = {
    'METRICS_UTILITY_SHIP_PATH': './metrics_utility/test/test_data',
    'METRICS_UTILITY_SHIP_TARGET': 'controller_db',
    'METRICS_UTILITY_REPORT_TYPE': 'RENEWAL_GUIDANCE',
}

file_path = (
    f'./metrics_utility/test/test_data/reports/{current_year}/{current_month}/'
    f'RENEWAL_GUIDANCE-{start_year}-{start_month}-{start_day}--{current_year}-{current_month}-{current_day}.xlsx'
)


def convert_datetime_strings(obj, fmt='%Y-%m-%d %H:%M:%S'):
    """
    Recursively traverses a nested structure and converts any string matching
    the datetime format into a datetime.datetime object.
    """
    if isinstance(obj, dict):
        return {k: convert_datetime_strings(v, fmt) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [convert_datetime_strings(item, fmt) for item in obj]
    elif isinstance(obj, str):
        try:
            return datetime.strptime(obj, fmt)
        except ValueError:
            return obj  # Not a datetime string
    else:
        return obj  # Return other types as-is


expected_sheets = {
    'Managed nodes': [
        {
            'Host name': [
                'default_host_hostmetric_1_2025-06-13',
                'default_host_hostmetric_3_2025-06-13',
                'default_host_hostmetric_4_2025-06-13',
                'default_host_hostmetric_7_2025-06-13',
                'default_host_hostmetric_9_2025-06-13',
            ]
        },
        {
            'First\nautomation': [
                '2025-06-01 08:00:00',
                '2025-06-03 12:00:00',
                '2025-06-02 07:30:00',
                '2025-06-04 10:30:00',
                '2025-06-05 08:30:00',
            ]
        },
        {
            'Last\nautomation': [
                '2025-06-10 14:30:00',
                '2025-06-11 13:45:00',
                '2025-06-09 15:30:00',
                '2025-06-10 12:30:00',
                '2025-06-10 16:00:00',
            ]
        },
        {
            'Number of\nAutomations': [
                12,
                7,
                10,
                8,
                9,
            ]
        },
        {
            'Number of days\nbetween first_automation\nand last_automation': [
                9,
                8,
                7,
                6,
                5,
            ]
        },
        {
            'Number of\nDeletions': [
                0,
                0,
                0,
                0,
                0,
            ]
        },
        {
            'Last\ndeleted': [
                None,
                None,
                None,
                None,
                None,
            ]
        },
        {
            'HostMetric\nrecord count': [
                1,
                1,
                1,
                1,
                1,
            ]
        },
        {
            'HostMetric active\nrecord count': [
                1,
                1,
                1,
                1,
                1,
            ]
        },
        {
            'HostMetric deleted\nrecord count': [
                0,
                0,
                0,
                0,
                0,
            ]
        },
        {
            'Host names': [
                'default_host_hostmetric_1_2025-06-13',
                'default_host_hostmetric_3_2025-06-13',
                'default_host_hostmetric_4_2025-06-13',
                'default_host_hostmetric_7_2025-06-13',
                'default_host_hostmetric_9_2025-06-13',
            ]
        },
        {
            'Variables ansible_host': [
                None,
                None,
                None,
                None,
                None,
            ]
        },
        {
            'Serial Numbers': [
                None,
                None,
                None,
                None,
                None,
            ]
        },
        {
            'Machine UUIDs': [
                None,
                None,
                None,
                None,
                None,
            ]
        },
    ],
    'Deleted Managed nodes': [
        {
            'Host name': [
                'default_host_hostmetric_2_2025-06-13',
                'default_host_hostmetric_5_2025-06-13',
                'default_host_hostmetric_6_2025-06-13',
                'default_host_hostmetric_8_2025-06-13',
            ]
        },
        {
            'First\nautomation': [
                '2025-06-28 09:15:00',
                '2025-06-30 10:00:00',
                '2025-06-01 06:45:00',
                '2025-06-29 09:45:00',
            ]
        },
        {
            'Last\nautomation': [
                '2025-06-12 16:00:00',
                '2025-06-08 11:00:00',
                '2025-06-06 13:15:00',
                '2025-06-07 14:00:00',
            ]
        },
        {
            'Number of\nAutomations': [
                5,
                3,
                6,
                4,
            ]
        },
        {
            'Number of days\nbetween first_automation\nand last_automation': [
                0,
                0,
                5,
                0,
            ]
        },
        {
            'Number of\nDeletions': [
                1,
                2,
                1,
                1,
            ]
        },
        {
            'Last\ndeleted': [
                '2025-06-20 10:00:00',
                '2025-06-15 12:00:00',
                None,
                '2025-06-13 09:30:00',
            ]
        },
        {
            'HostMetric\nrecord count': [
                1,
                1,
                1,
                1,
            ]
        },
        {
            'HostMetric active\nrecord count': [
                0,
                0,
                0,
                0,
            ]
        },
        {
            'HostMetric deleted\nrecord count': [
                1,
                1,
                1,
                1,
            ]
        },
        {
            'Host names': [
                'default_host_hostmetric_2_2025-06-13',
                'default_host_hostmetric_5_2025-06-13',
                'default_host_hostmetric_6_2025-06-13',
                'default_host_hostmetric_8_2025-06-13',
            ]
        },
        {
            'Variables ansible_host': [
                None,
                None,
                None,
                None,
            ]
        },
        {
            'Serial Numbers': [
                None,
                None,
                None,
                None,
            ]
        },
        {
            'Machine UUIDs': [
                None,
                None,
                None,
                None,
            ]
        },
    ],
}


expected_sheets = convert_datetime_strings(expected_sheets)


@pytest.mark.parametrize(
    'cleanup',
    [
        file_path,
    ],
    indirect=True,
)
@pytest.mark.filterwarnings('ignore::ResourceWarning')
def test_import(cleanup):
    """Build xlsx report using build command and test its contents."""

    run_build_int(
        env_vars,
        {
            'since': f'{diff_months}mo',
            'force': True,
        },
    )
    validate_sheet_columns(file_path, expected_sheets, 6)

    validate_sheet_tab_names(file_path, expected_sheets, ['Usage Reporting'])

    wb = openpyxl.load_workbook(file_path)
    try:
        sh = 'Usage Reporting'
        validate_cell(wb, sh, 'A1', 'Renewal guidance')
        validate_cell(wb, sh, 'A2', 'Report Period (YYYY-MM-DD, YYYY-MM-DD)')
        validate_cell(wb, sh, 'A3', 'Description')
        validate_cell(wb, sh, 'A4', 'Automated hosts')
        validate_cell(wb, sh, 'A5', 'Deleted Automated hosts')

        validate_cell(wb, sh, 'B1', None)
        validate_cell(wb, sh, 'B2', f'{start_year}-{start_month}-{start_day}, {current_year}-{current_month}-{current_day}')
        validate_cell(wb, sh, 'B3', 'Quantity')
        validate_cell(wb, sh, 'B4', 5)
        validate_cell(wb, sh, 'B5', 4)

        validate_cell(wb, sh, 'D1', now.strftime('Updated: %b %d, %Y'))

    finally:
        wb.close()


@pytest.mark.parametrize(
    'since,days_ago,expected_total,expected_peak,expected_upper',
    [('120days', 46, 2, 1, 2), ('120days', 85, 2, 2, 2), ('7days', 46, 1, 1, 1)],
)
def test_ephemeral_peak_from_controller_metrics(tmp_path, since, days_ago, expected_total, expected_peak, expected_upper):
    """Exercise inventory fan-out, a gap between rebuilds, and a deleted local target through XLSX."""
    today = datetime.now(UTC).date()
    first, middle, last = (today - timedelta(days=n) for n in (91, days_ago, 1))
    # Shadow only the collector's source tables on this connection, never the shared fixtures.
    with transaction.atomic(), connection.cursor() as cursor:
        cursor.execute('CREATE TEMP TABLE main_hostmetric ON COMMIT DROP AS SELECT * FROM public.main_hostmetric WITH NO DATA')
        cursor.execute('CREATE TEMP TABLE main_host ON COMMIT DROP AS SELECT * FROM public.main_host WITH NO DATA')
        cursor.executemany(
            'INSERT INTO main_hostmetric (id, hostname, first_automation, last_automation, automated_counter, deleted_counter, deleted) '
            'VALUES (%s,%s,%s,%s,%s,%s,%s)',
            [(1, 'recycled', first, last, 3, 2, False), (2, 'middle', middle, middle, 1, 1, True), (3, 'stable', first, last, 8, 1, False)],
        )
        cursor.executemany(
            'INSERT INTO main_host (id, inventory_id, name, variables, ansible_facts) VALUES (%s,%s,%s,%s,%s)',
            [
                (i, i, name, variables, '{"ansible_machine_id":"ee"}')
                for i, (name, variables) in enumerate(
                    [
                        ('recycled', "ansible_connection: 'local'\nansible_host: localhost"),
                        ('middle', "ansible_connection: 'ansible.builtin.local'\nansible_host: localhost"),
                        ('stable', "ansible_connection: 'ansible.legacy.local'\nansible_host: localhost"),
                        ('stable', '{"ansible_connection":"local","ansible_host":"localhost"}'),
                    ],
                    start=1,
                )
            ],
        )
        run_build_int({**env_vars, 'METRICS_UTILITY_SHIP_PATH': str(tmp_path)}, {'since': since, 'ephemeral': '30days', 'force': True})

    wb = openpyxl.load_workbook(next(tmp_path.rglob('*.xlsx')), read_only=True)
    try:
        summary = {row[0]: row[1] for row in wb['Usage Reporting'].values}
        assert summary['Automated hosts'] == 1
        assert summary['Ephemeral automated hosts total'] == expected_total
        assert summary['Peak ephemeral hosts in a window\n(observed automation dates)'] == expected_peak
        assert summary['Peak ephemeral hosts in a window\n(upper estimate from lifecycle spans)'] == expected_upper
        assert summary['Merge-suspect host records\n(may hide distinct ephemeral hosts)'] == 0
        stable = next(row for row in wb['Managed nodes'].values if row[0] == 'stable')
        assert stable[3:6] == (8, 90, 1)
        details = {row[0]: row[-2:] for row in wb['Managed nodes ephemeral'].values}
        assert details['recycled'] == (True, False)
        assert ('middle' in details) == (expected_total == 2)
        if since == '7days':
            windows = list(wb['Managed nodes ephemeral usage'].values)
            assert len(windows) == 2  # header and one partial window
            assert windows[1][2:4] == (1, 1)
    finally:
        wb.close()
