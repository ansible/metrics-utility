from datetime import date
from unittest.mock import MagicMock

import pandas as pd
import pytest

from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_jobhost_summary_usage import (
    DataframeJobhostSummaryUsage,
)
from metrics_utility.automation_controller_billing.extract.base import Base
from metrics_utility.metric_utils import DIRECT, INDIRECT


JOB_HOST_SUMMARY_HEADER = (
    'created,job_created,host_name,host_remote_id,changed,dark,failures,ok,skipped,ignored,rescued,job_remote_id,job_template_name,organization_name'
)


def _build_job_host_summary_batch(tmp_path, name, rows):
    """Read a job_host_summary CSV through the real extractor read path."""
    directory = tmp_path / name
    directory.mkdir()
    (directory / 'job_host_summary.csv').write_text(
        JOB_HOST_SUMMARY_HEADER + '\n' + '\n'.join(rows) + '\n',
        encoding='utf-8',
    )
    extractor = Base({'ship_path': str(tmp_path), 'optional_sheets': None})
    return extractor.build_data_batch(str(directory), 'job_host_summary')


def _jobhost_summary_engine(batches):
    extractor = MagicMock()
    extractor.iter_batches.return_value = iter(
        [
            {
                'job_host_summary': batch,
                'main_indirectmanagednodeaudit': pd.DataFrame(),
                'config': {'install_uuid': 'install-uuid'},
            }
            for batch in batches
        ]
    )
    return DataframeJobhostSummaryUsage(
        extractor=extractor,
        month=date(2026, 9, 1),
        extra_params={'since_date': date(2026, 9, 23), 'until_date': date(2026, 9, 23)},
    )


def test_indirect_hosts_are_grouped_by_hostname_and_organization():
    """Indirect rows share a host only within their organization."""
    direct_rows = pd.DataFrame(
        [
            {
                'created': '2026-09-23T12:00:00+00:00',
                'job_created': '2026-09-23T11:59:00+00:00',
                'host_name': 'direct-host',
                'changed': 0,
                'dark': 0,
                'failures': 0,
                'ok': 1,
                'skipped': 0,
                'ignored': 0,
                'rescued': 0,
                'job_remote_id': 99,
                'job_template_name': 'direct-node-test',
                'organization_name': 'Engineering',
            },
            {
                'created': '2026-09-23T12:01:00+00:00',
                'job_created': '2026-09-23T12:00:00+00:00',
                'host_name': 'direct-host',
                'changed': 0,
                'dark': 0,
                'failures': 0,
                'ok': 1,
                'skipped': 0,
                'ignored': 0,
                'rescued': 0,
                'job_remote_id': 99,
                'job_template_name': 'direct-node-test',
                'organization_name': 'Engineering',
            },
        ]
    )
    indirect_rows = pd.DataFrame(
        [
            {
                'created': '2026-09-23T12:00:00+00:00',
                'job_created': '2026-09-23T11:59:00+00:00',
                'host_name': hostname,
                'events': '[]',
                'task_runs': 1,
                'canonical_facts': '{}',
                'facts': '{}',
                'job_remote_id': job_remote_id,
                'job_template_name': 'indirect-node-test',
                'organization_name': organization_name,
            }
            for organization_name, hostname, job_remote_id in [
                ('Engineering', 'shared-host', 1),
                ('Engineering', 'shared-host', 1),
                ('Operations', 'shared-host', 1),
                ('Engineering', 'unique-host', 2),
            ]
        ]
    )
    extractor = MagicMock()
    extractor.iter_batches.return_value = iter(
        [
            {
                'job_host_summary': direct_rows,
                'main_indirectmanagednodeaudit': pd.DataFrame(),
                'config': {'install_uuid': 'install-uuid'},
            },
            {
                'job_host_summary': pd.DataFrame(),
                'main_indirectmanagednodeaudit': indirect_rows,
                'config': {'install_uuid': 'install-uuid'},
            },
        ]
    )
    dataframe = DataframeJobhostSummaryUsage(
        extractor=extractor,
        month=date(2026, 9, 1),
        extra_params={'since_date': date(2026, 9, 23), 'until_date': date(2026, 9, 23)},
    )

    result = dataframe.build_dataframe()

    indirect = result[result['managed_node_type'] == INDIRECT]
    direct = result[result['managed_node_type'] == DIRECT]

    assert len(indirect) == 3
    assert set(zip(indirect['organization_name'], indirect['host_name'])) == {
        ('Engineering', 'shared-host'),
        ('Engineering', 'unique-host'),
        ('Operations', 'shared-host'),
    }
    assert (
        indirect.loc[
            (indirect['organization_name'] == 'Engineering') & (indirect['host_name'] == 'shared-host'),
            'host_runs',
        ].item()
        == 2
    )

    assert len(direct) == 1
    assert direct.iloc[0]['host_name'] == 'direct-host'
    assert direct.iloc[0]['host_runs'] == 2
    assert direct.iloc[0]['task_runs'] == 2


def test_numeric_looking_text_keys_merge_across_batches(tmp_path):
    """Numeric-looking text keys must merge when another batch has text values."""
    batch_a = _build_job_host_summary_batch(
        tmp_path,
        'batch_a',
        [
            # Blank host_remote_id must stay null rather than becoming float64.
            '2026-09-23T12:00:00+00:00,2026-09-23T11:59:00+00:00,001,,0,0,0,1,0,0,0,42,001,001',
        ],
    )
    batch_b = _build_job_host_summary_batch(
        tmp_path,
        'batch_b',
        [
            '2026-09-23T12:01:00+00:00,2026-09-23T11:59:00+00:00,001,7,0,0,0,1,0,0,0,42,001,001',
            '2026-09-23T12:02:00+00:00,2026-09-23T11:59:00+00:00,server-a,8,0,0,0,1,0,0,0,42,server-template,server-org',
        ],
    )

    result = _jobhost_summary_engine([batch_a, batch_b]).build_dataframe()

    assert len(result) == 2
    row = result[result['host_name'] == '001'].iloc[0]
    assert row['organization_name'] == '001'
    assert row['job_template_name'] == '001'
    assert row['host_runs'] == 2
    assert row['task_runs'] == 2
    assert set(result['host_name']) == {'001', 'server-a'}

    # The blank nullable ID stayed null in one batch without breaking the merge.
    assert batch_a['host_remote_id'].dtype == pd.Int64Dtype()
    assert batch_a['host_remote_id'].isna().all()
    assert batch_b['host_remote_id'].tolist() == [7, 8]


COUNTER_COLUMNS = ['dark', 'failures', 'ok', 'skipped', 'ignored', 'rescued']


def _direct_row(**overrides):
    row = {
        'created': '2026-09-23T12:00:00+00:00',
        'job_created': '2026-09-23T11:59:00+00:00',
        'host_name': 'direct-host',
        'changed': 0,
        'dark': 0,
        'failures': 0,
        'ok': 2,
        'skipped': 1,
        'ignored': 0,
        'rescued': 0,
        'job_remote_id': 99,
        'job_template_name': 'direct-node-test',
        'organization_name': 'Engineering',
    }
    row.update(overrides)
    return row


def _build_direct_usage(rows):
    extractor = MagicMock()
    extractor.iter_batches.return_value = iter(
        [
            {
                'job_host_summary': pd.DataFrame(rows),
                'main_indirectmanagednodeaudit': pd.DataFrame(),
                'config': {'install_uuid': 'install-uuid'},
            }
        ]
    )
    dataframe = DataframeJobhostSummaryUsage(
        extractor=extractor,
        month=date(2026, 9, 1),
        extra_params={'since_date': date(2026, 9, 23), 'until_date': date(2026, 9, 23)},
    )
    return dataframe.build_dataframe()


@pytest.mark.parametrize(
    ('counter', 'expected_task_runs'),
    [
        ('dark', 3),
        ('failures', 3),
        ('ok', 1),
        ('skipped', 2),
        ('ignored', 3),
        ('rescued', 3),
    ],
)
def test_direct_host_with_nan_counter_counts_it_as_zero(counter, expected_task_runs):
    """An empty counter cell must not drop the host or change task_runs."""
    result = _build_direct_usage([_direct_row(**{counter: float('nan')})])

    assert len(result) == 1
    assert result.iloc[0]['host_name'] == 'direct-host'
    assert result.iloc[0]['host_runs'] == 1
    assert result.iloc[0]['task_runs'] == expected_task_runs


def test_direct_host_with_all_nan_counters_is_dropped():
    """When every counter is empty, reachable_task_runs is 0 and the host stays filtered out."""
    result = _build_direct_usage([_direct_row(**{counter: float('nan') for counter in COUNTER_COLUMNS})])

    assert result.empty


def test_direct_host_with_nan_dark_counter_casts_task_runs_to_int():
    """A missing dark counter must not leave NaN task_runs for the later int cast."""
    result = _build_direct_usage([_direct_row(dark=float('nan'))])

    assert len(result) == 1
    assert result.iloc[0]['task_runs'] == 3
    assert pd.api.types.is_integer_dtype(result['task_runs'])
