"""Equivalence tests for the experimental accumulate merge strategy."""

import copy
import datetime

from unittest.mock import MagicMock

import pandas as pd

from metrics_utility.automation_controller_billing.dataframe_engine.base import Base
from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_content_usage import DataframeContentUsage
from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_inventory_scope import DataframeInventoryScope
from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_jobhost_summary_usage import (
    DataframeJobhostSummaryUsage,
)
from metrics_utility.automation_controller_billing.dataframe_engine.factory import Factory


def assert_frame_equal_order_enforcing(left, right, **kwargs):
    """Compare values after sorting by index, then assert exact index/row order.

    Only the index is sorted, so data columns holding sets/lists/dicts are
    compared in place rather than sorted.
    """
    pd.testing.assert_frame_equal(left.sort_index(), right.sort_index(), **kwargs)
    pd.testing.assert_index_equal(left.index, right.index, exact=True)


class AllOperationsBase(Base):
    @staticmethod
    def unique_index_columns():
        return ['host_name']

    @staticmethod
    def data_columns():
        return ['total', 'minimum', 'maximum', 'tags', 'facts']

    @staticmethod
    def cast_types():
        return {'total': int, 'minimum': int, 'maximum': int}

    @staticmethod
    def operations():
        return {
            'minimum': 'min',
            'maximum': 'max',
            'tags': 'combine_set',
            'facts': 'combine_json_values',
        }


def _operations_batches():
    return [
        pd.DataFrame(
            [
                {
                    'host_name': 'host-a',
                    'total': 1,
                    'minimum': 5,
                    'maximum': 10,
                    'tags': {'web', 'prod'},
                    'facts': {'cpu': {'x86'}, 'nested': {'rack': 1}},
                },
                {
                    'host_name': 'host-b',
                    'total': 2,
                    'minimum': 6,
                    'maximum': 20,
                    'tags': ['db'],
                    'facts': {'cpu': {'arm'}},
                },
            ]
        ).set_index('host_name'),
        pd.DataFrame(
            [
                {
                    'host_name': 'host-a',
                    'total': 10,
                    'minimum': 3,
                    'maximum': 30,
                    'tags': ['web', 'canary'],
                    'facts': {'cpu': {'arm'}, 'nested': {'rack': [1, 2]}},
                },
                {
                    'host_name': 'host-c',
                    'total': 4,
                    'minimum': 7,
                    'maximum': 40,
                    'tags': {'edge'},
                    'facts': {'cpu': {'ppc'}},
                },
            ]
        ).set_index('host_name'),
        pd.DataFrame(
            [
                {
                    'host_name': 'host-a',
                    'total': 100,
                    'minimum': 4,
                    'maximum': 5,
                    'tags': ['prod'],
                    'facts': {'cpu': {'x86'}, 'os': {'linux'}},
                },
                {
                    'host_name': 'host-b',
                    'total': 8,
                    'minimum': 2,
                    'maximum': 25,
                    'tags': ['db', 'replica'],
                    'facts': {'cpu': {'arm'}, 'os': {'linux'}},
                },
                {
                    'host_name': 'host-c',
                    'total': 16,
                    'minimum': 9,
                    'maximum': 15,
                    'tags': ['edge', 'prod'],
                    'facts': {'cpu': {'ppc'}, 'nested': {'rack': 2}},
                },
            ]
        ).set_index('host_name'),
    ]


def _run_operations(batches, strategy, engine_class=AllOperationsBase):
    engine = engine_class(
        extractor=None,
        month=datetime.date(2026, 1, 1),
        extra_params={'merge_strategy': strategy},
    )
    rollup = None
    for batch in batches:
        rollup = engine.merge(rollup, batch)
    return engine.finalize_merge(rollup)


def test_accumulate_matches_per_batch_for_every_operation():
    batches = _operations_batches()

    per_batch = _run_operations(batches, 'per_batch')
    accumulate = _run_operations(batches, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)


def test_accumulate_matches_per_batch_when_later_batch_sorts_first():
    batches = [
        pd.DataFrame(
            [
                {
                    'host_name': 'host-b',
                    'total': 2,
                    'minimum': 6,
                    'maximum': 20,
                    'tags': ['db'],
                    'facts': {'cpu': {'arm'}},
                },
            ]
        ).set_index('host_name'),
        pd.DataFrame(
            [
                {
                    'host_name': 'host-a',
                    'total': 1,
                    'minimum': 5,
                    'maximum': 10,
                    'tags': {'web', 'prod'},
                    'facts': {'cpu': {'x86'}, 'nested': {'rack': 1}},
                },
                {
                    'host_name': 'host-b',
                    'total': 3,
                    'minimum': 4,
                    'maximum': 25,
                    'tags': ['db', 'replica'],
                    'facts': {'cpu': {'arm'}, 'os': {'linux'}},
                },
            ]
        ).set_index('host_name'),
    ]

    per_batch = _run_operations(batches, 'per_batch')
    accumulate = _run_operations(batches, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate)
    # Pins pandas 3.0 outer-merge sorted-key order.
    assert per_batch.index.tolist() == ['host-a', 'host-b']


def test_accumulate_matches_per_batch_with_nan_index_keys():
    class NanIndexKeyBase(Base):
        @staticmethod
        def unique_index_columns():
            return ['host_name', 'job_remote_id']

        @staticmethod
        def data_columns():
            return ['count']

        @staticmethod
        def cast_types():
            return {'count': int}

    batches = [
        pd.DataFrame(
            [
                {'host_name': None, 'job_remote_id': 1, 'count': 1},
                {'host_name': 'host-a', 'job_remote_id': 2, 'count': 5},
            ]
        ).set_index(['host_name', 'job_remote_id']),
        pd.DataFrame(
            [
                {'host_name': None, 'job_remote_id': 1, 'count': 2},
                {'host_name': 'host-b', 'job_remote_id': 3, 'count': 7},
            ]
        ).set_index(['host_name', 'job_remote_id']),
    ]

    per_batch = _run_operations(batches, 'per_batch', engine_class=NanIndexKeyBase)
    accumulate = _run_operations(batches, 'accumulate', engine_class=NanIndexKeyBase)

    # build_dataframe resets the index, so index-level metadata (NaN stored in
    # the groupby level) does not reach report output.
    assert_frame_equal_order_enforcing(per_batch.reset_index(), accumulate.reset_index(), check_dtype=True)

    # The null key must survive and aggregate rather than being dropped.
    for frame in (per_batch, accumulate):
        null_rows = frame.reset_index()
        null_rows = null_rows[null_rows['host_name'].isna()]
        assert len(null_rows) == 1
        assert null_rows.iloc[0]['count'] == 3


def test_accumulate_matches_per_batch_adversarial_four_batches():
    batches = [
        pd.DataFrame(
            [
                {
                    'host_name': 'host-c',
                    'total': 4,
                    'minimum': 7,
                    'maximum': 40,
                    'tags': {'edge'},
                    'facts': {'cpu': {'ppc'}},
                },
                {
                    'host_name': 'host-a',
                    'total': 1,
                    'minimum': 5,
                    'maximum': 10,
                    'tags': {'web', 'prod'},
                    'facts': {'cpu': {'x86'}, 'nested': {'rack': 1}},
                },
                {
                    'host_name': None,
                    'total': 1,
                    'minimum': 5,
                    'maximum': 50,
                    'tags': {'null-tag'},
                    'facts': {'cpu': {'x86'}},
                },
            ]
        ).set_index('host_name'),
        pd.DataFrame(
            [
                {
                    'host_name': 'host-b',
                    'total': 2,
                    'minimum': 6,
                    'maximum': 20,
                    'tags': ['db'],
                    'facts': {'cpu': {'arm'}},
                },
                {
                    'host_name': 'host-c',
                    'total': 8,
                    'minimum': 3,
                    'maximum': 30,
                    'tags': ['edge', 'canary'],
                    'facts': {'cpu': {'ppc', 'arm'}},
                },
                {
                    'host_name': None,
                    'total': 2,
                    'minimum': 3,
                    'maximum': 40,
                    'tags': ['null-tag', 'extra'],
                    'facts': {'cpu': {'arm'}},
                },
            ]
        ).set_index('host_name'),
        pd.DataFrame(
            [
                {
                    'host_name': 'host-a',
                    'total': 10,
                    'minimum': 4,
                    'maximum': 15,
                    'tags': ['web'],
                    'facts': {'cpu': {'arm'}, 'os': {'linux'}},
                },
                {
                    'host_name': 'host-b',
                    'total': 16,
                    'minimum': 2,
                    'maximum': 25,
                    'tags': {'db', 'replica'},
                    'facts': {'os': {'linux'}},
                },
                {
                    'host_name': 'host-d',
                    'total': 32,
                    'minimum': 1,
                    'maximum': 60,
                    'tags': ['new'],
                    'facts': {'cpu': {'riscv'}},
                },
            ]
        ).set_index('host_name'),
        pd.DataFrame(
            [
                {
                    'host_name': 'host-c',
                    'total': 64,
                    'minimum': 8,
                    'maximum': 5,
                    'tags': {'prod'},
                    'facts': {'cpu': {'x86'}, 'os': {'linux'}},
                },
                {
                    'host_name': 'host-a',
                    'total': 100,
                    'minimum': 9,
                    'maximum': 5,
                    'tags': ['prod'],
                    'facts': {'cpu': {'x86'}, 'os': {'linux'}},
                },
                {
                    'host_name': None,
                    'total': 4,
                    'minimum': 1,
                    'maximum': 60,
                    'tags': ['null-tag'],
                    'facts': {'os': {'linux'}},
                },
                {
                    'host_name': 'host-b',
                    'total': 128,
                    'minimum': 10,
                    'maximum': 1,
                    'tags': ['replica'],
                    'facts': {'cpu': {'arm'}},
                },
            ]
        ).set_index('host_name'),
    ]

    per_batch = _run_operations(batches, 'per_batch')
    accumulate = _run_operations(batches, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)

    # The null/NaN key must survive every batch and aggregate across them.
    for frame in (per_batch, accumulate):
        null_rows = frame[frame.index.isna()]
        assert len(null_rows) == 1
        null_row = null_rows.iloc[0]
        assert null_row['total'] == 7
        assert null_row['minimum'] == 1
        assert null_row['maximum'] == 60
        assert null_row['tags'] == {'null-tag', 'extra'}
        assert null_row['facts']['cpu'] == {'x86', 'arm'}
        assert null_row['facts']['os'] == {'linux'}


def test_accumulate_matches_per_batch_for_single_batch():
    batches = _operations_batches()[:1]

    per_batch = _run_operations(batches, 'per_batch')
    accumulate = _run_operations(batches, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)


def test_accumulate_matches_per_batch_with_empty_batches():
    batches = _operations_batches()
    empty = batches[0].iloc[0:0].copy()
    batches_with_empty = [empty, batches[0], empty, batches[1], batches[2], empty]

    per_batch = _run_operations(batches_with_empty, 'per_batch')
    accumulate = _run_operations(batches_with_empty, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)


def test_accumulate_matches_per_batch_for_only_empty_batches():
    engine = AllOperationsBase(extractor=None, month=datetime.date(2026, 1, 1), extra_params={})
    empty = engine.empty()

    per_batch = _run_operations([empty], 'per_batch')
    accumulate = _run_operations([empty], 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)


def test_accumulate_skips_empty_batches():
    batches = _operations_batches()
    empty = batches[0].iloc[0:0].copy()

    with_empty = _run_operations([empty, batches[0], empty], 'accumulate')
    without_empty = _run_operations([batches[0]], 'accumulate')

    assert_frame_equal_order_enforcing(with_empty, without_empty, check_dtype=True, check_like=False)


def test_accumulate_applies_all_operation_mappings():
    for strategy in ('per_batch', 'accumulate'):
        result = _run_operations(_operations_batches(), strategy)

        assert result['total'].tolist() == [111, 10, 20]
        assert result['minimum'].tolist() == [3, 2, 7]
        assert result['maximum'].tolist() == [30, 25, 40]
        assert result.loc['host-a', 'tags'] == {'web', 'prod', 'canary'}
        assert result.loc['host-b', 'tags'] == {'db', 'replica'}
        assert result.loc['host-c', 'tags'] == {'edge', 'prod'}
        assert result.loc['host-a', 'facts']['cpu'] == {'x86', 'arm'}
        assert result.loc['host-b', 'facts']['cpu'] == {'arm'}
        assert result.loc['host-c', 'facts']['cpu'] == {'ppc'}


def test_omitting_merge_strategy_uses_per_batch_path():
    batches = _operations_batches()
    engine = AllOperationsBase(extractor=None, month=datetime.date(2026, 1, 1), extra_params={})

    rollup = None
    for batch in batches:
        rollup = engine.merge(rollup, batch)
        assert isinstance(rollup, pd.DataFrame)

    result = engine.finalize_merge(rollup)
    expected = _run_operations(batches, 'per_batch')

    assert_frame_equal_order_enforcing(result, expected, check_dtype=True, check_like=False)


def _engine_frame(engine_class, batches, strategy):
    batches = copy.deepcopy(batches)
    extractor = MagicMock()
    extractor.iter_batches.side_effect = lambda *a, **k: iter(batches)
    engine = engine_class(
        extractor=extractor,
        month=datetime.date(2026, 1, 1),
        extra_params={
            'since_date': datetime.date(2026, 1, 1),
            'until_date': datetime.date(2026, 1, 1),
            'merge_strategy': strategy,
        },
    )
    return engine.build_dataframe()


def _jobhost_direct_batch():
    direct_rows = pd.DataFrame(
        [
            {
                'created': '2026-01-01T10:00:00+00:00',
                'job_created': '2026-01-01T09:00:00+00:00',
                'host_name': 'shared-host',
                'dark': 0,
                'failures': 1,
                'ok': 2,
                'skipped': 0,
                'ignored': 0,
                'rescued': 0,
                'job_remote_id': 1,
                'job_template_name': 'template',
                'organization_name': 'org',
            },
            {
                'created': '2026-01-01T11:00:00+00:00',
                'job_created': '2026-01-01T09:30:00+00:00',
                'host_name': 'shared-host',
                'dark': 0,
                'failures': 0,
                'ok': 1,
                'skipped': 1,
                'ignored': 0,
                'rescued': 0,
                'job_remote_id': 1,
                'job_template_name': 'template',
                'organization_name': 'org',
            },
        ]
    )
    return {
        'job_host_summary': direct_rows,
        'main_indirectmanagednodeaudit': pd.DataFrame(),
        'config': {'install_uuid': 'install-uuid'},
    }


def _jobhost_indirect_batch():
    indirect_rows = pd.DataFrame(
        [
            {
                'created': '2026-01-01T12:00:00+00:00',
                'host_name': 'shared-host',
                'events': '["evt-a","evt-b"]',
                'task_runs': 3,
                'canonical_facts': '{"ansible_product_serial":"s1","ansible_machine_id":"m1"}',
                'facts': '{"cpu":"x86_64"}',
                'job_remote_id': 1,
                'job_template_name': 'template',
                'organization_name': 'org',
            },
            {
                'created': '2026-01-01T13:00:00+00:00',
                'host_name': 'shared-host',
                'events': '["evt-b","evt-c"]',
                'task_runs': 2,
                'canonical_facts': '{"ansible_product_serial":"s2","ansible_machine_id":"m2"}',
                'facts': '{"cpu":"arm"}',
                'job_remote_id': 1,
                'job_template_name': 'template',
                'organization_name': 'org',
            },
        ]
    )
    return {
        'job_host_summary': pd.DataFrame(),
        'main_indirectmanagednodeaudit': indirect_rows,
        'config': {'install_uuid': 'install-uuid'},
    }


def test_jobhost_summary_accumulate_matches_per_batch():
    batches = [_jobhost_direct_batch(), _jobhost_indirect_batch()]

    per_batch = _engine_frame(DataframeJobhostSummaryUsage, batches, 'per_batch')
    accumulate = _engine_frame(DataframeJobhostSummaryUsage, batches, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)
    for frame in (per_batch, accumulate):
        assert len(frame) == 1
        assert isinstance(frame.iloc[0]['events'], set)
        assert frame.iloc[0]['events'] == {'evt-a', 'evt-b', 'evt-c'}


def test_jobhost_summary_single_batch_events_remain_lists():
    batches = [_jobhost_indirect_batch()]

    per_batch = _engine_frame(DataframeJobhostSummaryUsage, batches, 'per_batch')
    accumulate = _engine_frame(DataframeJobhostSummaryUsage, batches, 'accumulate')

    for frame in (per_batch, accumulate):
        assert len(frame) == 1
        events = frame.iloc[0]['events']
        assert isinstance(events, list)
        assert set(events) == {'evt-a', 'evt-b', 'evt-c'}


def _inventory_batches():
    batch1 = pd.DataFrame(
        [
            {
                'host_name': 'host-a',
                'organization_name': 'org-a',
                'inventory_name': 'inventory-a',
                'canonical_facts': ('{"ansible_product_serial":"serial-a","ansible_machine_id":"machine-a","nested":{"rack":[1,2]}}'),
                'facts': '{"cpu":"x86_64","tags":{"env":"prod"}}',
                'last_automation': '2026-01-01T10:00:00+00:00',
            },
            {
                'host_name': 'host-b',
                'organization_name': 'org-b',
                'inventory_name': 'inventory-b',
                'canonical_facts': '{"ansible_product_serial":"serial-b","ansible_machine_id":"machine-b"}',
                'facts': '{"cpu":"arm"}',
                'last_automation': '2026-01-01T10:30:00+00:00',
            },
        ]
    )
    batch2 = pd.DataFrame(
        [
            {
                'host_name': 'host-a',
                'organization_name': 'org-a',
                'inventory_name': 'inventory-a',
                'canonical_facts': ('{"ansible_product_serial":"serial-a2","ansible_machine_id":"machine-a2","nested":{"rack":[1,2]}}'),
                'facts': '{"cpu":"arm","tags":{"env":"prod"}}',
                'last_automation': '2026-01-01T12:00:00+00:00',
            },
            {
                'host_name': 'host-c',
                'organization_name': 'org-c',
                'inventory_name': 'inventory-c',
                'canonical_facts': '{"ansible_product_serial":"serial-c","ansible_machine_id":"machine-c"}',
                'facts': '{"cpu":"ppc"}',
                'last_automation': '2026-01-01T12:30:00+00:00',
            },
        ]
    )
    return [
        {
            'main_host': batch1,
            'main_host_daily': pd.DataFrame(),
            'config': {'install_uuid': 'install-uuid'},
        },
        {
            'main_host': batch2,
            'main_host_daily': pd.DataFrame(),
            'config': {'install_uuid': 'install-uuid'},
        },
    ]


def test_inventory_scope_accumulate_matches_per_batch():
    batches = _inventory_batches()

    per_batch = _engine_frame(DataframeInventoryScope, batches, 'per_batch')
    accumulate = _engine_frame(DataframeInventoryScope, batches, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)


def _content_batches():
    batch1 = pd.DataFrame(
        [
            {
                'host_name': 'host-a',
                'task_action': 'ns.col.module',
                'resolved_action': None,
                'role': 'ns.col.role',
                'resolved_role': None,
                'duration': 1.5,
                'job_remote_id': 1,
            },
            {
                'host_name': 'host-b',
                'task_action': 'ns.col.module',
                'resolved_action': None,
                'role': 'ns.col.role',
                'resolved_role': None,
                'duration': 2.0,
                'job_remote_id': 2,
            },
        ]
    )
    batch2 = pd.DataFrame(
        [
            {
                'host_name': 'host-a',
                'task_action': 'ns.col.module',
                'resolved_action': None,
                'role': 'ns.col.role',
                'resolved_role': None,
                'duration': 2.25,
                'job_remote_id': 1,
            },
            {
                'host_name': 'host-c',
                'task_action': 'ns.col.module',
                'resolved_action': None,
                'role': 'ns.col.role',
                'resolved_role': None,
                'duration': 0.5,
                'job_remote_id': 3,
            },
        ]
    )
    return [
        {
            'main_jobevent': batch1,
            'config': {'install_uuid': 'install-uuid'},
        },
        {
            'main_jobevent': batch2,
            'config': {'install_uuid': 'install-uuid'},
        },
    ]


def test_content_usage_accumulate_matches_per_batch():
    batches = _content_batches()

    per_batch = _engine_frame(DataframeContentUsage, batches, 'per_batch')
    accumulate = _engine_frame(DataframeContentUsage, batches, 'accumulate')

    assert_frame_equal_order_enforcing(per_batch, accumulate, check_dtype=True, check_like=False)


def _factory_engines(report_type, extra_params=None):
    params = {'report_type': report_type, 'month_since': datetime.date(2026, 1, 1)}
    if extra_params:
        params.update(extra_params)
    return Factory(
        extractor=MagicMock(),
        month=datetime.date(2026, 1, 1),
        extra_params=params,
    ).create()


def test_factory_defaults_merge_strategy_per_engine():
    for report_type in ('CCSP', 'CCSPv2'):
        engines = _factory_engines(report_type)

        assert engines['job_host_summary'].extra_params['merge_strategy'] == 'accumulate'
        assert engines['main_jobevent'].extra_params['merge_strategy'] == 'accumulate'
        assert engines['main_host'].extra_params['merge_strategy'] == 'per_batch'


def test_factory_engine_extra_params_are_independent():
    engines = _factory_engines('CCSP')

    assert engines['job_host_summary'].extra_params is not engines['main_jobevent'].extra_params
    assert engines['job_host_summary'].extra_params is not engines['main_host'].extra_params

    engines['job_host_summary'].extra_params['merge_strategy'] = 'per_batch'
    assert engines['main_jobevent'].extra_params['merge_strategy'] == 'accumulate'


def test_factory_explicit_merge_strategy_overrides_defaults():
    for report_type in ('CCSP', 'CCSPv2'):
        engines = _factory_engines(report_type, {'merge_strategy': 'per_batch'})
        for name in ('job_host_summary', 'main_jobevent', 'main_host'):
            assert engines[name].extra_params['merge_strategy'] == 'per_batch'

        engines = _factory_engines(report_type, {'merge_strategy': 'accumulate'})
        for name in ('job_host_summary', 'main_jobevent', 'main_host'):
            assert engines[name].extra_params['merge_strategy'] == 'accumulate'


def test_factory_leaves_other_engines_extra_params_unchanged():
    ccspv2 = _factory_engines('CCSPv2')
    assert 'merge_strategy' not in ccspv2['data_collection_status'].extra_params

    renewal = _factory_engines('RENEWAL_GUIDANCE')
    assert 'merge_strategy' not in renewal['host_metric'].extra_params
