"""Billing collector finalize: fresh locked-read semantics for last entries."""

import json
import os

from unittest.mock import MagicMock, patch

from django.db import DatabaseError

from metrics_utility.automation_controller_billing.collector import Collector
from metrics_utility.base.collector import Collector as BaseCollector
from metrics_utility.test.util import utcdt


class _FakePackage:
    def __init__(self, keys=None, locked=None):
        self.keys = keys or {}
        self.locked = locked or set()

    def update_last_gathered_entries(self, updates_dict):
        updates_dict['keys'].update(self.keys)
        updates_dict['locked'].update(self.locked)


def _make_collector(packages=None, ship=True):
    collector = Collector(collection_type=BaseCollector.SCHEDULED_COLLECTION if ship else BaseCollector.DRY_RUN)
    collector.ship = ship
    collector.last_gathered_entries = {'jobs': utcdt('2020-01-01'), 'stale_only': utcdt('2019-01-01')}
    collector.packages = {'default': packages if packages is not None else []}
    return collector


def _arm_lock(mock_lock, acquired=True):
    mock_lock.return_value.__enter__.return_value = acquired
    mock_lock.return_value.__exit__.return_value = False


def _mock_db_cursor(mock_connection, row):
    mock_cursor = MagicMock()
    mock_connection.cursor.return_value.__enter__.return_value = mock_cursor
    mock_cursor.fetchone.return_value = row
    return mock_cursor


def _db_row(entries):
    return (json.dumps(json.dumps(entries)),)


@patch('metrics_utility.automation_controller_billing.collector.lock')
@patch('metrics_utility.automation_controller_billing.helpers.connection')
def test_finalize_merges_updates_onto_fresh_locked_read(mock_connection, mock_lock):
    package = _FakePackage(keys={'jobs': utcdt('2024-07-01')})
    collector = _make_collector([package])
    _mock_db_cursor(
        mock_connection,
        _db_row(
            {
                'jobs': '2024-05-01T00:00:00Z',
                'analytics_unrelated': '2024-06-01T00:00:00Z',
            }
        ),
    )
    _arm_lock(mock_lock)

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    saved = mock_save.call_args[0][0]
    assert saved['jobs'] == utcdt('2024-07-01')  # this run's update wins
    assert saved['analytics_unrelated'] == utcdt('2024-06-01')  # concurrent key preserved
    assert 'stale_only' not in saved  # stale initialize-time dict is not resurrected
    assert collector.last_gathered_entries is saved or collector.last_gathered_entries == saved


@patch('metrics_utility.automation_controller_billing.collector.lock')
@patch('metrics_utility.automation_controller_billing.helpers.connection')
def test_finalize_missing_row_bootstraps_and_saves(mock_connection, mock_lock):
    package = _FakePackage(keys={'config': utcdt('2024-07-01')})
    collector = _make_collector([package])
    _mock_db_cursor(mock_connection, None)
    _arm_lock(mock_lock)

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    mock_save.assert_called_once_with({'config': utcdt('2024-07-01')})


@patch('metrics_utility.automation_controller_billing.collector.lock')
@patch('metrics_utility.automation_controller_billing.helpers.connection')
def test_finalize_db_error_does_not_save(mock_connection, mock_lock):
    package = _FakePackage(keys={'jobs': utcdt('2024-07-01')})
    collector = _make_collector([package])
    mock_connection.cursor.side_effect = DatabaseError('Query failed')
    _arm_lock(mock_lock)
    stale = dict(collector.last_gathered_entries)

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    mock_save.assert_not_called()
    assert collector.last_gathered_entries == stale


@patch('metrics_utility.automation_controller_billing.collector.lock')
@patch('metrics_utility.automation_controller_billing.helpers.connection')
def test_finalize_malformed_row_does_not_save(mock_connection, mock_lock):
    package = _FakePackage(keys={'jobs': utcdt('2024-07-01')})
    collector = _make_collector([package])
    _mock_db_cursor(mock_connection, ('not-json{',))
    _arm_lock(mock_lock)
    stale = dict(collector.last_gathered_entries)

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    mock_save.assert_not_called()
    assert collector.last_gathered_entries == stale


@patch('metrics_utility.automation_controller_billing.collector.lock')
@patch('metrics_utility.automation_controller_billing.helpers.connection')
def test_finalize_empty_existing_row_does_not_save(mock_connection, mock_lock):
    package = _FakePackage(keys={'jobs': utcdt('2024-07-01')})
    collector = _make_collector([package])
    _mock_db_cursor(mock_connection, ('',))
    _arm_lock(mock_lock)

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    mock_save.assert_not_called()


@patch('metrics_utility.automation_controller_billing.collector.lock')
@patch('metrics_utility.automation_controller_billing.helpers.connection')
def test_finalize_locked_failed_key_keeps_fresh_value_and_drops_full_update(mock_connection, mock_lock):
    package = _FakePackage(
        keys={'job_host_summary_full': utcdt('2024-07-01')},
        locked={'job_host_summary'},
    )
    collector = _make_collector([package])
    _mock_db_cursor(
        mock_connection,
        _db_row(
            {
                'job_host_summary': '2024-05-01T00:00:00Z',
                'job_host_summary_full': '2024-04-01T00:00:00Z',
            }
        ),
    )
    _arm_lock(mock_lock)

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    saved = mock_save.call_args[0][0]
    assert saved['job_host_summary'] == utcdt('2024-05-01')  # locked: not advanced
    assert saved['job_host_summary_full'] == utcdt('2024-04-01')  # full update dropped


@patch('metrics_utility.automation_controller_billing.collector.lock')
def test_finalize_skipped_when_not_shipping(mock_lock):
    collector = _make_collector(ship=False)

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    mock_lock.assert_not_called()
    mock_save.assert_not_called()


@patch.dict(os.environ, {'METRICS_UTILITY_DISABLE_SAVE_LAST_GATHERED_ENTRIES': 'true'})
@patch('metrics_utility.automation_controller_billing.collector.lock')
def test_finalize_skipped_when_save_disabled_by_env(mock_lock):
    collector = _make_collector()

    with patch.object(collector, '_save_last_gathered_entries') as mock_save:
        collector._gather_finalize()

    mock_lock.assert_not_called()
    mock_save.assert_not_called()


def test_finalize_waits_on_analytics_lock_with_db_connection():
    package = _FakePackage()
    collector = _make_collector([package])

    with (
        patch('metrics_utility.automation_controller_billing.collector.lock') as mock_lock,
        patch('metrics_utility.automation_controller_billing.helpers.connection') as mock_connection,
        patch.object(collector, '_save_last_gathered_entries'),
    ):
        _mock_db_cursor(mock_connection, None)
        _arm_lock(mock_lock)
        collector._gather_finalize()

        args, kwargs = mock_lock.call_args
        assert args[0] == 'gather_analytics_lock'
        assert kwargs['wait'] is True
