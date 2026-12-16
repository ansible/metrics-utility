"""Billing finalize: fresh locked read merged; unreadable fresh state is not saved."""

import json

from unittest.mock import MagicMock, patch

import pytest

from django.db import DatabaseError

from metrics_utility.automation_controller_billing.collector import Collector
from metrics_utility.base.collector import Collector as BaseCollector
from metrics_utility.test.util import utcdt


LOCK = 'metrics_utility.automation_controller_billing.collector.lock'
CONN = 'metrics_utility.automation_controller_billing.helpers.connection'


class _FakePackage:
    def __init__(self, keys=None, locked=None):
        self.keys, self.locked = keys or {}, locked or set()

    def update_last_gathered_entries(self, updates):
        updates['keys'].update(self.keys)
        updates['locked'].update(self.locked)


@pytest.fixture
def collector():
    collector = Collector(collection_type=BaseCollector.SCHEDULED_COLLECTION)
    collector.last_gathered_entries = {'stale_only': utcdt('2019-01-01')}
    return collector


def _row(entries):
    return (json.dumps(json.dumps(entries)),)


def _finalize(collector, row=None, error=None):
    with patch(LOCK) as lock, patch(CONN) as conn, patch.object(collector, '_save_last_gathered_entries') as save:
        cursor = MagicMock()
        if error is not None:
            conn.cursor.side_effect = error
        else:
            conn.cursor.return_value.__enter__.return_value = cursor
            cursor.fetchone.return_value = row
        lock.return_value.__enter__.return_value = True
        collector._gather_finalize()
    return save, lock


def test_merges_gather_keys_and_preserves_concurrent_keys(collector):
    collector.packages = {'default': [_FakePackage({'jobs': utcdt('2024-07-01')})]}
    save, _ = _finalize(collector, _row({'jobs': '2024-05-01T00:00:00Z', 'other': '2024-06-01T00:00:00Z'}))
    saved = save.call_args[0][0]
    assert saved['jobs'] == utcdt('2024-07-01')  # this gather's update wins
    assert saved['other'] == utcdt('2024-06-01')  # concurrent unrelated key preserved
    assert 'stale_only' not in saved  # initialize-time dict not resurrected


def test_missing_row_bootstraps_and_saves(collector):
    collector.packages = {'default': [_FakePackage({'config': utcdt('2024-07-01')})]}
    save, _ = _finalize(collector, None)
    save.assert_called_once_with({'config': utcdt('2024-07-01')})


def test_failed_fresh_read_skips_save(collector):
    stale = dict(collector.last_gathered_entries)
    collector.packages = {'default': [_FakePackage({'jobs': utcdt('2024-07-01')})]}
    save, _ = _finalize(collector, error=DatabaseError('Query failed'))
    save.assert_not_called()
    assert collector.last_gathered_entries == stale


@pytest.mark.parametrize(
    ('locked', 'full'),
    [({'job_host_summary'}, '2024-04-01'), (set(), '2024-07-01')],
    ids=['locked', 'unlocked'],
)
def test_full_update_only_when_key_not_locked(collector, locked, full):
    collector.packages = {'default': [_FakePackage({'job_host_summary_full': utcdt('2024-07-01')}, locked)]}
    row = _row({'job_host_summary': '2024-05-01T00:00:00Z', 'job_host_summary_full': '2024-04-01T00:00:00Z'})
    save, _ = _finalize(collector, row)
    assert save.call_args[0][0]['job_host_summary_full'] == utcdt(full)
