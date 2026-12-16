"""Regression tests for gather-scoped last-entries snapshot use in ``daily_slicing``.

These tests dispatch through the real collector machinery (``Collector._gather_initialize``
-> ``Collection.slices()`` -> registered ``daily_slicing``) and verify that one gather run
performs a single bookkeeping lookup shared by all daily-sliced collectors, while per-key
slice bounds, horizon/fallback handling and direct invocation stay intact.
"""

import pathlib
import shutil

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from metrics_utility.automation_controller_billing.collector import Collector
from metrics_utility.automation_controller_billing.collectors import daily_slicing
from metrics_utility.base import CollectionCSV, register


UNTIL = datetime(2024, 3, 15, 10, 0, tzinfo=UTC)
HORIZON = UNTIL - timedelta(days=28)

DAILY_SLICED_FUNCTIONS = ['cli_unified_jobs', 'cli_main_hostmetric', 'cli_job_host_summary']

RECENT_ENTRY = UNTIL - timedelta(days=2, hours=3)  # 2024-03-13 07:00 UTC
STALE_ENTRY = HORIZON - timedelta(days=10)  # older than the 28-day horizon


@pytest.fixture
def cleanup_tmp(tmp_path):
    yield tmp_path
    shutil.rmtree(tmp_path, ignore_errors=True)


def _initialize(tmp_dir, since, until, entries):
    """Run the real gather initialization with the bookkeeping lookup mocked out.

    Patches the two import sites of ``get_last_entries_from_db`` with a single mock so
    every call (the gather-time load and any slicer-time fallback) is counted.
    """
    mock_db = MagicMock(return_value=entries)
    pathlib.Path(tmp_dir).mkdir(parents=True, exist_ok=True)
    with (
        patch('metrics_utility.automation_controller_billing.collector.get_last_entries_from_db', new=mock_db),
        patch('metrics_utility.automation_controller_billing.collectors.get_last_entries_from_db', new=mock_db),
    ):
        collector = Collector(collection_type=Collector.DRY_RUN)
        collector._gather_initialize(str(tmp_dir), DAILY_SLICED_FUNCTIONS, since, until)
    return collector, mock_db


def _slices_by_key(collector):
    slices = {}
    for collection in collector.collections['csv']:
        slices.setdefault(collection.key, []).append((collection.since, collection.until))
    return slices


def _assert_day_aligned_bounds(slices, until):
    assert slices[-1][1] == until
    for start, end in slices:
        assert start < end
        assert end - start <= timedelta(days=1)
    for _start, end in slices[:-1]:
        assert (end.hour, end.minute, end.second, end.microsecond) == (0, 0, 0, 0)


def test_single_bookkeeping_lookup_per_gather_and_per_key_bounds(cleanup_tmp):
    entries = {'unified_jobs': RECENT_ENTRY, 'main_hostmetric': STALE_ENTRY}
    collector, mock_db = _initialize(cleanup_tmp / 'gather1', since=None, until=UNTIL, entries=entries)

    # One gather-time load; the 9 daily_slicing collectors must not re-read the store.
    assert mock_db.call_count == 1

    slices = _slices_by_key(collector)
    assert set(slices) == {'unified_jobs', 'main_hostmetric', 'job_host_summary'}

    # Recent per-key entry is used as-is.
    assert slices['unified_jobs'][0] == (RECENT_ENTRY, datetime(2024, 3, 14, tzinfo=UTC))
    # Stale per-key entry is clipped to the 28-day horizon.
    assert slices['main_hostmetric'][0][0] == HORIZON
    # Missing key falls back to the gather horizon (last_gather).
    assert slices['job_host_summary'][0][0] == HORIZON

    for key_slices in slices.values():
        _assert_day_aligned_bounds(key_slices, UNTIL)
        assert all(start >= HORIZON for start, _ in key_slices)


def test_empty_dict_snapshot_is_valid(cleanup_tmp):
    collector, mock_db = _initialize(cleanup_tmp / 'gather2', since=None, until=UNTIL, entries={})

    assert mock_db.call_count == 1
    for key_slices in _slices_by_key(collector).values():
        assert key_slices[0][0] == HORIZON
        _assert_day_aligned_bounds(key_slices, UNTIL)


def test_explicit_since_unchanged(cleanup_tmp):
    since = datetime(2024, 3, 10, 8, 30, tzinfo=UTC)
    entries = {'unified_jobs': RECENT_ENTRY, 'main_hostmetric': STALE_ENTRY, 'job_host_summary': RECENT_ENTRY}
    collector, mock_db = _initialize(cleanup_tmp / 'gather3', since=since, until=UNTIL, entries=entries)

    assert mock_db.call_count == 1  # gather-time load only; explicit since ignores last entries
    for key_slices in _slices_by_key(collector).values():
        assert key_slices[0][0] == since
        _assert_day_aligned_bounds(key_slices, UNTIL)


def test_snapshot_not_cached_across_runs(cleanup_tmp):
    entries_a = {'unified_jobs': RECENT_ENTRY}
    newer_entry = UNTIL - timedelta(days=1)
    entries_b = {'unified_jobs': newer_entry}
    mock_db = MagicMock(side_effect=[entries_a, entries_b])

    with (
        patch('metrics_utility.automation_controller_billing.collector.get_last_entries_from_db', new=mock_db),
        patch('metrics_utility.automation_controller_billing.collectors.get_last_entries_from_db', new=mock_db),
    ):
        pathlib.Path(cleanup_tmp / 'run1').mkdir(parents=True)
        first = Collector(collection_type=Collector.DRY_RUN)
        first._gather_initialize(str(cleanup_tmp / 'run1'), ['cli_unified_jobs'], None, UNTIL)
        pathlib.Path(cleanup_tmp / 'run2').mkdir(parents=True)
        second = Collector(collection_type=Collector.DRY_RUN)
        second._gather_initialize(str(cleanup_tmp / 'run2'), ['cli_unified_jobs'], None, UNTIL)

    assert mock_db.call_count == 2
    assert _slices_by_key(first)['unified_jobs'][0][0] == RECENT_ENTRY
    assert _slices_by_key(second)['unified_jobs'][0][0] == newer_entry


def test_direct_invocation_falls_back_to_bookkeeping_lookup():
    mock_db = MagicMock(return_value={'unified_jobs': RECENT_ENTRY})
    with patch('metrics_utility.automation_controller_billing.collectors.get_last_entries_from_db', new=mock_db):
        slices = list(daily_slicing('unified_jobs', HORIZON, until=UNTIL))

    assert mock_db.call_count == 1
    assert slices[0][0] == RECENT_ENTRY
    assert slices[-1][1] == UNTIL


def test_direct_invocation_explicit_since_does_not_lookup():
    mock_db = MagicMock(return_value={'unified_jobs': RECENT_ENTRY})
    since = datetime(2024, 3, 10, 8, 30, tzinfo=UTC)
    with patch('metrics_utility.automation_controller_billing.collectors.get_last_entries_from_db', new=mock_db):
        slices = list(daily_slicing('unified_jobs', HORIZON, since=since, until=UNTIL))

    mock_db.assert_not_called()
    assert slices[0][0] == since


def test_last_entries_kwarg_empty_dict_suppresses_lookup():
    mock_db = MagicMock(return_value={'unified_jobs': RECENT_ENTRY})
    with patch('metrics_utility.automation_controller_billing.collectors.get_last_entries_from_db', new=mock_db):
        slices = list(daily_slicing('unified_jobs', HORIZON, until=UNTIL, last_entries={}))

    mock_db.assert_not_called()
    assert slices[0][0] == HORIZON


def test_slicers_without_opt_in_do_not_receive_last_entries():
    received_kwargs = []

    def strict_slicing(key, last_gather, since=None, until=None):
        received_kwargs.append({'since': since, 'until': until})
        return [(since, until)]

    @register('strict_probe', '1.0', format='csv', fnc_slicing=strict_slicing)
    def cli_strict_probe(since, until, output):
        return []

    collector = Collector(collection_type=Collector.DRY_RUN)
    collector.last_gathered_entries = {'strict_probe': RECENT_ENTRY}
    collector.gather_since = HORIZON
    collector.gather_until = UNTIL
    collector.last_gather = HORIZON

    collection = CollectionCSV(collector, cli_strict_probe)
    assert list(collection.slices()) == [(HORIZON, UNTIL)]
    assert received_kwargs == [{'since': HORIZON, 'until': UNTIL}]
