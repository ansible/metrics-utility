"""Equivalence tests for the non-iterrows ``DedupCCSP.df_to_mapping``."""

from collections import defaultdict
from collections.abc import Iterable

import pandas as pd
import pytest

from metrics_utility.automation_controller_billing.dedup.ccsp import DedupCCSP


def _iterrows_df_to_mapping(df):
    """Reference copy of the original ``df.iterrows()`` implementation."""
    serial_to_hosts = defaultdict(set)
    serial_to_first = {}

    for _, row in df.iterrows():
        host = row['host_name']
        serials = row['serials']

        if not isinstance(serials, Iterable):
            continue
        for serial in serials:
            if isinstance(serial, str) and serial:
                serial_to_hosts[serial].add(host)
                serial_to_first.setdefault(serial, host)

    host_to_canonical = {}
    for serial, hosts in serial_to_hosts.items():
        canonical = serial_to_first[serial]
        for host in hosts:
            host_to_canonical[host] = canonical

    return host_to_canonical


@pytest.fixture
def dedup():
    return DedupCCSP({}, {})


@pytest.fixture
def mixed_df():
    """Mixed serial shapes plus extra columns and a non-default index."""
    return pd.DataFrame(
        {
            'host_name': [
                'host-a',
                'host-b',
                'host-c',
                'host-d',
                'host-e',
                'host-f',
                'host-g',
                'host-h',
                'host-i',
                'host-j',
                'host-k',
                'host-l',
            ],
            'serials': [
                ['serial-1', 'serial-2'],
                ['serial-2', 'serial-3'],
                ['serial-1', 'serial-3', 'serial-1'],
                [],
                None,
                float('nan'),
                [''],
                '',
                'ab',
                ['serial-4', 123, None, '', 'serial-4'],
                ('serial-5', 'serial-6'),
                ['serial-5', 45.6],
            ],
            'extra_int': range(12),
            'extra_str': list('abcdefghijkl'),
        },
        index=[10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 110, 120],
    )


def test_df_to_mapping_matches_iterrows_reference(dedup, mixed_df):
    """The optimized implementation must match the old algorithm exactly."""
    assert dedup.df_to_mapping(mixed_df) == _iterrows_df_to_mapping(mixed_df)


def test_df_to_mapping_mixed_case_expected_mapping(dedup, mixed_df):
    """Pin the expected mapping so both implementations cannot drift together."""
    assert dedup.df_to_mapping(mixed_df) == {
        'host-a': 'host-a',
        'host-b': 'host-b',
        'host-c': 'host-b',
        'host-i': 'host-i',
        'host-j': 'host-j',
        'host-k': 'host-k',
        'host-l': 'host-k',
    }


@pytest.mark.parametrize(
    'df',
    [
        pd.DataFrame(),
        pd.DataFrame({'host_name': [], 'serials': []}),
    ],
    ids=['no-columns', 'expected-columns'],
)
def test_df_to_mapping_empty_frames_match_iterrows(dedup, df):
    assert _iterrows_df_to_mapping(df) == {}
    assert dedup.df_to_mapping(df) == {}


@pytest.mark.parametrize(
    'df',
    [
        pd.DataFrame(index=[0, 1, 2]),
        pd.DataFrame({'host_name': ['host-a']}),
        pd.DataFrame({'serials': [['serial-1']]}),
    ],
    ids=['index-only', 'missing-serials', 'missing-host-name'],
)
def test_df_to_mapping_nonempty_missing_columns_still_raises(dedup, df):
    """A row-count guard must not turn invalid nonempty input into ``{}``."""
    with pytest.raises(KeyError):
        _iterrows_df_to_mapping(df)
    with pytest.raises(KeyError):
        dedup.df_to_mapping(df)
