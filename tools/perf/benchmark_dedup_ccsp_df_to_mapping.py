#!/usr/bin/env python
"""Benchmark optimized ``DedupCCSP.df_to_mapping`` against ``df.iterrows()``.

Usage:
    .venv/bin/python tools/perf/benchmark_dedup_ccsp_df_to_mapping.py

Run from the repository root.  Builds a deterministic synthetic
serials-heavy ``main_host``-like DataFrame with 100,000 rows, verifies that
the optimized implementation returns exactly the old mapping, then times
both implementations with ``time.perf_counter`` over three repetitions.
Reports median seconds and speedup, and fails if the speedup is below 5x.
"""

import statistics
import sys
import time

from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path

import pandas as pd


# Script mode puts tools/perf on sys.path; prepend the repo root so the
# benchmark measures this checkout rather than an installed copy.
REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from metrics_utility.automation_controller_billing.dedup.ccsp import DedupCCSP  # noqa: E402


ROWS = 100_000
SERIALS_PER_ROW = 4
REPETITIONS = 3
MIN_SPEEDUP = 5.0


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


def _build_dataframe():
    """Return a deterministic 100k-row frame with several serials per host."""
    host_names = [f'host-{i:06d}' for i in range(ROWS)]
    serials = [[f'serial-{(i * 7 + offset) % 80_000:06d}' for offset in range(SERIALS_PER_ROW)] for i in range(ROWS)]
    return pd.DataFrame({'host_name': host_names, 'serials': serials})


def _median_seconds(func, df):
    timings = []
    for _ in range(REPETITIONS):
        start = time.perf_counter()
        func(df)
        timings.append(time.perf_counter() - start)
    return statistics.median(timings), timings


def main():
    df = _build_dataframe()
    dedup = DedupCCSP({}, {})

    expected = _iterrows_df_to_mapping(df)
    actual = dedup.df_to_mapping(df)
    assert actual == expected, 'optimized df_to_mapping returned a different mapping'

    old_median, old_runs = _median_seconds(_iterrows_df_to_mapping, df)
    new_median, new_runs = _median_seconds(dedup.df_to_mapping, df)
    speedup = old_median / new_median

    print(f'rows: {len(df):,}')
    print(f'old iterrows median: {old_median:.4f}s (runs: {", ".join(f"{t:.4f}" for t in old_runs)})')
    print(f'new median:          {new_median:.4f}s (runs: {", ".join(f"{t:.4f}" for t in new_runs)})')
    print(f'speedup:             {speedup:.2f}x')

    assert speedup >= MIN_SPEEDUP, f'expected at least {MIN_SPEEDUP:.0f}x speedup, got {speedup:.2f}x'


if __name__ == '__main__':
    main()
