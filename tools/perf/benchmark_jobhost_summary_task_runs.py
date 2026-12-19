#!/usr/bin/env python
"""Benchmark vectorized job-host task-run sums against row-wise ``apply()``.

Usage:
    .venv/bin/python tools/perf/benchmark_jobhost_summary_task_runs.py

Run from the repository root.  Builds deterministic synthetic job-host
summary counters with 100,000 rows, verifies that the production vectorized
helper returns exactly the old row-wise sums for both integer counters and
float counters containing NaN, then times both implementations with
``time.perf_counter`` over three repetitions.  Reports median seconds and
speedup, and fails if either speedup is below 10x.
"""

import statistics
import sys
import time

from pathlib import Path

import numpy as np
import pandas as pd


# Script mode puts tools/perf on sys.path; prepend the repo root so the
# benchmark measures this checkout rather than an installed copy.
REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from metrics_utility.automation_controller_billing.dataframe_engine.dataframe_jobhost_summary_usage import (  # noqa: E402
    REACHABLE_TASK_RUN_SUM_COLUMNS,
    TASK_RUN_SUM_COLUMNS,
    _sum_task_run_columns,
)


ROWS = 100_000
REPETITIONS = 3
MIN_SPEEDUP = 10.0


def _apply_sum(df, columns):
    """Reference copy of the original ``apply(axis=1)`` row sum."""
    return df.apply(lambda row: sum([row[column] for column in columns]), axis=1)


def _apply_sums(df):
    return _apply_sum(df, TASK_RUN_SUM_COLUMNS), _apply_sum(df, REACHABLE_TASK_RUN_SUM_COLUMNS)


def _vectorized_sums(df):
    return (
        _sum_task_run_columns(df, TASK_RUN_SUM_COLUMNS),
        _sum_task_run_columns(df, REACHABLE_TASK_RUN_SUM_COLUMNS),
    )


def _build_dataframe(with_nan):
    """Return a deterministic 100k-row frame of job-host task counters."""
    dataframe = pd.DataFrame(
        {
            'dark': [(i * 3) % 5 for i in range(ROWS)],
            'failures': [(i * 7) % 3 for i in range(ROWS)],
            'ok': [(i * 11) % 13 for i in range(ROWS)],
            'skipped': [(i * 5) % 4 for i in range(ROWS)],
            'ignored': [(i * 2) % 3 for i in range(ROWS)],
            'rescued': [(i * 17) % 2 for i in range(ROWS)],
        }
    )

    if with_nan:
        dataframe = dataframe.astype('float64')
        dataframe.loc[dataframe.index % 1009 == 0, 'dark'] = np.nan
        dataframe.loc[dataframe.index % 997 == 0, 'ok'] = np.nan

    return dataframe


def _assert_same_sums(dataframe, label):
    old_task_runs, old_reachable = _apply_sums(dataframe)
    new_task_runs, new_reachable = _vectorized_sums(dataframe)

    pd.testing.assert_series_equal(new_task_runs, old_task_runs, check_exact=True)
    pd.testing.assert_series_equal(new_reachable, old_reachable, check_exact=True)
    print(f'{label}: exact Series equality verified')


def _median_seconds(func, dataframe):
    timings = []
    for _ in range(REPETITIONS):
        start = time.perf_counter()
        func(dataframe)
        timings.append(time.perf_counter() - start)
    return statistics.median(timings), timings


def main():
    integer_counters = _build_dataframe(with_nan=False)
    nan_counters = _build_dataframe(with_nan=True)

    _assert_same_sums(integer_counters, 'integer counters')
    _assert_same_sums(nan_counters, 'float counters with NaN')

    for label, dataframe in [('integer counters', integer_counters), ('float counters with NaN', nan_counters)]:
        old_median, old_runs = _median_seconds(_apply_sums, dataframe)
        new_median, new_runs = _median_seconds(_vectorized_sums, dataframe)
        speedup = old_median / new_median

        print(f'{label}:')
        print(f'  rows: {len(dataframe):,}')
        print(f'  old apply median: {old_median:.4f}s (runs: {", ".join(f"{t:.4f}" for t in old_runs)})')
        print(f'  new median:       {new_median:.4f}s (runs: {", ".join(f"{t:.4f}" for t in new_runs)})')
        print(f'  speedup:          {speedup:.2f}x')

        if speedup < MIN_SPEEDUP:
            raise AssertionError(f'{label}: expected at least {MIN_SPEEDUP:.0f}x speedup, got {speedup:.2f}x')


if __name__ == '__main__':
    main()
