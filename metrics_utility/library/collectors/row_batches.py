"""Opt-in output adapter for SQL collectors that pass their result through unchanged."""

from contextlib import contextmanager
from functools import partial
from itertools import chain


class RowBatchOutput:
    """Return column names and batches of native DB values instead of a pandas frame.

    Use inside a transaction on a Django PostgreSQL connection. The collector's
    ``gather()`` returns a context manager; exiting it closes the server-side
    cursor even when a consumer stops early. Existing collector defaults do not change.
    """

    def __init__(self, batch_size=2048):
        if batch_size < 1:
            raise ValueError('batch_size must be positive')
        self.batch_size = batch_size

    @contextmanager
    def sql(self, db, query, params=None):
        if db.vendor != 'postgresql' or not db.in_atomic_block:
            raise ValueError('RowBatchOutput requires an active PostgreSQL transaction')
        with db.chunked_cursor() as cursor:
            cursor.execute(query, params)
            fetch = partial(cursor.fetchmany, self.batch_size)
            first = fetch()  # Some server cursors populate description on the first fetch.
            self.description = cursor.description  # Native type OIDs, including when the result is empty.
            columns = tuple(column[0] for column in cursor.description)
            yield columns, chain((first,), iter(fetch, [])) if first else iter(())

    def sql_keyset(self, db, build_page, next_marker, page_size=10000):
        """Stream the unbounded, ordered query using one PostgreSQL server cursor."""
        query, params = build_page(None, None)
        return self.sql(db, query, params)
