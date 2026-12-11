"""Collector output helpers, SQL execution utilities, and the ``@collector`` decorator."""

import csv
import io
import operator
import os
import shutil
import sys
import tempfile

from collections.abc import Iterable, Mapping
from contextlib import contextmanager, suppress
from datetime import UTC, datetime

from ..csv_file_splitter import CsvFileSplitter


# default in db collectors
# outputs a pandas DataFrame for SQL
class DataframeOutput:
    """Output adapter used by DB-backed library collectors to return a pandas DataFrame."""

    def sql(self, db, query, params=None):
        """Execute *query* and return a pandas DataFrame.

        Args:
            db: Django database connection.
            query: SQL query string.
            params: Optional sequence of bound query parameters.

        Returns:
            pandas DataFrame with the query results.
        """
        return _copy_table_pandas(db, query, params)

    def sql_mapped(self, db, query, mapper, *, private_columns, params=None):
        """Map rows before constructing a DataFrame, excluding private source columns."""
        import pandas as pd

        with _mapped_query(db, query, mapper, private_columns, params) as (columns, rows):
            return pd.DataFrame(list(rows), columns=columns)

    def sql_keyset_mapped(self, db, build_page, next_marker, mapper, *, private_columns, page_size=10000):
        """Fetch sanitized keyset pages without retaining private columns."""
        import pandas as pd

        marker = None
        frames = []
        while True:
            query, params = build_page(marker, page_size)
            frame = self.sql_mapped(db, query, mapper, private_columns=private_columns, params=params)
            if not frame.empty:
                frames.append(frame)
            if len(frame) < page_size:
                break
            marker = next_marker(frame.iloc[-1])
        if not frames:
            return frame
        return frames[0] if len(frames) == 1 else pd.concat(frames, ignore_index=True)

    def sql_keyset(self, db, build_page, next_marker, page_size=10000):
        """Fetch a keyset-paginated result set and return it as a single DataFrame.

        Pages of at most *page_size* rows are fetched in order, advancing a marker to
        the last row of each page, until a short (or empty) page is reached. This
        streams large result sets without a single giant query/sort.

        Args:
            db: Django database connection.
            build_page: Callable ``(marker, limit) -> (query, params)`` building the
                query for one page. Must apply ``limit`` and, when *marker* is not
                None, only return rows ordered strictly after it.
            next_marker: Callable ``(row) -> marker`` extracting the keyset marker
                from the last row of a page (a pandas Series).
            page_size: Maximum number of rows fetched per page.

        Returns:
            pandas DataFrame with all pages concatenated (empty with columns if no rows).
        """
        import pandas as pd

        marker = None
        frames = []
        while True:
            query, params = build_page(marker, page_size)
            df = _copy_table_pandas(db, query, params)
            # Skip empty pages: concatenating an all-object empty frame would
            # downgrade every column's dtype to object. A trailing empty page
            # happens whenever the row count is an exact multiple of page_size.
            if not df.empty:
                frames.append(df)
            if len(df) < page_size:
                break
            marker = next_marker(df.iloc[-1])

        if not frames:
            # No rows at all: return the last (empty) frame so callers still get the columns.
            return df
        return frames[0] if len(frames) == 1 else pd.concat(frames, ignore_index=True)


# default in dict collectors
# outputs a dict
class DictOutput:
    """Output adapter for collectors that return a plain Python dict."""

    def dict(self, data):
        """Validate and return a dict, or None.

        Args:
            data: Must be a dict or None.

        Returns:
            The dict unchanged, or None.

        Raises:
            TypeError: If *data* is neither a dict nor None.
        """
        if data is None:
            return None

        if type(data) is not dict:
            raise TypeError('data must be a dict, or None')

        return data


@contextmanager
def _export_stage(full_path):
    """Create a private per-export staging directory inside *full_path*.

    Yields the filespec prefix for :class:`CsvFileSplitter`. On success the
    directory is left in place so the consumer can package the files (the
    staging tree is removed by the collector's final cleanup). On failure the
    directory and any partial output are removed, preserving the exception.
    """
    stage_dir = tempfile.mkdtemp(prefix='export-', dir=full_path)
    try:
        yield os.path.join(stage_dir, 'export')
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise


# passed from cli to collectors
# outputs a list of CSV filenames for SQL, keeps dict intact
# .as_* functions take a whole collector, pass self as output
class CollectionOutput(DictOutput):
    """Output adapter passed from the CLI to collectors.

    CSV collectors write files to ``full_path`` and return a list of file paths.
    JSON collectors return a dict (handled by the :class:`DictOutput` base class).
    """

    def __init__(self, full_path):
        """Initialise with the directory where CSV output files will be written.

        Args:
            full_path: Absolute path to the staging directory.
        """
        self.full_path = full_path

    # takes a list of filenames, returns the same
    def files(self, filenames):
        """Validate and return a list of CSV file paths.

        Args:
            filenames: Must be a list of path strings or None.

        Returns:
            The list unchanged, or None.

        Raises:
            TypeError: If *filenames* is neither a list nor None.
        """
        if filenames is None:
            return None

        if type(filenames) is not list:
            raise TypeError('filenames must be a list, or None')

        return filenames

    # takes a collector, returns a dict
    def as_dict(self, collector):
        """Gather from *collector* and return the result as a dict.

        Args:
            collector: A collector object with a ``gather(output=…)`` method.

        Returns:
            The gathered dict, or None.
        """
        return self.dict(collector.gather(output=self))

    # takes a collector, returns a list of filenames
    def as_files(self, collector):
        """Gather from *collector* and return the result as a list of file paths.

        Args:
            collector: A collector object with a ``gather(output=…)`` method.

        Returns:
            List of CSV file paths, or None.
        """
        return self.files(collector.gather(output=self))

    def sql(self, db, query, params=None):
        with _export_stage(self.full_path) as filespec:
            if getattr(db, 'vendor', None) == 'microsoft':
                return _stream_table_files(db, query, filespec, params)
            return _copy_table_files(db, query, filespec, params)

    def sql_mapped(self, db, query, mapper, *, private_columns, params=None):
        """Stream mapped rows to CSV without writing private source columns."""
        with _export_stage(self.full_path) as filespec:
            file = CsvFileSplitter(filespec=filespec)
            is_sql_server = getattr(db, 'vendor', None) == 'microsoft'
            try:
                with _mapped_query(db, query, mapper, private_columns, params) as (columns, rows):
                    writer = _csv_file_writer(file, columns)
                    for row in rows:
                        _write_csv_row(file, writer, _sql_server_csv_row(row) if is_sql_server else row)
            except BaseException:
                with suppress(OSError):
                    file.currentfile.close()
                raise
            return file.file_list(keep_empty=True)

    def sql_keyset_mapped(self, db, build_page, next_marker, mapper, *, private_columns, page_size=10000):
        """Stream sanitized rows without pagination for CSV output."""
        query, params = build_page(None, None)
        return self.sql_mapped(db, query, mapper, private_columns=private_columns, params=params)

    def sql_keyset(self, db, build_page, next_marker, page_size=10000):
        """Stream the full result set to CSV files using a single query.

        PostgreSQL uses COPY; SQL Server reads bounded cursor batches. Keyset
        pagination is unnecessary here: the whole result set is requested in one
        query (no marker, no LIMIT). *next_marker* and *page_size* are ignored.

        Args:
            db: Django database connection.
            build_page: Callable ``(marker, limit) -> (query, params)``; called once
                as ``build_page(None, None)`` for the full result set.
            next_marker: Unused (accepted for interface parity).
            page_size: Unused (accepted for interface parity).

        Returns:
            List of CSV file paths.
        """
        query, params = build_page(None, None)
        return self.sql(db, query, params)


def date_where(field, since, until, *, vendor=None):
    """Build a SQL WHERE clause fragment that filters *field* to the [since, until) window.

    Args:
        field: Column name (should be a hardcoded literal, not user input).
        since: Optional timezone-aware datetime for the inclusive lower bound.
        until: Optional timezone-aware datetime for the exclusive upper bound.
        vendor: Django database vendor, when known.

    Returns:
        SQL fragment string (e.g. ``"( created >= '…' AND created < '…' )"``),
        or ``'true'`` if neither bound is specified.

    Raises:
        TypeError: If *since* or *until* is not None and not a datetime.
        ValueError: If *since* or *until* is timezone-naive.
    """
    for name, value in [('since', since), ('until', until)]:
        if value is not None and not isinstance(value, datetime):
            raise TypeError(f'date_where: {name} must be a datetime, got {type(value).__name__}')
        if value is not None and value.tzinfo is None:
            raise ValueError(f'date_where: {name} must be timezone-aware')

    if vendor == 'microsoft':
        since = since.astimezone(UTC) if since is not None else None
        until = until.astimezone(UTC) if until is not None else None

    if since and until:
        return f"( {field} >= '{since.isoformat()}' AND {field} < '{until.isoformat()}' )"

    if since:
        return f"( {field} >= '{since.isoformat()}' )"

    if until:
        return f"( {field} < '{until.isoformat()}' )"

    return '1=1' if vendor == 'microsoft' else 'true'


def decode_sql_server_json_columns(result, columns):
    """Restore PostgreSQL-decoded JSON values in DataFrame collector output."""
    import json

    import pandas as pd

    if isinstance(result, pd.DataFrame):

        def decode(value):
            if isinstance(value, str):
                return json.loads(value)
            if value is None or (not isinstance(value, (list, dict)) and pd.isna(value)):
                return None
            return value

        for column in columns:
            result[column] = result[column].map(decode)
    return result


def decode_sql_server_array_columns(result, columns):
    """Restore PostgreSQL array values in DataFrame collector output.

    SQL Server collectors emit PostgreSQL array text (``{2,3}``) so that CSV
    output matches PostgreSQL's COPY output. DataFrame output is decoded back to
    Python lists, matching PostgreSQL array columns.

    Kept separate from ``decode_sql_server_json_columns``: that decoder handles
    genuine JSON values (which may be objects starting with ``{``), so it cannot
    also treat ``{...}`` as an array.
    """
    import pandas as pd

    if isinstance(result, pd.DataFrame):

        def decode(value):
            if isinstance(value, str):
                if not (value.startswith('{') and value.endswith('}')):
                    raise ValueError('unexpected SQL Server array text')
                inner = value[1:-1]
                return [int(item) for item in inner.split(',')] if inner else []
            if value is None or (not isinstance(value, (list, dict)) and pd.isna(value)):
                return None
            return value

        for column in columns:
            result[column] = result[column].map(decode)
    return result


def _is_dataframe(values) -> bool:
    """Return whether *values* is a pandas DataFrame, checked by type without importing pandas."""
    # When pandas has not been imported, no DataFrame can exist.
    pandas = sys.modules.get('pandas')
    return pandas is not None and isinstance(values, pandas.DataFrame)


def as_list(values, name: str, expected: str = 'an iterable') -> list:
    """Return *values* as a list, or raise ``ValueError`` when they cannot be used as a flat list of values.

    Any iterable is accepted (list, tuple, set, generator, numpy array, pandas Series) except a string, bytes,
    a mapping or a DataFrame: iterating those yields characters, keys or column labels instead of values. The
    error message names only the type, never the whole (possibly large) input.

    Args:
        values: The values to convert.
        name: Argument name used in the error message.
        expected: Description of the expected value used in the error message.
    """
    if isinstance(values, (str, bytes, bytearray, memoryview, Mapping)) or not isinstance(values, Iterable) or _is_dataframe(values):
        raise ValueError(f'{name} must be {expected}, got {type(values).__name__}')
    try:
        iterator = iter(values)
    except TypeError:
        # e.g. a 0-d numpy array, which claims to be iterable but cannot be iterated
        raise ValueError(f'{name} must be {expected}, got {type(values).__name__}') from None
    # Errors raised while iterating (e.g. inside a generator) propagate unchanged.
    return list(iterator)


# Integer lists are bound as ``bigint[]`` (e.g. ``main_unifiedjob.id``, an ``integer`` column).
_BIGINT_MIN = -(2**63)
_BIGINT_MAX = 2**63 - 1


def _is_bool(value) -> bool:
    """Return whether *value* is a Python or numpy boolean, checked without importing numpy."""
    # Older numpy versions accept ``operator.index(numpy.True_)``, so a boolean mask would turn into 0 and 1.
    numpy = sys.modules.get('numpy')
    return isinstance(value, bool) or (numpy is not None and isinstance(value, numpy.bool_))


def _to_int(value) -> int | None:
    """Return integer-like *value* as an int, or None; booleans (Python or numpy), floats and strings give None.

    ``operator.index`` accepts integer-like values (e.g. numpy integers from a DataFrame) and returns an int.
    """
    if _is_bool(value):
        return None
    try:
        return operator.index(value)
    except TypeError:
        return None


def as_int(value, name: str) -> int:
    """Return integer-like *value* as an int, or raise ``ValueError('<name> must be an integer, got <value>')``.

    Accepts ints and integer-like values such as numpy integers; booleans (Python or numpy), floats and strings
    are rejected.
    """
    result = _to_int(value)
    if result is None:
        raise ValueError(f'{name} must be an integer, got {value!r}')
    return result


def as_int_list(values, name: str) -> list[int]:
    """Return *values* as a list of ints in the bigint range, or raise ``ValueError``.

    Accepts what :func:`as_list` accepts, with elements that :func:`as_int` accepts. Error messages name only
    the offending element or the type, never the whole (possibly large) input.
    """
    validated = []
    for item in as_list(values, name, 'an iterable of integers'):
        value = _to_int(item)
        if value is None:
            raise ValueError(f'{name} must contain integers, got {item!r}')
        if not _BIGINT_MIN <= value <= _BIGINT_MAX:
            raise ValueError(f'{name} must contain integers in the bigint range, got {item!r}')
        validated.append(value)
    return validated


def collector(func):
    """Decorator that creates a collector class and returns a constructor function."""

    class CollectorClass:
        fn = staticmethod(func)
        key = func.__name__

        def __init__(self, **kwargs):
            self.kwargs = kwargs

        def gather(self, **kwargs):
            return self.fn(**self.kwargs, **kwargs)

    def constructor(**kwargs):
        return CollectorClass(**kwargs)

    return constructor


def ensure_functions(db):
    """Create the custom PostgreSQL helper functions used by collectors if missing.

    Installs ``metrics_utility_parse_yaml_field`` and
    ``metrics_utility_is_valid_json`` into the active database connection.
    Existing functions are left untouched so newer Controller implementations
    can provide hardened versions of these helpers.

    Args:
        db: Django database connection.
    """
    with db.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                to_regprocedure('metrics_utility_parse_yaml_field(text,text)') IS NOT NULL,
                to_regprocedure('metrics_utility_is_valid_json(text)') IS NOT NULL
            """
        )
        existing = cursor.fetchone()
        missing = {name for name, present in zip(_YAML_JSON_FUNCTIONS, existing, strict=True) if not present}

        if missing:
            cursor.execute(_yaml_json_functions(missing))


def host_functions_available(db):
    """Check whether both PostgreSQL host helpers resolve on the current search path."""
    with db.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                to_regprocedure('metrics_utility_parse_yaml_field(text,text)') IS NOT NULL,
                to_regprocedure('metrics_utility_is_valid_json(text)') IS NOT NULL
            """
        )
        return all(cursor.fetchone())


def _copy_table_files(db, query, filespec, params=None):
    file = CsvFileSplitter(filespec=filespec)

    try:
        with db.cursor() as cursor:
            copy_query = f'COPY ({query}) TO STDOUT WITH CSV HEADER'

            with cursor.copy(copy_query, params) as copy:
                while data := copy.read():
                    byte_data = bytes(data)
                    file.write(byte_data.decode())
    except BaseException:
        with suppress(OSError):
            file.currentfile.close()
        raise

    return file.file_list(keep_empty=True)


def _stream_table_files(db, query, filespec, params=None):
    """Write SQL Server results incrementally, without modifying the database."""
    file = CsvFileSplitter(filespec=filespec)
    try:
        with db.cursor() as cursor:
            if params is None:
                cursor.execute(query)
            else:
                cursor.execute(query, params)
            writer = _csv_file_writer(file, [description[0] for description in cursor.description])
            while batch := cursor.fetchmany(16):
                for row in batch:
                    _write_csv_row(file, writer, _sql_server_csv_row(row))
        return file.file_list(keep_empty=True)
    except BaseException:
        with suppress(OSError):
            file.currentfile.close()
        for filename in file.files:
            with suppress(OSError):
                os.remove(filename)
        raise


def _csv_file_writer(file, columns):
    """Initialize a splitter with the complete, possibly multiline CSV header."""
    buffer = io.StringIO(newline='')
    csv.writer(buffer, lineterminator='\n', quoting=csv.QUOTE_NOTNULL).writerow(columns)
    header = buffer.getvalue()
    file.header = header[:-1]
    file.write(header)
    return csv.writer(file, lineterminator='\n', quoting=csv.QUOTE_NOTNULL)


def _write_csv_row(file, writer, row):
    """Use COPY-compatible nulls and boolean values in a CSV row."""
    if len(row) == 1 and row[0] is None:
        # csv.writer refuses a single unquoted empty field.
        file.write('\n')
    else:
        writer.writerow('t' if value is True else 'f' if value is False else value for value in row)


def _sql_server_utc_row(row):
    """Restore UTC on naive Django SQL Server timestamps, leaving other values untouched.

    pyodbc returns datetime2 as datetime, date as date, and time as time. Using
    the value rather than the column name also handles aliases and expressions.
    """
    return tuple(value.replace(tzinfo=UTC) if isinstance(value, datetime) and value.utcoffset() is None else value for value in row)


def _sql_server_csv_row(row):
    """Render SQL Server timestamps like PostgreSQL COPY in an ISO/UTC session."""
    formatted = []
    for value in row:
        if isinstance(value, datetime):
            if value.utcoffset() is not None:
                # datetimeoffset is an instant; converting it can change the date.
                value = value.astimezone(UTC)
            # Naive datetime2 values are UTC. COPY uses +00 and trims fractional zeros.
            timestamp = value.replace(tzinfo=None).isoformat(sep=' ', timespec='microseconds')
            value = timestamp.rstrip('0').removesuffix('.') + '+00'
        formatted.append(value)
    return formatted


def _copy_table_pandas(db, query, params=None):
    import pandas as pd

    # Execute query and create DataFrame from results
    # Using cursor approach since pd.read_sql doesn't work well with psycopg3
    with db.cursor() as cursor:
        cursor.execute(query, params)

        # Get column names from cursor description
        columns = [desc[0] for desc in cursor.description]

        # Fetch all rows
        rows = cursor.fetchall()
        if getattr(db, 'vendor', None) == 'microsoft':
            rows = [_sql_server_utc_row(row) for row in rows]

        # Create DataFrame
        df = pd.DataFrame(rows, columns=columns)

    return df


@contextmanager
def _mapped_query(db, query, mapper, private_columns, params=None):
    """Yield mapped public rows while the database cursor is open."""
    with db.cursor() as cursor:
        if params is None:
            cursor.execute(query)
        else:
            cursor.execute(query, params)
        columns = [description[0] for description in cursor.description]
        if len(set(columns)) != len(columns) or not set(private_columns).issubset(columns):
            raise ValueError('mapped query has ambiguous or missing private columns')
        public_columns = [column for column in columns if column not in private_columns]

        def mapped_rows():
            # Keep transient private source data bounded, including large host variables.
            while batch := cursor.fetchmany(16):
                for row in batch:
                    if getattr(db, 'vendor', None) == 'microsoft':
                        row = _sql_server_utc_row(row)
                    mapped = mapper(dict(zip(columns, row, strict=True)))
                    yield [mapped[column] for column in public_columns]

        yield public_columns, mapped_rows()


_YAML_JSON_FUNCTIONS = (
    'metrics_utility_parse_yaml_field',
    'metrics_utility_is_valid_json',
)


def _yaml_json_functions(missing):
    """Return definitions for the missing custom PostgreSQL helper functions."""
    definitions = []
    if 'metrics_utility_parse_yaml_field' in missing:
        definitions.append(
            """
        -- Define function for parsing field out of yaml encoded as text
        CREATE FUNCTION metrics_utility_parse_yaml_field(
            str text,
            field text
        )
        RETURNS text AS
        $$
        DECLARE
            line_re text;
            field_re text;
        BEGIN
            field_re := ' *[:=] *(.+?) *$';
            line_re := '(?n)^' || field || field_re;
            RETURN trim(both '"' from substring(str from line_re) );
        END;
        $$
        LANGUAGE plpgsql;
            """
        )

    if 'metrics_utility_is_valid_json' in missing:
        definitions.append(
            """
        -- Define function to check if field is a valid json
        CREATE FUNCTION metrics_utility_is_valid_json(p_json text)
            returns boolean
        AS
        $$
        BEGIN
            RETURN (p_json::json is not null);
        EXCEPTION
            WHEN others
            THEN RETURN false;
        END;
        $$
        LANGUAGE plpgsql;
            """
        )

    return '\n'.join(definitions)
