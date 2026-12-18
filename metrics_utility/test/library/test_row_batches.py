from unittest.mock import MagicMock, call

import pytest

from metrics_utility.library.collectors.row_batches import RowBatchOutput


def test_native_batches_include_the_initial_fetch_and_close_the_cursor():
    db = MagicMock(vendor='postgresql', in_atomic_block=True)
    context = db.chunked_cursor.return_value
    cursor = context.__enter__.return_value
    cursor.description = [('job_id', 20)]
    first = [(2**53 + 1,), (None,)]
    cursor.fetchmany.side_effect = [first, [(3,)], []]
    output = RowBatchOutput(batch_size=2)

    with output.sql(db, 'SELECT job_id FROM fixture WHERE org_id = %s', [7]) as (columns, batches):
        assert columns == ('job_id',)
        assert output.description[0][1] == 20
        assert list(batches) == [first, [(3,)]]

    cursor.execute.assert_called_once_with('SELECT job_id FROM fixture WHERE org_id = %s', [7])
    assert cursor.fetchmany.call_args_list == [call(2), call(2), call(2)]
    context.__exit__.assert_called_once()


def test_early_exit_does_not_fetch_the_remaining_rows():
    db = MagicMock(vendor='postgresql', in_atomic_block=True)
    context = db.chunked_cursor.return_value
    cursor = context.__enter__.return_value
    cursor.description = [('id', 23)]
    cursor.fetchmany.return_value = [(1,)]
    with RowBatchOutput(1).sql(db, 'SELECT id FROM fixture') as (_, batches):
        assert next(batches) == [(1,)]
    cursor.fetchmany.assert_called_once_with(1)
    context.__exit__.assert_called_once()


@pytest.mark.parametrize(('vendor', 'atomic'), [('postgresql', False), ('sqlite', True)])
def test_streaming_requires_postgresql_transaction(vendor, atomic):
    db = MagicMock(vendor=vendor, in_atomic_block=atomic)
    with pytest.raises(ValueError, match='active PostgreSQL transaction'), RowBatchOutput().sql(db, 'SELECT 1'):
        pytest.fail('opened cursor outside a supported transaction')
    db.chunked_cursor.assert_not_called()
