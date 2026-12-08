import pandas as pd

import tools


def make_chunks():
    return iter([
        pd.DataFrame([
            {'_id': 'a1', '100a': 'Novák, Jan'},
            {'_id': 'a2', '100a': ''},
        ]),
        pd.DataFrame([
            {'_id': 'a3', '100a': None},
            {'_id': 'a4', '100a': 'Dvořák, Petr'},
        ]),
    ])


def test_rows_without_deferred_skip_empty_names():
    deferred = []
    result = [(row['_id'], is_retry) for row, is_retry in tools.iterate_rows(make_chunks(), deferred)]
    assert result == [('a1', False), ('a4', False)]


def test_deferred_rows_come_once_at_the_end():
    deferred = []
    result = []
    for row, is_retry in tools.iterate_rows(make_chunks(), deferred):
        result.append((row['_id'], is_retry))
        # the write of a1 fails during the main pass, the retry fails again
        if row['_id'] == 'a1':
            if not is_retry:
                deferred.append(row)
            else:
                assert deferred == []
    assert result == [('a1', False), ('a4', False), ('a1', True)]


def test_row_deferred_during_retry_pass_is_not_repeated():
    deferred = []
    result = []
    for row, is_retry in tools.iterate_rows(make_chunks(), deferred):
        result.append((row['_id'], is_retry))
        # a careless caller defers in the retry pass too; the generator must still end
        deferred.append(row)
    assert result == [('a1', False), ('a4', False), ('a1', True), ('a4', True)]
