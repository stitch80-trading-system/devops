"""
results_db.py: shared Postgres access for the Phase 7 sweep's results tables
(docker/init-scripts/007-backtest-results.sql). Uses the scratch_db fixture
from scripts/tests/conftest.py -- migrations 006 and 007 are already applied
there, the same throwaway-database pattern test_migration_007.py itself uses,
so these tests run against real DDL (real FK, real UNIQUE index, real JSONB
column) rather than a mock.
"""
from datetime import date

import psycopg2
import psycopg2.extensions
import pytest

import results_db
# backtest-analyzer/ema_wave/selection.py; bare import resolved via
# conftest.py's EMA_WAVE_DIR sys.path insertion.
import selection

EXPORT = dict(filter_mode='NONE', filter_threshold=None, entry_toggles='E,M,R')


def _row(**overrides):
    """A full backtest_result row shaped like ema_wave.sweep.sweep_one's
    return value, MINUS the four fields run_sweep.py stamps on per export
    (filter_mode, filter_threshold, entry_toggles, run_id) -- callers add
    those via _stamp, mirroring the real division of labour."""
    row = {
        'symbol': 'BTCUSDT', 'interval': '1d', 'variant': 'V1-SL',
        'stop_strategy': 'ATR_OFFSET', 'eval_window': 'full', 'signal_type': None,
        'signals': 42, 'metrics': {'total': 40, 'profit_factor': 1.5},
        'tier': 'A', 'data_source': 'venue', 'may_gate_capital': True,
        'capital_eligible': True, 'costs_modelled': True, 'filter_fidelity': 'engine',
    }
    row.update(overrides)
    return row


def _stamp(rows, **export):
    out = []
    for r in rows:
        stamped = dict(r)
        stamped.update(export)
        out.append(stamped)
    return out


def _open(conn, run_uid, **overrides):
    kwargs = dict(registry_store='postgres', split_date=date(2025, 3, 28),
                  git_sha='deadbeef', universe_version_id=None)
    kwargs.update(overrides)
    return results_db.open_run(conn, run_uid, **kwargs)


# ── open_run ──────────────────────────────────────────────────────────────

def test_open_run_creates_a_row_that_round_trips(scratch_db):
    run_id = _open(scratch_db, 't-roundtrip', registry_store='postgres',
                    split_date=date(2025, 3, 28), git_sha='abc123', universe_version_id=None)
    with scratch_db.cursor() as cur:
        cur.execute('SELECT run_uid, registry_store, split_date, git_sha, universe_version_id '
                    'FROM backtest_run WHERE id = %s', (run_id,))
        row = cur.fetchone()
    assert row == ('t-roundtrip', 'postgres', date(2025, 3, 28), 'abc123', None)


def test_open_run_is_idempotent_by_run_uid(scratch_db):
    """
    The resumability hinge: re-invoking run_sweep.py with the same --run-uid
    must land on the SAME run_id, not create a second backtest_run row --
    otherwise every export already committed under the first row would be
    invisible to the resumed run's delete-before-insert logic, and it would
    silently redo (and duplicate, modulo the unique index) everything.
    """
    first = _open(scratch_db, 't-idempotent', registry_store='postgres',
                  split_date=date(2025, 3, 28), git_sha='sha-1', universe_version_id=None)
    second = _open(scratch_db, 't-idempotent', registry_store='csv',
                   split_date=date(2020, 1, 1), git_sha='sha-2', universe_version_id=None)
    assert first == second
    with scratch_db.cursor() as cur:
        cur.execute('SELECT count(*) FROM backtest_run WHERE run_uid = %s', ('t-idempotent',))
        assert cur.fetchone()[0] == 1
        # The second call's (different) arguments must not overwrite the
        # first call's recorded provenance.
        cur.execute('SELECT registry_store, git_sha FROM backtest_run WHERE id = %s', (first,))
        assert cur.fetchone() == ('postgres', 'sha-1')


def test_close_run_sets_finished_at(scratch_db):
    run_id = _open(scratch_db, 't-close')
    with scratch_db.cursor() as cur:
        cur.execute('SELECT finished_at FROM backtest_run WHERE id = %s', (run_id,))
        assert cur.fetchone()[0] is None
    results_db.close_run(scratch_db, run_id)
    with scratch_db.cursor() as cur:
        cur.execute('SELECT finished_at FROM backtest_run WHERE id = %s', (run_id,))
        assert cur.fetchone()[0] is not None


# ── insert_results ────────────────────────────────────────────────────────

def test_insert_results_round_trips_every_column(scratch_db):
    run_id = _open(scratch_db, 't-insert-roundtrip')
    rows = _stamp([_row()], **EXPORT)
    n = results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.commit()
    assert n == 1
    with scratch_db.cursor() as cur:
        cur.execute(
            "SELECT symbol, interval, variant, stop_strategy, filter_mode, "
            "filter_threshold, entry_toggles, eval_window, signal_type, tier, "
            "data_source, may_gate_capital, capital_eligible, filter_fidelity, "
            "costs_modelled, signals, metrics FROM backtest_result WHERE run_id = %s",
            (run_id,))
        got = cur.fetchone()
    assert got == ('BTCUSDT', '1d', 'V1-SL', 'ATR_OFFSET', 'NONE', None, 'E,M,R', 'full',
                    None, 'A', 'venue', True, True, 'engine', True, 42,
                    {'total': 40, 'profit_factor': 1.5})


def test_insert_results_with_no_rows_is_a_noop(scratch_db):
    run_id = _open(scratch_db, 't-empty')
    assert results_db.insert_results(scratch_db, run_id, []) == 0


def test_duplicate_cell_raises_unique_violation(scratch_db):
    run_id = _open(scratch_db, 't-dup')
    rows = _stamp([_row()], **EXPORT)
    results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.commit()
    with pytest.raises(psycopg2.errors.UniqueViolation):
        results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.rollback()


def test_metrics_jsonb_survives_a_nested_round_trip(scratch_db):
    run_id = _open(scratch_db, 't-jsonb')
    nested = {'total': 40, 'gross_profit': 1234.5, 'nested': {'a': [1, 2, 3], 'b': None}}
    rows = _stamp([_row(metrics=nested)], **EXPORT)
    results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.commit()
    with scratch_db.cursor() as cur:
        cur.execute('SELECT metrics FROM backtest_result WHERE run_id = %s', (run_id,))
        got = cur.fetchone()[0]
    assert got == nested


def test_none_metrics_survive_as_jsonb_null_not_sql_null(scratch_db):
    """
    A window with zero trades carries metrics=None out of sweep_one
    (compute_stats' own "no data" signal -- see
    backtest-analyzer/tests/test_sweep.py's
    test_empty_window_row_carries_none_metrics_not_a_zero_dict).
    backtest_result.metrics is NOT NULL, so this must persist as the JSONB
    scalar `null`, never as a SQL NULL -- the NOT NULL constraint would reject
    a real SQL NULL outright, and psycopg2.extras.Json(None) is what makes the
    difference: it encodes to the SQL literal 'null', which casts to a jsonb
    value that IS non-NULL, just null-content.
    """
    run_id = _open(scratch_db, 't-none-metrics')
    rows = _stamp([_row(eval_window='test', metrics=None)], **EXPORT)
    results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.commit()
    with scratch_db.cursor() as cur:
        cur.execute("SELECT metrics, metrics IS NULL, metrics::text "
                    "FROM backtest_result WHERE run_id = %s", (run_id,))
        metrics, is_sql_null, raw_text = cur.fetchone()
    assert is_sql_null is False, 'must be a real (non-NULL) jsonb value, not SQL NULL'
    assert raw_text == 'null'
    assert metrics is None  # psycopg2 decodes the jsonb scalar `null` back to Python None


def test_infinite_profit_factor_is_stored_as_jsonb_null_not_a_text_token(scratch_db):
    """
    analyze.compute_stats returns profit_factor=float('inf') whenever a slice
    has zero losing trades (gross_loss == 0) -- a real, correct analyzer
    answer, not an edge case to suppress; it is the very first thing the real
    ADX-25p0__ERV sweep hit on its first insert. psycopg2.extras.Json uses
    json.dumps, which happily emits the bare token `Infinity` -- valid Python/
    JS, NOT valid JSON per RFC 8259 -- and Postgres's jsonb parser rejects it
    outright (InvalidTextRepresentation: Token "Infinity" is invalid).

    Originally fixed by storing the TEXT token 'Infinity' (a JSON string).
    task-11-brief.md CRITICAL: that was the wrong replacement -- a string-typed
    profit_factor round-trips out of Postgres as the Python str 'Infinity',
    and ema_wave.selection._survives_guards' `math.isfinite(pf)` raises
    TypeError on a str, so the ~1M rows this sweep produces were not readable
    by the consumer already in the tree (see
    test_infinite_profit_factor_round_trips_through_results_db_and_survives_guards
    below for the actual boundary). Fixed for real by mapping to None instead,
    matching report_json._sanitize's own convention for the same non-finite-
    float problem (see _json_safe's docstring for the full reasoning) --
    metrics.profit_factor = null reads as "undefined", which selection.py's
    `pf is None` guard already existed to consume, and is a different null
    than metrics itself being None ("no data" -- see
    test_none_metrics_survive_as_jsonb_null_not_sql_null above).
    """
    run_id = _open(scratch_db, 't-infinite-pf')
    metrics = {'profit_factor': float('inf'), 'total': 5, 'avg_loss': 0.0}
    rows = _stamp([_row(metrics=metrics)], **EXPORT)
    results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.commit()
    with scratch_db.cursor() as cur:
        cur.execute('SELECT metrics, metrics::text FROM backtest_result WHERE run_id = %s',
                    (run_id,))
        got, raw_text = cur.fetchone()
    assert got['profit_factor'] is None
    assert '"profit_factor": null' in raw_text  # a real JSONB null, not the string "Infinity"
    assert got['total'] == 5 and got['avg_loss'] == 0.0  # untouched fields round-trip normally


def test_negative_infinity_and_nan_are_also_sanitized_and_nested(scratch_db):
    run_id = _open(scratch_db, 't-nan-neginf')
    metrics = {'a': float('-inf'), 'b': float('nan'), 'c': 3.5,
               'nested': {'d': float('inf'), 'e': [1.0, float('inf')]}}
    rows = _stamp([_row(metrics=metrics)], **EXPORT)
    results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.commit()
    with scratch_db.cursor() as cur:
        cur.execute('SELECT metrics FROM backtest_result WHERE run_id = %s', (run_id,))
        got = cur.fetchone()[0]
    assert got == {'a': None, 'b': None, 'c': 3.5, 'nested': {'d': None, 'e': [1.0, None]}}


def test_infinite_profit_factor_round_trips_through_results_db_and_survives_guards(scratch_db):
    """
    Task 11 CRITICAL finding, the actual boundary test: neither this file's
    own stored-form assertions (Python floats in, a DB row's shape checked)
    nor test_selection.py's guard tests (in-memory Python floats/None, never
    touching a DB) cross the seam where results_db writes and selection.py
    reads -- which is exactly how the old 'Infinity'-string bug survived both
    suites while breaking the real sweep. This test inserts a row with an
    infinite profit_factor through results_db, reads it back for real, and
    feeds the ACTUAL stored-and-reread metrics dict into
    selection._survives_guards.

    Under the old behaviour, `got['profit_factor']` comes back as the Python
    str 'Infinity', and `math.isfinite('Infinity')` raises TypeError inside
    the guard -- selection.py could not even evaluate this row, let alone
    rank it. Under the fix, it comes back as None, which
    `pf is None or not math.isfinite(pf)`'s first clause consumes cleanly:
    the guard correctly EXCLUDES the row (an all-winners slice has no real
    profit factor to rank on), without raising -- the same "infinite PF is
    unrankable" outcome guard 6 always intended, reached the correct way.
    """
    run_id = _open(scratch_db, 't-infinite-pf-guard')
    metrics = {'profit_factor': float('inf'), 'total': 50,
               'gross_profit': 1000.0, 'gross_loss': 0.0}
    # eval_window='train', capital_eligible=True and variant='V1-SL' are
    # _row()'s own defaults -- exactly what _survives_guards' other checks
    # require, so this row's only relevant question is the profit_factor one.
    original_row = _row(eval_window='train', metrics=metrics)
    results_db.insert_results(scratch_db, run_id, _stamp([original_row], **EXPORT))
    scratch_db.commit()

    with scratch_db.cursor() as cur:
        cur.execute('SELECT metrics FROM backtest_result WHERE run_id = %s', (run_id,))
        stored_metrics = cur.fetchone()[0]

    row_from_db = dict(original_row, metrics=stored_metrics)
    assert selection._survives_guards(row_from_db, min_trades=20) is False


def test_1000_rows_insert_in_one_statement(scratch_db):
    """
    Row-at-a-time across ~1M rows would be unusably slow (the brief's own
    scale warning) -- insert_results must batch via execute_values, not loop
    calling cur.execute() per row. Proven here by counting actual execute()
    calls on the real cursor (via a cursor_factory subclass -- psycopg2
    cursor instances have no __dict__, so a plain `cur.execute = spy`
    monkeypatch raises AttributeError; subclassing is the only way in).
    """
    run_id = _open(scratch_db, 't-batch')
    rows = _stamp([_row(symbol=f'SYM{i}', signals=i) for i in range(1000)], **EXPORT)

    calls = []

    class _CountingCursor(psycopg2.extensions.cursor):
        def execute(self, *a, **kw):
            calls.append(1)
            return super().execute(*a, **kw)

    original_factory = scratch_db.cursor_factory
    scratch_db.cursor_factory = _CountingCursor
    try:
        n = results_db.insert_results(scratch_db, run_id, rows)
    finally:
        scratch_db.cursor_factory = original_factory
    scratch_db.commit()

    assert n == 1000
    assert len(calls) == 1, f'expected exactly one execute() call for 1000 rows, got {len(calls)}'
    with scratch_db.cursor() as cur:
        cur.execute('SELECT count(*) FROM backtest_result WHERE run_id = %s', (run_id,))
        assert cur.fetchone()[0] == 1000


# ── delete_export_rows ───────────────────────────────────────────────────

def test_delete_export_rows_removes_only_that_export(scratch_db):
    run_id = _open(scratch_db, 't-delete')
    target = _stamp([_row(symbol='TARGET')], filter_mode='NONE', filter_threshold=None,
                     entry_toggles='E,M,R')
    other_toggles = _stamp([_row(symbol='OTHER-TOGGLES')], filter_mode='NONE',
                            filter_threshold=None, entry_toggles='E')
    other_filter = _stamp([_row(symbol='OTHER-FILTER')], filter_mode='ADX',
                           filter_threshold=15.0, entry_toggles='E,M,R')
    results_db.insert_results(scratch_db, run_id, target + other_toggles + other_filter)
    scratch_db.commit()

    deleted = results_db.delete_export_rows(scratch_db, run_id, 'NONE', None, 'E,M,R')
    scratch_db.commit()
    assert deleted == 1

    with scratch_db.cursor() as cur:
        cur.execute('SELECT symbol FROM backtest_result WHERE run_id = %s ORDER BY symbol',
                    (run_id,))
        remaining = {r[0] for r in cur.fetchall()}
    assert remaining == {'OTHER-FILTER', 'OTHER-TOGGLES'}


def test_delete_export_rows_matches_null_filter_threshold_correctly(scratch_db):
    """
    filter_threshold is NULL for the NONE and ATR filters. A naive
    'filter_threshold = %s' with threshold=None deletes zero rows (SQL NULL =
    NULL is NULL, never true) -- silently leaking a stale export's rows on
    every resume attempt for exactly the two filters that matter most (NONE
    is the baseline-adjacent config; ATR is a whole filter mode). This test
    pins IS NOT DISTINCT FROM (or equivalent) doing the right thing instead.
    """
    run_id = _open(scratch_db, 't-delete-null')
    rows = _stamp([_row()], filter_mode='ATR', filter_threshold=None, entry_toggles='E,M,R')
    results_db.insert_results(scratch_db, run_id, rows)
    scratch_db.commit()

    deleted = results_db.delete_export_rows(scratch_db, run_id, 'ATR', None, 'E,M,R')
    scratch_db.commit()
    assert deleted == 1
    with scratch_db.cursor() as cur:
        cur.execute('SELECT count(*) FROM backtest_result WHERE run_id = %s', (run_id,))
        assert cur.fetchone()[0] == 0


def test_delete_export_rows_is_scoped_to_its_own_run(scratch_db):
    """A delete for one run must never touch another run's rows, even for the
    identical filter/toggle key -- two concurrent or successive runs share
    the same key space otherwise."""
    run_a = _open(scratch_db, 't-scope-a')
    run_b = _open(scratch_db, 't-scope-b')
    results_db.insert_results(scratch_db, run_a, _stamp([_row(symbol='A')], **EXPORT))
    results_db.insert_results(scratch_db, run_b, _stamp([_row(symbol='B')], **EXPORT))
    scratch_db.commit()

    deleted = results_db.delete_export_rows(scratch_db, run_a, 'NONE', None, 'E,M,R')
    scratch_db.commit()
    assert deleted == 1

    # scratch_db is module-scoped (scripts/tests/conftest.py) and shared across
    # every test in this file, so scope explicitly to run_a/run_b rather than
    # asserting on the whole table.
    with scratch_db.cursor() as cur:
        cur.execute('SELECT run_id, symbol FROM backtest_result WHERE run_id IN (%s, %s) '
                    'ORDER BY run_id', (run_a, run_b))
        remaining = cur.fetchall()
    assert remaining == [(run_b, 'B')]


# ── distinct_export_keys ─────────────────────────────────────────────────

def test_distinct_export_keys_reflects_what_was_actually_inserted(scratch_db):
    """
    Task 11 IMPORTANT finding: close_run must not fire on the progress
    file's say-so alone. distinct_export_keys is the DB-side half of the
    fix -- the ground truth run_sweep.check_run_complete compares against
    discover_exports' own output before allowing close_run to run.
    """
    run_id = _open(scratch_db, 't-distinct-keys')
    results_db.insert_results(scratch_db, run_id,
                               _stamp([_row(symbol='A')], filter_mode='NONE',
                                      filter_threshold=None, entry_toggles='E,M,R'))
    results_db.insert_results(scratch_db, run_id,
                               _stamp([_row(symbol='B')], filter_mode='ADX',
                                      filter_threshold=15.0, entry_toggles='E'))
    scratch_db.commit()
    assert results_db.distinct_export_keys(scratch_db, run_id) == {
        ('NONE', None, 'E,M,R'), ('ADX', 15.0, 'E'),
    }


def test_distinct_export_keys_of_a_run_with_no_rows_is_empty(scratch_db):
    run_id = _open(scratch_db, 't-distinct-keys-empty')
    assert results_db.distinct_export_keys(scratch_db, run_id) == set()


def test_distinct_export_keys_is_scoped_to_its_own_run(scratch_db):
    run_a = _open(scratch_db, 't-dek-scope-a')
    run_b = _open(scratch_db, 't-dek-scope-b')
    results_db.insert_results(scratch_db, run_a, _stamp([_row(symbol='A')], **EXPORT))
    results_db.insert_results(scratch_db, run_b,
                               _stamp([_row(symbol='B')], filter_mode='ADX',
                                      filter_threshold=30.0, entry_toggles='E,M,R'))
    scratch_db.commit()
    assert results_db.distinct_export_keys(scratch_db, run_a) == {
        (EXPORT['filter_mode'], EXPORT['filter_threshold'], EXPORT['entry_toggles']),
    }
