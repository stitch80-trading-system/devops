"""
007-backtest-results.sql: the results tables.

Mirrors test_migration_006.py's approach -- the scratch_db fixture applies the
migration to a throwaway database, so these assertions run against real DDL
rather than a parsed copy of it.
"""
import psycopg2
import pytest


def _columns(conn, table):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name, is_nullable
            FROM information_schema.columns
            WHERE table_name = %s
            ORDER BY column_name
        """, (table,))
        return {r[0]: r[1] for r in cur.fetchall()}


def test_backtest_result_carries_every_sweep_dimension(scratch_db):
    cols = _columns(scratch_db, 'backtest_result')
    for dim in ('variant', 'stop_strategy', 'filter_mode', 'filter_threshold',
                'entry_toggles', 'eval_window', 'signal_type'):
        assert dim in cols, f'{dim} missing from backtest_result'


def test_backtest_result_carries_provenance(scratch_db):
    cols = _columns(scratch_db, 'backtest_result')
    for p in ('tier', 'data_source', 'may_gate_capital', 'capital_eligible',
              'filter_fidelity', 'costs_modelled'):
        assert p in cols, f'{p} missing from backtest_result'


def test_capital_eligible_is_separate_from_may_gate_capital(scratch_db):
    """
    active_universe.may_gate_capital is `tier='A' AND costs_modelled` with NO
    interval condition -- it is true for 79 rows at 4h. Phase 7 bars 4h from
    gating capital, so the two must be distinct columns, not one aliased twice.
    """
    cols = _columns(scratch_db, 'backtest_result')
    assert 'may_gate_capital' in cols and 'capital_eligible' in cols


def test_signal_type_null_means_aggregate(scratch_db):
    """NULL signal_type is the aggregate row, so the column must be nullable."""
    cols = _columns(scratch_db, 'backtest_result')
    assert cols['signal_type'] == 'YES'


def test_same_cell_cannot_be_inserted_twice(scratch_db):
    with scratch_db.cursor() as cur:
        cur.execute("INSERT INTO backtest_run (run_uid, registry_store) "
                    "VALUES ('t1','csv') RETURNING id")
        run_id = cur.fetchone()[0]
        row = ("""INSERT INTO backtest_result
                  (run_id, symbol, interval, variant, stop_strategy, filter_mode,
                   filter_threshold, entry_toggles, eval_window, signal_type,
                   tier, data_source, may_gate_capital, capital_eligible,
                   filter_fidelity, costs_modelled, signals, metrics)
                  VALUES (%s,'BTCUSDT','1d','V1-SL','ATR_OFFSET','NONE',
                          NULL,'E,M,R','full',NULL,
                          'A','venue',true,true,'engine',true,73,'{}'::jsonb)""",
               (run_id,))
        cur.execute(*row)
        with pytest.raises(psycopg2.errors.UniqueViolation):
            cur.execute(*row)
    scratch_db.rollback()


def test_best_config_unique_per_scope(scratch_db):
    with scratch_db.cursor() as cur:
        cur.execute("INSERT INTO backtest_run (run_uid, registry_store) "
                    "VALUES ('t2','csv') RETURNING id")
        run_id = cur.fetchone()[0]
        ins = ("""INSERT INTO instrument_best_config
                  (run_id, granularity_level, scope_key, variant, stop_strategy,
                   filter_mode, entry_toggles, train_signals, train_trades,
                   test_signals, test_trades, candidates_considered)
                  VALUES (%s,'L5','BTCUSDT:1d','V1-SL','ATR_OFFSET','NONE',
                          'E,M,R',45,40,28,25,270)""", (run_id,))
        cur.execute(*ins)
        with pytest.raises(psycopg2.errors.UniqueViolation):
            cur.execute(*ins)
    scratch_db.rollback()


def test_overrides_verified_defaults_false(scratch_db):
    """
    A config that has not cleared the holdout must never publish as verified.
    The default is the safety net; the selection step sets it explicitly.
    """
    with scratch_db.cursor() as cur:
        cur.execute("INSERT INTO backtest_run (run_uid, registry_store) "
                    "VALUES ('t3','csv') RETURNING id")
        run_id = cur.fetchone()[0]
        cur.execute("""INSERT INTO instrument_best_config
                       (run_id, granularity_level, scope_key, variant, stop_strategy,
                        filter_mode, entry_toggles, train_signals, train_trades,
                        test_signals, test_trades, candidates_considered)
                       VALUES (%s,'L1','*','V1-SL','ATR_OFFSET','NONE',
                               'E,M,R',900,850,600,570,270)
                       RETURNING overrides_verified""", (run_id,))
        assert cur.fetchone()[0] is False
    scratch_db.rollback()


def test_migration_is_idempotent(scratch_db):
    """Applied by hand to a running stack, so it must survive a second run."""
    import pathlib
    sql = (pathlib.Path(__file__).resolve().parents[2]
           / 'docker' / 'init-scripts' / '007-backtest-results.sql').read_text()
    with scratch_db.cursor() as cur:
        cur.execute(sql)
