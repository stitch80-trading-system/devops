"""
008-best-config-series-count.sql: train_series_count/test_series_count on
instrument_best_config.

Mirrors test_migration_007.py's approach -- the scratch_db fixture applies the
migration to a throwaway database, so these assertions run against real DDL
rather than a parsed copy of it.
"""
import pathlib


def _columns(conn, table):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name, is_nullable
            FROM information_schema.columns
            WHERE table_name = %s
            ORDER BY column_name
        """, (table,))
        return {r[0]: r[1] for r in cur.fetchall()}


def test_series_count_columns_exist_on_instrument_best_config(scratch_db):
    cols = _columns(scratch_db, 'instrument_best_config')
    assert 'train_series_count' in cols
    assert 'test_series_count' in cols


def test_series_count_columns_are_nullable(scratch_db):
    """
    Nullable, not NOT NULL: this migration is applied by hand to a running
    stack (see its own header) whose instrument_best_config table can already
    hold rows written before the column existed. run_selection.py itself
    always states both counts explicitly on every row it writes (see
    evidence_for's docstring) -- the column stays nullable only so an
    ALTER TABLE ADD COLUMN against a populated table can never fail, and so a
    pre-migration row reads as "not recorded" (NULL) rather than a misleading
    0 ("zero series contributed").
    """
    cols = _columns(scratch_db, 'instrument_best_config')
    assert cols['train_series_count'] == 'YES'
    assert cols['test_series_count'] == 'YES'


def test_series_count_round_trips_through_a_real_insert(scratch_db):
    with scratch_db.cursor() as cur:
        cur.execute("INSERT INTO backtest_run (run_uid, registry_store) "
                    "VALUES ('t-008-roundtrip','csv') RETURNING id")
        run_id = cur.fetchone()[0]
        cur.execute("""INSERT INTO instrument_best_config
                       (run_id, granularity_level, scope_key, variant, stop_strategy,
                        filter_mode, entry_toggles, train_signals, train_trades,
                        train_series_count, test_signals, test_trades, test_series_count,
                        candidates_considered)
                       VALUES (%s,'L0','*','V1-SL','ATR_OFFSET','NONE',
                               'E,M,R',1173,1173,27,435,435,19,3621)
                       RETURNING train_series_count, test_series_count""", (run_id,))
        assert cur.fetchone() == (27, 19)
    scratch_db.rollback()


def test_series_count_defaults_to_null_when_not_supplied(scratch_db):
    """A row written by code that predates this migration's own consumer (or
    any hand-written INSERT that omits the new columns) must not fail and
    must not silently default to 0 -- it reads as NULL, i.e. "not recorded"."""
    with scratch_db.cursor() as cur:
        cur.execute("INSERT INTO backtest_run (run_uid, registry_store) "
                    "VALUES ('t-008-omitted','csv') RETURNING id")
        run_id = cur.fetchone()[0]
        cur.execute("""INSERT INTO instrument_best_config
                       (run_id, granularity_level, scope_key, variant, stop_strategy,
                        filter_mode, entry_toggles, train_signals, train_trades,
                        test_signals, test_trades, candidates_considered)
                       VALUES (%s,'L1','*','V1-SL','ATR_OFFSET','NONE',
                               'E,M,R',900,850,600,570,270)
                       RETURNING train_series_count, test_series_count""", (run_id,))
        assert cur.fetchone() == (None, None)
    scratch_db.rollback()


def test_migration_is_idempotent(scratch_db):
    """Applied by hand to a running stack, so it must survive a second run."""
    sql = (pathlib.Path(__file__).resolve().parents[2]
           / 'docker' / 'init-scripts' / '008-best-config-series-count.sql').read_text()
    with scratch_db.cursor() as cur:
        cur.execute(sql)
