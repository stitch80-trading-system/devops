"""
009-best-config-concentration.sql: top series, its share and ex-top PF on
instrument_best_config, for train and test. Mirrors test_migration_008.py.
"""
import pathlib

COLUMNS = ('train_top_series', 'train_top_series_share', 'train_ex_top_profit_factor',
           'test_top_series', 'test_top_series_share', 'test_ex_top_profit_factor')


def _columns(conn, table):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT column_name, is_nullable
            FROM information_schema.columns
            WHERE table_name = %s
        """, (table,))
        return {r[0]: r[1] for r in cur.fetchall()}


def _insert(cur, run_uid, extra_columns='', extra_values=()):
    cur.execute("INSERT INTO backtest_run (run_uid, registry_store) "
                "VALUES (%s,'csv') RETURNING id", (run_uid,))
    run_id = cur.fetchone()[0]
    cur.execute(f"""INSERT INTO instrument_best_config
                    (run_id, granularity_level, scope_key, variant, stop_strategy,
                     filter_mode, entry_toggles, train_signals, train_trades,
                     test_signals, test_trades, candidates_considered{extra_columns})
                    VALUES (%s,'L0','*','V1-SL','ATR_OFFSET','NONE',
                            'E,M,R',900,850,600,570,270{', %s' * len(extra_values)})
                    RETURNING {', '.join(COLUMNS)}""", (run_id, *extra_values))
    return cur.fetchone()


def test_concentration_columns_exist_and_are_nullable(scratch_db):
    cols = _columns(scratch_db, 'instrument_best_config')
    for column in COLUMNS:
        assert cols[column] == 'YES', column


def test_concentration_columns_round_trip_through_a_real_insert(scratch_db):
    values = ('ARB:1d', 0.25, 1.4, 'XYZ:AAPL:4h', 0.5, 1.1)
    with scratch_db.cursor() as cur:
        got = _insert(cur, 't-009-roundtrip', ', ' + ', '.join(COLUMNS), values)
    assert got == values
    scratch_db.rollback()


def test_concentration_columns_default_to_null(scratch_db):
    with scratch_db.cursor() as cur:
        assert _insert(cur, 't-009-omitted') == (None,) * 6
    scratch_db.rollback()


def test_migration_is_idempotent(scratch_db):
    """Applied by hand to a running stack, so it must survive a second run."""
    sql = (pathlib.Path(__file__).resolve().parents[2]
           / 'docker' / 'init-scripts' / '009-best-config-concentration.sql').read_text()
    with scratch_db.cursor() as cur:
        cur.execute(sql)
