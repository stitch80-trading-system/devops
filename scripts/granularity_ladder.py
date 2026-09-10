#!/usr/bin/env python3
"""
Phase 7 Task 13 -- the granularity ladder, out-of-sample, at the PORTFOLIO level.

Every earlier Phase 7 number (task 11, task 12/12b) is a per-instrument mean or
a pooled-across-series ratio -- never a simulation of one shared account. This
script runs the actual thing: for each of L0-L5, it builds the per-symbol
configuration map `instrument_best_config` implies, assembles one SeriesInput
per capital-eligible series from that symbol's OWN engine export and OWN stop
column, and drives portfolio.run_portfolio once per admission ordering (40
random seeds plus the four deterministic orderings), slicing every run's trade
list into train/test with windows.window_stats at the same split_date the
sweep itself used (backtest_run.split_date, 2025-03-28).

THE HARD PART (see the module docstring's own framing in the task brief this
script was written against): a configuration is not just a variant. It is
(variant, stop_strategy, filter_mode, filter_threshold, entry_toggles). The
last three pick WHICH of the 90 engine-replay export directories a series'
signals come from; stop_strategy picks WHICH column inside that export's
signals.csv to read as the stop price; only variant feeds run_portfolio's
`variant_by_symbol`. Getting this wrong -- e.g. loading every series from one
export regardless of its own resolved config -- would silently produce a
portfolio that is not the configuration being evaluated, and the numbers would
look entirely plausible. `resolve_symbol_config` + `verify_provenance` below
exist specifically to make that failure mode loud instead of silent: every
SeriesInput's (config_key, stop_column) is independently RE-DERIVED from
instrument_best_config right before the portfolio runs, and any mismatch
raises before a single run_portfolio call happens.

THE FALLBACK CASCADE (the second hard part): instrument_best_config does not
carry a row for every (level, scope) combination -- a scope with no
guard-surviving V1-SL cell at min_trades=20 is simply absent (selection.py's
own docstring: "a scope with no surviving cells is simply absent from the
result"). A symbol whose own scope at level Lk has no published row still
needs SOME config to be simulated under when this script is testing Lk, so
it falls back through progressively coarser levels -- L5 -> L4 -> L3 -> L2 ->
L1 -- taking the first one that has a row for that symbol's scope key at that
coarser level. L1 is guaranteed present (one global '*' scope, always
published), so the cascade always terminates. This mirrors the production
engine's own AppConfig.emaWaveConfigFor resolution (overrides["SYMBOL:
interval"] ?: overrides[interval] ?: global), generalised from two levels to
six. L0 needs no cascade at all: it is the fixed, always-published '*' row
that every symbol uses unconditionally when testing L0.

DATA LAYOUT this script reads (never writes):
  - instrument_best_config, backtest_result (read-only; REGISTRY_DSN/
    REGISTRY_ADMIN_DSN must be exported by the caller -- see registry_db.py
    and registry.py, neither of which accepts a DSN as a literal here).
  - The live instrument registry (registry.lookup), for each eligible
    symbol's family/cluster_id/Listing.
  - /tmp/p7-exports/<config_key>/signals.csv -- one combined file per of the
    90 engine replays, symbol+interval as the first two columns.
  - /tmp/p7-exports/candles/<symbol_with_colons_as_underscores>_<interval>.csv
    -- one file per series, shared across every config (the input candles
    never change across replays).

Run as a script (see main()/build_arg_parser() below) or import the pure
functions (resolve_symbol_config, config_key_and_stop_column, percentile)
directly -- see tests/test_granularity_ladder.py, which exercises exactly
those without touching the database or the filesystem.
"""
import argparse
import csv
import json
import statistics
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
EMA_WAVE_DIR = REPO_ROOT / 'backtest-analyzer' / 'ema_wave'
SCRIPTS_DIR = Path(__file__).resolve().parent

for _p in (str(EMA_WAVE_DIR), str(SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import psycopg2.extras  # noqa: E402

import analyze  # noqa: E402
import dataguards  # noqa: E402
import registry  # noqa: E402
import registry_db  # noqa: E402
import replay_sweep  # noqa: E402
import selection  # noqa: E402
import windows  # noqa: E402
from portfolio import Caps, SeriesInput, run_portfolio  # noqa: E402

EXPORTS_DIR = Path('/tmp/p7-exports')
CANDLES_DIR = EXPORTS_DIR / 'candles'
INTERVAL = '1d'
DATA_SOURCE = 'venue'

# backtest_run.split_date for run_uid='phase7-20260910-d' is the date 2025-03-28
# (verified via `SELECT split_date FROM backtest_run` -- see task-13-report.md).
# Constructed the same way run_sweep.py's own parse_split_date does: a naive
# datetime at midnight, the same shape analyze.parse_time produces for every
# real trade/signal/candle timestamp -- windows.split_trades compares
# `t['time'] >= split_date` directly, and a date/datetime mismatch there raises
# TypeError deep inside window_stats, not here.
SPLIT_DATE = datetime.strptime('2025-03-28', '%Y-%m-%d')

TEST_PF_GATE = 1.5  # mirrors run_selection.py's own TEST_PF_GATE
SEEDS = list(range(1, 41))  # 40 admission seeds, 'random' order
DETERMINISTIC_ORDERS = ('alphabetical', 'adx', 'trailing-pf', 'stop-distance')
LEVELS = ('L0', 'L1', 'L2', 'L3', 'L4', 'L5')

# Fallback order for L1-L5: most specific first, terminating at L1 (always
# published). L0 is handled separately in resolve_symbol_config -- it never
# cascades, and nothing ever cascades INTO it (see module docstring).
CASCADE = ('L5', 'L4', 'L3', 'L2', 'L1')

FIVE_FIELDS = ('variant', 'stop_strategy', 'filter_mode', 'filter_threshold', 'entry_toggles')

# "The engine writes all three initial stop prices on every signal bar ...
# Sweeping the three is therefore a read-time choice" -- analyze.py's own
# STOP_COLUMNS comment. This is the map from the winning config's
# stop_strategy to which of those three columns to read as sl_price.
STOP_COLUMN_BY_STRATEGY = {
    'ATR_OFFSET': 'sl_atr_price',
    'RECENT_SWING': 'sl_swing_price',
    'RIBBON_OFFSET': 'sl_ribbon_price',
}


# ═══════════════════════════════════════════════════════════════════════════════
# PURE LOGIC -- no DB, no filesystem. See tests/test_granularity_ladder.py.
# ═══════════════════════════════════════════════════════════════════════════════

def scope_key_for(level, symbol, interval, family, cluster_id):
    """selection.py's own `_scope_key`, extended to L0 (also '*' -- the shipped
    baseline is one universal scope, same shape as L1's global scope)."""
    if level in ('L0', 'L1'):
        return '*'
    if level == 'L2':
        return interval
    if level == 'L3':
        return family
    if level == 'L4':
        return cluster_id
    if level == 'L5':
        return f'{symbol}:{interval}'
    raise ValueError(f'unknown level {level!r}')


def resolve_symbol_config(level, symbol, interval, family, cluster_id, rows_by_level_scope):
    """
    (cfg, resolved_level, resolved_scope_key) for `symbol` when testing
    granularity `level` -- see the module docstring's FALLBACK CASCADE
    section. `cfg` carries exactly FIVE_FIELDS, taken verbatim from whichever
    instrument_best_config row resolved. `rows_by_level_scope` is
    {(granularity_level, scope_key): row_dict}, built once from every row of
    the run (fetch_instrument_best_config below).

    Raises LookupError only if L1's own '*' row is missing -- which would mean
    instrument_best_config itself is incomplete, not that this symbol lacks
    coverage (L1 is the guaranteed backstop for L2-L5; L0 needs no backstop,
    it IS the backstop for itself).
    """
    if level == 'L0':
        row = rows_by_level_scope.get(('L0', '*'))
        if row is None:
            raise LookupError("instrument_best_config has no L0 row ('*' scope) -- cannot proceed.")
        return {f: row[f] for f in FIVE_FIELDS}, 'L0', '*'

    start = CASCADE.index(level)
    for lvl in CASCADE[start:]:
        sk = scope_key_for(lvl, symbol, interval, family, cluster_id)
        row = rows_by_level_scope.get((lvl, sk))
        if row is not None:
            return {f: row[f] for f in FIVE_FIELDS}, lvl, sk

    raise LookupError(
        f'{symbol}:{interval}: no config found at level {level} or any coarser fallback '
        f'down to L1 -- instrument_best_config is missing its L1 row, which should never '
        f'happen (L1 is always one published global scope).'
    )


def config_key_and_stop_column(cfg):
    """(export directory name, stop-price column) for a resolved five-field
    config -- replay_sweep.config_key is REUSED, never reimplemented, so this
    can never silently drift from the naming scheme the 90 real export
    directories were actually written with (verified directly against disk in
    task-13-report.md's self-review)."""
    config_key = replay_sweep.config_key(cfg['filter_mode'], cfg['filter_threshold'], cfg['entry_toggles'])
    stop_column = STOP_COLUMN_BY_STRATEGY[cfg['stop_strategy']]
    return config_key, stop_column


def percentile(values, q):
    """Linear-interpolation percentile (numpy's default 'linear' method),
    q in [0, 100]. Implemented locally rather than pulling in numpy for one
    function: sorted(values), interpolate between the two bracketing order
    statistics -- standard definition, stated here so the report's numbers are
    reproducible without pinning a numpy version."""
    s = sorted(values)
    n = len(s)
    if n == 0:
        raise ValueError('percentile of an empty sequence')
    if n == 1:
        return s[0]
    pos = (q / 100.0) * (n - 1)
    lo = int(pos)
    hi = min(lo + 1, n - 1)
    frac = pos - lo
    return s[lo] + (s[hi] - s[lo]) * frac


# ═══════════════════════════════════════════════════════════════════════════════
# DATABASE -- read-only. Every cursor here is SELECT-only; the connection is
# additionally set read-only at the Postgres session level in main() as a
# second, independent guard against ever writing to backtest_result or
# instrument_best_config (the task's own hard constraint).
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_run_id(conn, run_uid):
    with conn.cursor() as cur:
        cur.execute('SELECT id FROM backtest_run WHERE run_uid = %s', (run_uid,))
        row = cur.fetchone()
        if row is None:
            raise LookupError(f'no backtest_run with run_uid={run_uid!r}')
        return row[0]


def fetch_split_date(conn, run_id):
    with conn.cursor() as cur:
        cur.execute('SELECT split_date FROM backtest_run WHERE id = %s', (run_id,))
        row = cur.fetchone()
        if row is None or row[0] is None:
            raise LookupError(f'backtest_run id={run_id} has no split_date')
        return datetime(row[0].year, row[0].month, row[0].day)


def fetch_instrument_best_config(conn, run_id):
    sql = """
        SELECT granularity_level, scope_key, symbol, "interval", variant, stop_strategy,
               filter_mode, filter_threshold, entry_toggles, train_signals, train_trades,
               train_profit_factor, train_return_pct, test_signals, test_trades,
               test_profit_factor, test_return_pct, train_test_gap, candidates_considered,
               overrides_verified, train_series_count, test_series_count
        FROM instrument_best_config
        WHERE run_id = %s
        ORDER BY granularity_level, scope_key
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (run_id,))
        return [dict(r) for r in cur.fetchall()]


def fetch_capital_eligible_symbols(conn, run_id):
    """The capital_eligible (symbol, interval) universe for this run --
    task 13's own '33 series, Tier A venue at 1d'. DISTINCT because
    backtest_result carries one row per (symbol, interval, config, window),
    and capital_eligible is a provenance property of the series, constant
    across every one of those rows."""
    sql = """
        SELECT DISTINCT symbol, "interval"
        FROM backtest_result
        WHERE run_id = %s AND capital_eligible
        ORDER BY symbol
    """
    with conn.cursor() as cur:
        cur.execute(sql, (run_id,))
        return cur.fetchall()  # [(symbol, interval), ...]


# ═══════════════════════════════════════════════════════════════════════════════
# FILESYSTEM -- candles (per symbol, config-independent) and signals (per
# export directory, i.e. per resolved config). Both cached: a coarse level
# shares one config across many/all symbols, so without caching the same
# multi-megabyte signals.csv would be re-parsed 20+ times per level.
# ═══════════════════════════════════════════════════════════════════════════════

_candle_cache = {}


def load_guarded_candles(symbol, interval):
    """G3 (repair) then G1 (positivity) then G2 (segment, longest kept) --
    EXECUTION_MODEL.md §4's wiring, reusing analyze._load_and_guard_candles and
    dataguards.segment_series/longest_segment exactly as portfolio.py's own
    CLI (_load_portfolio_series) does. Cached per symbol: guarding does not
    depend on which configuration is being tested."""
    if symbol in _candle_cache:
        return _candle_cache[symbol]

    candle_path = CANDLES_DIR / f"{symbol.replace(':', '_')}_{interval}.csv"
    if not candle_path.exists():
        raise FileNotFoundError(f'{symbol} {interval}: missing candles file {candle_path}')

    candles, _repair_report, _offending = analyze._load_and_guard_candles(
        candle_path, symbol, interval, allow_nonpositive=False)
    max_gap = dataguards.resolve_max_gap_intervals(None, DATA_SOURCE, interval)
    segments = dataguards.segment_series(candles, interval, max_gap_intervals=max_gap, data_source=DATA_SOURCE)
    seg = dataguards.longest_segment(segments)
    seg_candles = candles[seg.start_idx:seg.end_idx + 1]

    _candle_cache[symbol] = seg_candles
    return seg_candles


_signals_cache = {}


def _load_signals_bucket(config_key, stop_column):
    """Parses /tmp/p7-exports/<config_key>/signals.csv ONCE per (config_key,
    stop_column), bucketed by (symbol, interval) -- the file holds all 222
    series combined, symbol+interval as its first two columns. Row shape
    mirrors analyze.load_signals exactly (same keys, same parse_time/
    parse_float), just filtered down from 'every symbol in the file' to
    'grouped by symbol' instead of 'one symbol, handed a pre-filtered file'."""
    cache_key = (config_key, stop_column)
    if cache_key in _signals_cache:
        return _signals_cache[cache_key]

    if stop_column not in analyze.STOP_COLUMNS:
        raise ValueError(f'unknown stop column {stop_column!r}; expected one of {analyze.STOP_COLUMNS}')

    path = EXPORTS_DIR / config_key / 'signals.csv'
    if not path.exists():
        raise FileNotFoundError(f'export not found: {path}')

    bucket = defaultdict(list)
    with open(path, newline='') as f:
        reader = csv.DictReader(f)
        if reader.fieldnames is None or stop_column not in reader.fieldnames:
            raise ValueError(f'{path} has no {stop_column!r} column')
        for row in reader:
            bucket[(row['symbol'], row['interval'])].append({
                'time': analyze.parse_time(row['open_time']),
                'signal': row['signal'],
                'signal_type': row['signal_type'],
                'close': float(row['close']),
                'sl_price': analyze.parse_float(row.get(stop_column, '')),
                'sl_strategy': row.get('sl_strategy', ''),
                'sl_pct': analyze.parse_float(row.get('sl_pct', '')),
            })

    _signals_cache[cache_key] = bucket
    return bucket


def get_signals(config_key, symbol, interval, stop_column):
    bucket = _load_signals_bucket(config_key, stop_column)
    return list(bucket.get((symbol, interval), []))


# ═══════════════════════════════════════════════════════════════════════════════
# ASSEMBLY -- one level's series_inputs, plus the provenance record and the
# check that catches a wrong-export bug before it can produce a plausible-
# looking but wrong number (see module docstring).
# ═══════════════════════════════════════════════════════════════════════════════

def build_series_inputs_for_level(level, eligible_symbols, reg_info, rows_by_level_scope):
    """
    Returns (series_inputs, provenance) for `level`. `eligible_symbols` is the
    ordered list of capital-eligible symbols (interval is always '1d' --
    task 13's own restriction); `reg_info[symbol]` is
    {'family', 'cluster_id', 'listing'} from the live registry.

    provenance[i] carries, per symbol: which level/scope actually supplied the
    config (resolved_level/resolved_scope_key -- 'L5' unless this symbol fell
    back), the five config fields, the derived config_key/stop_column, and how
    many signal rows were found. This is the "log the per-level mapping" the
    task calls for, AND the input verify_provenance re-checks independently.
    """
    series_inputs = []
    provenance = []
    for symbol in eligible_symbols:
        family = reg_info[symbol]['family']
        cluster_id = reg_info[symbol]['cluster_id']
        cfg, resolved_level, resolved_scope = resolve_symbol_config(
            level, symbol, INTERVAL, family, cluster_id, rows_by_level_scope)
        config_key, stop_column = config_key_and_stop_column(cfg)

        signals = get_signals(config_key, symbol, INTERVAL, stop_column)
        candles = load_guarded_candles(symbol, INTERVAL)
        listing = reg_info[symbol]['listing']

        series_inputs.append(SeriesInput(
            symbol=symbol, interval=INTERVAL, listing=listing, signals=signals, candles=candles))
        provenance.append({
            'level': level, 'symbol': symbol,
            'resolved_level': resolved_level, 'resolved_scope_key': resolved_scope,
            'config_key': config_key, 'stop_column': stop_column, 'signal_count': len(signals),
            **cfg,
        })
    return series_inputs, provenance


def verify_provenance(level, provenance, eligible_symbols, reg_info, rows_by_level_scope):
    """
    THE CHECK task 13 requires before any number from this script may be
    trusted. For every provenance row, independently RE-DERIVES the expected
    (resolved_level, resolved_scope_key, config_key, stop_column) straight
    from instrument_best_config (rows_by_level_scope) via the same pure
    resolve_symbol_config/config_key_and_stop_column this module exposes for
    testing -- NOT by trusting whatever build_series_inputs_for_level happened
    to record -- and raises AssertionError on the first mismatch, before any
    portfolio run for this level is reported. Also confirms full coverage: all
    33 eligible symbols present, exactly once, no extras.

    This does not catch a bug inside resolve_symbol_config itself (both the
    build and the verify call the same function) -- that half is covered by
    tests/test_granularity_ladder.py's fixture-based tests, independent of the
    database and the filesystem. What THIS function catches is any drift
    between what was actually loaded into a SeriesInput and what the resolved
    config says should have been loaded -- e.g. a refactor that accidentally
    reuses one symbol's config_key for another, or an omitted/duplicated
    symbol in the build loop.
    """
    seen = []
    for p in provenance:
        symbol = p['symbol']
        seen.append(symbol)
        family = reg_info[symbol]['family']
        cluster_id = reg_info[symbol]['cluster_id']

        expected_cfg, expected_level, expected_scope = resolve_symbol_config(
            level, symbol, INTERVAL, family, cluster_id, rows_by_level_scope)
        expected_config_key, expected_stop_column = config_key_and_stop_column(expected_cfg)

        assert p['resolved_level'] == expected_level, (
            f'{level}/{symbol}: provenance says resolved_level={p["resolved_level"]!r}, '
            f'independent re-derivation says {expected_level!r}')
        assert p['resolved_scope_key'] == expected_scope, (
            f'{level}/{symbol}: provenance says resolved_scope_key={p["resolved_scope_key"]!r}, '
            f'independent re-derivation says {expected_scope!r}')
        assert p['config_key'] == expected_config_key, (
            f'{level}/{symbol}: signals were loaded from export {p["config_key"]!r} but the '
            f'resolved config implies {expected_config_key!r} -- WRONG EXPORT.')
        assert p['stop_column'] == expected_stop_column, (
            f'{level}/{symbol}: stop column {p["stop_column"]!r} does not match the resolved '
            f'stop_strategy -- expected {expected_stop_column!r}.')
        assert (expected_level, expected_scope) in rows_by_level_scope, (
            f'{level}/{symbol}: resolved to {expected_level}/{expected_scope} but no such row '
            f'exists in instrument_best_config -- the cascade invented a fallback.')

    eligible_set = set(eligible_symbols)
    seen_set = set(seen)
    assert seen_set == eligible_set, (
        f'{level}: coverage mismatch -- missing {sorted(eligible_set - seen_set)}, '
        f'unexpected {sorted(seen_set - eligible_set)}')
    assert len(seen) == len(eligible_symbols), f'{level}: provenance has {len(seen)} rows for {len(eligible_symbols)} symbols (duplicate)'


# ═══════════════════════════════════════════════════════════════════════════════
# PORTFOLIO RUNS
# ═══════════════════════════════════════════════════════════════════════════════

def _window_pf(stats_block):
    """None-safe accessor -- window_stats returns None for an empty window
    (compute_stats' own convention), not a zero-shaped stats dict."""
    return stats_block['profit_factor'] if stats_block is not None else None


def _window_total(stats_block):
    return stats_block['total'] if stats_block is not None else 0


def run_one_ordering(series_inputs, variant_cfg, variant_by_symbol, admission_order, admission_seed, split_date):
    result = run_portfolio(series_inputs, variant_cfg, caps=Caps(), admission_order=admission_order,
                            admission_seed=admission_seed, variant_by_symbol=variant_by_symbol)
    label = f'{admission_order}' + (f'-seed{admission_seed}' if admission_order == 'random' else '')
    stats = windows.window_stats(result['trades'], split_date, label, costs_modelled=True)
    return {
        'order': admission_order,
        'seed': admission_seed if admission_order == 'random' else None,
        'train_pf': _window_pf(stats['train']),
        'train_trades': _window_total(stats['train']),
        'test_pf': _window_pf(stats['test']),
        'test_trades': _window_total(stats['test']),
        'test_return_pct': stats['test']['return_pct'] if stats['test'] is not None else None,
        'total_trades': len(result['trades']),
        'rejected_signals': len(result['rejected_signals']),
        'skipped_unusable_stop': result['skipped_unusable_stop'],
    }


def run_level(level, series_inputs, variant_by_symbol, split_date, seeds=SEEDS):
    variant_cfg = analyze.VARIANTS['V1-SL']  # never actually used as a fallback: every symbol is in variant_by_symbol
    runs = []
    for order in DETERMINISTIC_ORDERS:
        runs.append(run_one_ordering(series_inputs, variant_cfg, variant_by_symbol, order, 0, split_date))
    for seed in seeds:
        runs.append(run_one_ordering(series_inputs, variant_cfg, variant_by_symbol, 'random', seed, split_date))
    return runs


def summarize_level(level, runs, configs_published, train_series_count):
    random_runs = [r for r in runs if r['order'] == 'random']
    det_runs = {r['order']: r for r in runs if r['order'] != 'random'}

    test_pfs = [r['test_pf'] for r in random_runs if r['test_pf'] is not None]
    train_pfs = [r['train_pf'] for r in random_runs if r['train_pf'] is not None]
    finite_test_pfs = [p for p in test_pfs if p != float('inf')]

    p25 = percentile(test_pfs, 25) if test_pfs else None
    p50 = percentile(test_pfs, 50) if test_pfs else None
    p75 = percentile(test_pfs, 75) if test_pfs else None
    clears_gate = sum(1 for p in test_pfs if p >= TEST_PF_GATE)

    return {
        'level': level,
        'configs_published': configs_published,
        'train_series_count': train_series_count,
        'n_random_with_test_trades': len(test_pfs),
        'n_random_total': len(random_runs),
        'test_pf_p25': p25,
        'test_pf_median': p50,
        'test_pf_p75': p75,
        'test_pf_min': min(test_pfs) if test_pfs else None,
        'test_pf_max': max(test_pfs) if test_pfs else None,
        'test_pf_n_infinite': len(test_pfs) - len(finite_test_pfs),
        'clears_gate_count': clears_gate,
        'clears_gate_of': len(test_pfs),
        'gate_cleared_at_p25': (p25 is not None and p25 >= TEST_PF_GATE),
        'train_pf_median': percentile(train_pfs, 50) if train_pfs else None,
        'deterministic': {
            order: {'test_pf': det_runs[order]['test_pf'], 'train_pf': det_runs[order]['train_pf'],
                     'test_trades': det_runs[order]['test_trades']}
            for order in DETERMINISTIC_ORDERS if order in det_runs
        },
        'runs': runs,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════════

def build_arg_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-uid', default='phase7-20260910-d')
    parser.add_argument('--levels', nargs='+', default=list(LEVELS), choices=list(LEVELS))
    parser.add_argument('--seeds', type=int, default=40, help='Number of random admission seeds (1..N).')
    parser.add_argument('--out', default=None, help='Write full per-level results as JSON to this path.')
    return parser


def main():
    args = build_arg_parser().parse_args()
    seeds = list(range(1, args.seeds + 1))

    conn = registry_db.connect()
    conn.set_session(readonly=True)  # belt-and-suspenders: this script must never write to these tables
    try:
        run_id = fetch_run_id(conn, args.run_uid)
        split_date = fetch_split_date(conn, run_id)
        ibc_rows = fetch_instrument_best_config(conn, run_id)
        eligible_pairs = fetch_capital_eligible_symbols(conn, run_id)
    finally:
        conn.close()

    non_1d = [p for p in eligible_pairs if p[1] != INTERVAL]
    if non_1d:
        raise RuntimeError(f'capital_eligible series outside {INTERVAL!r} found: {non_1d} -- assembly assumes all-1d')
    eligible_symbols = [sym for sym, _interval in eligible_pairs]

    rows_by_level_scope = {(r['granularity_level'], r['scope_key']): r for r in ibc_rows}

    # Cross-check the live L0 row against selection.py's own SHIPPED_CONFIG
    # constant -- they must agree, or L0 is not really "what ships today".
    l0_row = rows_by_level_scope.get(('L0', '*'))
    assert l0_row is not None, 'instrument_best_config has no L0 row'
    assert {f: l0_row[f] for f in FIVE_FIELDS} == selection.SHIPPED_CONFIG, (
        f"L0's published row does not match selection.SHIPPED_CONFIG: "
        f"{ {f: l0_row[f] for f in FIVE_FIELDS} } != {selection.SHIPPED_CONFIG}")

    configs_published = defaultdict(int)
    train_series_count = {}
    for r in ibc_rows:
        configs_published[r['granularity_level']] += 1
        if r['granularity_level'] == 'L1':
            train_series_count['L1'] = r['train_series_count']
        if r['granularity_level'] == 'L0':
            train_series_count['L0'] = r['train_series_count']
    # L2/L3 mirror L1 in this run (see report); L4/L5 vary per scope, so
    # train_series_count for those is reported per-scope in the provenance
    # dump, not as one level-wide number.

    print(f'run_id={run_id} run_uid={args.run_uid!r} split_date={split_date.date()}', file=sys.stderr)
    print(f'capital_eligible series: {len(eligible_symbols)}', file=sys.stderr)

    reg_info = {}
    for symbol in eligible_symbols:
        listing = registry.lookup(symbol, DATA_SOURCE)
        reg_info[symbol] = {'family': listing.family, 'cluster_id': listing.cluster_id, 'listing': listing}

    level_summaries = {}
    all_provenance = []
    for level in args.levels:
        series_inputs, provenance = build_series_inputs_for_level(
            level, eligible_symbols, reg_info, rows_by_level_scope)
        verify_provenance(level, provenance, eligible_symbols, reg_info, rows_by_level_scope)
        all_provenance.extend(provenance)

        variant_by_symbol = {p['symbol']: analyze.VARIANTS[p['variant']] for p in provenance}

        fallback_symbols = [p['symbol'] for p in provenance if p['resolved_level'] != level]
        print(f'{level}: {len(series_inputs)} series, '
              f'{len(fallback_symbols)} fell back ({sorted(fallback_symbols)})', file=sys.stderr)

        runs = run_level(level, series_inputs, variant_by_symbol, split_date, seeds=seeds)
        summary = summarize_level(level, runs, configs_published[level], train_series_count.get(level))
        level_summaries[level] = summary
        print(f'{level}: p25={summary["test_pf_p25"]:.4f} median={summary["test_pf_median"]:.4f} '
              f'p75={summary["test_pf_p75"]:.4f} clears_1.5={summary["clears_gate_count"]}/{summary["clears_gate_of"]}',
              file=sys.stderr)

    if args.out:
        with open(args.out, 'w') as f:
            json.dump({
                'run_id': run_id, 'run_uid': args.run_uid, 'split_date': str(split_date.date()),
                'eligible_symbols': eligible_symbols, 'seeds': seeds,
                'levels': level_summaries, 'provenance': all_provenance,
            }, f, indent=2, default=str)
        print(f'wrote {args.out}', file=sys.stderr)


if __name__ == '__main__':
    main()
