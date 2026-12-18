#!/usr/bin/env python3
"""
Phase 7 follow-up -- the shipped configuration with ONLY the stop strategy
swapped, measured as one shared-account portfolio, plus how much of each
result rests on a single instrument.

HYPOTHESIS: the granularity ladder's L0 (the shipped EMA Wave configuration,
33 series, one account, 40 random admission orders) does not clear the gate
(profit factor >= 1.5 at the 25th percentile of the 40 runs). L0 with the stop
strategy changed from ATR_OFFSET to RECENT_SWING does.

HOW AN ARM IS BUILT: an arm is "L0 with a different published row". Every
signal row already carries all three initial stop prices (sl_atr_price,
sl_swing_price, sl_ribbon_price), so choosing a stop strategy is a read-time
choice of column on the SAME export -- no engine replay. This script hands
granularity_ladder's own build_series_inputs_for_level / verify_provenance a
rows_by_level_scope of {('L0', '*'): <shipped config, stop swapped>} and reuses
everything downstream (candle guarding, the portfolio run, the percentile, the
summary). assert_arms_differ_only_in_stop then proves the three arms share
every entry and differ in the stop price, which is the check that catches "the
same column was read twice".

WHAT IT ADDS to the ladder: per run, each series' test-window gross profit and
gross loss; the share of gross profit held by the largest series; the pooled
profit factor without it; and the same experiment re-run with the dominant
series removed from the universe (universe 'ex:<SYMBOL>').

READS (never writes): backtest_run, backtest_result (the session is read-only);
<exports-dir>/<config_key>/signals.csv and <exports-dir>/candles/*.csv. With
--export-baseline it first rebuilds those files from enriched_klines_backtest,
which is the table the shipped baseline came from.

REPRODUCE (from devops/scripts, REGISTRY_DSN / REGISTRY_ADMIN_DSN exported):
    python3 stop_swap_ladder.py --exports-dir /tmp/p7-exports --out stop_swap.json
The control arm must reproduce the published L0 row of
docs/reports/2026-09-10-phase7-granularity-ladder.md at 40 seeds, or the
script stops (see check_control_reproduces).
"""
import argparse
import csv
import hashlib
import json
import math
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
EMA_WAVE_DIR = REPO_ROOT / 'backtest-analyzer' / 'ema_wave'
SCRIPTS_DIR = Path(__file__).resolve().parent

for _p in (str(EMA_WAVE_DIR), str(SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import psycopg2.extras  # noqa: E402

import analyze  # noqa: E402
import granularity_ladder as gl  # noqa: E402
import registry  # noqa: E402
import registry_db  # noqa: E402
import replay_sweep  # noqa: E402
import selection  # noqa: E402
import windows  # noqa: E402
from portfolio import Caps, run_portfolio  # noqa: E402

ARMS = ('ATR_OFFSET', 'RECENT_SWING', 'RIBBON_OFFSET')
CONTROL_ARM = selection.SHIPPED_CONFIG['stop_strategy']      # 'ATR_OFFSET'
HYPOTHESIS_ARM = 'RECENT_SWING'
INTERVAL = '1d'

# The L0 row of docs/reports/2026-09-10-phase7-granularity-ladder.md, to three decimals.
# The control arm must reproduce it or nothing here is comparable with Phase 7.
PUBLISHED_L0 = {'test_pf_p25': 1.066, 'test_pf_median': 1.084, 'test_pf_p75': 1.147,
                'clears_gate_count': 5, 'train_pf_median': 1.384}
PUBLISHED_L0_SEEDS = 40


# ═══════════════════════════════════════════════════════════════════════════════
# PURE LOGIC -- no DB, no filesystem. See tests/test_stop_swap_ladder.py.
# ═══════════════════════════════════════════════════════════════════════════════

def arm_config(stop_strategy):
    """The shipped five-field config with only `stop_strategy` replaced."""
    if stop_strategy not in gl.STOP_COLUMN_BY_STRATEGY:
        raise ValueError(f'unknown stop strategy {stop_strategy!r}; expected one of '
                         f'{sorted(gl.STOP_COLUMN_BY_STRATEGY)}')
    cfg = dict(selection.SHIPPED_CONFIG)
    cfg['stop_strategy'] = stop_strategy
    return cfg


def window_contributions(trades, split_date):
    """{'train': {symbol: [gross_profit, gross_loss]}, 'test': {...}}, with winners
    and losers defined exactly as analyze.compute_stats defines them (sign of
    pnl; gross loss a positive magnitude). A symbol with no trade in a window is
    absent from that window's dict."""
    train, test = windows.split_trades(trades, split_date)
    out = {}
    for name, window_trades in (('train', train), ('test', test)):
        per_symbol = {}
        for t in window_trades:
            entry = per_symbol.setdefault(t['symbol'], [0.0, 0.0])
            if t['pnl'] > 0:
                entry[0] += t['pnl']
            elif t['pnl'] < 0:
                entry[1] += -t['pnl']
        out[name] = per_symbol
    return out


def _check_contributions(window, contributions, stats_block):
    if stats_block is None:
        return
    gross_profit = sum(v[0] for v in contributions.values())
    gross_loss = sum(v[1] for v in contributions.values())
    for what, got, want in (('gross_profit', gross_profit, stats_block['gross_profit']),
                            ('gross_loss', gross_loss, stats_block['gross_loss'])):
        if not math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-6):
            raise RuntimeError(
                f'{window} window: per-symbol {what} sums to {got!r} but window_stats says {want!r}')


def run_one(series_inputs, variant_by_symbol, admission_order, admission_seed, split_date):
    """gl.run_one_ordering's result (same expressions for the shared keys) plus
    each series' train/test gross profit and loss and the test-window
    concentration. Test 4 in tests/test_stop_swap_ladder.py proves the shared
    keys agree with the ladder's own."""
    variant_cfg = analyze.VARIANTS['V1-SL']
    result = run_portfolio(series_inputs, variant_cfg, caps=Caps(), admission_order=admission_order,
                           admission_seed=admission_seed, variant_by_symbol=variant_by_symbol)
    label = f'{admission_order}' + (f'-seed{admission_seed}' if admission_order == 'random' else '')
    stats = windows.window_stats(result['trades'], split_date, label, costs_modelled=True)

    contributions = window_contributions(result['trades'], split_date)
    for window in ('train', 'test'):
        _check_contributions(window, contributions[window], stats[window])
    test_contrib = contributions['test']
    test_concentration = None
    if test_contrib:
        test_concentration = selection.pooled_concentration(
            (symbol, gp, gl_) for symbol, (gp, gl_) in test_contrib.items())

    return {
        'order': admission_order,
        'seed': admission_seed if admission_order == 'random' else None,
        'train_pf': gl._window_pf(stats['train']),
        'train_trades': gl._window_total(stats['train']),
        'test_pf': gl._window_pf(stats['test']),
        'test_trades': gl._window_total(stats['test']),
        'test_return_pct': stats['test']['return_pct'] if stats['test'] is not None else None,
        'total_trades': len(result['trades']),
        'rejected_signals': len(result['rejected_signals']),
        'skipped_unusable_stop': result['skipped_unusable_stop'],
        'train_contributions': contributions['train'],
        'test_contributions': test_contrib,
        'test_concentration': test_concentration,
    }


def run_arm(series_inputs, variant_by_symbol, split_date, seeds):
    runs = []
    for order in gl.DETERMINISTIC_ORDERS:
        runs.append(run_one(series_inputs, variant_by_symbol, order, 0, split_date))
    for seed in seeds:
        runs.append(run_one(series_inputs, variant_by_symbol, 'random', seed, split_date))
    return runs


def _random_runs(runs):
    return [r for r in runs if r['order'] == 'random']


def dominant_series(runs):
    """(symbol, share) of the series holding the largest share of test-window
    gross profit summed across the 'random' runs. Ties go to the smallest
    symbol; (None, None) when there is no test gross profit."""
    totals = {}
    for r in _random_runs(runs):
        for symbol, (gp, _gl) in r['test_contributions'].items():
            totals[symbol] = totals.get(symbol, 0.0) + gp
    grand = sum(totals.values())
    if grand <= 0:
        return None, None
    best = max(totals.values())
    symbol = min(s for s, v in totals.items() if v == best)
    return symbol, best / grand


def summarize_arm(arm, runs):
    """gl.summarize_level plus the gap, the gate, and the concentration of the
    'random' runs. Never mutates `runs`."""
    summary = gl.summarize_level(arm, runs, configs_published=1, train_series_count=None)
    random_runs = _random_runs(runs)

    train_med, test_med = summary['train_pf_median'], summary['test_pf_median']
    summary['train_test_gap'] = None if train_med is None or test_med is None else train_med - test_med
    summary['gate_passed'] = summary['gate_cleared_at_p25']
    summary['runs_needed_for_gate'] = math.ceil(0.75 * summary['n_random_total'])

    concs = [r['test_concentration'] for r in random_runs if r['test_concentration'] is not None]
    shares = [c['max_series_gross_profit_share'] for c in concs if c['max_series_gross_profit_share'] is not None]
    summary['test_max_share_median'] = gl.percentile(shares, 50) if shares else None
    summary['test_max_share_min'] = min(shares) if shares else None
    summary['test_max_share_max'] = max(shares) if shares else None

    counts = {}
    for c in concs:
        if c['max_share_series'] is not None:
            counts[c['max_share_series']] = counts.get(c['max_share_series'], 0) + 1
    summary['test_top_series_counts'] = counts

    ex_top = [c['ex_top_profit_factor'] for c in concs
              if c['ex_top_profit_factor'] is not None and math.isfinite(c['ex_top_profit_factor'])]
    summary['test_ex_top_pf_p25'] = gl.percentile(ex_top, 25) if ex_top else None
    summary['test_ex_top_pf_median'] = gl.percentile(ex_top, 50) if ex_top else None

    symbol, share = dominant_series(runs)
    summary['dominant_series'] = symbol
    summary['dominant_series_share'] = share
    return summary


def paired_vs_control(arm_runs, control_runs):
    """Pairs 'random' runs by seed. A pair where either test profit factor is
    None, or where either PF or their difference is not finite, is excluded from
    the median and from seeds_better; `excluded` counts those pairs and `of`
    counts the pairs actually compared."""
    arm_by_seed = {r['seed']: r for r in _random_runs(arm_runs)}
    control_by_seed = {r['seed']: r for r in _random_runs(control_runs)}
    if set(arm_by_seed) != set(control_by_seed):
        raise ValueError(f'seed sets differ: {sorted(set(arm_by_seed) ^ set(control_by_seed))}')
    diffs = []
    better = 0
    excluded = 0
    for seed in sorted(arm_by_seed):
        a, c = arm_by_seed[seed]['test_pf'], control_by_seed[seed]['test_pf']
        if a is None or c is None or not math.isfinite(a) or not math.isfinite(c) \
                or not math.isfinite(a - c):
            excluded += 1
            continue
        diffs.append(a - c)
        better += a > c
    return {'median_diff': gl.percentile(diffs, 50) if diffs else None,
            'seeds_better': better, 'of': len(diffs), 'excluded': excluded}


def assert_arms_differ_only_in_stop(series_inputs_by_arm, control_arm):
    """Raises RuntimeError unless every arm has the control's symbols in the
    control's order and the control's (time, signal, signal_type, close) per
    symbol, and every non-control arm has at least one different sl_price.
    Returns {arm: fraction of signal rows whose sl_price differs from the
    control's} (0.0 for the control itself)."""
    control = series_inputs_by_arm[control_arm]
    control_symbols = [si.symbol for si in control]

    def entry(s):
        return (s['time'], s['signal'], s['signal_type'], s['close'])

    fractions = {}
    for arm, inputs in series_inputs_by_arm.items():
        if [si.symbol for si in inputs] != control_symbols:
            raise RuntimeError(f'{arm}: symbols differ from {control_arm}')
        differing = total = 0
        for si, ref in zip(inputs, control):
            if [entry(s) for s in si.signals] != [entry(s) for s in ref.signals]:
                raise RuntimeError(f'{arm}/{si.symbol}: entries (time, signal, signal_type, close) '
                                   f'differ from {control_arm}')
            for s in si.signals:
                p = s['sl_price']
                if p is not None and math.isnan(p):
                    raise RuntimeError(f'{arm}/{si.symbol}: NaN stop price at {s["time"]}')
            total += len(si.signals)
            differing += sum(1 for s, r in zip(si.signals, ref.signals) if s['sl_price'] != r['sl_price'])
        if arm != control_arm and differing == 0:
            raise RuntimeError(f'{arm}: no signal row has a stop price different from {control_arm} -- '
                               f'the same stop column was read twice')
        fractions[arm] = differing / total if total else 0.0
    return fractions


def check_control_reproduces(summary, seeds):
    """'skipped' unless run at the published seed count; otherwise 'reproduced'
    or RuntimeError naming every mismatching key."""
    if len(seeds) != PUBLISHED_L0_SEEDS:
        return 'skipped'
    mismatches = []
    for key, want in PUBLISHED_L0.items():
        got = summary.get(key)
        ok = got == want if key == 'clears_gate_count' else (got is not None and round(got, 3) == want)
        if not ok:
            mismatches.append(f'{key}: got {got!r}, published {want!r}')
    if mismatches:
        raise RuntimeError('control arm does not reproduce the published L0 row: ' + '; '.join(mismatches))
    return 'reproduced'


def pooled_isolated(rows):
    """The isolated-account reading (one account per series): selection.pool_stats
    per stop strategy and window over rows that have trades, plus the
    concentration status. A strategy/window with no rows maps to None."""
    out = {}
    for strategy in ARMS:
        out[strategy] = {}
        for window in ('train', 'test'):
            group = [r for r in rows
                     if r['stop_strategy'] == strategy and r['eval_window'] == window
                     and r['metrics'] is not None and r['metrics']['total'] > 0]
            if not group:
                out[strategy][window] = None
                continue
            stats = selection.pool_stats(group)
            stats['concentration_status'] = selection.concentration_status(
                stats['max_series_gross_profit_share'], stats['series_count'],
                selection.MAX_SERIES_GROSS_PROFIT_SHARE)
            out[strategy][window] = stats
    return out


# ═══════════════════════════════════════════════════════════════════════════════
# DATABASE AND FILESYSTEM
# ═══════════════════════════════════════════════════════════════════════════════

def fetch_pooled_rows(conn, run_id):
    sql = """
        SELECT symbol, "interval", stop_strategy, eval_window, metrics
        FROM backtest_result
        WHERE run_id = %s AND signal_type IS NULL AND capital_eligible AND "interval" = '1d'
          AND variant = 'V1-SL' AND filter_mode = 'NONE' AND filter_threshold IS NULL
          AND entry_toggles = 'E,M,R' AND eval_window IN ('train', 'test')
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (run_id,))
        return [dict(r) for r in cur.fetchall()]


def _copy_to_file(cur, statement, path):
    """COPY ... TO STDOUT into `<path>.tmp`; the caller renames after validating."""
    tmp = path.with_name(path.name + '.tmp')
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(tmp, 'w', newline='') as f:
        cur.copy_expert(statement, f)
    return tmp


def _read_csv_rows(path):
    with open(path, newline='') as f:
        return list(csv.reader(f))


def export_baseline(conn, exports_dir, symbols):
    """Rebuilds signals.csv (config key of the shipped config) and one candle
    file per symbol from enriched_klines_backtest. All-or-nothing: every file is
    written to `<name>.tmp` and validated first; only when all passed are they
    renamed into place. On any failure every .tmp written by this call is
    removed and existing files are left untouched."""
    exports_dir = Path(exports_dir)
    config_key = gl.config_key_and_stop_column(arm_config(CONTROL_ARM))[0]
    signals_path = exports_dir / config_key / 'signals.csv'
    pending = []  # (tmp, final)
    try:
        with conn.cursor() as cur:
            statement = (f'COPY (SELECT {replay_sweep.SIGNAL_SELECT} FROM enriched_klines_backtest '
                         f'WHERE ew_signal IS NOT NULL ORDER BY symbol, interval, open_time) '
                         f'TO STDOUT WITH CSV HEADER')
            tmp = _copy_to_file(cur, statement, signals_path)
            pending.append((tmp, signals_path))
            rows = _read_csv_rows(tmp)
            if not rows or tuple(rows[0]) != tuple(replay_sweep.EXPORT_COLUMNS):
                raise RuntimeError(f'signals export header {rows[0] if rows else None!r} != '
                                   f'{list(replay_sweep.EXPORT_COLUMNS)!r}')
            signal_rows = len(rows) - 1

            for symbol in symbols:
                path = exports_dir / 'candles' / f"{symbol.replace(':', '_')}_{INTERVAL}.csv"
                statement = cur.mogrify(
                    "COPY (SELECT open_time, open, high, low, close FROM enriched_klines_backtest "
                    "WHERE symbol = %s AND interval = '1d' ORDER BY open_time) TO STDOUT WITH CSV HEADER",
                    (symbol,))
                if isinstance(statement, bytes):
                    statement = statement.decode()
                tmp = _copy_to_file(cur, statement, path)
                pending.append((tmp, path))
                if len(_read_csv_rows(tmp)) < 2:
                    raise RuntimeError(f'{symbol}: candle export has no data row')
        for tmp, final in pending:
            tmp.replace(final)
    except BaseException:
        for tmp, _final in pending:
            tmp.unlink(missing_ok=True)
        raise

    return {'signal_rows': signal_rows,
            'signals_sha256': hashlib.sha256(signals_path.read_bytes()).hexdigest(),
            'candle_files': len(pending) - 1}


# ═══════════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════════

def build_arg_parser():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--run-uid', default='phase7-20260910-d')
    parser.add_argument('--seeds', type=int, default=40, help='Number of random admission seeds (1..N).')
    parser.add_argument('--exports-dir', required=True,
                        help='Directory holding <config_key>/signals.csv and candles/.')
    parser.add_argument('--export-baseline', action='store_true',
                        help='Rebuild signals.csv and the candle files from enriched_klines_backtest first.')
    parser.add_argument('--no-control-check', action='store_true',
                        help='Do not require the control arm to reproduce the published L0 row.')
    parser.add_argument('--out', default=None, help='Write the full results as JSON to this path.')
    return parser


def _fmt(value, spec='.4f'):
    return 'n/a' if value is None else format(value, spec)


def run_universe(symbols, reg_info, split_date, seeds):
    """Build, verify, run and summarize every arm over `symbols`. Returns
    (universe_dict, stop_difference_fraction)."""
    inputs_by_arm = {}
    variants_by_arm = {}
    for arm in ARMS:
        rows = {('L0', '*'): arm_config(arm)}
        series_inputs, provenance = gl.build_series_inputs_for_level('L0', symbols, reg_info, rows)
        gl.verify_provenance('L0', provenance, series_inputs, symbols, reg_info, rows)
        inputs_by_arm[arm] = series_inputs
        variants_by_arm[arm] = {p['symbol']: analyze.VARIANTS[p['variant']] for p in provenance}
    fractions = assert_arms_differ_only_in_stop(inputs_by_arm, CONTROL_ARM)

    runs_by_arm = {arm: run_arm(inputs_by_arm[arm], variants_by_arm[arm], split_date, seeds) for arm in ARMS}
    summaries = {arm: summarize_arm(arm, runs_by_arm[arm]) for arm in ARMS}
    paired = {arm: paired_vs_control(runs_by_arm[arm], runs_by_arm[CONTROL_ARM])
              for arm in ARMS if arm != CONTROL_ARM}
    return {'symbols': list(symbols), 'arms': summaries, 'paired_vs_control': paired}, fractions


def main():
    args = build_arg_parser().parse_args()
    seeds = list(range(1, args.seeds + 1))

    # Same override granularity_ladder.main() makes; must precede any filesystem access.
    gl.EXPORTS_DIR = Path(args.exports_dir)
    gl.CANDLES_DIR = gl.EXPORTS_DIR / 'candles'

    conn = registry_db.connect()
    conn.set_session(readonly=True)
    export = None
    try:
        run_id = gl.fetch_run_id(conn, args.run_uid)
        split_date = gl.fetch_split_date(conn, run_id)
        eligible_pairs = gl.fetch_capital_eligible_symbols(conn, run_id)
        pooled_rows = fetch_pooled_rows(conn, run_id)
        kept = [(sym, interval) for sym, interval in eligible_pairs if interval == INTERVAL]
        eligible_symbols = [sym for sym, _interval in kept]
        if args.export_baseline:
            export = export_baseline(conn, gl.EXPORTS_DIR, eligible_symbols)
    finally:
        conn.close()

    print(f'run_id={run_id} run_uid={args.run_uid!r} split_date={split_date.date()}', file=sys.stderr)
    print(f'capital_eligible pairs: kept {len(kept)} at {INTERVAL}, dropped {len(eligible_pairs) - len(kept)}',
          file=sys.stderr)
    if export is not None:
        print(f'exported baseline: {export}', file=sys.stderr)

    reg_info = {}
    for symbol in eligible_symbols:
        listing = registry.lookup(symbol, gl.DATA_SOURCE)
        reg_info[symbol] = {'family': listing.family, 'cluster_id': listing.cluster_id, 'listing': listing}

    universes = {}
    universes['all'], stop_difference = run_universe(eligible_symbols, reg_info, split_date, seeds)

    control_check = 'skipped (--no-control-check)'
    if not args.no_control_check:
        control_check = check_control_reproduces(universes['all']['arms'][CONTROL_ARM], seeds)

    dominant = {universes['all']['arms'][arm]['dominant_series'] for arm in (HYPOTHESIS_ARM, CONTROL_ARM)}
    for symbol in sorted(s for s in dominant if s is not None):
        remaining = [s for s in eligible_symbols if s != symbol]
        universes[f'ex:{symbol}'], _ = run_universe(remaining, reg_info, split_date, seeds)

    for name, universe in universes.items():
        for arm in ARMS:
            s = universe['arms'][arm]
            print(f'{name} {arm}: p25={_fmt(s["test_pf_p25"])} median={_fmt(s["test_pf_median"])} '
                  f'p75={_fmt(s["test_pf_p75"])} clears={s["clears_gate_count"]}/{s["clears_gate_of"]} '
                  f'train_median={_fmt(s["train_pf_median"])} gap={_fmt(s["train_test_gap"])} '
                  f'dominant={s["dominant_series"]} ({_fmt(s["dominant_series_share"], ".3f")}) '
                  f'median_max_share={_fmt(s["test_max_share_median"], ".3f")}', file=sys.stderr)

    if args.out:
        with open(args.out, 'w') as f:
            json.dump({
                'run_id': run_id, 'run_uid': args.run_uid, 'split_date': str(split_date.date()),
                'seeds': seeds, 'gate': gl.TEST_PF_GATE, 'arms': list(ARMS),
                'control_arm': CONTROL_ARM, 'hypothesis_arm': HYPOTHESIS_ARM,
                'eligible_symbols': eligible_symbols, 'stop_difference_fraction': stop_difference,
                'control_check': control_check, 'export': export,
                'pooled_isolated': pooled_isolated(pooled_rows), 'universes': universes,
            }, f, indent=1, default=str)
        print(f'wrote {args.out}', file=sys.stderr)


if __name__ == '__main__':
    main()
