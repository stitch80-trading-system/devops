"""
run_selection.py: the Phase 7 selection CLI (task 12b). Builds
instrument_best_config from a finished sweep's backtest_result rows.

Two testing styles, matching this directory's own split (see test_run_sweep.py's
module docstring for the same reasoning applied there):

  - The PURE evidence-building logic (contributors_for, pooled_pf_and_trades,
    pooled_return_pct, test_rows_index, matched_test_rows, evidence_for) is
    tested directly against plain dicts, no DB -- mirroring
    backtest-analyzer/tests/test_selection.py's own style, since this logic
    calls selection._survives_guards / selection._scope_key / selection._pool
    directly (reused, never reimplemented -- see run_selection.py's module
    docstring) and needs to be proven correct at exactly that boundary.
  - load_rows (the active_universe JOIN) and persist/delete_run_rows/
    insert_evidence_rows (the write side) are tested against the real
    scratch_db fixture (migrations 006+007 already applied there) --
    results_db.py's own testing style -- because a join or a constraint bug is
    exactly the kind of thing a mocked cursor cannot catch, and this table
    decides which configuration goes live on real money.

results_db.insert_results is reused to seed backtest_result rows in these
tests (never a hand-written INSERT) -- it is already a real, tested path for
exactly that, and duplicating it here would be the same "same rule written
twice" mistake conftest.py's own docstring warns about.
"""
import math
import os
import pathlib
from datetime import date

import psycopg2.extras
import pytest

import results_db
import run_selection
# backtest-analyzer/ema_wave/selection.py; bare import resolved via
# conftest.py's EMA_WAVE_DIR sys.path insertion (shared with run_selection.py
# itself, which does the same insertion for its own import of `selection`).
import selection


# ── row/registry fixtures ────────────────────────────────────────────────

def _row(symbol='BTCUSDT', interval='1d', variant='V1-SL', stop='ATR_OFFSET',
         mode='NONE', thr=None, toggles='E,M,R', window='train', signal_type=None,
         pf=1.5, trades=50, signals=None, family='crypto', cluster='majors',
         capital_eligible=True, return_pct=10.0, gross_profit=None, gross_loss=None,
         underlying=None):
    """
    Shaped exactly like backtest-analyzer/tests/test_selection.py's own `_row`
    (same field names/defaults) PLUS `signals` and `return_pct`, which
    selection.select_best never reads but run_selection's own evidence layer
    does. gross_profit/gross_loss derive from `pf`/`trades` the same way
    test_selection.py's `_row` derives them, unless passed explicitly -- see
    its docstring for why (pooling tests need real, decoupled dollar figures).
    `signals` defaults to `trades` (every trade came from a signal, no
    filtered-out ones) unless overridden to test the signals-vs-trades
    distinction explicitly.
    """
    if gross_profit is None and gross_loss is None:
        if pf == float('inf'):
            gross_loss = 0
            gross_profit = trades
        else:
            gross_loss = trades
            gross_profit = pf * trades
    if signals is None:
        signals = trades
    return {'symbol': symbol, 'interval': interval, 'variant': variant,
            'stop_strategy': stop, 'filter_mode': mode, 'filter_threshold': thr,
            'entry_toggles': toggles, 'eval_window': window, 'signal_type': signal_type,
            'family': family, 'cluster_id': cluster, 'capital_eligible': capital_eligible,
            'signals': signals, 'underlying': underlying or symbol,
            'metrics': {'profit_factor': pf, 'total': trades, 'return_pct': return_pct,
                        'gross_profit': gross_profit, 'gross_loss': gross_loss}}


SHIPPED = dict(selection.SHIPPED_CONFIG)
ALT_CONFIG = dict(SHIPPED, entry_toggles='E,M')


# ── pure logic: _config_identity / _scope_matches ────────────────────────

def test_config_identity_matches_selection_config_fields_order():
    row = _row(mode='ADX', thr=15.0, toggles='E')
    assert run_selection._config_identity(row) == ('V1-SL', 'ATR_OFFSET', 'ADX', 15.0, 'E')


def test_scope_matches_l0_and_l1_always_true_regardless_of_row():
    row = _row(interval='4h', family='equity', cluster='tech')
    assert run_selection._scope_matches(row, 'L0', '*') is True
    assert run_selection._scope_matches(row, 'L1', '*') is True


def test_scope_matches_l2_l3_l4_l5_use_the_real_scope_key():
    row = _row(symbol='BTCUSDT', interval='1d', family='crypto', cluster='majors')
    assert run_selection._scope_matches(row, 'L2', '1d') is True
    assert run_selection._scope_matches(row, 'L2', '4h') is False
    assert run_selection._scope_matches(row, 'L3', 'crypto') is True
    assert run_selection._scope_matches(row, 'L3', 'equity') is False
    assert run_selection._scope_matches(row, 'L4', 'majors') is True
    assert run_selection._scope_matches(row, 'L5', 'BTCUSDT:1d') is True
    assert run_selection._scope_matches(row, 'L5', 'ETHUSDT:1d') is False


def test_scope_matches_l5_handles_a_colon_in_the_symbol():
    """19 of 222 real series carry a colon in storage_symbol (XYZ:AAPL, XYZ:GOLD,
    XYZ:XYZ100). selection._scope_key builds 'SYMBOL:interval' via an f-string, not a
    split, so this is naturally correct -- pinned here because the inverse operation
    (recovering symbol/interval FROM a scope_key) is exactly where a naive
    scope_key.split(':') would break, which is why evidence_for never does that (see
    its own test below)."""
    row = _row(symbol='XYZ:AAPL', interval='1d')
    assert run_selection._scope_matches(row, 'L5', 'XYZ:AAPL:1d') is True


# ── pure logic: contributors_for ─────────────────────────────────────────

def test_contributors_for_l5_returns_only_the_matching_series_and_config():
    rows = [
        _row(symbol='BTCUSDT', toggles='E,M,R'),
        _row(symbol='BTCUSDT', toggles='E'),        # different config, excluded
        _row(symbol='ETHUSDT', toggles='E,M,R'),     # different series, excluded
    ]
    got = run_selection.contributors_for(rows, 'L5', 'BTCUSDT:1d', SHIPPED)
    assert len(got) == 1
    assert got[0]['symbol'] == 'BTCUSDT' and got[0]['entry_toggles'] == 'E,M,R'


def test_contributors_for_reuses_survives_guards_not_a_reimplementation():
    """Every one of _survives_guards' six guards must still exclude a row here --
    proven by using rows that fail each guard in turn and confirming none contribute.
    This is the test that would catch a hand-rolled, subtly-different guard."""
    rows = [
        _row(window='test'),                          # guard 1: not train
        dict(_row(), signal_type='EMA21_CONFLUENCE'),  # guard 2: attribution row
        _row(capital_eligible=False),                  # guard 3
        _row(variant='V3-BE1R'),                       # guard 4
        _row(trades=4),                                # guard 5: below min_trades
        _row(pf=float('inf')),                         # guard 6: non-finite
    ]
    got = run_selection.contributors_for(rows, 'L5', 'BTCUSDT:1d', SHIPPED)
    assert got == []


def test_contributors_for_metrics_none_row_is_excluded_without_crashing():
    rows = [_row()]
    rows[0]['metrics'] = None
    assert run_selection.contributors_for(rows, 'L5', 'BTCUSDT:1d', SHIPPED) == []


def test_contributors_for_l0_scope_is_every_survivor_matching_shipped_config():
    rows = [_row(symbol='BTCUSDT'), _row(symbol='ETHUSDT'), _row(symbol='SOLUSDT', toggles='E')]
    got = run_selection.contributors_for(rows, 'L0', '*', SHIPPED)
    assert {r['symbol'] for r in got} == {'BTCUSDT', 'ETHUSDT'}


def test_contributors_for_scopes_by_family_and_cluster():
    rows = [_row(symbol='BTCUSDT', family='crypto', cluster='majors'),
            _row(symbol='NVDA', family='equity', cluster='standalone:NVDA')]
    assert {r['symbol'] for r in run_selection.contributors_for(rows, 'L3', 'crypto', SHIPPED)} \
        == {'BTCUSDT'}
    assert {r['symbol'] for r in
            run_selection.contributors_for(rows, 'L4', 'standalone:NVDA', SHIPPED)} == {'NVDA'}


# ── pure logic: pooled_pf_and_trades ─────────────────────────────────────

def test_pooled_pf_and_trades_matches_selection_pool_directly():
    """Cross-check against the real _pool, not a hand-computed number -- if
    pooled_pf_and_trades ever diverges from _pool's own arithmetic, this fails."""
    rows = [_row(symbol='AAA', gross_profit=6_000, gross_loss=6_000, trades=60),
            _row(symbol='BBB', gross_profit=1_000, gross_loss=200, trades=20)]
    expected_pf, expected_trades = selection._pool(rows)
    pf, trades = run_selection.pooled_pf_and_trades(rows)
    assert pf == pytest.approx(expected_pf)
    assert trades == expected_trades


def test_pooled_pf_and_trades_empty_group_is_no_data_not_infinite():
    assert run_selection.pooled_pf_and_trades([]) == (None, 0)


def test_pooled_pf_and_trades_infinite_pool_is_mapped_to_none_trades_kept():
    """gross_loss summing to exactly 0 across the group is a real, non-empty result
    (some trades happened, just none lost) -- distinct from the empty-group case
    above. profit_factor must still become None (the same non-finite -> None
    convention as results_db._json_safe and report_json._sanitize), but total_trades
    is real data and must not be zeroed out too."""
    rows = [_row(gross_profit=500, gross_loss=0, trades=25, pf=float('inf'))]
    pf, trades = run_selection.pooled_pf_and_trades(rows)
    assert pf is None
    assert trades == 25


# ── pure logic: pooled_return_pct ────────────────────────────────────────

def test_pooled_return_pct_of_one_row_is_that_rows_own_value():
    rows = [_row(return_pct=42.5)]
    assert run_selection.pooled_return_pct(rows) == pytest.approx(42.5)


def test_pooled_return_pct_is_the_mean_across_the_group():
    rows = [_row(symbol='AAA', return_pct=10.0), _row(symbol='BBB', return_pct=30.0)]
    assert run_selection.pooled_return_pct(rows) == pytest.approx(20.0)


def test_pooled_return_pct_empty_group_is_none():
    assert run_selection.pooled_return_pct([]) is None


# ── pure logic: test_rows_index / matched_test_rows ──────────────────────

def test_rows_index_only_indexes_eval_window_test():
    rows = [_row(window='train'), _row(window='test'), _row(window='full')]
    index = run_selection.test_rows_index(rows)
    assert len(index) == 1


def test_rows_index_key_handles_a_colon_symbol_and_distinguishes_configs():
    rows = [_row(symbol='XYZ:AAPL', interval='1d', window='test', toggles='E,M,R'),
            _row(symbol='XYZ:AAPL', interval='1d', window='test', toggles='E')]
    index = run_selection.test_rows_index(rows)
    assert len(index) == 2
    key = ('XYZ:AAPL', '1d') + run_selection._config_identity(SHIPPED)
    assert index[key]['entry_toggles'] == 'E,M,R'


def test_matched_test_rows_looks_up_each_contributors_own_series():
    train = [_row(symbol='BTCUSDT'), _row(symbol='ETHUSDT')]
    test_index = run_selection.test_rows_index(
        [_row(symbol='BTCUSDT', window='test', pf=2.0),
         _row(symbol='ETHUSDT', window='test', pf=3.0),
         _row(symbol='SOLUSDT', window='test', pf=9.0)])  # not a contributor, must be ignored
    matched = run_selection.matched_test_rows(test_index, train, SHIPPED)
    assert {r['symbol'] for r in matched} == {'BTCUSDT', 'ETHUSDT'}


def test_matched_test_rows_a_contributor_with_no_test_counterpart_is_simply_skipped():
    train = [_row(symbol='BTCUSDT'), _row(symbol='ETHUSDT')]
    test_index = run_selection.test_rows_index([_row(symbol='BTCUSDT', window='test')])
    matched = run_selection.matched_test_rows(test_index, train, SHIPPED)
    assert len(matched) == 1


# ── pure logic: evidence_for ─────────────────────────────────────────────

def test_evidence_for_l5_populates_symbol_and_interval_from_the_contributor_not_a_split():
    """The landmine this pins: scope_key.split(':') breaks on XYZ:AAPL. evidence_for
    must read symbol/interval off the one contributing row instead."""
    train = [_row(symbol='XYZ:AAPL', interval='1d')]
    test_index = run_selection.test_rows_index([_row(symbol='XYZ:AAPL', interval='1d',
                                                       window='test', pf=2.0)])
    ev = run_selection.evidence_for('L5', 'XYZ:AAPL:1d', SHIPPED, 1, train, test_index)
    assert ev['symbol'] == 'XYZ:AAPL'
    assert ev['interval'] == '1d'


def test_evidence_for_l0_l1_l3_l4_leave_symbol_and_interval_null():
    train = [_row(symbol='BTCUSDT'), _row(symbol='ETHUSDT')]
    test_index = {}
    for level, scope_key in (('L0', '*'), ('L1', '*'), ('L3', 'crypto'), ('L4', 'majors')):
        ev = run_selection.evidence_for(level, scope_key, SHIPPED, 2, train, test_index)
        assert ev['symbol'] is None and ev['interval'] is None, level


def test_evidence_for_l5_raises_if_more_than_one_contributor_somehow_matches():
    """Defensive: a scope_key collision would silently store the wrong symbol/interval
    if not caught. Real interval values never contain ':', so this cannot happen
    against real data, but evidence_for must fail loudly rather than guess."""
    train = [_row(symbol='AAA', interval='B:1d'), _row(symbol='AAA:B', interval='1d')]
    with pytest.raises(RuntimeError):
        run_selection.evidence_for('L5', 'AAA:B:1d', SHIPPED, 2, train, {})


def test_evidence_for_gap_is_train_minus_test():
    train = [_row(pf=2.0, trades=100, gross_profit=200, gross_loss=100)]
    test_index = run_selection.test_rows_index(
        [_row(window='test', pf=1.2, trades=100, gross_profit=120, gross_loss=100)])
    ev = run_selection.evidence_for('L5', 'BTCUSDT:1d', SHIPPED, 1, train, test_index)
    assert ev['train_profit_factor'] == pytest.approx(2.0)
    assert ev['test_profit_factor'] == pytest.approx(1.2)
    assert ev['train_test_gap'] == pytest.approx(0.8)


def test_evidence_for_overrides_verified_true_only_at_or_above_the_gate():
    train = [_row()]

    def _with_test_pf(pf):
        idx = run_selection.test_rows_index(
            [_row(window='test', pf=pf, trades=100, gross_profit=pf * 100, gross_loss=100)])
        return run_selection.evidence_for('L5', 'BTCUSDT:1d', SHIPPED, 1, train, idx)

    assert _with_test_pf(1.5)['overrides_verified'] is True     # exactly the gate
    assert _with_test_pf(1.50001)['overrides_verified'] is True
    assert _with_test_pf(1.49999)['overrides_verified'] is False


def test_evidence_for_no_test_data_leaves_test_figures_null_and_gate_closed():
    train = [_row()]
    ev = run_selection.evidence_for('L5', 'BTCUSDT:1d', SHIPPED, 1, train, {})
    assert ev['test_profit_factor'] is None
    assert ev['test_trades'] == 0
    assert ev['test_signals'] == 0
    assert ev['train_test_gap'] is None
    assert ev['overrides_verified'] is False
    # train figures must still be populated even though test data is absent.
    assert ev['train_profit_factor'] is not None
    assert ev['candidates_considered'] == 1
    # train_series_count is real (one contributor); test_series_count is 0,
    # not None -- "no data" is a real, countable answer, same convention as
    # test_trades/test_signals above.
    assert ev['train_series_count'] == 1
    assert ev['test_series_count'] == 0


def test_evidence_for_candidates_considered_is_passed_through_not_recomputed():
    """evidence_for must persist the caller-supplied number verbatim (select_best's own
    len(scope_rows) for L1-L5) -- not derive its own, different count."""
    train = [_row()]
    ev = run_selection.evidence_for('L5', 'BTCUSDT:1d', SHIPPED, 270, train, {})
    assert ev['candidates_considered'] == 270


def test_evidence_for_pools_not_averages_across_multiple_contributors():
    """The decisive pooling proof at this layer: two series sharing a config, one
    carrying real weight (60 trades, weak ratio) and one thin-but-flashy (20 trades,
    strong ratio) -- same numbers as
    test_pooling_sums_gross_dollars_not_a_simple_average_of_ratios in
    backtest-analyzer/tests/test_selection.py. Pooled = 7000/6200 ~= 1.129; plain
    average would be 3.0."""
    train = [_row(symbol='AAA', trades=60, gross_profit=6_000, gross_loss=6_000),
             _row(symbol='BBB', trades=20, gross_profit=1_000, gross_loss=200)]
    ev = run_selection.evidence_for('L2', '1d', SHIPPED, 2, train, {})
    assert ev['train_profit_factor'] == pytest.approx(7_000 / 6_200)
    assert ev['train_trades'] == 80
    assert ev['train_series_count'] == 2


def test_evidence_for_l0_infinite_shipped_pool_is_handled_not_crashed():
    """
    Pathological but must not crash: SHIPPED_CONFIG's own pooled train PF can, in
    principle, come out infinite (no losses at all across contributors). L0
    reports it as None (undefined), same convention as everywhere else, with a
    real, non-null trade count and a null (not false-positive) gap/gate.

    pf=2.0 (finite) with gross_profit=gross_loss=0 is a deliberately inconsistent
    fixture -- the same technique selection.py's own
    test_pooled_gross_loss_of_zero_is_excluded_like_infinite_profit_factor uses. A
    real compute_stats row can never combine a finite row-level profit_factor with
    gross_loss==0 (compute_stats forces profit_factor=inf whenever gross_loss
    isn't > 0), so pf=float('inf') here would fail _survives_guards' own guard 6
    before ever becoming a contributor -- this fixture isolates the POOLED-level
    "still not rankable" case (pooled gross_loss==0) from that per-row guard.
    """
    train = [_row(pf=2.0, gross_profit=0, gross_loss=0, trades=25)]
    ev = run_selection.evidence_for('L0', '*', SHIPPED, 1, train, {})
    assert ev['train_profit_factor'] is None
    assert ev['train_trades'] == 25
    assert ev['train_test_gap'] is None
    assert ev['overrides_verified'] is False


def test_evidence_for_test_series_count_excludes_matched_rows_with_none_metrics():
    """
    test_series_count must count only matched test rows with USABLE metrics --
    matched_test_rows can return a row whose metrics is None (a 0-trade
    test-window cell), and pooled_pf_and_trades/the test-side pooling already
    excludes such a row via matched_test_with_metrics upstream (see
    evidence_for's own body); test_series_count must agree with that same
    filtering, not just count every matched row regardless of whether it fed
    the pool.
    """
    train = [_row(symbol='AAA'), _row(symbol='BBB')]
    test_rows = [
        _row(symbol='AAA', window='test', pf=1.2, trades=25, gross_profit=30, gross_loss=25),
        _row(symbol='BBB', window='test', pf=1.2, trades=25, gross_profit=30, gross_loss=25),
    ]
    test_rows[1]['metrics'] = None
    test_index = run_selection.test_rows_index(test_rows)
    ev = run_selection.evidence_for('L2', '1d', SHIPPED, 2, train, test_index)
    assert ev['train_series_count'] == 2
    assert ev['test_series_count'] == 1


def test_evidence_for_test_series_count_never_exceeds_train_series_count():
    """A series can clear min_trades on the (longer) train window while having
    too few -- or zero -- signals in the (shorter) test window, so
    test_series_count can be less than train_series_count; matched_test_rows
    only ever looks up contributors' own series, so it can never be more."""
    train = [_row(symbol='AAA'), _row(symbol='BBB')]
    test_index = run_selection.test_rows_index(
        [_row(symbol='AAA', window='test', pf=1.2, trades=25, gross_profit=30, gross_loss=25)])
    ev = run_selection.evidence_for('L2', '1d', SHIPPED, 2, train, test_index)
    assert ev['train_series_count'] == 2
    assert ev['test_series_count'] == 1


# ── pure logic: the independent-test-trades minimum ──────────────────────

def _flag(test_series, pf=2.0):
    """overrides_verified for test rows given as (symbol, underlying, trades)."""
    train = [_row(symbol=sym, underlying=und) for sym, und, _ in test_series]
    idx = run_selection.test_rows_index(
        [_row(symbol=sym, underlying=und, window='test', pf=pf, trades=n)
         for sym, und, n in test_series])
    level, scope = ('L5', f'{train[0]["symbol"]}:1d') if len(train) == 1 else ('L2', '1d')
    return run_selection.evidence_for(level, scope, SHIPPED, 1, train, idx)['overrides_verified']


def test_flag_needs_20_test_trades():
    assert _flag([('BTCUSDT', 'BTC', 19)]) is False
    assert _flag([('BTCUSDT', 'BTC', 20)]) is True


def test_flag_counts_two_listings_of_one_underlying_once():
    assert _flag([('ARB', 'ARB', 14), ('ARBUSDT', 'ARB', 13)]) is False
    assert _flag([('ARB', 'ARB', 20), ('ARBUSDT', 'ARB', 5)]) is True


def test_flag_adds_up_different_underlyings():
    assert _flag([('BTCUSDT', 'BTC', 10), ('ETHUSDT', 'ETH', 10)]) is True


def test_flag_still_needs_the_profit_factor_gate():
    assert _flag([('BTCUSDT', 'BTC', 500)], pf=1.49) is False


def test_independent_trades_of_nothing_is_zero():
    assert run_selection.independent_trades([]) == 0


# ── pure logic: concentration columns ────────────────────────────────────

_CONCENTRATION = tuple(f'{side}_{name}' for side in ('train', 'test')
                       for name in ('top_series', 'top_series_share', 'ex_top_profit_factor'))


def _l2_evidence(train, test):
    return run_selection.evidence_for('L2', '1d', SHIPPED, len(train), train,
                                       run_selection.test_rows_index(test))


def test_concentration_columns_on_both_windows():
    ev = _l2_evidence(
        [_row(symbol='AAA', gross_profit=300, gross_loss=100),
         _row(symbol='BBB', gross_profit=100, gross_loss=100)],
        [_row(symbol='AAA', window='test', gross_profit=40, gross_loss=80),
         _row(symbol='BBB', window='test', gross_profit=160, gross_loss=100)])
    assert [ev[k] for k in _CONCENTRATION] == ['AAA:1d', 0.75, 1.0, 'BBB:1d', 0.8, 0.5]


def test_concentration_single_series_has_no_ex_top_and_an_empty_test_side_is_all_none():
    ev = _l2_evidence([_row(symbol='AAA')], [])
    assert [ev[k] for k in _CONCENTRATION] == ['AAA:1d', 1.0, None, None, None, None]


def test_concentration_ex_top_without_remaining_losses_is_none():
    ev = _l2_evidence([_row(symbol='AAA', gross_profit=300, gross_loss=100),
                       _row(symbol='BBB', gross_profit=100, gross_loss=0)], [])
    assert ev['train_top_series'] == 'AAA:1d'
    assert ev['train_ex_top_profit_factor'] is None


# ── pure logic: diff_rows ────────────────────────────────────────────────

def test_diff_rows_reports_all_four_statuses_in_level_scope_order():
    old = [_evidence(scope_key='C:1d', id=7, run_id=1, published_at='x'),
           _evidence(scope_key='B:1d', train_profit_factor=1.8),
           _evidence(scope_key='A:1d')]
    new = [_evidence(scope_key='D:1d'),
           _evidence(scope_key='C:1d', train_profit_factor=1.8 * (1 + 1e-12)),
           _evidence(scope_key='B:1d', train_profit_factor=1.9, overrides_verified=False),
           _evidence(granularity_level='L1', scope_key='*')]
    diff = run_selection.diff_rows(old, new)
    assert [(d['granularity_level'], d['scope_key'], d['status']) for d in diff] == [
        ('L1', '*', 'added'), ('L5', 'A:1d', 'removed'), ('L5', 'B:1d', 'changed'),
        ('L5', 'C:1d', 'unchanged'), ('L5', 'D:1d', 'added')]
    assert diff[2]['changed'] == {'train_profit_factor': (1.8, 1.9),
                                  'overrides_verified': (True, False)}


def test_diff_rows_null_concentration_from_before_009_is_newly_recorded():
    old = _evidence(**{c: None for c in run_selection.CONCENTRATION_COLUMNS})
    [d] = run_selection.diff_rows([old], [_evidence()])
    assert d['status'] == 'unchanged'
    assert 'train_top_series' in d['newly_recorded']


def test_diff_rows_a_recorded_concentration_that_moved_is_changed():
    [d] = run_selection.diff_rows([_evidence(train_top_series_share=0.4)],
                                  [_evidence(train_top_series_share=0.1)])
    assert d['changed'] == {'train_top_series_share': (0.4, 0.1)}


def test_diff_rows_a_column_the_old_row_lacks_is_newly_recorded_not_changed():
    old = {k: v for k, v in _evidence().items() if k not in run_selection.CONCENTRATION_COLUMNS}
    [d] = run_selection.diff_rows([old], [_evidence()])
    assert d['status'] == 'unchanged'
    assert d['changed'] == {}
    assert set(d['newly_recorded']) == set(run_selection.CONCENTRATION_COLUMNS)


# ══════════════════════════════════════════════════════════════════════════
# DB-touching: load_rows, persist/delete_run_rows/insert_evidence_rows,
# build_evidence_rows. results_db.py's own testing style (real scratch_db).
# ══════════════════════════════════════════════════════════════════════════

def _seed_universe_version(conn):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('active') RETURNING id")
        return cur.fetchone()[0]


def _seed_listing(conn, symbol, family='crypto', cluster_id='majors', costs_modelled=True,
                   venue='binance', underlying=None):
    """One instrument + one listing for `symbol` (storage_symbol == api_symbol ==
    underlying, for simplicity -- nothing in these tests depends on them differing).
    Returns listing_id; call _seed_member separately per interval, since a real
    symbol can be a member at more than one interval and `instrument.underlying` is
    UNIQUE -- a second _seed_listing call for the same symbol would collide."""
    costs = (5.0, 10.0, 2.0) if costs_modelled else (None, None, None)
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO instrument (underlying, family, cluster_id, display_name) '
            'VALUES (%s, %s, %s, %s) RETURNING id', (underlying or symbol, family, cluster_id, symbol))
        instrument_id = cur.fetchone()[0]
        cur.execute(
            'INSERT INTO listing (instrument_id, venue, api_symbol, storage_symbol, '
            'costs_modelled, fee_bps, funding_apr, funding_sd) '
            'VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id',
            (instrument_id, venue, symbol, symbol, costs_modelled, *costs))
        return cur.fetchone()[0]


def _seed_member(conn, version_id, listing_id, interval, tier='A', bar_count=1000):
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
            'VALUES (%s, %s, %s, %s, %s)', (version_id, listing_id, interval, tier, bar_count))


def _open_run(conn, run_uid):
    return results_db.open_run(conn, run_uid, registry_store='postgres',
                                split_date=date(2025, 3, 28), git_sha='deadbeef',
                                universe_version_id=None)


def _bt_row(**overrides):
    """A full backtest_result row -- results_db.insert_results' own expected shape
    (mirrors test_results_db.py's _row/_stamp), extended with a real
    gross_profit/gross_loss-bearing metrics dict since run_selection pools on them."""
    row = {
        'symbol': 'BTCUSDT', 'interval': '1d', 'variant': 'V1-SL',
        'stop_strategy': 'ATR_OFFSET', 'eval_window': 'train', 'signal_type': None,
        'signals': 40,
        'metrics': {'total': 40, 'profit_factor': 1.5, 'return_pct': 8.0,
                    'gross_profit': 60.0, 'gross_loss': 40.0},
        'tier': 'A', 'data_source': 'venue', 'may_gate_capital': True,
        'capital_eligible': True, 'costs_modelled': True, 'filter_fidelity': 'engine',
        'filter_mode': 'NONE', 'filter_threshold': None, 'entry_toggles': 'E,M,R',
    }
    row.update(overrides)
    return row


# ── load_rows ─────────────────────────────────────────────────────────────

def test_load_rows_joins_family_and_cluster_id_from_active_universe(clean):
    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT', family='crypto', cluster_id='majors')
    _seed_member(clean, version_id, btc, '1d')
    run_id = _open_run(clean, 't-load-basic')
    results_db.insert_results(clean, run_id, [_bt_row(run_id=run_id)])
    clean.commit()

    rows = run_selection.load_rows(clean, run_id)
    assert len(rows) == 1
    assert rows[0]['family'] == 'crypto'
    assert rows[0]['cluster_id'] == 'majors'
    assert rows[0]['symbol'] == 'BTCUSDT' and rows[0]['interval'] == '1d'


def test_load_rows_returns_the_underlying_not_the_storage_symbol(clean):
    version_id = _seed_universe_version(clean)
    listing = _seed_listing(clean, 'XYZ:AAPL', underlying='AAPL')
    _seed_member(clean, version_id, listing, '1d')
    run_id = _open_run(clean, 't-load-underlying')
    results_db.insert_results(clean, run_id, [_bt_row(run_id=run_id, symbol='XYZ:AAPL')])
    clean.commit()

    assert [r['underlying'] for r in run_selection.load_rows(clean, run_id)] == ['AAPL']


def test_load_rows_handles_a_colon_in_the_storage_symbol(clean):
    version_id = _seed_universe_version(clean)
    listing = _seed_listing(clean, 'XYZ:AAPL', family='equity', cluster_id='standalone:AAPL')
    _seed_member(clean, version_id, listing, '1d')
    run_id = _open_run(clean, 't-load-colon')
    results_db.insert_results(clean, run_id,
                               [_bt_row(run_id=run_id, symbol='XYZ:AAPL', interval='1d')])
    clean.commit()

    rows = run_selection.load_rows(clean, run_id)
    assert len(rows) == 1
    assert rows[0]['symbol'] == 'XYZ:AAPL'
    assert rows[0]['family'] == 'equity'


def test_load_rows_excludes_full_window_and_attribution_rows(clean):
    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT')
    _seed_member(clean, version_id, btc, '1d')
    run_id = _open_run(clean, 't-load-filter')
    results_db.insert_results(clean, run_id, [
        _bt_row(run_id=run_id, eval_window='train'),
        _bt_row(run_id=run_id, eval_window='test'),
        _bt_row(run_id=run_id, eval_window='full'),
        _bt_row(run_id=run_id, eval_window='train', signal_type='EMA21_CONFLUENCE'),
    ])
    clean.commit()

    rows = run_selection.load_rows(clean, run_id)
    windows = sorted(r['eval_window'] for r in rows)
    assert windows == ['test', 'train']


def test_load_rows_raises_when_a_series_is_missing_from_active_universe(clean):
    """Registry/results drift (the same hazard run_sweep.process_export guards
    against) must fail loudly, not silently INNER-JOIN the orphan row away."""
    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT')
    _seed_member(clean, version_id, btc, '1d')
    run_id = _open_run(clean, 't-load-orphan')
    results_db.insert_results(clean, run_id, [
        _bt_row(run_id=run_id, symbol='BTCUSDT', interval='1d'),
        _bt_row(run_id=run_id, symbol='RETIRED_SYMBOL', interval='1d'),
    ])
    clean.commit()

    with pytest.raises(RuntimeError):
        run_selection.load_rows(clean, run_id)


def test_load_rows_is_scoped_to_its_own_run(clean):
    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT')
    _seed_member(clean, version_id, btc, '1d')
    run_a = _open_run(clean, 't-load-scope-a')
    run_b = _open_run(clean, 't-load-scope-b')
    results_db.insert_results(clean, run_a, [_bt_row(run_id=run_a)])
    results_db.insert_results(clean, run_b, [_bt_row(run_id=run_b)])
    clean.commit()

    assert len(run_selection.load_rows(clean, run_a)) == 1


def test_load_rows_returns_rows_in_deterministic_sorted_order(clean):
    """
    Important 3a: load_rows must ORDER BY (symbol, interval, stop_strategy,
    filter_mode, filter_threshold, entry_toggles), so two runs over identical
    backtest_result data can never see a different physical row order --
    which matters because a config's pooled profit_factor is a sum of floats
    (selection._pool), and floating-point addition is not associative; a
    fixed row order is what makes 'run this twice, get byte-identical
    columns' a guarantee rather than a usual case. Rows are inserted here in
    scrambled order (not already sorted) so a passing assertion is not an
    accident of insertion order.
    """
    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT')
    eth = _seed_listing(clean, 'ETHUSDT')
    _seed_member(clean, version_id, btc, '1d')
    _seed_member(clean, version_id, eth, '1d')
    run_id = _open_run(clean, 't-load-order')
    results_db.insert_results(clean, run_id, [
        _bt_row(run_id=run_id, symbol='ETHUSDT', entry_toggles='R', stop_strategy='RIBBON_OFFSET'),
        _bt_row(run_id=run_id, symbol='BTCUSDT', entry_toggles='R', stop_strategy='RIBBON_OFFSET',
                filter_mode='ADX', filter_threshold=25.0),
        _bt_row(run_id=run_id, symbol='ETHUSDT', entry_toggles='E', stop_strategy='ATR_OFFSET'),
        _bt_row(run_id=run_id, symbol='BTCUSDT', entry_toggles='E', stop_strategy='ATR_OFFSET'),
    ])
    clean.commit()

    rows = run_selection.load_rows(clean, run_id)
    # decisive: insertion order was not already sorted by symbol.
    assert [r['symbol'] for r in rows] != ['ETHUSDT', 'BTCUSDT', 'ETHUSDT', 'BTCUSDT']

    keys = [(r['symbol'], r['interval'], r['stop_strategy'], r['filter_mode'],
             r['filter_threshold'], r['entry_toggles']) for r in rows]

    def _sort_key(k):
        threshold = k[4]
        return (k[0], k[1], k[2], k[3], threshold is not None, threshold or 0.0, k[5])

    assert keys == sorted(keys, key=_sort_key)
    assert [r['symbol'] for r in rows] == ['BTCUSDT', 'BTCUSDT', 'ETHUSDT', 'ETHUSDT']


# ── persist / delete_run_rows / insert_evidence_rows ─────────────────────

def _evidence(**overrides):
    ev = {
        'granularity_level': 'L5', 'scope_key': 'BTCUSDT:1d', 'symbol': 'BTCUSDT',
        'interval': '1d', 'variant': 'V1-SL', 'stop_strategy': 'ATR_OFFSET',
        'filter_mode': 'NONE', 'filter_threshold': None, 'entry_toggles': 'E,M,R',
        'train_signals': 45, 'train_trades': 40, 'train_profit_factor': 1.8,
        'train_return_pct': 12.0, 'train_series_count': 1,
        'train_top_series': 'BTCUSDT:1d', 'train_top_series_share': 1.0,
        'train_ex_top_profit_factor': None,
        'test_signals': 28, 'test_trades': 25,
        'test_profit_factor': 1.6, 'test_return_pct': 9.0, 'test_series_count': 1,
        'test_top_series': 'BTCUSDT:1d', 'test_top_series_share': 1.0,
        'test_ex_top_profit_factor': None,
        'train_test_gap': 0.2,
        'candidates_considered': 270, 'overrides_verified': True,
    }
    ev.update(overrides)
    return ev


def test_persist_round_trips_every_column(clean):
    run_id = _open_run(clean, 't-persist-roundtrip')
    n = run_selection.persist(clean, run_id, [_evidence(
        train_series_count=27, test_series_count=19,
        train_top_series='ARB:1d', train_top_series_share=0.25, train_ex_top_profit_factor=1.4,
        test_top_series='XYZ:AAPL:4h', test_top_series_share=0.5, test_ex_top_profit_factor=1.1)])
    assert n == 1
    with clean.cursor() as cur:
        cur.execute(
            'SELECT granularity_level, scope_key, symbol, interval, variant, stop_strategy, '
            'filter_mode, filter_threshold, entry_toggles, train_signals, train_trades, '
            'train_profit_factor, train_return_pct, train_series_count, test_signals, '
            'test_trades, test_profit_factor, test_return_pct, test_series_count, '
            'train_test_gap, candidates_considered, overrides_verified, '
            'train_top_series, train_top_series_share, train_ex_top_profit_factor, '
            'test_top_series, test_top_series_share, test_ex_top_profit_factor '
            'FROM instrument_best_config WHERE run_id = %s', (run_id,))
        got = cur.fetchone()
    assert got == ('L5', 'BTCUSDT:1d', 'BTCUSDT', '1d', 'V1-SL', 'ATR_OFFSET', 'NONE', None,
                    'E,M,R', 45, 40, 1.8, 12.0, 27, 28, 25, 1.6, 9.0, 19, 0.2, 270, True,
                    'ARB:1d', 0.25, 1.4, 'XYZ:AAPL:4h', 0.5, 1.1)


def test_persist_stores_null_profit_factor_and_gap_without_crashing(clean):
    """The non-finite-PF-becomes-None convention, at the actual SQL boundary --
    plain DOUBLE PRECISION columns here, not JSONB, so this is a different code path
    than results_db._json_safe and must be proven independently."""
    run_id = _open_run(clean, 't-persist-null-pf')
    run_selection.persist(clean, run_id, [_evidence(
        test_profit_factor=None, test_return_pct=None, train_test_gap=None,
        overrides_verified=False)])
    with clean.cursor() as cur:
        cur.execute('SELECT test_profit_factor, train_test_gap, overrides_verified '
                    'FROM instrument_best_config WHERE run_id = %s', (run_id,))
        assert cur.fetchone() == (None, None, False)


def test_persist_is_idempotent_on_rerun(clean):
    """Re-running for the same run_id must not violate the UNIQUE(run_id,
    granularity_level, scope_key) index -- delete-then-insert, in one transaction,
    exactly like results_db.delete_export_rows + insert_results."""
    run_id = _open_run(clean, 't-persist-idempotent')
    run_selection.persist(clean, run_id, [_evidence(train_profit_factor=1.8)])
    n = run_selection.persist(clean, run_id, [_evidence(train_profit_factor=2.5)])
    assert n == 1
    with clean.cursor() as cur:
        cur.execute('SELECT count(*), max(train_profit_factor) '
                    'FROM instrument_best_config WHERE run_id = %s', (run_id,))
        count, pf = cur.fetchone()
    assert count == 1
    assert pf == pytest.approx(2.5)


def test_persist_only_touches_its_own_run(clean):
    run_a = _open_run(clean, 't-persist-scope-a')
    run_b = _open_run(clean, 't-persist-scope-b')
    run_selection.persist(clean, run_a, [_evidence(scope_key='AAA:1d')])
    run_selection.persist(clean, run_b, [_evidence(scope_key='BBB:1d')])
    run_selection.persist(clean, run_a, [_evidence(scope_key='CCC:1d')])
    with clean.cursor() as cur:
        cur.execute('SELECT scope_key FROM instrument_best_config WHERE run_id = %s', (run_b,))
        assert cur.fetchone() == ('BBB:1d',)


def test_persist_default_overrides_verified_is_never_silently_true(clean):
    """Belt-and-suspenders on top of the schema default (test_migration_007.py's own
    test_overrides_verified_defaults_false): persist must not accidentally rely on
    the column default -- it always states the value explicitly."""
    run_id = _open_run(clean, 't-persist-explicit-false')
    run_selection.persist(clean, run_id, [_evidence(overrides_verified=False)])
    with clean.cursor() as cur:
        cur.execute('SELECT overrides_verified FROM instrument_best_config WHERE run_id = %s',
                    (run_id,))
        assert cur.fetchone() == (False,)


# ── build_evidence_rows: the full pipeline ───────────────────────────────

def test_build_evidence_rows_end_to_end(clean):
    """
    A compact but decisive fixture:
      - BTCUSDT:1d and ETHUSDT:1d (crypto/majors, capital eligible)
      - XYZ:AAPL:1d (equity/standalone:AAPL, capital eligible, colon symbol)
      - SOLUSDT:1d present but NOT capital eligible -- must never win or count
      - Two configs: SHIPPED (E,M,R) and ALT (E,M). ALT pools to a higher train PF
        on crypto/majors, so it must win L1/L2/L3/L4/L5 there over SHIPPED, while
        L0 reports SHIPPED's own (lower) figures regardless.
      - ALT's test-window PF is >= 1.5 on BTCUSDT (gate clears) but < 1.5 on
        ETHUSDT (gate stays shut) -- proving overrides_verified is per-scope, not
        a blanket flag once any series clears it.
    """
    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT', family='crypto', cluster_id='majors')
    eth = _seed_listing(clean, 'ETHUSDT', family='crypto', cluster_id='majors')
    aapl = _seed_listing(clean, 'XYZ:AAPL', family='equity', cluster_id='standalone:AAPL')
    sol = _seed_listing(clean, 'SOLUSDT', family='crypto', cluster_id='majors')
    for listing in (btc, eth, aapl, sol):
        _seed_member(clean, version_id, listing, '1d')

    run_id = _open_run(clean, 't-e2e')
    rows = []
    for symbol, eligible in (('BTCUSDT', True), ('ETHUSDT', True), ('XYZ:AAPL', True),
                              ('SOLUSDT', False)):
        # SHIPPED_CONFIG: modest, consistent PF everywhere.
        rows.append(_bt_row(run_id=run_id, symbol=symbol, eval_window='train',
                             entry_toggles='E,M,R', capital_eligible=eligible,
                             metrics={'total': 40, 'profit_factor': 1.3, 'return_pct': 6.0,
                                      'gross_profit': 130.0, 'gross_loss': 100.0}))
        rows.append(_bt_row(run_id=run_id, symbol=symbol, eval_window='test',
                             entry_toggles='E,M,R', capital_eligible=eligible,
                             metrics={'total': 25, 'profit_factor': 1.2, 'return_pct': 4.0,
                                      'gross_profit': 120.0, 'gross_loss': 100.0}))
        # ALT config: stronger train PF everywhere -- must outrank SHIPPED at L1-L5.
        rows.append(_bt_row(run_id=run_id, symbol=symbol, eval_window='train',
                             entry_toggles='E,M', capital_eligible=eligible,
                             metrics={'total': 40, 'profit_factor': 2.0, 'return_pct': 15.0,
                                      'gross_profit': 200.0, 'gross_loss': 100.0}))
    # ALT test PF: clears the 1.5 gate on BTCUSDT, misses it on ETHUSDT.
    rows.append(_bt_row(run_id=run_id, symbol='BTCUSDT', eval_window='test',
                         entry_toggles='E,M', capital_eligible=True,
                         metrics={'total': 25, 'profit_factor': 1.6, 'return_pct': 11.0,
                                  'gross_profit': 160.0, 'gross_loss': 100.0}))
    rows.append(_bt_row(run_id=run_id, symbol='ETHUSDT', eval_window='test',
                         entry_toggles='E,M', capital_eligible=True,
                         metrics={'total': 25, 'profit_factor': 1.1, 'return_pct': 3.0,
                                  'gross_profit': 110.0, 'gross_loss': 100.0}))
    # ALT config for XYZ:AAPL: no test-window row at all (must not crash; no-data).
    results_db.insert_results(clean, run_id, rows)
    clean.commit()

    evidence = run_selection.build_evidence_rows(clean, run_id)
    by_level = {}
    for ev in evidence:
        by_level.setdefault(ev['granularity_level'], []).append(ev)

    assert len(by_level['L0']) == 1
    l0 = by_level['L0'][0]
    assert l0['entry_toggles'] == 'E,M,R'
    assert l0['scope_key'] == '*'
    # SOLUSDT (not capital eligible) must not be pulled into L0's pool.
    assert l0['train_trades'] == 40 * 3  # BTCUSDT + ETHUSDT + XYZ:AAPL only
    # Important 4: series_count is the field that shows a winner's concentration
    # without going back to backtest_result. L0 pools all 3 eligible series on
    # both sides (every symbol carries a SHIPPED test row).
    assert l0['train_series_count'] == 3
    assert l0['test_series_count'] == 3

    assert len(by_level['L1']) == 1
    l1 = by_level['L1'][0]
    assert l1['entry_toggles'] == 'E,M'   # ALT wins globally
    assert l1['train_profit_factor'] == pytest.approx(2.0)
    # ALT pools all 3 series on train, but only 2 (BTCUSDT, ETHUSDT) have an
    # ALT test-window row at all -- test_series_count < train_series_count,
    # not equal, and not zeroed out just because XYZ:AAPL has no ALT test row.
    assert l1['train_series_count'] == 3
    assert l1['test_series_count'] == 2

    assert len(by_level['L2']) == 1  # only '1d' present
    assert by_level['L2'][0]['scope_key'] == '1d'
    assert by_level['L2'][0]['entry_toggles'] == 'E,M'
    assert by_level['L2'][0]['train_series_count'] == 3
    assert by_level['L2'][0]['test_series_count'] == 2

    l3_by_scope = {r['scope_key']: r for r in by_level['L3']}
    assert set(l3_by_scope) == {'crypto', 'equity'}
    assert l3_by_scope['crypto']['train_trades'] == 40 * 2       # BTCUSDT + ETHUSDT
    assert l3_by_scope['equity']['train_trades'] == 40           # XYZ:AAPL only
    assert l3_by_scope['crypto']['train_series_count'] == 2
    assert l3_by_scope['crypto']['test_series_count'] == 2
    assert l3_by_scope['equity']['train_series_count'] == 1
    assert l3_by_scope['equity']['test_series_count'] == 0        # no ALT test row for AAPL

    l4_by_scope = {r['scope_key']: r for r in by_level['L4']}
    assert set(l4_by_scope) == {'majors', 'standalone:AAPL'}
    assert l4_by_scope['majors']['train_series_count'] == 2
    assert l4_by_scope['standalone:AAPL']['train_series_count'] == 1
    assert l4_by_scope['standalone:AAPL']['test_series_count'] == 0

    l5_by_scope = {r['scope_key']: r for r in by_level['L5']}
    # SOLUSDT never appears anywhere -- not capital eligible.
    assert set(l5_by_scope) == {'BTCUSDT:1d', 'ETHUSDT:1d', 'XYZ:AAPL:1d'}

    btc5 = l5_by_scope['BTCUSDT:1d']
    assert btc5['symbol'] == 'BTCUSDT' and btc5['interval'] == '1d'
    assert btc5['entry_toggles'] == 'E,M'
    assert btc5['train_profit_factor'] == pytest.approx(2.0)
    assert btc5['test_profit_factor'] == pytest.approx(1.6)
    assert btc5['overrides_verified'] is True   # cleared the 1.5 gate
    # Every L5 row is exactly 1 series by construction (see selection.py's
    # select_best docstring, TIE-BREAK CASCADE section) -- pinned here too so
    # a reader comparing L0's 3 against L5's 1 sees the real concentration.
    assert btc5['train_series_count'] == 1
    assert btc5['test_series_count'] == 1

    eth5 = l5_by_scope['ETHUSDT:1d']
    assert eth5['test_profit_factor'] == pytest.approx(1.1)
    assert eth5['overrides_verified'] is False  # below the gate
    assert eth5['train_series_count'] == 1
    assert eth5['test_series_count'] == 1        # has a test row -- just below the gate

    aapl5 = l5_by_scope['XYZ:AAPL:1d']
    assert aapl5['symbol'] == 'XYZ:AAPL'
    assert aapl5['test_profit_factor'] is None   # no ALT test row for this series
    assert aapl5['overrides_verified'] is False
    assert aapl5['train_series_count'] == 1
    assert aapl5['test_series_count'] == 0       # no test row at all -- 0, not 1

    # candidates_considered must be real: 2 configs x 3 eligible series = 6 guard
    # survivors in every scope that spans all three (L0/L1/L2); L5 sees only its
    # own series' 2 configs.
    assert l0['candidates_considered'] == 6
    assert l1['candidates_considered'] == 6
    assert btc5['candidates_considered'] == 2

    # end-to-end idempotency: persisting and rebuilding must not duplicate rows.
    run_selection.persist(clean, run_id, evidence)
    n_again = run_selection.persist(clean, run_id, run_selection.build_evidence_rows(clean, run_id))
    assert n_again == len(evidence)
    with clean.cursor() as cur:
        cur.execute('SELECT count(*) FROM instrument_best_config WHERE run_id = %s', (run_id,))
        assert cur.fetchone()[0] == len(evidence)


# ── Important 1: MIN_TRADES passed explicitly, never selection's own default ──

def test_build_evidence_rows_passes_min_trades_explicitly_not_selects_own_default(monkeypatch, clean):
    """
    build_evidence_rows must call selection.select_best with MIN_TRADES passed
    explicitly (the third positional argument), never relying on select_best's
    own min_trades=20 default -- otherwise, if that default ever moved, the
    winner would be chosen on one pool (select_best's patched/moved default)
    while contributors_for (which always uses this module's own MIN_TRADES)
    recomputes its published evidence over a different one.

    Proven by monkeypatching select_best's default to an absurd value
    (999_999): if build_evidence_rows ever regressed to calling
    `selection.select_best(train_rows, level)` with no third argument, every
    row in this fixture (25 trades) would fail the patched default's guard
    and L1 would come back with zero winners. With the fix, this module's own
    MIN_TRADES=20 (passed explicitly) governs instead, so the winner still
    appears -- completely unaffected by whatever selection.py's own default
    happens to be.
    """
    monkeypatch.setattr(selection.select_best, '__defaults__', (999_999,))

    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT', family='crypto', cluster_id='majors')
    _seed_member(clean, version_id, btc, '1d')
    run_id = _open_run(clean, 't-min-trades-explicit')
    results_db.insert_results(clean, run_id, [
        _bt_row(run_id=run_id, symbol='BTCUSDT', eval_window='train',
                metrics={'total': 25, 'profit_factor': 1.5, 'return_pct': 8.0,
                         'gross_profit': 37.5, 'gross_loss': 25.0}),
    ])
    clean.commit()

    evidence = run_selection.build_evidence_rows(clean, run_id)
    l1_rows = [ev for ev in evidence if ev['granularity_level'] == 'L1']
    assert len(l1_rows) == 1
    assert l1_rows[0]['train_trades'] == 25


# ── Important 2: the self-proof (winner vs its own recomputed evidence) ──────

def test_build_evidence_rows_self_proof_fires_loudly_on_a_real_mismatch(monkeypatch, clean):
    """
    The runner must not just trust that select_best's own winner figures
    agree with what contributors_for + pooled_pf_and_trades recompute
    independently -- it must assert it, and fail loudly if they ever
    disagree (Important 2). Proven against real, DB-backed data by wrapping
    the real select_best so its returned winner's profit_factor is
    deliberately corrupted, and confirming build_evidence_rows raises
    RuntimeError rather than silently publishing the mismatched figure. This
    is also exactly the failure mode Important 1's MIN_TRADES drift would
    have produced, had it recurred: a different min_trades pools a different
    contributor set than the one select_best actually scored, so the two
    figures disagree.
    """
    real_select_best = selection.select_best

    def _corrupting_select_best(rows, level, min_trades=20):
        winners = real_select_best(rows, level, min_trades)
        for winner in winners.values():
            winner['profit_factor'] += 1.0   # deliberately wrong
        return winners

    monkeypatch.setattr(selection, 'select_best', _corrupting_select_best)

    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT', family='crypto', cluster_id='majors')
    _seed_member(clean, version_id, btc, '1d')
    run_id = _open_run(clean, 't-self-proof-fires')
    results_db.insert_results(clean, run_id, [_bt_row(run_id=run_id, symbol='BTCUSDT')])
    clean.commit()

    with pytest.raises(RuntimeError, match='select_best winner disagrees'):
        run_selection.build_evidence_rows(clean, run_id)


def test_build_evidence_rows_self_proof_passes_silently_on_real_agreeing_data(clean):
    """
    Companion to the test above, and the more important of the two for
    production confidence: run_selection.py's own module docstring says the
    self-proof is 'checked on real data at every level on every run' -- this
    proves that claim, on real (DB-backed) data, with NO mocking of
    select_best at all. The assertion is reachable and actually evaluated for
    every real L1-L5 winner, and it must not raise here: select_best's own
    pooled figures and evidence_for's independently recomputed ones are, in
    fact, the same book.
    """
    version_id = _seed_universe_version(clean)
    btc = _seed_listing(clean, 'BTCUSDT', family='crypto', cluster_id='majors')
    eth = _seed_listing(clean, 'ETHUSDT', family='crypto', cluster_id='majors')
    _seed_member(clean, version_id, btc, '1d')
    _seed_member(clean, version_id, eth, '1d')
    run_id = _open_run(clean, 't-self-proof-passes')
    results_db.insert_results(clean, run_id, [
        _bt_row(run_id=run_id, symbol='BTCUSDT'),
        _bt_row(run_id=run_id, symbol='ETHUSDT'),
    ])
    clean.commit()

    evidence = run_selection.build_evidence_rows(clean, run_id)  # must not raise
    assert any(ev['granularity_level'] == 'L1' for ev in evidence)


def test_build_evidence_rows_self_proof_covers_the_concentration_figures(monkeypatch, clean):
    real_select_best = selection.select_best

    def _corrupting_select_best(rows, level, min_trades=20):
        winners = real_select_best(rows, level, min_trades)
        for winner in winners.values():
            winner['max_series_gross_profit_share'] -= 0.1
        return winners

    monkeypatch.setattr(selection, 'select_best', _corrupting_select_best)
    version_id = _seed_universe_version(clean)
    _seed_member(clean, version_id, _seed_listing(clean, 'BTCUSDT'), '1d')
    run_id = _open_run(clean, 't-self-proof-share')
    results_db.insert_results(clean, run_id, [_bt_row(run_id=run_id)])
    clean.commit()

    with pytest.raises(RuntimeError, match='top_series_share'):
        run_selection.build_evidence_rows(clean, run_id)


# ── --dry-run ─────────────────────────────────────────────────────────────

def _stored_run(conn, run_uid):
    """A run with persisted rows, one of them then edited so the diff has something to say."""
    version_id = _seed_universe_version(conn)
    _seed_member(conn, version_id, _seed_listing(conn, 'BTCUSDT'), '1d')
    run_id = _open_run(conn, run_uid)
    # test PF 1.2: under the gate, so the recomputed flag is False
    results_db.insert_results(conn, run_id, [
        _bt_row(run_id=run_id),
        _bt_row(run_id=run_id, eval_window='test',
                metrics={'total': 40, 'profit_factor': 1.2, 'return_pct': 3.0,
                         'gross_profit': 48.0, 'gross_loss': 40.0})])
    conn.commit()
    run_selection.persist(conn, run_id, run_selection.build_evidence_rows(conn, run_id))
    with conn.cursor() as cur:
        cur.execute("UPDATE instrument_best_config SET overrides_verified = TRUE "
                    "WHERE run_id = %s AND granularity_level = 'L1'", (run_id,))
    return run_id


def _stored_rows(conn, run_id):
    with conn.cursor() as cur:
        cur.execute('SELECT * FROM instrument_best_config WHERE run_id = %s ORDER BY id', (run_id,))
        return cur.fetchall()


def _scratch_dsn(conn):
    return os.environ['REGISTRY_ADMIN_DSN'].rsplit('/', 1)[0] + '/' + conn.info.dbname


def _dry_run(conn, run_uid):
    assert run_selection.main(['--run-uid', run_uid, '--dry-run', '--dsn', _scratch_dsn(conn)]) == 0


def test_main_dry_run_prints_the_diff_and_writes_nothing(clean, capsys):
    run_id = _stored_run(clean, 't-dry-run')
    before = _stored_rows(clean, run_id)
    capsys.readouterr()

    _dry_run(clean, 't-dry-run')

    assert _stored_rows(clean, run_id) == before      # ids included
    out = capsys.readouterr().out
    assert 'L1 * changed\n    overrides_verified: True -> False\n' in out
    assert 'L0 * unchanged' in out
    assert 'BTCUSDT:1d' in out
    assert 'overrides_verified: 1 before, 0 after' in out
    assert out.rstrip().endswith('nothing was written')


def test_main_dry_run_works_before_migration_009(clean, capsys):
    run_id = _stored_run(clean, 't-dry-run-pre-009')
    migration = (pathlib.Path(__file__).resolve().parents[2]
                 / 'docker' / 'init-scripts' / '009-best-config-concentration.sql')
    with clean.cursor() as cur:
        cur.execute('ALTER TABLE instrument_best_config '
                    + ', '.join(f'DROP COLUMN {c}' for c in _CONCENTRATION))
    try:
        before = _stored_rows(clean, run_id)
        capsys.readouterr()
        _dry_run(clean, 't-dry-run-pre-009')
        assert _stored_rows(clean, run_id) == before
    finally:
        with clean.cursor() as cur:
            cur.execute(migration.read_text())
    out = capsys.readouterr().out
    assert 'newly recorded' in out
    assert 'L0 * unchanged' in out


def test_main_dry_run_cannot_write_even_if_the_code_tries(clean, monkeypatch):
    run_id = _stored_run(clean, 't-dry-run-read-only')
    before = _stored_rows(clean, run_id)

    def _writes(conn, run_id):
        with conn.cursor() as cur:
            cur.execute('DELETE FROM instrument_best_config WHERE run_id = %s', (run_id,))
        conn.commit()
        return []

    monkeypatch.setattr(run_selection, 'load_stored_rows', _writes)
    with pytest.raises(psycopg2.errors.ReadOnlySqlTransaction):
        _dry_run(clean, 't-dry-run-read-only')
    assert _stored_rows(clean, run_id) == before


def test_main_keeps_the_old_rows_when_the_insert_fails(clean, monkeypatch):
    """Goes through main() because `clean` is autocommit: only main's own
    connection shows whether the delete and the insert share a transaction."""
    run_id = _stored_run(clean, 't-failed-write')
    before = _stored_rows(clean, run_id)
    monkeypatch.setattr(run_selection, '_INSERT_SQL',
                        run_selection._INSERT_SQL.replace('train_top_series,', 'no_such_column,'))
    with pytest.raises(psycopg2.errors.UndefinedColumn):
        run_selection.main(['--run-uid', 't-failed-write', '--dsn', _scratch_dsn(clean)])
    assert _stored_rows(clean, run_id) == before


# ── CLI glue ──────────────────────────────────────────────────────────────

def test_parse_args_requires_run_uid():
    with pytest.raises(SystemExit):
        run_selection.parse_args([])


def test_parse_args_dsn_defaults_to_none():
    args = run_selection.parse_args(['--run-uid', 'phase7-x'])
    assert args.run_uid == 'phase7-x'
    assert args.dsn is None


def test_resolve_run_id_raises_loudly_on_an_unknown_run_uid(clean):
    """main() resolves --run-uid through this function; tested directly (rather than
    through main(), which owns the connection's close()) so the module-scoped
    scratch_db connection is never at risk of being closed by a mocked main() run."""
    with pytest.raises(RuntimeError):
        run_selection.resolve_run_id(clean, 'no-such-run-uid')


def test_resolve_run_id_finds_the_real_run(clean):
    run_id = _open_run(clean, 't-resolve')
    assert run_selection.resolve_run_id(clean, 't-resolve') == run_id
