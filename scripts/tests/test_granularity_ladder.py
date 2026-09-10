"""
granularity_ladder.py: the pure logic only -- no database, no filesystem.

Two things this task explicitly flagged as "the hard part" and "most likely to
go wrong" get their own tests here:

  - the fallback cascade (resolve_symbol_config): a symbol whose own scope at
    the level under test has no published instrument_best_config row must
    fall back through progressively coarser levels, never skip one, and never
    fall through L1 (the guaranteed backstop) to L0 (which is not a fallback
    target -- it is a separate, fixed, never-selected baseline).
  - the provenance check (verify_provenance): the exact failure mode the task
    brief calls out by name -- "loading every series from one export" -- must
    be caught loudly, not silently produce a plausible-looking wrong number.
    test_verify_provenance_catches_wrong_export and
    test_verify_provenance_catches_wrong_stop_column below monkeypatch
    get_signals itself to return the wrong rows -- the only place this bug can
    actually originate in production (build_series_inputs_for_level computes
    config_key/stop_column once and passes the SAME local variables to both
    get_signals and the provenance dict, so a hand-edited provenance row,
    which is what these two tests used to construct, is not a corruption the
    real builder can produce) -- and assert verify_provenance's independent,
    fresh re-read of the export file still catches the mismatch even though
    the provenance dict's own config_key/stop_column bookkeeping is untouched.
    _read_signal_fingerprints_from_disk (that independent re-read) is itself
    monkeypatched in every test in this file that reaches it, so this file
    still touches no real database and no real filesystem.

Row fixtures mirror what fetch_instrument_best_config returns: plain dicts
keyed by the column names, one entry per (granularity_level, scope_key).
"""
from datetime import datetime

import pytest

import granularity_ladder as gl
from portfolio import SeriesInput


def _row(level, scope_key, variant='V1-SL', stop='ATR_OFFSET', mode='NONE', thr=None, toggles='E,M,R'):
    return {
        'granularity_level': level, 'scope_key': scope_key,
        'variant': variant, 'stop_strategy': stop, 'filter_mode': mode,
        'filter_threshold': thr, 'entry_toggles': toggles,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# scope_key_for
# ═══════════════════════════════════════════════════════════════════════════════

def test_scope_key_l0_and_l1_are_both_star():
    assert gl.scope_key_for('L0', 'BTCUSDT', '1d', 'crypto', 'crypto-complex') == '*'
    assert gl.scope_key_for('L1', 'BTCUSDT', '1d', 'crypto', 'crypto-complex') == '*'


def test_scope_key_l2_is_interval_l3_is_family_l4_is_cluster():
    assert gl.scope_key_for('L2', 'BTCUSDT', '1d', 'crypto', 'crypto-complex') == '1d'
    assert gl.scope_key_for('L3', 'BTCUSDT', '1d', 'crypto', 'crypto-complex') == 'crypto'
    assert gl.scope_key_for('L4', 'BTCUSDT', '1d', 'crypto', 'crypto-complex') == 'crypto-complex'


def test_scope_key_l5_is_symbol_colon_interval():
    assert gl.scope_key_for('L5', 'BTCUSDT', '1d', 'crypto', 'crypto-complex') == 'BTCUSDT:1d'


# ═══════════════════════════════════════════════════════════════════════════════
# resolve_symbol_config -- direct hits
# ═══════════════════════════════════════════════════════════════════════════════

def test_l0_resolves_to_the_l0_row_regardless_of_symbol():
    rows = {('L0', '*'): _row('L0', '*', toggles='E,M,R')}
    cfg, level, scope = gl.resolve_symbol_config('L0', 'ANYTHING', '1d', 'crypto', 'some-cluster', rows)
    assert (cfg['entry_toggles'], level, scope) == ('E,M,R', 'L0', '*')


def test_l5_resolves_directly_when_its_own_row_exists():
    rows = {
        ('L1', '*'): _row('L1', '*', toggles='R,V'),
        ('L5', 'BTCUSDT:1d'): _row('L5', 'BTCUSDT:1d', toggles='E'),
    }
    cfg, level, scope = gl.resolve_symbol_config('L5', 'BTCUSDT', '1d', 'crypto', 'crypto-complex', rows)
    assert (cfg['entry_toggles'], level, scope) == ('E', 'L5', 'BTCUSDT:1d')


# ═══════════════════════════════════════════════════════════════════════════════
# resolve_symbol_config -- the cascade
# ═══════════════════════════════════════════════════════════════════════════════

def test_l5_falls_back_to_l4_when_symbols_own_series_has_no_l5_row():
    """Mirrors the real run: SUIUSDT/TAOUSDT/TIAUSDT have no L5 row (too thin
    to individually clear min_trades) but sit in crypto-complex, which DOES
    have a published L4 row -- so testing L5 should use crypto-complex's
    config for them, not error out and not silently use L1's."""
    rows = {
        ('L1', '*'): _row('L1', '*', toggles='R,V'),
        ('L4', 'crypto-complex'): _row('L4', 'crypto-complex', toggles='M,R,V'),
        # no L5 row for SUIUSDT:1d
    }
    cfg, level, scope = gl.resolve_symbol_config('L5', 'SUIUSDT', '1d', 'crypto', 'crypto-complex', rows)
    assert (cfg['entry_toggles'], level, scope) == ('M,R,V', 'L4', 'crypto-complex')


def test_l5_falls_all_the_way_back_to_l1_when_l4_and_l3_and_l2_are_also_missing():
    """Mirrors the real run: JUPUSDT/PYTHUSDT/WLDUSDT are each the only member
    of their own standalone cluster, and that cluster never cleared guards --
    no L4 row either. L3 is 'crypto' and L2 is '1d', both of which in the real
    run happen to equal L1 exactly, but this fixture makes them ABSENT too, to
    prove the cascade walks every intermediate rung rather than jumping
    straight from L5 to L1."""
    rows = {
        ('L1', '*'): _row('L1', '*', toggles='R,V'),
        # no L2, L3, or L4 row at all
    }
    cfg, level, scope = gl.resolve_symbol_config('L5', 'JUPUSDT', '1d', 'crypto', 'standalone:JUP', rows)
    assert (cfg['entry_toggles'], level, scope) == ('R,V', 'L1', '*')


def test_l4_falls_back_to_l3_skipping_l5_which_is_finer_not_coarser():
    """Testing L4 must never consult a symbol's own L5 row (finer than L4) --
    only L4 and coarser. A fixture with an L5 row but no L4/L3... row proves
    the cascade for level='L4' starts AT L4, not at L5."""
    rows = {
        ('L1', '*'): _row('L1', '*', toggles='R,V'),
        ('L3', 'crypto'): _row('L3', 'crypto', toggles='E,V'),
        ('L5', 'ZECUSDT:1d'): _row('L5', 'ZECUSDT:1d', toggles='M,V'),  # must be ignored when testing L4
    }
    cfg, level, scope = gl.resolve_symbol_config('L4', 'ZECUSDT', '1d', 'crypto', 'standalone:ZEC', rows)
    assert (cfg['entry_toggles'], level, scope) == ('E,V', 'L3', 'crypto')


def test_missing_l1_row_raises_lookup_error():
    """L1 is the guaranteed backstop. If it is somehow absent, that is a data
    bug worth a loud failure, not a silent trip into L0 (L0 is not a fallback
    target -- see the module docstring)."""
    rows = {}
    with pytest.raises(LookupError):
        gl.resolve_symbol_config('L5', 'BTCUSDT', '1d', 'crypto', 'crypto-complex', rows)


def test_l0_missing_does_not_affect_other_levels_cascade():
    """L0 absent from rows_by_level_scope must not break L1-L5 resolution --
    the cascade for those levels never touches L0 at all."""
    rows = {('L1', '*'): _row('L1', '*', toggles='R,V')}
    cfg, level, scope = gl.resolve_symbol_config('L2', 'BTCUSDT', '1d', 'crypto', 'crypto-complex', rows)
    assert (level, scope) == ('L1', '*')


# ═══════════════════════════════════════════════════════════════════════════════
# config_key_and_stop_column -- reuses replay_sweep.config_key, never
# reimplements the export-directory naming scheme.
# ═══════════════════════════════════════════════════════════════════════════════

def test_config_key_matches_replay_sweep_directly():
    import replay_sweep
    cfg = {'filter_mode': 'ADX', 'filter_threshold': 25.0, 'entry_toggles': 'R,V',
           'stop_strategy': 'RECENT_SWING'}
    config_key, stop_column = gl.config_key_and_stop_column(cfg)
    assert config_key == replay_sweep.config_key('ADX', 25.0, 'R,V')
    assert config_key == 'ADX-25p0__RV'
    assert stop_column == 'sl_swing_price'


@pytest.mark.parametrize('stop_strategy,expected_column', [
    ('ATR_OFFSET', 'sl_atr_price'),
    ('RECENT_SWING', 'sl_swing_price'),
    ('RIBBON_OFFSET', 'sl_ribbon_price'),
])
def test_stop_column_mapping_is_exhaustive_and_correct(stop_strategy, expected_column):
    cfg = {'filter_mode': 'NONE', 'filter_threshold': None, 'entry_toggles': 'E', 'stop_strategy': stop_strategy}
    _config_key, stop_column = gl.config_key_and_stop_column(cfg)
    assert stop_column == expected_column


def test_none_filter_mode_produces_x_threshold_token():
    cfg = {'filter_mode': 'NONE', 'filter_threshold': None, 'entry_toggles': 'E,M,R', 'stop_strategy': 'ATR_OFFSET'}
    config_key, _stop_column = gl.config_key_and_stop_column(cfg)
    assert config_key == 'NONE-x__EMR'


# ═══════════════════════════════════════════════════════════════════════════════
# percentile
# ═══════════════════════════════════════════════════════════════════════════════

def test_percentile_uses_linear_interpolation_on_known_values():
    """Hand-computed expected values for the 'linear' interpolation method
    percentile()'s own docstring says it implements (== numpy's default
    method, stated there so the report's numbers are reproducible without
    pinning a numpy version) -- this test does not import or call numpy
    itself; it pins the formula against values worked out by hand, not a
    live comparison."""
    values = [1, 2, 3, 4]
    assert gl.percentile(values, 0) == 1
    assert gl.percentile(values, 25) == 1.75
    assert gl.percentile(values, 50) == 2.5
    assert gl.percentile(values, 75) == 3.25
    assert gl.percentile(values, 100) == 4


def test_percentile_single_value():
    assert gl.percentile([7.0], 25) == 7.0


def test_percentile_unsorted_input_is_sorted_first():
    assert gl.percentile([4, 1, 3, 2], 50) == 2.5


# ═══════════════════════════════════════════════════════════════════════════════
# verify_provenance -- the check task 13 requires before trusting any number.
# ═══════════════════════════════════════════════════════════════════════════════

def _reg_info():
    return {
        'AAAUSDT': {'family': 'crypto', 'cluster_id': 'crypto-complex', 'listing': 'AAA-LISTING'},
        'BBBUSDT': {'family': 'crypto', 'cluster_id': 'standalone:BBB', 'listing': 'BBB-LISTING'},
    }


def _rows():
    return {
        ('L1', '*'): _row('L1', '*', toggles='R,V'),
        ('L4', 'crypto-complex'): _row('L4', 'crypto-complex', toggles='M,R,V'),
        ('L5', 'AAAUSDT:1d'): _row('L5', 'AAAUSDT:1d', toggles='E'),
        # BBBUSDT has no L5 or L4 row -- must fall back to L1 when testing L5
    }


def _well_formed_provenance(level, rows, reg_info):
    """Builds provenance the SAME way build_series_inputs_for_level does,
    via resolve_symbol_config + config_key_and_stop_column -- used as the
    'this should pass' baseline before each corruption test below."""
    provenance = []
    for symbol, info in reg_info.items():
        cfg, resolved_level, resolved_scope = gl.resolve_symbol_config(
            level, symbol, '1d', info['family'], info['cluster_id'], rows)
        config_key, stop_column = gl.config_key_and_stop_column(cfg)
        provenance.append({
            'level': level, 'symbol': symbol, 'resolved_level': resolved_level,
            'resolved_scope_key': resolved_scope, 'config_key': config_key,
            'stop_column': stop_column, 'signal_count': 0, **cfg,
        })
    return provenance


def _well_formed_series_inputs(provenance):
    """Matching (empty-signals) SeriesInput objects for a provenance list from
    _well_formed_provenance. The three tests that use this (well-formed pass /
    missing-symbol / duplicate-symbol) are about the bookkeeping and coverage
    checks, not the fingerprint check -- paired with
    _patch_fingerprint_reads_to_match below, an empty signals list on both
    sides keeps the fingerprint half a trivial, uninteresting match so it
    can't mask or fake the assertion each of those tests is actually after."""
    return [SeriesInput(symbol=p['symbol'], interval='1d', listing=None, signals=[], candles=[])
            for p in provenance]


def _patch_fingerprint_reads_to_match(monkeypatch, series_inputs):
    """Monkeypatches _read_signal_fingerprints_from_disk so verify_provenance's
    independent-read fingerprint check trivially agrees with whatever
    `series_inputs` already holds, for every symbol, regardless of which
    config_key/stop_column it is asked about. The fingerprint check itself is
    exercised deliberately, and made to fail, by the two reachable-failure
    tests below -- this helper keeps it out of the way for tests that are
    about the bookkeeping/coverage checks instead."""
    fps = {si.symbol: gl._signal_fingerprint(si.signals) for si in series_inputs}

    def fake(config_key, stop_column):
        return {(symbol, '1d'): fp for symbol, fp in fps.items()}

    monkeypatch.setattr(gl, '_read_signal_fingerprints_from_disk', fake)


def test_verify_provenance_passes_on_well_formed_input(monkeypatch):
    rows, reg_info = _rows(), _reg_info()
    provenance = _well_formed_provenance('L5', rows, reg_info)
    series_inputs = _well_formed_series_inputs(provenance)
    _patch_fingerprint_reads_to_match(monkeypatch, series_inputs)
    # Should not raise.
    gl.verify_provenance('L5', provenance, series_inputs, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_wrong_export(monkeypatch):
    """THE bug the task brief calls out by name, injected at the only place it
    can actually happen: get_signals itself -- not a hand-edited provenance
    dict. (The production builder can never produce that corruption: it
    computes config_key/stop_column once and passes the SAME local variables
    to both get_signals and the provenance dict, so a swap after the fact,
    like the version of this test it replaces used to do, is unreachable from
    build_series_inputs_for_level. See verify_provenance's own docstring on
    why re-deriving config_key/stop_column from the same inputs the record was
    built from is asserting X == X.) Monkeypatches get_signals to ALWAYS
    return AAAUSDT's own signals, regardless of which (config_key, symbol) it
    is actually asked for -- exactly the reviewer's sabotage: 'every series
    loaded from one export'. AAAUSDT's own resolved export happens to be the
    one being returned everywhere, so AAAUSDT's SeriesInput is accidentally
    correct; BBBUSDT's is not -- its own resolved export ('NONE-x__RV') is
    never actually read, even though BBBUSDT's config_key/stop_column
    bookkeeping in provenance is untouched and internally self-consistent.
    verify_provenance's independent disk-read fingerprint check must catch
    BBBUSDT's mismatch anyway."""
    rows, reg_info = _rows(), _reg_info()
    level = 'L5'

    aaa_signals = [{'time': datetime(2024, 1, 1), 'signal': 'BUY', 'signal_type': 'X',
                     'close': 1.0, 'sl_price': 0.9, 'sl_strategy': '', 'sl_pct': None}]
    bbb_true_signals = [{'time': datetime(2024, 2, 1), 'signal': 'SELL', 'signal_type': 'Y',
                          'close': 2.0, 'sl_price': 1.8, 'sl_strategy': '', 'sl_pct': None}]
    # Ground truth: what an independent read of each symbol's OWN resolved
    # export would actually return. AAAUSDT resolves to its own L5 row
    # ('NONE-x__E'); BBBUSDT has no L5/L4/L3/L2 row and falls back to L1
    # ('NONE-x__RV') -- see _rows()/_reg_info() above.
    ground_truth_by_config_key = {
        'NONE-x__E': {'AAAUSDT': aaa_signals},
        'NONE-x__RV': {'BBBUSDT': bbb_true_signals},
    }

    def sabotaged_get_signals(config_key, symbol, interval, stop_column):
        return aaa_signals  # ALWAYS AAAUSDT's rows, no matter what is actually asked for

    def fake_read_fingerprints(config_key, stop_column):
        by_symbol = ground_truth_by_config_key.get(config_key, {})
        return {(symbol, '1d'): gl._signal_fingerprint(sigs) for symbol, sigs in by_symbol.items()}

    monkeypatch.setattr(gl, 'get_signals', sabotaged_get_signals)
    monkeypatch.setattr(gl, 'load_guarded_candles', lambda symbol, interval: [])
    monkeypatch.setattr(gl, '_read_signal_fingerprints_from_disk', fake_read_fingerprints)

    series_inputs, provenance = gl.build_series_inputs_for_level(level, list(reg_info), reg_info, rows)

    with pytest.raises(AssertionError, match='WRONG EXPORT or the WRONG COLUMN'):
        gl.verify_provenance(level, provenance, series_inputs, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_wrong_stop_column(monkeypatch):
    """A different reachable bug: get_signals reads the RIGHT export but the
    WRONG COLUMN inside it -- e.g. a cache keyed only by config_key, not by
    (config_key, stop_column), so a second call against the same export under
    a different stop_strategy silently reuses the first call's column.
    Injected by a get_signals that ignores its own stop_column argument for
    AAAUSDT and always returns rows as if a different column had been read.
    AAAUSDT's own resolved export (config_key) is exactly right, and
    provenance's stop_column bookkeeping is untouched -- only the actual
    prices that ended up in SeriesInput.signals are wrong."""
    rows, reg_info = _rows(), _reg_info()
    level = 'L5'

    # AAAUSDT resolves to config_key='NONE-x__E', stop_column='sl_atr_price'.
    # true_signals is what THAT column actually holds; wrong_column_signals is
    # what the sabotaged get_signals returns instead (as if some other column
    # had been read).
    true_signals = [{'time': datetime(2024, 1, 1), 'signal': 'BUY', 'signal_type': 'X',
                      'close': 1.0, 'sl_price': 10.0, 'sl_strategy': '', 'sl_pct': None}]
    wrong_column_signals = [{'time': datetime(2024, 1, 1), 'signal': 'BUY', 'signal_type': 'X',
                              'close': 1.0, 'sl_price': 99.0, 'sl_strategy': '', 'sl_pct': None}]
    bbb_signals = [{'time': datetime(2024, 2, 1), 'signal': 'SELL', 'signal_type': 'Y',
                     'close': 2.0, 'sl_price': 1.8, 'sl_strategy': '', 'sl_pct': None}]

    def sabotaged_get_signals(config_key, symbol, interval, stop_column):
        if symbol == 'AAAUSDT':
            return wrong_column_signals  # ignores stop_column, returns another column's values
        return bbb_signals

    def fake_read_fingerprints(config_key, stop_column):
        if config_key == 'NONE-x__E':
            return {('AAAUSDT', '1d'): gl._signal_fingerprint(true_signals)}
        if config_key == 'NONE-x__RV':
            return {('BBBUSDT', '1d'): gl._signal_fingerprint(bbb_signals)}
        return {}

    monkeypatch.setattr(gl, 'get_signals', sabotaged_get_signals)
    monkeypatch.setattr(gl, 'load_guarded_candles', lambda symbol, interval: [])
    monkeypatch.setattr(gl, '_read_signal_fingerprints_from_disk', fake_read_fingerprints)

    series_inputs, provenance = gl.build_series_inputs_for_level(level, list(reg_info), reg_info, rows)

    with pytest.raises(AssertionError, match='WRONG EXPORT or the WRONG COLUMN'):
        gl.verify_provenance(level, provenance, series_inputs, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_missing_symbol(monkeypatch):
    rows, reg_info = _rows(), _reg_info()
    provenance = [p for p in _well_formed_provenance('L5', rows, reg_info) if p['symbol'] != 'BBBUSDT']
    series_inputs = _well_formed_series_inputs(provenance)
    _patch_fingerprint_reads_to_match(monkeypatch, series_inputs)

    with pytest.raises(AssertionError, match='coverage mismatch'):
        gl.verify_provenance('L5', provenance, series_inputs, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_duplicate_symbol(monkeypatch):
    rows, reg_info = _rows(), _reg_info()
    provenance = _well_formed_provenance('L5', rows, reg_info)
    provenance.append(dict(provenance[0]))  # duplicate AAAUSDT
    series_inputs = _well_formed_series_inputs(provenance)
    _patch_fingerprint_reads_to_match(monkeypatch, series_inputs)

    with pytest.raises(AssertionError):
        gl.verify_provenance('L5', provenance, series_inputs, list(reg_info), reg_info, rows)


# ═══════════════════════════════════════════════════════════════════════════════
# _signal_fingerprint -- the primitive verify_provenance's independent-read
# check (above) is built on.
# ═══════════════════════════════════════════════════════════════════════════════

def test_signal_fingerprint_is_order_independent():
    a = [{'time': datetime(2024, 1, 1), 'sl_price': 1.0}, {'time': datetime(2024, 1, 2), 'sl_price': 2.0}]
    b = list(reversed(a))
    assert gl._signal_fingerprint(a) == gl._signal_fingerprint(b)


def test_signal_fingerprint_differs_when_sl_price_differs():
    a = [{'time': datetime(2024, 1, 1), 'sl_price': 1.0}]
    b = [{'time': datetime(2024, 1, 1), 'sl_price': 1.000001}]
    assert gl._signal_fingerprint(a) != gl._signal_fingerprint(b)


def test_signal_fingerprint_differs_when_time_differs():
    a = [{'time': datetime(2024, 1, 1), 'sl_price': 1.0}]
    b = [{'time': datetime(2024, 1, 2), 'sl_price': 1.0}]
    assert gl._signal_fingerprint(a) != gl._signal_fingerprint(b)


def test_signal_fingerprint_treats_none_sl_price_consistently():
    a = [{'time': datetime(2024, 1, 1), 'sl_price': None}]
    b = [{'time': datetime(2024, 1, 1), 'sl_price': None}]
    assert gl._signal_fingerprint(a) == gl._signal_fingerprint(b)
    assert gl._signal_fingerprint(a) != gl._signal_fingerprint([{'time': datetime(2024, 1, 1), 'sl_price': 0.0}])


def test_signal_fingerprint_of_empty_list_is_stable():
    assert gl._signal_fingerprint([]) == gl._signal_fingerprint([]) == gl._EMPTY_SIGNAL_FINGERPRINT


# ═══════════════════════════════════════════════════════════════════════════════
# summarize_level -- the percentile population split. Deterministic orderings
# are single draws (report §2), never part of the 40-seed distribution; a
# window with zero test trades reports test_pf=None (window_stats/
# compute_stats' own convention) and must be DROPPED from that distribution,
# not treated as a zero.
# ═══════════════════════════════════════════════════════════════════════════════

def _run(order, test_pf, seed=None, train_pf=1.0, test_trades=5, train_trades=5):
    """A run_one_ordering()-shaped dict -- only the fields summarize_level
    actually reads."""
    return {
        'order': order, 'seed': seed, 'train_pf': train_pf, 'train_trades': train_trades,
        'test_pf': test_pf, 'test_trades': test_trades, 'test_return_pct': None,
        'total_trades': train_trades + test_trades, 'rejected_signals': 0,
        'skipped_unusable_stop': 0,
    }


def test_summarize_level_excludes_deterministic_orders_from_the_percentile_population():
    """The task's own gate figure (p25 of the 40-seed distribution, report §1)
    must never be moved by the four deterministic orderings -- they are single
    draws, reported separately (report §2), not part of what gets percentiled.
    999.0/-999.0 are injected as the deterministic values specifically because
    they WOULD blow up p25/median/min/max if they leaked into test_pfs."""
    random_runs = ([_run('random', 1.0, seed=i) for i in range(1, 5)] +
                    [_run('random', 2.0, seed=i) for i in range(5, 9)])
    deterministic_runs = [_run('alphabetical', 999.0), _run('adx', -999.0),
                           _run('trailing-pf', 999.0), _run('stop-distance', -999.0)]
    summary = gl.summarize_level('L5', random_runs + deterministic_runs,
                                  configs_published=1, train_series_count=8)

    assert summary['n_random_total'] == 8
    assert summary['test_pf_min'] == 1.0
    assert summary['test_pf_max'] == 2.0
    assert summary['test_pf_median'] == gl.percentile([1.0, 1.0, 1.0, 1.0, 2.0, 2.0, 2.0, 2.0], 50)


def test_summarize_level_clears_gate_count_only_counts_random_seeds():
    """clears_gate_count/clears_gate_of are the task's own '.../40 clearing
    1.5' figures (report §1) -- a deterministic ordering clearing, or missing,
    the gate must never change either number."""
    random_runs = [_run('random', 2.0, seed=1), _run('random', 1.6, seed=2), _run('random', 1.5, seed=3),
                   _run('random', 1.4, seed=4), _run('random', 0.9, seed=5)]
    deterministic_runs = [_run('alphabetical', 5.0), _run('adx', 5.0),
                           _run('trailing-pf', 5.0), _run('stop-distance', 5.0)]
    summary = gl.summarize_level('L5', random_runs + deterministic_runs,
                                  configs_published=1, train_series_count=8)

    assert summary['clears_gate_count'] == 3  # 2.0, 1.6, 1.5 -- not the four deterministic 5.0s
    assert summary['clears_gate_of'] == 5


def test_summarize_level_drops_none_test_pf_rather_than_zero_filling():
    """A seed whose admission draw produced zero test-window trades reports
    test_pf=None (compute_stats' own convention for an empty window -- see
    _window_pf). That seed must be dropped from the PF population and from
    n_random_with_test_trades, not treated as a fixed 0.0 -- zero-filling
    would silently drag p25/median toward zero and misrepresent why."""
    random_runs = [_run('random', 2.0, seed=1), _run('random', None, seed=2, test_trades=0),
                   _run('random', 1.0, seed=3)]
    deterministic_runs = [_run('alphabetical', None, test_trades=0)]
    summary = gl.summarize_level('L5', random_runs + deterministic_runs,
                                  configs_published=1, train_series_count=8)

    assert summary['n_random_total'] == 3              # the None seed still counts as a run...
    assert summary['n_random_with_test_trades'] == 2   # ...but is dropped from the PF population
    assert summary['test_pf_median'] == gl.percentile([2.0, 1.0], 50)  # not [2.0, 0.0, 1.0]
    assert summary['test_pf_min'] == 1.0                # not 0.0
    assert summary['clears_gate_count'] == 1            # only the real 2.0; None is never compared to the gate
