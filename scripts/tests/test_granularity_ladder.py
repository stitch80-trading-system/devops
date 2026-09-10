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
    test_verify_provenance_catches_wrong_export below constructs precisely
    that bug (a provenance row whose config_key does not match what the
    resolved config implies) and asserts it raises.

Row fixtures mirror what fetch_instrument_best_config returns: plain dicts
keyed by the column names, one entry per (granularity_level, scope_key).
"""
import pytest

import granularity_ladder as gl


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

def test_percentile_matches_numpy_linear_method_on_known_values():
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
        'AAAUSDT': {'family': 'crypto', 'cluster_id': 'crypto-complex'},
        'BBBUSDT': {'family': 'crypto', 'cluster_id': 'standalone:BBB'},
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


def test_verify_provenance_passes_on_well_formed_input():
    rows, reg_info = _rows(), _reg_info()
    provenance = _well_formed_provenance('L5', rows, reg_info)
    # Should not raise.
    gl.verify_provenance('L5', provenance, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_wrong_export():
    """THE bug the task brief calls out by name: a series' signals loaded from
    an export that does not match its own resolved config. Simulated here by
    swapping two symbols' config_key/stop_column after an otherwise-correct
    build -- exactly what 'loading every series from one export' would look
    like from provenance's point of view."""
    rows, reg_info = _rows(), _reg_info()
    provenance = _well_formed_provenance('L5', rows, reg_info)
    by_symbol = {p['symbol']: p for p in provenance}
    by_symbol['AAAUSDT']['config_key'], by_symbol['BBBUSDT']['config_key'] = (
        by_symbol['BBBUSDT']['config_key'], by_symbol['AAAUSDT']['config_key'])

    with pytest.raises(AssertionError, match='WRONG EXPORT'):
        gl.verify_provenance('L5', provenance, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_wrong_stop_column():
    rows, reg_info = _rows(), _reg_info()
    provenance = _well_formed_provenance('L5', rows, reg_info)
    provenance[0]['stop_column'] = 'sl_ribbon_price'  # doesn't match its own stop_strategy

    with pytest.raises(AssertionError, match='stop column'):
        gl.verify_provenance('L5', provenance, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_missing_symbol():
    rows, reg_info = _rows(), _reg_info()
    provenance = [p for p in _well_formed_provenance('L5', rows, reg_info) if p['symbol'] != 'BBBUSDT']

    with pytest.raises(AssertionError, match='coverage mismatch'):
        gl.verify_provenance('L5', provenance, list(reg_info), reg_info, rows)


def test_verify_provenance_catches_duplicate_symbol():
    rows, reg_info = _rows(), _reg_info()
    provenance = _well_formed_provenance('L5', rows, reg_info)
    provenance.append(dict(provenance[0]))  # duplicate AAAUSDT

    with pytest.raises(AssertionError):
        gl.verify_provenance('L5', provenance, list(reg_info), reg_info, rows)
