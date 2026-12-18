"""
stop_swap_ladder.py: the pure logic, plus export_baseline against a fake
connection. No database, no filesystem outside pytest's tmp_path.

Two checks here exist because their failure would be silent:

  - test_run_one_matches_the_ladders_own_run_for_shared_keys: run_one repeats
    gl.run_one_ordering's expressions (it cannot call it, it needs the trade
    list too). This test is what proves the two have not drifted: both are fed
    the same canned run_portfolio result and must agree on every shared key.
  - test_assert_arms_differ_only_in_stop_catches_the_same_column_read_twice:
    an arm that silently reads the control's stop column is an arm identical
    to the control, and every statistic it produced would look plausible.
"""
import hashlib
from datetime import datetime

import pytest

import analyze
import granularity_ladder as gl
import replay_sweep
import selection
import stop_swap_ladder as ssl
import windows
from portfolio import Caps, SeriesInput

SPLIT = datetime(2025, 3, 28)
BEFORE = datetime(2025, 3, 1)
AFTER = datetime(2025, 4, 10)


def _trade(symbol, time, pnl):
    return {'symbol': symbol, 'time': time, 'pnl': pnl, 'equity': 0.0, 'fee_cost': 1.0,
            'funding_cost': 0.5, 'status': 'Stopped', 'pnl_pct': pnl / 1000.0}


# ═══════════════════════════════════════════════════════════════════════════════
# arm_config
# ═══════════════════════════════════════════════════════════════════════════════

def test_arm_config_changes_only_the_stop_strategy():
    for arm in ssl.ARMS:
        cfg = ssl.arm_config(arm)
        assert cfg['stop_strategy'] == arm
        assert {k: v for k, v in cfg.items() if k != 'stop_strategy'} == \
            {k: v for k, v in selection.SHIPPED_CONFIG.items() if k != 'stop_strategy'}

    resolved = [gl.config_key_and_stop_column(ssl.arm_config(a)) for a in ssl.ARMS]
    assert len({key for key, _col in resolved}) == 1
    assert len({col for _key, col in resolved}) == 3

    assert ssl.arm_config(ssl.CONTROL_ARM) == selection.SHIPPED_CONFIG
    with pytest.raises(ValueError):
        ssl.arm_config('NOT_A_STRATEGY')


# ═══════════════════════════════════════════════════════════════════════════════
# window_contributions
# ═══════════════════════════════════════════════════════════════════════════════

def test_window_contributions_splits_by_entry_time_and_symbol():
    trades = [
        _trade('AAA', BEFORE, 100.0), _trade('AAA', BEFORE, -40.0),
        _trade('BBB', BEFORE, -10.0),
        _trade('AAA', AFTER, 30.0),
        _trade('CCC', SPLIT, -5.0),  # boundary is closed on the test side
    ]
    out = ssl.window_contributions(trades, SPLIT)
    assert out['train'] == {'AAA': [100.0, 40.0], 'BBB': [0.0, 10.0]}
    assert out['test'] == {'AAA': [30.0, 0.0], 'CCC': [0.0, 5.0]}
    assert 'BBB' not in out['test'] and 'CCC' not in out['train']


def test_window_contributions_matches_compute_stats_gross_figures():
    trades = [
        _trade('AAA', BEFORE, 120.0), _trade('BBB', BEFORE, -60.0),
        _trade('AAA', AFTER, 80.0), _trade('BBB', AFTER, 45.5), _trade('AAA', AFTER, -33.25),
        _trade('BBB', AFTER, -12.0), _trade('CCC', AFTER, 0.0),
    ]
    stats = windows.window_stats(trades, SPLIT, 'x', costs_modelled=True)
    out = ssl.window_contributions(trades, SPLIT)
    for window in ('train', 'test'):
        assert sum(v[0] for v in out[window].values()) == pytest.approx(stats[window]['gross_profit'])
        assert sum(v[1] for v in out[window].values()) == pytest.approx(stats[window]['gross_loss'])


# ═══════════════════════════════════════════════════════════════════════════════
# run_one
# ═══════════════════════════════════════════════════════════════════════════════

def _canned_portfolio(trades=None):
    trades = trades if trades is not None else [
        _trade('AAA', BEFORE, 100.0), _trade('BBB', BEFORE, -50.0),
        _trade('AAA', AFTER, 70.0), _trade('BBB', AFTER, -20.0), _trade('BBB', AFTER, 15.0),
    ]
    return {'trades': trades, 'rejected_signals': [{'a': 1}, {'a': 2}], 'skipped_unusable_stop': 3}


def test_run_one_matches_the_ladders_own_run_for_shared_keys(monkeypatch):
    calls = []

    def fake_run_portfolio(*args, **kwargs):
        calls.append((args, kwargs))
        return _canned_portfolio()

    monkeypatch.setattr(ssl, 'run_portfolio', fake_run_portfolio)
    monkeypatch.setattr(gl, 'run_portfolio', fake_run_portfolio)

    series_inputs = ['si-sentinel']
    vbs = {'AAA': analyze.VARIANTS['V1-SL']}
    for order, seed in (('random', 7), ('alphabetical', 0)):
        calls.clear()
        theirs = gl.run_one_ordering(series_inputs, analyze.VARIANTS['V1-SL'], vbs, order, seed, SPLIT)
        mine = ssl.run_one(series_inputs, vbs, order, seed, SPLIT)
        assert len(calls) == 2 and calls[0] == calls[1]
        assert calls[0][1]['caps'] == Caps()
        assert set(theirs) <= set(mine)
        for key, value in theirs.items():
            assert mine[key] == value, key
        assert {'train_contributions', 'test_contributions', 'test_concentration'} <= set(mine)
        assert mine['test_concentration']['series_count'] == 2

    # a run whose test window has no trades has no concentration to report
    monkeypatch.setattr(ssl, 'run_portfolio', lambda *a, **k: _canned_portfolio([_trade('AAA', BEFORE, 10.0)]))
    empty = ssl.run_one([], {}, 'alphabetical', 0, SPLIT)
    assert empty['test_concentration'] is None and empty['test_contributions'] == {}


def test_run_one_raises_when_contributions_do_not_add_up(monkeypatch):
    monkeypatch.setattr(ssl, 'run_portfolio', lambda *a, **k: _canned_portfolio())
    real = ssl.window_contributions

    def dropping(trades, split_date):
        out = real(trades, split_date)
        out['test'].pop('BBB')
        return out

    monkeypatch.setattr(ssl, 'window_contributions', dropping)
    with pytest.raises(RuntimeError):
        ssl.run_one([], {}, 'random', 1, SPLIT)


# ═══════════════════════════════════════════════════════════════════════════════
# run_arm / dominant_series / summarize_arm / paired_vs_control
# ═══════════════════════════════════════════════════════════════════════════════

def test_run_arm_runs_deterministic_orders_then_seeds(monkeypatch):
    calls = []

    def fake_run_one(series_inputs, vbs, order, seed, split_date):
        calls.append((series_inputs, vbs, order, seed, split_date))
        return {'order': order, 'seed': seed if order == 'random' else None}

    monkeypatch.setattr(ssl, 'run_one', fake_run_one)
    runs = ssl.run_arm('SI', 'VBS', SPLIT, [1, 2, 3])
    assert [(c[2], c[3]) for c in calls] == [
        ('alphabetical', 0), ('adx', 0), ('trailing-pf', 0), ('stop-distance', 0),
        ('random', 1), ('random', 2), ('random', 3)]
    assert all(c[0] == 'SI' and c[1] == 'VBS' and c[4] == SPLIT for c in calls)
    assert len(runs) == 7


def _run(order, seed, train_pf=1.4, test_pf=1.2, share=None, top=None, ex_pf=None, contrib=None):
    conc = None
    if share is not None:
        conc = {'max_series_gross_profit_share': share, 'max_share_series': top,
                'ex_top_profit_factor': ex_pf}
    return {'order': order, 'seed': seed if order == 'random' else None,
            'train_pf': train_pf, 'train_trades': 10, 'test_pf': test_pf, 'test_trades': 10,
            'test_concentration': conc, 'test_contributions': contrib or {}}


def test_dominant_series_pools_test_gross_profit_across_random_runs():
    runs = [
        _run('alphabetical', 0, contrib={'ZZZ': [1e9, 0.0]}),  # must be ignored
        _run('random', 1, contrib={'AAA': [10.0, 1.0], 'BBB': [30.0, 1.0]}),
        _run('random', 2, contrib={'AAA': [20.0, 1.0], 'BBB': [20.0, 1.0]}),
    ]
    symbol, share = ssl.dominant_series(runs)
    assert symbol == 'BBB' and share == pytest.approx(50.0 / 80.0)

    tie = [_run('random', 1, contrib={'BBB': [5.0, 0.0], 'AAA': [5.0, 0.0]})]
    assert ssl.dominant_series(tie) == ('AAA', 0.5)
    assert ssl.dominant_series([_run('random', 1, contrib={'AAA': [0.0, 4.0]})]) == (None, None)
    assert ssl.dominant_series([]) == (None, None)


def test_summarize_arm_gap_gate_and_concentration_fields():
    def forty(test_pf):
        return [_run('alphabetical', 0)] + [_run('random', s, test_pf=test_pf) for s in range(1, 41)]

    low = ssl.summarize_arm('ARM', forty(1.2))
    assert low['gate_passed'] is False
    assert low['train_test_gap'] == pytest.approx(1.4 - 1.2)
    assert low['runs_needed_for_gate'] == 30

    assert ssl.summarize_arm('ARM', forty(1.5))['gate_passed'] is True
    assert ssl.summarize_arm('ARM', forty(1.9))['gate_passed'] is True

    runs = [
        _run('alphabetical', 0, share=0.99, top='ZZZ', ex_pf=9.0),
        _run('random', 1, test_pf=1.6, share=0.30, top='AAA', ex_pf=1.0,
             contrib={'AAA': [30.0, 10.0], 'BBB': [70.0, 10.0]}),
        _run('random', 2, test_pf=1.6, share=0.50, top='BBB', ex_pf=1.2,
             contrib={'AAA': [10.0, 10.0], 'BBB': [50.0, 10.0]}),
        _run('random', 3, test_pf=1.6, share=0.40, top='BBB', ex_pf=float('inf'),
             contrib={'BBB': [40.0, 10.0]}),
        _run('random', 4, test_pf=1.6),  # no test trades: contributes to nothing
    ]
    before = [dict(r) for r in runs]
    s = ssl.summarize_arm('ARM', runs)
    assert runs == before
    assert s['runs'] is runs
    assert s['test_max_share_median'] == pytest.approx(0.40)
    assert s['test_max_share_min'] == pytest.approx(0.30)
    assert s['test_max_share_max'] == pytest.approx(0.50)
    assert s['test_top_series_counts'] == {'AAA': 1, 'BBB': 2}
    assert s['test_ex_top_pf_p25'] == pytest.approx(1.05)
    assert s['test_ex_top_pf_median'] == pytest.approx(1.1)
    assert s['dominant_series'] == 'BBB'
    assert s['dominant_series_share'] == pytest.approx(160.0 / 200.0)
    assert s['n_random_total'] == 4 and s['runs_needed_for_gate'] == 3


def test_paired_vs_control():
    def runs(pfs):
        return [_run('alphabetical', 0, test_pf=9.9)] + [
            _run('random', seed, test_pf=pf) for seed, pf in pfs.items()]

    control = runs({1: 1.0, 2: 1.2, 3: 1.5})
    arm = runs({1: 1.3, 2: 1.1, 3: 1.9})
    out = ssl.paired_vs_control(arm, control)
    assert out['of'] == 3 and out['seeds_better'] == 2
    assert out['median_diff'] == pytest.approx(0.3)

    with pytest.raises(ValueError):
        ssl.paired_vs_control(runs({1: 1.0, 2: 1.0}), runs({1: 1.0, 3: 1.0}))


def test_paired_vs_control_excludes_none_and_infinite_pairs():
    def runs(pfs):
        return [_run('random', seed, test_pf=pf) for seed, pf in pfs.items()]

    control = runs({1: 1.0, 2: 1.0, 3: 1.0, 4: 1.0, 5: 1.0})
    arm = runs({1: None, 2: float('inf'), 3: 1.5, 4: 0.5, 5: 2.0})
    out = ssl.paired_vs_control(arm, control)
    assert out['of'] == 3 and out['excluded'] == 2
    assert out['seeds_better'] == 2
    assert out['median_diff'] == pytest.approx(0.5)
    none_left = ssl.paired_vs_control(runs({1: None}), runs({1: 1.0}))
    assert none_left == {'median_diff': None, 'seeds_better': 0, 'of': 0, 'excluded': 1}


# ═══════════════════════════════════════════════════════════════════════════════
# assert_arms_differ_only_in_stop
# ═══════════════════════════════════════════════════════════════════════════════

def _signals(stops, close_base=100.0):
    return [{'time': datetime(2025, 1, 1 + i), 'signal': 'BUY' if i % 2 == 0 else 'SELL',
             'signal_type': 'EMA21_CONFLUENCE', 'close': close_base + i, 'sl_price': sl,
             'sl_strategy': 'ATR_OFFSET', 'sl_pct': 1.0}
            for i, sl in enumerate(stops)]


def _inputs(stops_by_symbol):
    return [SeriesInput(symbol=sym, interval='1d', listing=None, signals=_signals(stops), candles=[])
            for sym, stops in stops_by_symbol.items()]


def _three_arms():
    control = {'AAA': [90.0, 91.0, 92.0, 93.0], 'BBB': [80.0, 81.0]}
    swing = {'AAA': [90.0, 95.0, 92.0, 93.0], 'BBB': [80.0, 85.0]}   # 2 of 6 rows differ
    ribbon = {'AAA': [70.0, 71.0, 72.0, 73.0], 'BBB': [60.0, 61.0]}  # all differ
    return {'ATR_OFFSET': _inputs(control), 'RECENT_SWING': _inputs(swing), 'RIBBON_OFFSET': _inputs(ribbon)}


def test_assert_arms_differ_only_in_stop_passes_and_reports_fractions():
    out = ssl.assert_arms_differ_only_in_stop(_three_arms(), 'ATR_OFFSET')
    assert out['RECENT_SWING'] == pytest.approx(2 / 6)
    assert out['RIBBON_OFFSET'] == pytest.approx(1.0)
    assert out['ATR_OFFSET'] == 0.0


def test_assert_arms_differ_only_in_stop_catches_the_same_column_read_twice():
    arms = _three_arms()
    arms['RECENT_SWING'] = _inputs({'AAA': [90.0, 91.0, 92.0, 93.0], 'BBB': [80.0, 81.0]})
    with pytest.raises(RuntimeError, match='RECENT_SWING'):
        ssl.assert_arms_differ_only_in_stop(arms, 'ATR_OFFSET')


def test_assert_arms_differ_only_in_stop_catches_different_entries():
    arms = _three_arms()
    short = _inputs({'AAA': [90.0, 95.0, 92.0, 93.0], 'BBB': [80.0, 85.0]})
    short[0].signals.pop()  # one signal row missing
    arms['RECENT_SWING'] = short
    with pytest.raises(RuntimeError):
        ssl.assert_arms_differ_only_in_stop(arms, 'ATR_OFFSET')

    arms = _three_arms()
    arms['RECENT_SWING'] = list(reversed(arms['RECENT_SWING']))  # symbol order differs
    with pytest.raises(RuntimeError):
        ssl.assert_arms_differ_only_in_stop(arms, 'ATR_OFFSET')

    arms = _three_arms()
    arms['RECENT_SWING'][0].signals[1]['close'] += 1.0  # entry price differs
    with pytest.raises(RuntimeError):
        ssl.assert_arms_differ_only_in_stop(arms, 'ATR_OFFSET')


def test_assert_arms_differ_only_in_stop_raises_on_a_nan_stop():
    arms = _three_arms()
    arms['RECENT_SWING'][1].signals[1]['sl_price'] = float('nan')
    with pytest.raises(RuntimeError, match=r'RECENT_SWING/BBB.*2025-01-02'):
        ssl.assert_arms_differ_only_in_stop(arms, 'ATR_OFFSET')
    arms = _three_arms()
    arms['ATR_OFFSET'][0].signals[0]['sl_price'] = None  # None is allowed; None == None is equal
    arms['RECENT_SWING'][0].signals[0]['sl_price'] = None
    assert ssl.assert_arms_differ_only_in_stop(arms, 'ATR_OFFSET')['RECENT_SWING'] == pytest.approx(2 / 6)


# ═══════════════════════════════════════════════════════════════════════════════
# check_control_reproduces
# ═══════════════════════════════════════════════════════════════════════════════

def test_check_control_reproduces():
    seeds = list(range(1, 41))
    good = {'test_pf_p25': 1.0664, 'test_pf_median': 1.0838, 'test_pf_p75': 1.1471,
            'clears_gate_count': 5, 'train_pf_median': 1.3837}
    assert ssl.check_control_reproduces(good, seeds) == 'reproduced'

    bad = dict(good, test_pf_p25=1.2)
    with pytest.raises(RuntimeError, match='test_pf_p25'):
        ssl.check_control_reproduces(bad, seeds)
    with pytest.raises(RuntimeError, match='clears_gate_count'):
        ssl.check_control_reproduces(dict(good, clears_gate_count=6), seeds)

    assert ssl.check_control_reproduces(bad, list(range(1, 11))) == 'skipped'


# ═══════════════════════════════════════════════════════════════════════════════
# pooled_isolated
# ═══════════════════════════════════════════════════════════════════════════════

def _prow(symbol, stop, window, gp, gl_, total=10):
    return {'symbol': symbol, 'interval': '1d', 'stop_strategy': stop, 'eval_window': window,
            'metrics': {'gross_profit': gp, 'gross_loss': gl_, 'total': total}}


def test_pooled_isolated_uses_pool_stats_and_flags_concentration():
    rows = [_prow('BIG', 'RECENT_SWING', 'test', 60.0, 30.0)]
    rows += [_prow(f'S{i}', 'RECENT_SWING', 'test', 8.0, 10.0) for i in range(5)]
    rows += [
        {'symbol': 'NONE', 'interval': '1d', 'stop_strategy': 'RECENT_SWING', 'eval_window': 'test',
         'metrics': None},
        _prow('ZERO', 'RECENT_SWING', 'test', 0.0, 0.0, total=0),
    ]
    out = ssl.pooled_isolated(rows)
    swing_test = out['RECENT_SWING']['test']
    assert swing_test['series_count'] == 6
    assert swing_test['max_share_series'] == 'BIG:1d'
    assert swing_test['max_series_gross_profit_share'] == pytest.approx(0.6)
    assert swing_test['profit_factor'] == pytest.approx(100.0 / 80.0)
    assert swing_test['concentration_status'] == 'breach'
    assert swing_test == dict(
        selection.pool_stats([r for r in rows if r['metrics'] and r['metrics']['total'] > 0]),
        concentration_status='breach')
    assert out['RECENT_SWING']['train'] is None
    assert set(out) == set(ssl.ARMS)


# ═══════════════════════════════════════════════════════════════════════════════
# export_baseline
# ═══════════════════════════════════════════════════════════════════════════════

class _FakeCursor:
    def __init__(self, signals_text, candle_text, empty_candle_symbol=None):
        self.empty_candle_symbol = empty_candle_symbol
        self.signals_text = signals_text
        self.candle_text = candle_text
        self.statements = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def mogrify(self, sql, params):
        return (sql % tuple("'" + p + "'" for p in params)).encode()

    def copy_expert(self, sql, file):
        self.statements.append(sql)
        if 'ew_signal IS NOT NULL' in sql:
            file.write(self.signals_text)
        elif self.empty_candle_symbol and f"symbol = '{self.empty_candle_symbol}'" in sql:
            file.write(self.candle_text.splitlines()[0] + '\n')
        else:
            file.write(self.candle_text)


class _FakeConn:
    def __init__(self, cursor):
        self._cursor = cursor

    def cursor(self):
        return self._cursor


def _signals_text(header=None):
    header = header or ','.join(replay_sweep.EXPORT_COLUMNS)
    n = len(replay_sweep.EXPORT_COLUMNS)
    row1 = ','.join(['BTCUSDT', '1d', '2025-01-01 00:00:00+00'] + ['x'] * (n - 3))
    row2 = ','.join(['XYZ:NVDA', '1d', '2025-01-02 00:00:00+00'] + ['y'] * (n - 3))
    return f'{header}\n{row1}\n{row2}\n'


_CANDLES = 'open_time,open,high,low,close\n2025-01-01 00:00:00+00,1,2,0.5,1.5\n'


def test_export_baseline_writes_and_validates(tmp_path):
    cur = _FakeCursor(_signals_text(), _CANDLES)
    out = ssl.export_baseline(_FakeConn(cur), tmp_path, ['BTCUSDT', 'XYZ:NVDA'])

    config_key = gl.config_key_and_stop_column(ssl.arm_config(ssl.CONTROL_ARM))[0]
    signals_path = tmp_path / config_key / 'signals.csv'
    assert signals_path.read_text() == _signals_text()
    assert (tmp_path / 'candles' / 'BTCUSDT_1d.csv').read_text() == _CANDLES
    assert (tmp_path / 'candles' / 'XYZ_NVDA_1d.csv').read_text() == _CANDLES
    assert [p for p in tmp_path.rglob('*') if p.name.endswith('.tmp')] == []

    assert out == {'signal_rows': 2, 'candle_files': 2,
                   'signals_sha256': hashlib.sha256(signals_path.read_bytes()).hexdigest()}
    assert replay_sweep.SIGNAL_SELECT in cur.statements[0]
    assert any("symbol = 'XYZ:NVDA'" in s for s in cur.statements)


def test_export_baseline_rejects_a_wrong_signals_header(tmp_path):
    cur = _FakeCursor(_signals_text(header='symbol,interval,open_time,signal'), _CANDLES)
    with pytest.raises(RuntimeError):
        ssl.export_baseline(_FakeConn(cur), tmp_path, ['BTCUSDT'])
    assert [p for p in tmp_path.rglob('*') if p.name == 'signals.csv'] == []

    empty_dir = tmp_path / 'empty-candles'
    cur = _FakeCursor(_signals_text(), 'open_time,open,high,low,close\n')
    with pytest.raises(RuntimeError):
        ssl.export_baseline(_FakeConn(cur), empty_dir, ['BTCUSDT'])


def test_export_baseline_leaves_existing_files_untouched_when_a_candle_export_fails(tmp_path):
    config_key = gl.config_key_and_stop_column(ssl.arm_config(ssl.CONTROL_ARM))[0]
    existing = tmp_path / config_key / 'signals.csv'
    existing.parent.mkdir(parents=True)
    existing.write_text('previous export\n')

    cur = _FakeCursor(_signals_text(), _CANDLES, empty_candle_symbol='XYZ:NVDA')
    with pytest.raises(RuntimeError):
        ssl.export_baseline(_FakeConn(cur), tmp_path, ['BTCUSDT', 'XYZ:NVDA'])
    assert existing.read_text() == 'previous export\n'
    assert not (tmp_path / 'candles' / 'BTCUSDT_1d.csv').exists()
    assert [p for p in tmp_path.rglob('*') if p.name.endswith('.tmp')] == []
