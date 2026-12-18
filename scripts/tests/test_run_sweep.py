"""
run_sweep.py: the Phase 7 sweep CLI. Follows this directory's own convention
(test_replay_sweep.py) for an orchestration script that drives real
infrastructure -- unit-test every pure/file-based helper directly, and
monkeypatch the infrastructure boundaries (here: the registry connection and
results_db) for the functions that touch them, rather than standing up a real
Postgres/registry for a CLI-glue test. The real registry/DB path is exercised
by the actual sweep run (see task-11-report.md's timing section) and by
results_db's own tests (test_results_db.py) and registry's own tests
(backtest-analyzer/tests/test_registry.py).
"""
import subprocess
from datetime import datetime

import pytest

import run_sweep


# ── data_source_for_venue ────────────────────────────────────────────────

def test_data_source_for_venue_yahoo_is_proxy():
    assert run_sweep.data_source_for_venue('yahoo') == 'proxy'


def test_data_source_for_venue_binance_and_hyperliquid_are_venue():
    assert run_sweep.data_source_for_venue('binance') == 'venue'
    assert run_sweep.data_source_for_venue('hyperliquid') == 'venue'


# ── discover_exports ─────────────────────────────────────────────────────

def test_discover_exports_finds_signal_dirs_and_skips_candles(tmp_path):
    (tmp_path / 'candles').mkdir()
    (tmp_path / 'candles' / 'BTCUSDT_1d.csv').write_text('open_time,open,high,low,close\n')

    a = tmp_path / 'ADX-15p0__E'
    a.mkdir()
    (a / 'signals.csv').write_text('symbol,interval\n')

    b = tmp_path / 'NONE-x__EMR'
    b.mkdir()
    (b / 'signals.csv').write_text('symbol,interval\n')

    # A directory with no signals.csv (e.g. a leftover/incomplete export) must
    # not be treated as a real export.
    (tmp_path / 'ADX-15p0__E.engine.log').write_text('log text, not a directory anyway\n')
    empty = tmp_path / 'EMPTY-DIR'
    empty.mkdir()

    export_dirs, candles_dir = run_sweep.discover_exports(tmp_path)
    assert [d.name for d in export_dirs] == ['ADX-15p0__E', 'NONE-x__EMR']
    assert candles_dir == tmp_path / 'candles'


# ── filename_safe_symbol ──────────────────────────────────────────────────

def test_filename_safe_symbol_replaces_colon_with_underscore():
    """
    19 of the 222 live series carry a colon in storage_symbol (XYZ:AAPL,
    XYZ:GOLD, XYZ:XYZ100, ...) -- valid in the symbol CSV column and in
    active_universe.storage_symbol, but the real Phase 7 export's candle
    filenames use an underscore instead (verified:
    /tmp/p7-exports/candles/XYZ_AAPL_1d.csv, not XYZ:AAPL_1d.csv). Missing
    this crashed the very first real timing trial with a plain
    FileNotFoundError on the candles path.
    """
    assert run_sweep.filename_safe_symbol('XYZ:AAPL') == 'XYZ_AAPL'
    assert run_sweep.filename_safe_symbol('BTCUSDT') == 'BTCUSDT'


# ── split_signals_by_series ──────────────────────────────────────────────

MERGED_HEADER = ('symbol,interval,open_time,signal,signal_type,close,sl_strategy,sl_pct,'
                  'sl_price,sl_atr_price,sl_swing_price,sl_ribbon_price\n')


def test_split_signals_by_series_groups_rows_by_symbol_and_interval(tmp_path):
    merged = tmp_path / 'signals.csv'
    merged.write_text(
        MERGED_HEADER
        + 'AAA,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n'
        + 'AAA,4h,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n'
        + 'BBB,1d,2024-01-03 00:00:00+00,SELL,RIBBON_MIDPOINT,50.0,ATR_OFFSET,5.0,52.0,52.0,53.0,51.0\n'
    )
    out_dir = tmp_path / 'out'
    out_dir.mkdir()
    paths = run_sweep.split_signals_by_series(merged, out_dir)

    assert set(paths) == {('AAA', '1d'), ('AAA', '4h'), ('BBB', '1d')}
    aaa_1d_lines = open(paths[('AAA', '1d')]).read().splitlines()
    assert len(aaa_1d_lines) == 2  # header + 1 data row
    assert 'AAA,1d,2024-01-02' in aaa_1d_lines[1]


def test_split_signals_by_series_sanitizes_the_filename_but_keeps_the_real_key(tmp_path):
    merged = tmp_path / 'signals.csv'
    merged.write_text(
        MERGED_HEADER
        + 'XYZ:AAPL,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n'
    )
    out_dir = tmp_path / 'out'
    out_dir.mkdir()
    paths = run_sweep.split_signals_by_series(merged, out_dir)

    assert set(paths) == {('XYZ:AAPL', '1d')}  # the dict key keeps the real symbol
    on_disk = paths[('XYZ:AAPL', '1d')]
    assert on_disk.endswith('XYZ_AAPL_1d.csv')  # the file itself does not
    assert ':' not in on_disk.rsplit('/', 1)[-1]


def test_split_signals_by_series_output_loads_through_the_real_load_signals(tmp_path):
    """
    Integration check for override #6 (the export CSV carries symbol,interval
    as its first two columns): analyze.load_signals reads by column name via
    csv.DictReader, so a per-series file that still carries those two extra
    leading columns must load exactly as if they weren't there.
    """
    from analyze import load_signals  # bare import; sys.path patched by `import run_sweep` above

    merged = tmp_path / 'signals.csv'
    merged.write_text(
        MERGED_HEADER
        + 'AAA,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n'
    )
    out_dir = tmp_path / 'out'
    out_dir.mkdir()
    paths = run_sweep.split_signals_by_series(merged, out_dir)

    signals = load_signals(paths[('AAA', '1d')], stop_column='sl_atr_price')
    assert len(signals) == 1
    assert signals[0]['signal'] == 'BUY'
    assert signals[0]['signal_type'] == 'EMA21_CONFLUENCE'
    assert signals[0]['sl_price'] == 95.0  # sl_atr_price column, keyed as 'sl_price'
    assert signals[0]['time'] == datetime(2024, 1, 2)


# ── stamp_export_fields ──────────────────────────────────────────────────

def test_stamp_export_fields_adds_all_four_keys_to_every_row():
    rows = [{'symbol': 'AAA'}, {'symbol': 'BBB'}]
    out = run_sweep.stamp_export_fields(rows, run_id=7, filter_mode='ADX',
                                         filter_threshold=15.0, entry_toggles='E')
    assert out is rows  # mutates and returns the same list
    for r in rows:
        assert r['run_id'] == 7
        assert r['filter_mode'] == 'ADX'
        assert r['filter_threshold'] == 15.0
        assert r['entry_toggles'] == 'E'


# ── progress file ─────────────────────────────────────────────────────────

def test_load_progress_of_a_missing_file_is_an_empty_set(tmp_path):
    assert run_sweep.load_progress(tmp_path / 'does-not-exist.txt') == set()


def test_mark_done_then_load_progress_round_trips(tmp_path):
    path = tmp_path / 'progress.txt'
    run_sweep.mark_done(path, 'ADX-15p0__E')
    run_sweep.mark_done(path, 'NONE-x__EMR')
    assert run_sweep.load_progress(path) == {'ADX-15p0__E', 'NONE-x__EMR'}


# ── split-date parsing (override #4) ─────────────────────────────────────

def test_parse_split_date_returns_a_real_datetime_not_a_string():
    result = run_sweep.parse_split_date('2025-03-28')
    assert isinstance(result, datetime)
    assert result == datetime(2025, 3, 28)


def test_parse_split_date_rejects_a_malformed_value():
    with pytest.raises(ValueError):
        run_sweep.parse_split_date('03/28/2025')


# ── git_sha ───────────────────────────────────────────────────────────────

def test_git_sha_of_this_repo_is_a_short_hex_string():
    sha = run_sweep.git_sha(run_sweep.DEVOPS_ROOT)
    assert sha is not None
    assert 6 <= len(sha) <= 12
    int(sha, 16)  # raises ValueError if it isn't hex


def test_git_sha_of_a_non_git_directory_is_none(tmp_path):
    assert run_sweep.git_sha(tmp_path) is None


def test_build_git_sha_names_both_repos():
    combined = run_sweep.build_git_sha()
    assert combined.startswith('analyzer=')
    assert ' devops=' in combined


# ── is_dirty (override m-3: dirtiness must be visible in git_sha) ─────────

def test_is_dirty_false_for_a_non_git_directory(tmp_path):
    assert run_sweep.is_dirty(tmp_path) is False


def test_is_dirty_true_when_there_are_uncommitted_changes(tmp_path):
    subprocess.run(['git', 'init'], cwd=tmp_path, check=True, capture_output=True)
    (tmp_path / 'untracked.txt').write_text('hello')
    assert run_sweep.is_dirty(tmp_path) is True


def test_is_dirty_false_for_a_clean_repo(tmp_path):
    subprocess.run(['git', 'init'], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(['git', 'config', 'user.email', 'test@example.com'],
                    cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(['git', 'config', 'user.name', 'Test'],
                    cwd=tmp_path, check=True, capture_output=True)
    (tmp_path / 'committed.txt').write_text('hello')
    subprocess.run(['git', 'add', 'committed.txt'], cwd=tmp_path, check=True, capture_output=True)
    subprocess.run(['git', 'commit', '-m', 'initial'], cwd=tmp_path, check=True,
                    capture_output=True)
    assert run_sweep.is_dirty(tmp_path) is False


def test_build_git_sha_marks_a_dirty_repo(monkeypatch):
    """
    Pins the actual fold-in point (build_git_sha, not git_sha itself -- see
    its docstring for why): a repo is_dirty flags True gets a '-dirty' suffix
    on its half of the combined string.
    """
    monkeypatch.setattr(run_sweep, 'git_sha', lambda repo_dir: 'abc1234')
    monkeypatch.setattr(run_sweep, 'is_dirty',
                         lambda repo_dir: repo_dir == run_sweep.BACKTEST_ANALYZER_ROOT)
    combined = run_sweep.build_git_sha()
    assert combined == 'analyzer=abc1234-dirty devops=abc1234'


# ── load_series_registry (registry.lookup + the DB cursor, monkeypatched) ──

class _FakeCursor:
    def __init__(self, rows):
        self._rows = rows

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        pass

    def fetchall(self):
        return self._rows


class _FakeConn:
    def __init__(self, rows):
        self._rows = rows

    def cursor(self):
        return _FakeCursor(self._rows)


def test_load_series_registry_resolves_tier_per_interval_and_listing_via_data_source(monkeypatch):
    """
    Pins two things at once: tier varies by interval for the same symbol
    (1000BONKUSDT is Tier C at 1d, Tier A at 4h in the real registry -- this
    uses a smaller stand-in pair), and registry.lookup is called with
    data_source derived from venue (proxy for yahoo, venue otherwise), not
    with venue itself -- registry.lookup's signature takes data_source, and
    passing venue there would raise registry.UnknownListing on every call.
    """
    fake_rows = [
        ('AAA', '1d', 'C', 'binance'),
        ('AAA', '4h', 'A', 'binance'),
        ('ZZZ', '1d', 'B', 'yahoo'),
    ]
    conn = _FakeConn(fake_rows)

    calls = []

    def fake_lookup(symbol, data_source):
        calls.append((symbol, data_source))
        return f'LISTING[{symbol}/{data_source}]'

    monkeypatch.setattr(run_sweep.registry, 'lookup', fake_lookup)
    info = run_sweep.load_series_registry(conn)

    assert info[('AAA', '1d')] == ('C', 'LISTING[AAA/venue]')
    assert info[('AAA', '4h')] == ('A', 'LISTING[AAA/venue]')
    assert info[('ZZZ', '1d')] == ('B', 'LISTING[ZZZ/proxy]')
    assert ('AAA', 'venue') in calls
    assert ('ZZZ', 'proxy') in calls
    assert ('ZZZ', 'yahoo') not in calls


# ── process_export (results_db monkeypatched; sweep_one runs for real) ────

CDL_HEADER = 'open_time,open,high,low,close\n'


def _write_export(tmp_path, config_key, series_rows):
    export_dir = tmp_path / config_key
    export_dir.mkdir()
    body = ''.join(series_rows)
    (export_dir / 'signals.csv').write_text(MERGED_HEADER + body)
    return export_dir


def _write_candles(tmp_path, symbols_intervals):
    candles_dir = tmp_path / 'candles'
    candles_dir.mkdir(exist_ok=True)
    rows = ''.join(f'2024-01-{d:02d} 00:00:00+00,100,106,94,102\n' for d in range(1, 12))
    for symbol, interval in symbols_intervals:
        name = f'{run_sweep.filename_safe_symbol(symbol)}_{interval}.csv'
        (candles_dir / name).write_text(CDL_HEADER + rows)
    return candles_dir


def test_process_export_deletes_then_inserts_and_commits_once(tmp_path, monkeypatch):
    export_dir = _write_export(tmp_path, 'NONE-x__EMR', [
        'AAA,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n',
        'BBB,1d,2024-01-03 00:00:00+00,SELL,RIBBON_MIDPOINT,50.0,ATR_OFFSET,5.0,52.0,52.0,53.0,51.0\n',
    ])
    candles_dir = _write_candles(tmp_path, [('AAA', '1d'), ('BBB', '1d')])

    no_cost_listing = run_sweep.registry.Listing(
        underlying='TEST', venue='binance', wire_symbol='TEST', family='crypto',
        cluster_id=None, fee_bps=0.0, funding_apr=0.0, funding_sd=0.0,
        is_primary=True, costs_modelled=False,
    )
    series_registry = {
        ('AAA', '1d'): ('A', no_cost_listing),
        ('BBB', '1d'): ('C', no_cost_listing),
    }

    captured = {}

    def fake_delete(conn, run_id, filter_mode, filter_threshold, entry_toggles):
        captured['deleted'] = (run_id, filter_mode, filter_threshold, entry_toggles)
        return 0

    def fake_insert(conn, run_id, rows):
        captured['inserted_rows'] = rows
        captured['inserted_run_id'] = run_id
        return len(rows)

    monkeypatch.setattr(run_sweep.results_db, 'delete_export_rows', fake_delete)
    monkeypatch.setattr(run_sweep.results_db, 'insert_results', fake_insert)

    class _CommitTrackingConn:
        def __init__(self):
            self.commits = 0

        def commit(self):
            self.commits += 1

    conn = _CommitTrackingConn()
    n = run_sweep.process_export(conn, run_id=7, export_dir=export_dir, candles_dir=candles_dir,
                                  series_registry=series_registry, split_date=datetime(2025, 3, 28))

    assert n == len(captured['inserted_rows'])
    assert captured['inserted_run_id'] == 7
    assert captured['deleted'] == (7, 'NONE', None, 'E,M,R')
    assert conn.commits == 1  # delete + insert committed together, exactly once

    rows = captured['inserted_rows']
    assert {r['symbol'] for r in rows} == {'AAA', 'BBB'}
    assert all(r['run_id'] == 7 for r in rows)
    assert all(r['filter_mode'] == 'NONE' and r['filter_threshold'] is None for r in rows)
    assert all(r['entry_toggles'] == 'E,M,R' for r in rows)
    # 6 variants x 3 stop strategies x 3 windows = 54 aggregate rows per series.
    aaa_aggregate = [r for r in rows if r['symbol'] == 'AAA' and r['signal_type'] is None]
    assert len(aaa_aggregate) == 54
    assert all(r['tier'] == 'A' for r in aaa_aggregate)
    bbb_aggregate = [r for r in rows if r['symbol'] == 'BBB' and r['signal_type'] is None]
    assert all(r['tier'] == 'C' for r in bbb_aggregate)


def test_process_export_resolves_candles_for_a_colon_symbol(tmp_path, monkeypatch):
    """
    Regression test for the FileNotFoundError the first real timing trial hit:
    a colon-carrying symbol (e.g. XYZ:AAPL) must resolve to its underscored
    candle filename, not crash trying to open a literal 'XYZ:AAPL_1d.csv'.
    """
    export_dir = _write_export(tmp_path, 'NONE-x__EMR', [
        'XYZ:AAPL,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n',
    ])
    candles_dir = _write_candles(tmp_path, [('XYZ:AAPL', '1d')])
    no_cost_listing = run_sweep.registry.Listing(
        underlying='TEST', venue='yahoo', wire_symbol='TEST', family='equity',
        cluster_id=None, fee_bps=0.0, funding_apr=0.0, funding_sd=0.0,
        is_primary=True, costs_modelled=False,
    )
    series_registry = {('XYZ:AAPL', '1d'): ('B', no_cost_listing)}

    captured = {}

    def fake_insert(conn, run_id, rows):
        captured['rows'] = rows
        return len(rows)

    monkeypatch.setattr(run_sweep.results_db, 'delete_export_rows', lambda *a, **k: 0)
    monkeypatch.setattr(run_sweep.results_db, 'insert_results', fake_insert)

    class _Conn:
        def commit(self):
            pass

    run_sweep.process_export(_Conn(), run_id=1, export_dir=export_dir, candles_dir=candles_dir,
                              series_registry=series_registry, split_date=datetime(2025, 3, 28))
    assert captured['rows']
    assert all(r['symbol'] == 'XYZ:AAPL' for r in captured['rows'])  # DB rows keep the real symbol


def test_process_export_raises_on_a_series_missing_from_the_registry(tmp_path, monkeypatch):
    export_dir = _write_export(tmp_path, 'NONE-x__EMR', [
        'UNKNOWN,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n',
    ])
    candles_dir = _write_candles(tmp_path, [('UNKNOWN', '1d')])
    monkeypatch.setattr(run_sweep.results_db, 'delete_export_rows',
                         lambda *a, **k: pytest.fail('must not reach the DB'))
    monkeypatch.setattr(run_sweep.results_db, 'insert_results',
                         lambda *a, **k: pytest.fail('must not reach the DB'))

    with pytest.raises(RuntimeError, match='UNKNOWN/1d'):
        run_sweep.process_export(conn=None, run_id=1, export_dir=export_dir,
                                  candles_dir=candles_dir, series_registry={},
                                  split_date=datetime(2025, 3, 28))


# ── check_run_complete (IMPORTANT: close_run must trust the DB, not the ───
# ── progress file) ─────────────────────────────────────────────────────

def test_check_run_complete_is_a_noop_when_keys_match():
    keys = {('NONE', None, 'E,M,R'), ('ADX', 15.0, 'E')}
    run_sweep.check_run_complete(keys, keys)  # must not raise


def test_check_run_complete_is_a_noop_for_an_empty_run():
    run_sweep.check_run_complete(set(), set())  # must not raise


def test_check_run_complete_raises_loudly_on_a_missing_export():
    """
    The core regression this guards: an export discover_exports found on disk
    (expected) that never landed a matching row in backtest_result (actual) --
    e.g. a crash mid-export, or a bug that raised past the per-export try --
    must refuse to close the run, by name.
    """
    expected = {('NONE', None, 'E,M,R'), ('ADX', 15.0, 'E')}
    actual = {('NONE', None, 'E,M,R')}
    with pytest.raises(RuntimeError, match=r"missing=\[\('ADX', 15\.0, 'E'\)\]"):
        run_sweep.check_run_complete(expected, actual)


def test_check_run_complete_raises_on_an_unexpected_extra_key():
    """
    The other direction: a row present in the DB under this run_id that no
    export discover_exports just found on disk accounts for (e.g. a stale
    row from a since-renamed config key) is just as much "not verified
    complete" as a missing one.
    """
    expected = {('NONE', None, 'E,M,R')}
    actual = {('NONE', None, 'E,M,R'), ('ADX', 30.0, 'E,M,R')}
    with pytest.raises(RuntimeError, match=r"unexpected=\[\('ADX', 30\.0, 'E,M,R'\)\]"):
        run_sweep.check_run_complete(expected, actual)


def test_check_run_complete_names_the_discovered_count_in_the_message():
    expected = {('NONE', None, 'E,M,R'), ('ADX', 15.0, 'E'), ('ADX', 30.0, 'E,M,R')}
    actual = set()
    with pytest.raises(RuntimeError, match=r'the 3 discovered exports'):
        run_sweep.check_run_complete(expected, actual)


def test_main_refuses_to_close_the_run_when_a_discovered_export_has_no_rows(
        tmp_path, monkeypatch):
    """
    End-to-end through main() (registry/DB boundaries monkeypatched, matching
    this file's own convention -- see module docstring): two exports are
    discovered on disk, but results_db (faked) reports only one of them ever
    landed rows. main() must raise rather than call close_run -- proving the
    WIRING, not just check_run_complete in isolation: a bug that forgot to
    call it, or computed expected_keys/actual_keys wrong, would slip past
    the unit tests above but not this one.
    """
    _write_export(tmp_path, 'NONE-x__EMR', [
        'AAA,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n',
    ])
    _write_export(tmp_path, 'ADX-15p0__E', [
        'AAA,1d,2024-01-02 00:00:00+00,BUY,EMA21_CONFLUENCE,100.0,ATR_OFFSET,5.0,95.0,95.0,92.0,97.0\n',
    ])
    _write_candles(tmp_path, [('AAA', '1d')])

    no_cost_listing = run_sweep.registry.Listing(
        underlying='TEST', venue='binance', wire_symbol='TEST', family='crypto',
        cluster_id=None, fee_bps=0.0, funding_apr=0.0, funding_sd=0.0,
        is_primary=True, costs_modelled=False,
    )

    class _FakeConn:
        """process_export calls conn.commit() for real (results_db itself is
        faked below); main()'s own `finally` calls conn.close() no matter
        what -- both need to be harmless no-ops for a fake connection."""

        def commit(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(run_sweep.registry, 'store_provenance',
                         lambda: {'store': 'postgres', 'universe_version_id': 1})
    monkeypatch.setattr(run_sweep, 'load_series_registry',
                         lambda conn: {('AAA', '1d'): ('A', no_cost_listing)})
    monkeypatch.setattr(run_sweep.registry_db, 'connect', lambda dsn: _FakeConn())
    monkeypatch.setattr(run_sweep.results_db, 'open_run', lambda *a, **k: 1)
    monkeypatch.setattr(run_sweep.results_db, 'delete_export_rows', lambda *a, **k: 0)
    monkeypatch.setattr(run_sweep.results_db, 'insert_results',
                         lambda conn, run_id, rows: len(rows))
    # Only ONE of the two discovered exports' keys made it into the DB,
    # per results_db -- exactly the gap this check exists to catch.
    monkeypatch.setattr(run_sweep.results_db, 'distinct_export_keys',
                         lambda conn, run_id: {('NONE', None, 'E,M,R')})
    closed = []
    monkeypatch.setattr(run_sweep.results_db, 'close_run',
                         lambda conn, run_id: closed.append(run_id))

    with pytest.raises(RuntimeError, match='refusing to close the run'):
        run_sweep.main(['--exports', str(tmp_path), '--split-date', '2025-03-28',
                         '--run-uid', 'test-incomplete'])
    assert closed == [], 'close_run must not be called when the DB disagrees with discovery'
