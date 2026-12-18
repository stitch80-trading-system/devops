"""
publish_best_config.py: publishes instrument_best_config's L5 selections to
universe_member.strategy_overrides (Phase 7 Task 14).

Two testing styles, matching this directory's own split (see
test_run_selection.py's module docstring for the same reasoning applied
there):

  - build_override_doc is pure logic -- kebab-casing the document's OWN keys
    without touching entry_toggles/filter_mode/stop_strategy VALUES, writing
    every one of the four entry toggles explicitly (an omitted key would
    silently inherit the HOCON default via withFallback -- see
    publish_best_config's module docstring), and emitting adx-threshold only
    when it means something. Tested directly against plain dicts, no DB.
  - fetch_l5_rows/fetch_member_target/plan_publish/publish (the read and
    write side) are tested against the real scratch_db fixture (migrations
    006+007+008 already applied there via conftest.py), mirroring
    test_run_selection.py's own DB-touching style -- a join or an UPDATE
    predicate bug is exactly the kind of thing a mocked cursor cannot catch,
    and this column decides which per-instrument configuration the engine
    would read once the registry is enabled.
"""
from datetime import date

import pytest

import publish_best_config as pbc
import results_db


# ═══════════════════════════════════════════════════════════════════════════
# build_override_doc: pure logic, no DB
# ═══════════════════════════════════════════════════════════════════════════

def test_keys_are_kebab_case_not_snake():
    """
    The Phase 4 trap, and it fails silently. The registry publishes snake_case;
    HOCON is kebab-case. withFallback does not override `regime-filter` with
    `regime_filter` -- it adds an unused key, and every override no-ops while the
    engine logs its records loaded and its generation counter climbs.
    """
    doc = pbc.build_override_doc({'filter_mode': 'ADX', 'filter_threshold': 15.0,
                                  'stop_strategy': 'ATR_OFFSET', 'entry_toggles': 'E,M'})
    assert 'regime-filter' in doc and 'regime_filter' not in doc
    assert 'stop-loss' in doc
    assert set(doc['entry']) == {'reversal-candle', 'ribbon-midpoint',
                                 'ema21-confluence', 'volume-confirmation'}


def test_values_are_not_kebabised():
    """Keys are rewritten; values are not. 'ATR_OFFSET' must survive intact."""
    doc = pbc.build_override_doc({'filter_mode': 'NONE', 'filter_threshold': None,
                                  'stop_strategy': 'ATR_OFFSET', 'entry_toggles': 'E,M,R'})
    assert doc['stop-loss']['strategy'] == 'ATR_OFFSET'


def test_toggles_absent_from_the_subset_publish_as_false():
    """An omitted key inherits the global true -- it must be written explicitly."""
    doc = pbc.build_override_doc({'filter_mode': 'NONE', 'filter_threshold': None,
                                  'stop_strategy': 'ATR_OFFSET', 'entry_toggles': 'E'})
    assert doc['entry']['reversal-candle'] is False
    assert doc['entry']['ema21-confluence'] is True


def test_all_four_toggles_always_present_regardless_of_subset():
    """entry is never a partial view of TOGGLE_KEYS -- every key exists whether the
    subset is one letter or all four, and values are real Python bools (`is`-
    comparable), not truthy ints."""
    doc = pbc.build_override_doc({'filter_mode': 'NONE', 'filter_threshold': None,
                                  'stop_strategy': 'ATR_OFFSET', 'entry_toggles': 'E,M,R,V'})
    assert doc['entry'] == {'reversal-candle': True, 'ribbon-midpoint': True,
                            'ema21-confluence': True, 'volume-confirmation': True}
    assert all(v is True for v in doc['entry'].values())


def test_adx_threshold_emitted_only_when_mode_is_adx():
    """regime-filter.adx-threshold only means something when mode == 'ADX' -- see
    module docstring. NONE/ATR rows must not publish a number that looks like
    tuning but is never read."""
    adx_doc = pbc.build_override_doc({'filter_mode': 'ADX', 'filter_threshold': 20.0,
                                      'stop_strategy': 'RECENT_SWING', 'entry_toggles': 'E'})
    assert adx_doc['regime-filter'] == {'mode': 'ADX', 'adx-threshold': 20.0}

    none_doc = pbc.build_override_doc({'filter_mode': 'NONE', 'filter_threshold': None,
                                       'stop_strategy': 'RECENT_SWING', 'entry_toggles': 'E'})
    assert none_doc['regime-filter'] == {'mode': 'NONE'}

    atr_doc = pbc.build_override_doc({'filter_mode': 'ATR', 'filter_threshold': None,
                                      'stop_strategy': 'RECENT_SWING', 'entry_toggles': 'E'})
    assert atr_doc['regime-filter'] == {'mode': 'ATR'}


# ═══════════════════════════════════════════════════════════════════════════
# DB-touching: fetch_l5_rows, fetch_member_target, plan_publish, publish
# ═══════════════════════════════════════════════════════════════════════════

def _seed_universe_version(conn):
    with conn.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('active') RETURNING id")
        return cur.fetchone()[0]


def _seed_listing(conn, symbol, family='crypto', cluster_id='majors', venue='binance'):
    """One instrument + one listing for `symbol` (storage_symbol == api_symbol ==
    underlying, for simplicity -- nothing here depends on them differing).
    Mirrors test_run_selection.py's own _seed_listing."""
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO instrument (underlying, family, cluster_id, display_name) '
            'VALUES (%s, %s, %s, %s) RETURNING id', (symbol, family, cluster_id, symbol))
        instrument_id = cur.fetchone()[0]
        cur.execute(
            'INSERT INTO listing (instrument_id, venue, api_symbol, storage_symbol, '
            'costs_modelled, fee_bps, funding_apr, funding_sd) '
            'VALUES (%s, %s, %s, %s, TRUE, 5.0, 10.0, 2.0) RETURNING id',
            (instrument_id, venue, symbol, symbol))
        return cur.fetchone()[0]


def _seed_member(conn, version_id, listing_id, interval='1d', tier='A', bar_count=1000,
                 strategy_overrides='{}', overrides_verified=False):
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count, '
            'strategy_overrides, overrides_verified) '
            'VALUES (%s, %s, %s, %s, %s, %s, %s)',
            (version_id, listing_id, interval, tier, bar_count, strategy_overrides,
             overrides_verified))


def _open_run(conn, run_uid):
    return results_db.open_run(conn, run_uid, registry_store='postgres',
                                split_date=date(2025, 3, 28), git_sha='deadbeef',
                                universe_version_id=None)


def _seed_l5_row(conn, run_id, symbol, interval='1d', variant='V1-SL', stop='ATR_OFFSET',
                 mode='NONE', thr=None, toggles='E,M,R', overrides_verified=False,
                 test_pf=1.6, test_trades=25):
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO instrument_best_config '
            '(run_id, granularity_level, scope_key, symbol, "interval", variant, '
            ' stop_strategy, filter_mode, filter_threshold, entry_toggles, '
            ' train_signals, train_trades, test_signals, test_trades, '
            ' candidates_considered, overrides_verified, test_profit_factor) '
            'VALUES (%s, \'L5\', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)',
            (run_id, f'{symbol}:{interval}', symbol, interval, variant, stop, mode, thr,
             toggles, 10, 10, test_trades, test_trades, 270, overrides_verified, test_pf))


@pytest.fixture
def seeded(clean):
    """One active universe_version, one member (BTCUSDT:1d, clean overrides), one
    backtest_run -- ready for a test to insert its own instrument_best_config
    row(s) on top. Returns (conn, run_id, version_id, listing_id)."""
    conn = clean
    version_id = _seed_universe_version(conn)
    listing_id = _seed_listing(conn, 'BTCUSDT')
    _seed_member(conn, version_id, listing_id, '1d')
    run_id = _open_run(conn, 'test-publish-run')
    conn.commit()
    return conn, run_id, version_id, listing_id


def _member_row(conn, version_id, listing_id, interval='1d'):
    with conn.cursor() as cur:
        cur.execute(
            'SELECT strategy_overrides, overrides_verified FROM universe_member '
            'WHERE version_id=%s AND listing_id=%s AND interval=%s',
            (version_id, listing_id, interval))
        return cur.fetchone()


def test_unverified_config_publishes_with_overrides_verified_false(seeded):
    """
    Set overrides_verified from each L5 row's own flag -- never unconditionally
    true. The member starts TRUE here (as if a prior publish had left it so) so
    that a bug which merely leaves the column untouched -- rather than genuinely
    copying the row's own flag -- cannot pass this test by accident.
    """
    conn, run_id, version_id, listing_id = seeded
    with conn.cursor() as cur:
        cur.execute('UPDATE universe_member SET overrides_verified = TRUE '
                    'WHERE version_id=%s AND listing_id=%s AND interval=%s',
                    (version_id, listing_id, '1d'))
    _seed_l5_row(conn, run_id, 'BTCUSDT', overrides_verified=False)
    conn.commit()

    pbc.publish(conn, run_id, write=True)

    _, verified = _member_row(conn, version_id, listing_id)
    assert verified is False


def test_verified_config_publishes_with_overrides_verified_true(seeded):
    """The mirror image of the test above: copied verbatim both ways, never
    hardcoded false either."""
    conn, run_id, version_id, listing_id = seeded
    _seed_l5_row(conn, run_id, 'BTCUSDT', overrides_verified=True)
    conn.commit()

    pbc.publish(conn, run_id, write=True)

    _, verified = _member_row(conn, version_id, listing_id)
    assert verified is True


def test_dry_run_writes_nothing(seeded):
    conn, run_id, version_id, listing_id = seeded
    _seed_l5_row(conn, run_id, 'BTCUSDT', mode='ADX', thr=15.0, overrides_verified=True)
    conn.commit()

    pbc.publish(conn, run_id, write=False)

    overrides, verified = _member_row(conn, version_id, listing_id)
    assert overrides == {}
    assert verified is False


def test_published_document_uses_the_rows_own_config(seeded):
    """End-to-end: the document actually landing in universe_member is
    build_override_doc's output for that exact row, jsonb round-trip included."""
    conn, run_id, version_id, listing_id = seeded
    _seed_l5_row(conn, run_id, 'BTCUSDT', mode='ADX', thr=20.0, stop='RECENT_SWING',
                toggles='E,V', overrides_verified=True)
    conn.commit()

    pbc.publish(conn, run_id, write=True)

    doc, _ = _member_row(conn, version_id, listing_id)
    assert doc == {
        'entry': {'reversal-candle': False, 'ribbon-midpoint': False,
                  'ema21-confluence': True, 'volume-confirmation': True},
        'regime-filter': {'mode': 'ADX', 'adx-threshold': 20.0},
        'stop-loss': {'strategy': 'RECENT_SWING'},
    }


def test_publish_leaves_unrelated_members_untouched(seeded):
    """The six Phase 4 XYZ:*:1d overrides in the real database: no L5 row covers
    them (Tier C, not capital-eligible), and publish() must never touch a
    universe_member row it has no instrument_best_config row for. Simulated here
    with a second, unrelated member carrying a pre-existing snake_case override
    (matching the real XYZ:*:1d rows' own shape) that only BTCUSDT's L5 row
    should ever be able to reach."""
    conn, run_id, version_id, listing_id = seeded
    other_listing_id = _seed_listing(conn, 'XYZUSDT')
    _seed_member(conn, version_id, other_listing_id, '1d',
                 strategy_overrides='{"regime_filter": {"mode": "ADX"}}',
                 overrides_verified=False)
    _seed_l5_row(conn, run_id, 'BTCUSDT', overrides_verified=True)
    conn.commit()

    pbc.publish(conn, run_id, write=True)

    overrides, verified = _member_row(conn, version_id, other_listing_id)
    assert overrides == {'regime_filter': {'mode': 'ADX'}}
    assert verified is False


def test_publish_raises_when_l5_symbol_has_no_universe_member(clean):
    """A defensive guard: refuse to publish blind rather than silently skip a
    symbol the registry doesn't know about (see plan_publish's docstring)."""
    conn = clean
    _seed_universe_version(conn)   # a version exists, but no member on it
    run_id = _open_run(conn, 'test-publish-orphan')
    _seed_l5_row(conn, run_id, 'GHOSTUSDT', overrides_verified=False)
    conn.commit()

    with pytest.raises(LookupError):
        pbc.publish(conn, run_id, write=True)


def test_fetch_l5_rows_ignores_other_granularity_levels(seeded):
    """Only L5's per-symbol rows are ever candidates for publishing -- an L0/L1
    row (scope_key='*', symbol NULL) must never reach plan_publish."""
    conn, run_id, version_id, listing_id = seeded
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO instrument_best_config '
            '(run_id, granularity_level, scope_key, variant, stop_strategy, filter_mode, '
            ' entry_toggles, train_signals, train_trades, test_signals, test_trades, '
            ' candidates_considered) '
            "VALUES (%s, 'L0', '*', 'V1-SL', 'ATR_OFFSET', 'NONE', 'E,M,R', 1, 1, 1, 1, 270)",
            (run_id,))
    _seed_l5_row(conn, run_id, 'BTCUSDT')
    conn.commit()

    rows = pbc.fetch_l5_rows(conn, run_id)

    assert len(rows) == 1
    assert rows[0]['symbol'] == 'BTCUSDT'


# ═══════════════════════════════════════════════════════════════════════════
# CLI output: --write path warns about Kafka dependency
# ═══════════════════════════════════════════════════════════════════════════

class _ConnectionProxy:
    """Wraps a connection to suppress close() calls, so tests using seeded
    fixture can call main() without invalidating the connection for other tests."""
    def __init__(self, conn):
        self._conn = conn

    def __getattr__(self, name):
        return getattr(self._conn, name)

    def close(self):
        # Suppress close() to keep the underlying connection alive
        pass


def test_write_path_emits_kafka_dependency_warning(seeded, capsys, monkeypatch):
    """After writing, the tool prints a next-step pointer explaining that the
    engine reads the Kafka topic, not Postgres -- without this step it silently
    stays on stale overrides."""
    conn, run_id, version_id, listing_id = seeded
    _seed_l5_row(conn, run_id, 'BTCUSDT', overrides_verified=True)
    conn.commit()

    # Mock registry_db.connect to return a wrapped connection whose close() is
    # a no-op, so main()'s conn.close() doesn't invalidate the connection.
    monkeypatch.setattr(pbc.registry_db, 'connect', lambda dsn: _ConnectionProxy(conn))

    # Call main() with --write
    pbc.main(['--run-uid', 'test-publish-run', '--write'])

    captured = capsys.readouterr()
    # Verify the message appears, explaining the dependency and why it matters
    assert 'registry_publish.py --write' in captured.out
    assert 'config.instruments' in captured.out
    assert 'Kafka topic' in captured.out
    # The why-part: engine reads Kafka not Postgres, silent failure
    assert 'not Postgres' in captured.out


def test_dry_run_does_not_emit_kafka_warning(seeded, capsys, monkeypatch):
    """The Kafka dependency warning appears only on the write path, not dry-run.
    A dry run must only warn about being a dry run, not train someone to ignore
    output by printing irrelevant warnings."""
    conn, run_id, version_id, listing_id = seeded
    _seed_l5_row(conn, run_id, 'BTCUSDT', overrides_verified=True)
    conn.commit()

    monkeypatch.setattr(pbc.registry_db, 'connect', lambda dsn: _ConnectionProxy(conn))

    # Call main() with --dry-run
    pbc.main(['--run-uid', 'test-publish-run', '--dry-run'])

    captured = capsys.readouterr()
    # Verify the dry-run message appears
    assert 'DRY RUN' in captured.out
    # Verify the Kafka warning does NOT appear
    assert 'registry_publish.py --write' not in captured.out
    assert 'config.instruments' not in captured.out
