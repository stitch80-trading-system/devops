"""
Seeds a scratch database from the real 2026-09-02 universe inputs (the resolved
CSV, the Phase 5 coverage report, instruments.py) and asserts the verified facts
about that data: exact row counts, the tier distribution, the six ADX overrides,
and that every coverage row lands on a listing. scratch_db and clean live in
conftest.py, shared with test_migration_006.py.
"""
import csv
import datetime as dt
import pathlib

import psycopg2.extras
import pytest

import registry_seed

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
RESOLVED_CSV = REPO_ROOT / 'docs' / 'data' / 'universe-2026-09-02-resolved.csv'
COVERAGE_CSV = REPO_ROOT / 'docs' / 'reports' / '2026-09-06-phase5-coverage.csv'
INSTRUMENTS_PY = REPO_ROOT / 'data-downloader' / 'instruments.py'


@pytest.fixture(scope='module')
def seed_data():
    return registry_seed.load_seed_rows(RESOLVED_CSV, COVERAGE_CSV, INSTRUMENTS_PY)


@pytest.fixture(scope='module')
def seed_result(scratch_db, seed_data):
    return registry_seed.seed(scratch_db, seed_data, 'sr_2026_09_02', activate=True)


@pytest.fixture(scope='module', autouse=True)
def _seed_before_any_test(seed_result):
    """
    Module-scoped and autouse so the one seed happens before ANY test in this file
    runs, regardless of collection order -- test_seeding_twice_is_refused_not_duplicated
    depends on the screener_run already existing in scratch_db, not on some other
    test having incidentally run first.
    """
    return seed_result


@pytest.fixture(scope='module')
def seeded(scratch_db, seed_result):
    """Re-queries scratch_db after the one seed, so tests assert on what actually
    landed in the database rather than on the in-memory SeedResult alone."""
    with scratch_db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute('SELECT count(*) AS n FROM instrument')
        instrument_count = cur.fetchone()['n']
        cur.execute('SELECT count(*) AS n FROM listing')
        listing_count = cur.fetchone()['n']
        cur.execute('SELECT count(*) AS n FROM universe_member WHERE version_id = %s', (seed_result.version_id,))
        member_count = cur.fetchone()['n']

        cur.execute('SELECT storage_symbol, seed_symbol, api_symbol FROM listing')
        listings_by_storage = {r['storage_symbol']: dict(r) for r in cur.fetchall()}

        cur.execute(
            'SELECT storage_symbol, interval FROM active_universe WHERE version_id = %s',
            (seed_result.version_id,),
        )
        member_symbol_intervals = {(r['storage_symbol'], r['interval']) for r in cur.fetchall()}

        cur.execute(
            'SELECT venue, seed_symbol, api_symbol, storage_symbol, costs_modelled, fee_bps FROM listing'
        )
        listings = [dict(r) for r in cur.fetchall()]

        cur.execute(
            'SELECT venue, count(*) FILTER (WHERE may_gate_capital) AS gating '
            'FROM active_universe WHERE version_id = %s GROUP BY venue',
            (seed_result.version_id,),
        )
        may_gate_capital_by_venue = {r['venue']: r['gating'] for r in cur.fetchall()}
        for v in ('binance', 'hyperliquid', 'yahoo'):
            may_gate_capital_by_venue.setdefault(v, 0)

        cur.execute(
            "SELECT storage_symbol, interval, strategy_overrides, overrides_verified "
            "FROM active_universe WHERE version_id = %s AND strategy_overrides <> '{}'::jsonb "
            "ORDER BY storage_symbol",
            (seed_result.version_id,),
        )
        overrides_seeded = {(r['storage_symbol'], r['interval']): dict(r) for r in cur.fetchall()}

        cur.execute(
            "SELECT count(*) AS n FROM active_universe "
            "WHERE version_id = %s AND strategy_overrides <> '{}'::jsonb",
            (seed_result.version_id,),
        )
        members_with_overrides = cur.fetchone()['n']

        cur.execute(
            'SELECT interval, tier, count(*) AS n FROM active_universe '
            'WHERE version_id = %s GROUP BY interval, tier',
            (seed_result.version_id,),
        )
        tier_counts = {(r['interval'], r['tier']): r['n'] for r in cur.fetchall()}

        cur.execute(
            'SELECT count(*) FILTER (WHERE may_gate_capital) AS gating, count(*) AS total '
            'FROM active_universe WHERE version_id = %s',
            (seed_result.version_id,),
        )
        gate_row = cur.fetchone()

    return {
        'result': seed_result,
        'counts': {'instrument': instrument_count, 'listing': listing_count, 'universe_member': member_count},
        'member_symbol_intervals': member_symbol_intervals,
        'listings_by_storage': listings_by_storage,
        'listings': listings,
        'may_gate_capital_by_venue': may_gate_capital_by_venue,
        'overrides_seeded': overrides_seeded,
        'members_with_overrides': members_with_overrides,
        'tier_counts': tier_counts,
        'may_gate_capital_total': gate_row['gating'],
        'member_total': gate_row['total'],
    }


def test_seeds_the_verified_row_counts(seeded):
    """
    128 listings, 222 members: facts, not estimates. Instrument count is 83, not
    the naive 72 (resolved-CSV underlyings) + 15 (all proxy symbols lacking an
    XYZ:/bare storage_symbol match): four of those 15 -- COIN, CRCL, MSFT, NATGAS
    -- already exist as instruments via a Binance TRADIFI_PERPETUAL listing whose
    storage_symbol is "<hl_coin>USDT", so only 11 are genuinely new. Synthesising
    all 15 would attempt a second instrument row for the same underlying and raise
    UniqueViolation on instrument.underlying -- see test_synthesised_instruments_*
    below.
    """
    counts = seeded['counts']
    assert counts['instrument'] == 83
    assert counts['listing'] == 128
    assert counts['universe_member'] == 222


def test_every_coverage_row_becomes_a_member(seeded):
    """
    Totality, in the direction that matters -- a real set comparison derived from
    data on both sides, not a hardcoded []. A loader that silently skipped rows it
    could not map would produce a smaller, plausible-looking universe -- exactly the
    Phase 5 failure shape. Assert on the SET, never the count: a count-only check
    passes when one row is dropped and a different one is double-counted, and it
    would stay green even if this loader's own `missing` guard were weakened --
    see test_seed_raises_when_a_member_references_an_unlisted_storage_symbol below
    for the test that pins that guard directly.
    """
    with open(COVERAGE_CSV, newline='') as f:
        expected = {(row['symbol'], row['interval']) for row in csv.DictReader(f)}

    actual = seeded['member_symbol_intervals']

    missing = expected - actual  # in the coverage report, absent from active_universe
    extra = actual - expected    # in active_universe, backed by no coverage row
    assert not missing and not extra, (
        f'{len(missing)} coverage row(s) missing from active_universe: {sorted(missing)}; '
        f'{len(extra)} active_universe row(s) with no matching coverage row: {sorted(extra)}'
    )


def test_venue_listings_carry_all_three_symbol_namespaces(seeded):
    """
    70 of 94 differ between seed and storage; 24 differ between api and storage.

    seed_symbol for XYZ:CL is 'XYZ:CL', not the bare 'CL' the plan's own example
    guessed: verified directly against the resolved CSV, every one of the 19
    HIP3_PERP rows carries the XYZ: prefix on seed_wire_symbol too, not just on
    api_symbol/storage_symbol.
    """
    rows = seeded['listings_by_storage']
    assert rows['BTCUSDT']['seed_symbol'] == 'BTC'
    assert rows['BTCUSDT']['api_symbol'] == 'BTCUSDT'
    assert rows['XYZ:CL']['seed_symbol'] == 'XYZ:CL'
    assert rows['XYZ:CL']['api_symbol'] == 'xyz:CL'      # lowercase on the wire
    assert rows['XYZ:CL']['storage_symbol'] == 'XYZ:CL'  # uppercase in the database


def test_yahoo_listings_carry_no_costs_and_never_gate_capital(seeded):
    """34 proxy listings. costs_modelled false, all three cost columns null."""
    yahoo = [r for r in seeded['listings'] if r['venue'] == 'yahoo']
    assert len(yahoo) == 34
    assert all(not r['costs_modelled'] for r in yahoo)
    assert all(r['fee_bps'] is None for r in yahoo)
    assert seeded['may_gate_capital_by_venue']['yahoo'] == 0


def test_six_overrides_are_seeded_all_unverified(seeded):
    """
    Six, not eleven: XYZ:NATGAS, XYZ:EUR, XYZ:GBP, XYZ:JPY and XYZ:DXY have no listing
    in the 94-name universe and no bars anywhere, so they have no row to attach to.
    """
    ov = seeded['overrides_seeded']
    assert set(ov) == {
        ('XYZ:GOLD', '1d'), ('XYZ:SILVER', '1d'), ('XYZ:CL', '1d'),
        ('XYZ:BRENTOIL', '1d'), ('XYZ:COPPER', '1d'), ('XYZ:NVDA', '1d'),
    }
    assert all(v['strategy_overrides'] == {'regime_filter': {'mode': 'ADX'}} for v in ov.values())
    assert all(v['overrides_verified'] is False for v in ov.values())


def test_every_other_member_has_empty_overrides(seeded):
    assert seeded['members_with_overrides'] == 6


def test_dead_override_keys_are_reported_not_silently_dropped(seed_result):
    """The loader must NAME what it could not seed. Dropping five keys quietly is the
    silent-failure class this project has hit four times."""
    assert sorted(seed_result.skipped_overrides) == [
        'XYZ:DXY:1d', 'XYZ:EUR:1d', 'XYZ:GBP:1d', 'XYZ:JPY:1d', 'XYZ:NATGAS:1d',
    ]


def test_tier_distribution_matches_the_coverage_report(seeded):
    """4h: A=79 C=15. 1d: A=33 B=34 C=61."""
    assert seeded['tier_counts'] == {
        ('4h', 'A'): 79, ('4h', 'C'): 15,
        ('1d', 'A'): 33, ('1d', 'B'): 34, ('1d', 'C'): 61,
    }


def test_may_gate_capital_totals_112_of_222(seeded):
    """The single best end-to-end check: all 112 Tier A rows are data_source=venue
    (33 at 1d + 79 at 4h, both cross-checked against the Phase 6 handoff), all 34
    Tier B rows are proxy and never gate regardless of tier."""
    assert seeded['may_gate_capital_total'] == 112
    assert seeded['member_total'] == 222


def test_synthesised_instruments_are_exactly_the_eleven_with_no_existing_underlying(seed_result):
    """
    Not the fifteen a naive storage_symbol-only lookup would claim. COIN, CRCL,
    MSFT and NATGAS already exist as instruments (from their Binance
    TRADIFI_PERPETUAL listings, storage_symbol "<hl_coin>USDT") even though that
    storage_symbol doesn't match the XYZ:<hl_coin>/<hl_coin> pattern the 19
    "obvious" resolutions use.
    """
    assert sorted(seed_result.synthesised_instruments) == [
        'AMD', 'BABA', 'DXY', 'EUR', 'GBP', 'JP225', 'JPY', 'NFLX', 'ORCL', 'SMALL2000', 'TSM',
    ]


def test_proxies_sharing_an_underlying_with_a_venue_listing_reuse_that_instrument(scratch_db, seeded):
    """MSFT's Yahoo proxy listing and MSFTUSDT's Binance listing are the same
    underlying asset priced two ways -- they must share one instrument row, not
    collide on instrument.underlying's UNIQUE constraint."""
    with scratch_db.cursor() as cur:
        cur.execute(
            'SELECT l1.instrument_id, l2.instrument_id FROM listing l1, listing l2 '
            "WHERE l1.storage_symbol = 'MSFTUSDT' AND l2.storage_symbol = 'MSFT'"
        )
        venue_instrument_id, yahoo_instrument_id = cur.fetchone()
        assert venue_instrument_id == yahoo_instrument_id
        cur.execute("SELECT count(*) FROM instrument WHERE underlying = 'MSFT'")
        assert cur.fetchone()[0] == 1


def test_seeding_twice_is_refused_not_duplicated(scratch_db, seed_data):
    """
    A second seed of the same screener_run_id must raise, not create a second active
    version. The one-active index would catch it, but the loader must fail with a
    message that says what to do.
    """
    with pytest.raises(registry_seed.AlreadySeeded):
        registry_seed.seed(scratch_db, seed_data, 'sr_2026_09_02', activate=True)


# ── The two tests below intentionally cause seed() to raise partway through a
# real insert sequence (unlike the AlreadySeeded case above, which raises before
# any statement runs). Because scratch_db is module-scoped with autocommit=True,
# whatever seed() manages to INSERT before raising is NOT rolled back and persists
# for the rest of this module's tests. Both fixtures below use symbols that can
# never collide with the real 2026-09-02 universe (ZZZ-prefixed), and both are
# placed after every test above that counts rows without filtering by version_id
# (test_seeds_the_verified_row_counts, test_yahoo_listings_carry_no_costs_...),
# so the extra rows they leave behind can never change an assertion that already
# ran and was cached into the module-scoped `seeded` fixture.


def test_seed_raises_when_a_member_references_an_unlisted_storage_symbol(scratch_db):
    """
    Proves the `missing` guard inside seed() actually bites -- the guard that
    test_every_coverage_row_becomes_a_member's empty symmetric-difference depends
    on to mean something. Without this test, that guard could be weakened or
    deleted and every other test would stay green: this is the one that would
    catch it, by feeding seed() a member whose storage_symbol matches no listing
    at all (instruments and listings are both empty -- deliberately minimal, since
    nothing about them is relevant to this guard) and asserting it raises instead
    of silently seeding a smaller universe_member set.

    activate=False (draft): the module's own seed above already holds the one
    allowed 'active' universe_version (universe_version_one_active_uq), so a
    second activate=True here would raise UniqueViolation on that index before
    ever reaching the `missing` check this test targets.
    """
    data = registry_seed.SeedData(
        instruments=[],
        listings=[],
        members=[{
            'storage_symbol': 'ZZZNOSUCHSYMBOL', 'interval': '1d', 'tier': 'A',
            'bar_count': 1, 'first_bar_at': dt.datetime(2020, 1, 1), 'signal_count': 0,
            'enabled': True,
        }],
        overrides={},
    )
    with pytest.raises(ValueError, match='failed to map to a listing'):
        registry_seed.seed(scratch_db, data, 'sr_test_unmapped_member', activate=False)


def test_seed_raises_on_a_storage_symbol_collision_between_two_listings(scratch_db):
    """
    The latent corruption path from review round 1: a Yahoo proxy whose bare
    hl_coin happens to equal an existing venue listing's storage_symbol. Left
    unguarded, ON CONFLICT (storage_symbol) DO UPDATE would silently overwrite the
    venue listing's real venue/fee_bps/funding_apr/funding_sd with the proxy row's
    NULLs -- no error, no trace, just a corrupted cost basis for whichever row lost
    the race. The two listings below deliberately differ in venue AND in every
    cost column, so a pass here proves the *collision* is refused, not merely that
    re-inserting one identical row twice is a harmless no-op.

    seed() checks this before conn.cursor() is ever called, so on top of raising,
    this asserts screener_run stayed empty for this screener_run_id -- literally
    nothing was written, not even inside a since-rolled-back transaction.
    activate=False so this stays true even if the guard's position ever moves
    past the universe_version insert -- it should never depend on there being no
    already-active version to collide with.
    """
    data = registry_seed.SeedData(
        instruments=[{
            'underlying': 'ZZZCOIN', 'family': 'equity', 'cluster_id': 'standalone:ZZZCOIN',
            'display_name': 'Zzz Test Co', 'synthesised': True,
        }],
        listings=[
            {
                'instrument_underlying': 'ZZZCOIN', 'venue': 'binance', 'seed_symbol': 'ZZZ',
                'api_symbol': 'ZZZUSDT', 'storage_symbol': 'ZZZCOIN', 'contract_type': 'PERPETUAL',
                'hip3_dex': None, 'fee_bps': 5.0, 'funding_apr': 9.3, 'funding_sd': 2.0,
                'is_primary': True, 'costs_modelled': True,
            },
            {
                'instrument_underlying': 'ZZZCOIN', 'venue': 'yahoo', 'seed_symbol': None,
                'api_symbol': 'ZZZ', 'storage_symbol': 'ZZZCOIN', 'contract_type': None,
                'hip3_dex': None, 'fee_bps': None, 'funding_apr': None, 'funding_sd': None,
                'is_primary': False, 'costs_modelled': False,
            },
        ],
        members=[],
        overrides={},
    )
    with pytest.raises(registry_seed.StorageSymbolCollision, match='ZZZCOIN'):
        registry_seed.seed(scratch_db, data, 'sr_test_storage_symbol_collision', activate=False)

    with scratch_db.cursor() as cur:
        cur.execute("SELECT count(*) FROM screener_run WHERE id = 'sr_test_storage_symbol_collision'")
        assert cur.fetchone()[0] == 0
