"""
Applies 006-instrument-registry.sql to a throwaway database inside the running
TimescaleDB container and asserts each constraint refuses the state it exists to
refuse. A constraint with no test that violates it is an assertion, not a constraint.
"""
import os
import pathlib
import subprocess
import uuid

import psycopg2
import pytest

MIGRATION = pathlib.Path(__file__).resolve().parents[2] / 'docker' / 'init-scripts' / '006-instrument-registry.sql'

# No default DSN, ever -- the real password is a 20-character secret in
# docker/.env (TIMESCALEDB_PASSWORD), which is git-ignored precisely so it is never
# committed. A hardcoded fallback here would be a second place for that password to
# leak from. Build the DSN in your shell instead:
#   export REGISTRY_ADMIN_DSN="postgresql://trading:$(grep -E '^TIMESCALEDB_PASSWORD=' docker/.env | cut -d= -f2-)@localhost:5432/trading_data"
ADMIN_DSN = os.environ.get('REGISTRY_ADMIN_DSN')
if not ADMIN_DSN:
    pytest.skip(
        "REGISTRY_ADMIN_DSN is not set -- there is no default. Construct it from the "
        "real password in docker/.env (TIMESCALEDB_PASSWORD), e.g.:\n"
        "  export REGISTRY_ADMIN_DSN=\"postgresql://trading:"
        "$(grep -E '^TIMESCALEDB_PASSWORD=' docker/.env | cut -d= -f2-)"
        "@localhost:5432/trading_data\"",
        allow_module_level=True,
    )


@pytest.fixture(scope='module')
def scratch_db():
    """A fresh database per test module. Never touches trading_data's own tables."""
    name = f'registry_test_{uuid.uuid4().hex[:12]}'
    admin = psycopg2.connect(ADMIN_DSN)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f'CREATE DATABASE {name}')
    dsn = ADMIN_DSN.rsplit('/', 1)[0] + '/' + name
    conn = psycopg2.connect(dsn)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(MIGRATION.read_text())
    yield conn
    conn.close()
    with admin.cursor() as cur:
        cur.execute(f'DROP DATABASE {name}')
    admin.close()


@pytest.fixture
def clean(scratch_db):
    with scratch_db.cursor() as cur:
        cur.execute('TRUNCATE universe_member, universe_version, screener_run, listing, instrument RESTART IDENTITY CASCADE')
    return scratch_db


def _instrument(conn, underlying='BTC', family='crypto'):
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO instrument (underlying, family, cluster_id, display_name) '
            'VALUES (%s, %s, %s, %s) RETURNING id',
            (underlying, family, 'crypto-complex', underlying),
        )
        return cur.fetchone()[0]


def _listing(conn, instrument_id, storage_symbol, venue='binance', costs=True):
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO listing (instrument_id, venue, seed_symbol, api_symbol, '
            'storage_symbol, contract_type, fee_bps, funding_apr, funding_sd, '
            'is_primary, costs_modelled) '
            'VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id',
            (instrument_id, venue, 'BTC', storage_symbol, storage_symbol, 'PERPETUAL',
             10 if costs else None, 9.3 if costs else None, 2 if costs else None,
             True, costs),
        )
        return cur.fetchone()[0]


def test_migration_is_idempotent(scratch_db):
    """Applied twice, it must not raise -- it is hand-applied to a live database."""
    with scratch_db.cursor() as cur:
        cur.execute(MIGRATION.read_text())


def test_storage_symbol_is_globally_unique_across_venues(clean):
    """
    Not unique-per-venue. enriched_klines keys on (symbol, interval, open_time) with
    data_source outside the key, so two venues sharing a storage symbol silently
    overwrite each other. The fixture deliberately uses two DIFFERENT venues and two
    DIFFERENT instruments -- a same-venue fixture would pass under a weaker constraint.
    """
    btc = _instrument(clean, 'BTC')
    eth = _instrument(clean, 'ETH')
    _listing(clean, btc, 'SHARED', venue='binance')
    with pytest.raises(psycopg2.errors.UniqueViolation):
        _listing(clean, eth, 'SHARED', venue='hyperliquid')


def test_costs_modelled_true_requires_all_three_costs(clean):
    btc = _instrument(clean, 'BTC')
    with clean.cursor() as cur:
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(
                'INSERT INTO listing (instrument_id, venue, api_symbol, storage_symbol, '
                'costs_modelled, fee_bps, funding_apr, funding_sd) '
                "VALUES (%s, 'binance', 'X', 'X', TRUE, 10, 9.3, NULL)",
                (btc,),
            )


def test_costs_modelled_false_forbids_any_cost(clean):
    btc = _instrument(clean, 'BTC')
    with clean.cursor() as cur:
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(
                'INSERT INTO listing (instrument_id, venue, api_symbol, storage_symbol, '
                'costs_modelled, fee_bps, funding_apr, funding_sd) '
                "VALUES (%s, 'yahoo', 'GC=F', 'GOLD', FALSE, 10, NULL, NULL)",
                (btc,),
            )


def test_yahoo_may_never_carry_costs(clean):
    """Tier B cannot gate capital by construction, not by convention."""
    btc = _instrument(clean, 'BTC')
    with clean.cursor() as cur:
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(
                'INSERT INTO listing (instrument_id, venue, api_symbol, storage_symbol, '
                'costs_modelled, fee_bps, funding_apr, funding_sd) '
                "VALUES (%s, 'yahoo', 'GC=F', 'GOLD', TRUE, 10, 9.3, 2)",
                (btc,),
            )


def test_only_one_active_universe_version(clean):
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('active')")
        with pytest.raises(psycopg2.errors.UniqueViolation):
            cur.execute("INSERT INTO universe_version (status) VALUES ('active')")


def test_many_drafts_and_retired_are_allowed(clean):
    """The partial index must constrain 'active' only -- a fixture with one row each
    would pass even if the index were unconditional."""
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft'), ('draft'), ('retired'), ('retired')")
        cur.execute("SELECT count(*) FROM universe_version")
        assert cur.fetchone()[0] == 4


def test_may_gate_capital_is_tier_a_and_costs_modelled(clean):
    """
    Four combinations, not one: the view's AND must be exercised on both sides.
    A Tier A proxy must be false -- that is the whole point of the derivation.
    """
    btc = _instrument(clean, 'BTC')
    venue_l = _listing(clean, btc, 'BTCUSDT', venue='binance', costs=True)
    proxy_l = _listing(clean, btc, 'BTC', venue='yahoo', costs=False)
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('active') RETURNING id")
        vid = cur.fetchone()[0]
        cur.executemany(
            'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
            'VALUES (%s, %s, %s, %s, %s)',
            [(vid, venue_l, '1d', 'A', 2554), (vid, venue_l, '4h', 'C', 300),
             (vid, proxy_l, '1d', 'A', 2690), (vid, proxy_l, '4h', 'B', 100)],
        )
        cur.execute(
            'SELECT storage_symbol, interval, may_gate_capital FROM active_universe '
            'ORDER BY storage_symbol, interval'
        )
        assert cur.fetchall() == [
            ('BTC', '1d', False),      # Tier A but proxy -> false
            ('BTC', '4h', False),
            ('BTCUSDT', '1d', True),   # the only true case
            ('BTCUSDT', '4h', False),  # venue but Tier C -> false
        ]


def test_active_universe_excludes_non_active_versions(clean):
    btc = _instrument(clean, 'BTC')
    lid = _listing(clean, btc, 'BTCUSDT')
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft') RETURNING id")
        draft = cur.fetchone()[0]
        cur.execute(
            'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
            'VALUES (%s, %s, %s, %s, %s)', (draft, lid, '1d', 'A', 2554))
        cur.execute('SELECT count(*) FROM active_universe')
        assert cur.fetchone()[0] == 0


def test_instrument_family_ck_rejects_bogus_family(clean):
    with clean.cursor() as cur:
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(
                'INSERT INTO instrument (underlying, family, cluster_id, display_name) '
                "VALUES ('XAG', 'metal', 'standalone:XAG', 'Silver')"
            )


def test_instrument_family_ck_accepts_forex(clean):
    """forex is the fifth family, seeded only by the four Yahoo-only proxies (DXY, EUR,
    GBP, JPY -- no venue listing anywhere). A future edit narrowing the constraint back
    to the venue universe's four families must fail this test loudly."""
    fx = _instrument(clean, 'DXY', 'forex')
    with clean.cursor() as cur:
        cur.execute('SELECT family FROM instrument WHERE id = %s', (fx,))
        assert cur.fetchone()[0] == 'forex'


def test_instrument_underlying_is_unique(clean):
    _instrument(clean, 'BTC')
    with pytest.raises(psycopg2.errors.UniqueViolation):
        _instrument(clean, 'BTC')


def test_listing_venue_ck_rejects_unknown_venue(clean):
    btc = _instrument(clean, 'BTC')
    with pytest.raises(psycopg2.errors.CheckViolation):
        _listing(clean, btc, 'BTCUSDT', venue='okx')


def test_listing_instrument_id_fk_rejects_missing_instrument(clean):
    with pytest.raises(psycopg2.errors.ForeignKeyViolation):
        _listing(clean, 999999, 'GHOST')


def test_universe_version_status_ck_rejects_bogus_status(clean):
    with clean.cursor() as cur:
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute("INSERT INTO universe_version (status) VALUES ('published')")


def test_universe_version_screener_run_id_fk_rejects_missing_run(clean):
    with clean.cursor() as cur:
        with pytest.raises(psycopg2.errors.ForeignKeyViolation):
            cur.execute(
                'INSERT INTO universe_version (status, screener_run_id) '
                "VALUES ('draft', 'ghost-run')"
            )


def test_universe_member_pk_rejects_duplicate_version_listing_interval(clean):
    """The table's own comment stakes the whole design on one row per interval, never
    an intervals[] array. The second insert changes tier and bar_count but reuses the
    same (version_id, listing_id, interval) triple, so a rejection here proves the KEY
    collides -- not that two identical rows were refused."""
    btc = _instrument(clean, 'BTC')
    lid = _listing(clean, btc, 'BTCUSDT')
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft') RETURNING id")
        vid = cur.fetchone()[0]
        cur.execute(
            'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
            "VALUES (%s, %s, '1d', 'A', 2554)", (vid, lid),
        )
        with pytest.raises(psycopg2.errors.UniqueViolation):
            cur.execute(
                'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
                "VALUES (%s, %s, '1d', 'B', 9999)", (vid, lid),
            )


def test_universe_member_listing_id_fk_rejects_missing_listing(clean):
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft') RETURNING id")
        vid = cur.fetchone()[0]
        with pytest.raises(psycopg2.errors.ForeignKeyViolation):
            cur.execute(
                'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
                "VALUES (%s, 999999, '1d', 'A', 100)", (vid,),
            )


def test_universe_member_version_id_fk_rejects_missing_version(clean):
    btc = _instrument(clean, 'BTC')
    lid = _listing(clean, btc, 'BTCUSDT')
    with clean.cursor() as cur:
        with pytest.raises(psycopg2.errors.ForeignKeyViolation):
            cur.execute(
                'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
                "VALUES (999999, %s, '1d', 'A', 100)", (lid,),
            )


def test_universe_member_cascade_deletes_only_its_own_version(clean):
    """A single-version fixture would pass even if the cascade deleted every row in the
    table regardless of version. v2's member must survive v1's deletion."""
    btc = _instrument(clean, 'BTC')
    lid = _listing(clean, btc, 'BTCUSDT')
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft') RETURNING id")
        v1 = cur.fetchone()[0]
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft') RETURNING id")
        v2 = cur.fetchone()[0]
        cur.executemany(
            'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
            'VALUES (%s, %s, %s, %s, %s)',
            [(v1, lid, '1d', 'A', 100), (v2, lid, '1d', 'A', 200)],
        )
        cur.execute('DELETE FROM universe_version WHERE id = %s', (v1,))
        cur.execute('SELECT count(*) FROM universe_member WHERE version_id = %s', (v1,))
        assert cur.fetchone()[0] == 0
        cur.execute('SELECT count(*) FROM universe_member WHERE version_id = %s', (v2,))
        assert cur.fetchone()[0] == 1


def test_universe_member_tier_ck_rejects_bogus_tier(clean):
    btc = _instrument(clean, 'BTC')
    lid = _listing(clean, btc, 'BTCUSDT')
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft') RETURNING id")
        vid = cur.fetchone()[0]
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(
                'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
                "VALUES (%s, %s, '1d', 'Z', 100)", (vid, lid),
            )


def test_universe_member_bar_count_ck_rejects_negative_bar_count(clean):
    btc = _instrument(clean, 'BTC')
    lid = _listing(clean, btc, 'BTCUSDT')
    with clean.cursor() as cur:
        cur.execute("INSERT INTO universe_version (status) VALUES ('draft') RETURNING id")
        vid = cur.fetchone()[0]
        with pytest.raises(psycopg2.errors.CheckViolation):
            cur.execute(
                'INSERT INTO universe_member (version_id, listing_id, interval, tier, bar_count) '
                "VALUES (%s, %s, '1d', 'A', -1)", (vid, lid),
            )
