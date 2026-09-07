-- 006-instrument-registry.sql
--
-- The instrument registry (control plane). See docs/adr/0002.
--
-- Until now the engine's instrument set has been emergent: application.conf carries
-- topic PATTERNS, not a symbol list, so the engine processed whatever topics existed.
-- These tables make the set declared and versioned, so a backtest can record exactly
-- which instruments and which strategy overrides were live when it ran.
--
-- Additive and idempotent: safe to apply by hand to a running stack. It creates only
-- new objects and alters nothing that exists. Init scripts 001-005 run only on an empty
-- volume, and the volume currently holds Phase 5's 640,826 rows -- so this script is
-- applied manually (see devops/README.md) rather than by recreating the container.

BEGIN;

-- ─────────────────────────────────────────────────────────────────────────────
-- instrument: the asset itself, independent of where it trades. 72 rows.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS instrument (
    id           SERIAL PRIMARY KEY,
    underlying   TEXT NOT NULL UNIQUE,
    family       TEXT NOT NULL,
    cluster_id   TEXT NOT NULL,
    display_name TEXT NOT NULL,
    -- Five families, not the four CONTEXT.md lists. The venue universe has four;
    -- 'forex' exists only among the Yahoo proxies (DXY, EUR, GBP, JPY -- ~3,000 daily
    -- bars each, Tier B, no venue listing anywhere). The constraint describes the data
    -- rather than the aspiration; those four can never gate capital regardless, because
    -- their listings carry costs_modelled = false.
    CONSTRAINT instrument_family_ck
        CHECK (family IN ('crypto', 'equity', 'commodity', 'index', 'forex'))
);

COMMENT ON COLUMN instrument.underlying IS
    'Venue-normalised asset name: BTC, XAU, NVDA. Binance XAUUSDT and Hyperliquid '
    'XYZ:GOLD share underlying XAU.';
COMMENT ON COLUMN instrument.cluster_id IS
    'Correlation group at rho >= 0.7 over 136 days. 40 distinct; crypto-complex holds 27. '
    'Standalone names use the form standalone:NVDA.';

-- ─────────────────────────────────────────────────────────────────────────────
-- listing: one underlying on one venue. 94 venue + 34 yahoo = 128 rows.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS listing (
    id             SERIAL PRIMARY KEY,
    instrument_id  INTEGER NOT NULL REFERENCES instrument(id),
    venue          TEXT NOT NULL,
    seed_symbol    TEXT,
    api_symbol     TEXT NOT NULL,
    storage_symbol TEXT NOT NULL,
    contract_type  TEXT,
    hip3_dex       TEXT,
    fee_bps        NUMERIC(8,3),
    funding_apr    NUMERIC(8,3),
    funding_sd     NUMERIC(8,3),
    is_primary     BOOLEAN NOT NULL DEFAULT FALSE,
    costs_modelled BOOLEAN NOT NULL,
    CONSTRAINT listing_venue_ck
        CHECK (venue IN ('binance', 'hyperliquid', 'yahoo')),
    -- storage_symbol is globally unique, not unique per venue. enriched_klines has
    -- primary key (symbol, interval, open_time) with data_source OUTSIDE it, so two
    -- listings sharing a storage symbol would silently overwrite each other's bars.
    -- Verified disjoint 2026-09-07: zero collisions across all 128 listings.
    CONSTRAINT listing_storage_symbol_uq UNIQUE (storage_symbol),
    -- A listing either has a full cost model or none at all. Yahoo proxies carry
    -- costs_modelled = false and null costs, which is what makes Tier B unable to
    -- gate capital by construction rather than by convention.
    CONSTRAINT listing_costs_ck CHECK (
        (costs_modelled
             AND fee_bps IS NOT NULL
             AND funding_apr IS NOT NULL
             AND funding_sd IS NOT NULL)
        OR
        (NOT costs_modelled
             AND fee_bps IS NULL
             AND funding_apr IS NULL
             AND funding_sd IS NULL)
    ),
    CONSTRAINT listing_yahoo_costs_ck
        CHECK (venue <> 'yahoo' OR costs_modelled = FALSE)
);

CREATE INDEX IF NOT EXISTS listing_instrument_idx ON listing (instrument_id);

COMMENT ON COLUMN listing.seed_symbol IS
    'The research short name: BTC, GOLD. Null for yahoo listings, which have no seed row. '
    'Differs from storage_symbol on 70 of 94 venue listings.';
COMMENT ON COLUMN listing.api_symbol IS
    'What the venue API expects: BTCUSDT for Binance, lowercase xyz:CL for Hyperliquid, '
    'GC=F for Yahoo. Differs from storage_symbol by case on all 24 Hyperliquid listings.';
COMMENT ON COLUMN listing.storage_symbol IS
    'What lands in enriched_klines.symbol and what config override keys match against: '
    'BTCUSDT, uppercase XYZ:CL, GOLD. The only one of the three that is globally unique.';

-- ─────────────────────────────────────────────────────────────────────────────
-- screener_run: one monthly screening job.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS screener_run (
    id       TEXT PRIMARY KEY,
    run_at   TIMESTAMPTZ NOT NULL,
    filters  JSONB NOT NULL,
    screened INTEGER NOT NULL,
    passed   INTEGER NOT NULL
);

-- ─────────────────────────────────────────────────────────────────────────────
-- universe_version: an immutable snapshot. Exactly one is active.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS universe_version (
    id              SERIAL PRIMARY KEY,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    screener_run_id TEXT REFERENCES screener_run(id),
    status          TEXT NOT NULL,
    notes           TEXT,
    CONSTRAINT universe_version_status_ck
        CHECK (status IN ('draft', 'active', 'retired'))
);

-- At most one active version, enforced by the database rather than by the publisher.
-- The publisher reads "the active version"; two of them is not a state it can resolve.
CREATE UNIQUE INDEX IF NOT EXISTS universe_version_one_active_uq
    ON universe_version ((status)) WHERE status = 'active';

-- ─────────────────────────────────────────────────────────────────────────────
-- universe_member: one row per (version, listing, interval). 222 rows for v1.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS universe_member (
    version_id         INTEGER NOT NULL REFERENCES universe_version(id) ON DELETE CASCADE,
    listing_id         INTEGER NOT NULL REFERENCES listing(id),
    interval           TEXT NOT NULL,
    tier               CHAR(1) NOT NULL,
    bar_count          INTEGER NOT NULL,
    first_bar_at       TIMESTAMPTZ,
    signal_count       INTEGER,
    strategy_overrides JSONB NOT NULL DEFAULT '{}'::jsonb,
    overrides_verified BOOLEAN NOT NULL DEFAULT FALSE,
    enabled            BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (version_id, listing_id, interval),
    CONSTRAINT universe_member_tier_ck CHECK (tier IN ('A', 'B', 'C')),
    CONSTRAINT universe_member_bar_count_ck CHECK (bar_count >= 0)
);

CREATE INDEX IF NOT EXISTS universe_member_version_idx
    ON universe_member (version_id) WHERE enabled;

COMMENT ON TABLE universe_member IS
    'One row per interval, never an intervals[] array: tier is a property of '
    '(listing, interval). XYZ:GOLD is Tier C at 4h with 629 bars and unusable at 1d '
    'with 106.';
COMMENT ON COLUMN universe_member.bar_count IS
    'Stored, not derived at read time. Comes from the Phase 5 coverage report, which '
    'makes the tier auditable rather than asserted and turns Tier C -> A promotion '
    'into a query.';
COMMENT ON COLUMN universe_member.overrides_verified IS
    'FALSE means strategy_overrides is carried forward without current supporting '
    'evidence. All six overrides seeded in v1 are unverified: their application.conf '
    'profit factors were computed on 1-3 signals and predate both the Phase 3 True '
    'Range fix and the Phase 6 cost model. See docs/adr/0002.';

-- ─────────────────────────────────────────────────────────────────────────────
-- active_universe: the publisher's and the frontend's read model.
-- may_gate_capital is DERIVED here and nowhere else.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW active_universe AS
SELECT
    uv.id                AS version_id,
    i.underlying,
    i.family,
    i.cluster_id,
    i.display_name,
    l.id                 AS listing_id,
    l.venue,
    l.seed_symbol,
    l.api_symbol,
    l.storage_symbol,
    l.contract_type,
    l.hip3_dex,
    l.fee_bps,
    l.funding_apr,
    l.funding_sd,
    l.is_primary,
    l.costs_modelled,
    um.interval,
    um.tier,
    um.bar_count,
    um.first_bar_at,
    um.signal_count,
    um.strategy_overrides,
    um.overrides_verified,
    um.enabled,
    (um.tier = 'A' AND l.costs_modelled) AS may_gate_capital
FROM universe_version uv
JOIN universe_member um ON um.version_id = uv.id
JOIN listing         l  ON l.id = um.listing_id
JOIN instrument      i  ON i.id = l.instrument_id
WHERE uv.status = 'active';

COMMIT;
