-- 007-backtest-results.sql
--
-- Phase 7's results tables. See docs/plans/2026-09-08-phase7-universe-backtest-design.md.
--
-- Two deliverables live here. backtest_result is the full swept matrix -- every
-- instrument against every combination of exit variant, stop strategy, regime filter
-- and entry-trigger subset, sliced by evaluation window. instrument_best_config is the
-- selection made from it, at six granularities, each carrying its own out-of-sample
-- evidence.
--
-- Additive and idempotent: safe to apply by hand to a running stack. Init scripts
-- 001-005 run only on an empty volume, and the volume holds Phase 5's 640,826 rows --
-- so this is applied manually, exactly as 006 was.

BEGIN;

-- ─────────────────────────────────────────────────────────────────────────────
-- backtest_run: one row per sweep. Everything else cascades from it, so a bad
-- sweep is deleted with one statement rather than left to be filtered around.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS backtest_run (
    id                  SERIAL PRIMARY KEY,
    run_uid             TEXT NOT NULL UNIQUE,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at         TIMESTAMPTZ,
    git_sha             TEXT,
    universe_version_id INTEGER REFERENCES universe_version(id),
    -- 'csv' | 'postgres'. Phase 4 handoff §7: without REGISTRY_DSN exported a run
    -- silently reads the seed CSV, and before this field existed those numbers were
    -- indistinguishable from registry-backed ones.
    registry_store      TEXT NOT NULL CHECK (registry_store IN ('csv', 'postgres')),
    split_date          DATE,
    notes               TEXT
);

-- ─────────────────────────────────────────────────────────────────────────────
-- backtest_result: the swept matrix.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS backtest_result (
    id               BIGSERIAL PRIMARY KEY,
    run_id           INTEGER NOT NULL REFERENCES backtest_run(id) ON DELETE CASCADE,
    symbol           TEXT NOT NULL,
    "interval"       TEXT NOT NULL,

    -- ── dimensions ──
    variant          TEXT NOT NULL,          -- V1-SL .. V6-MBE1R
    stop_strategy    TEXT NOT NULL,          -- ATR_OFFSET | RECENT_SWING | RIBBON_OFFSET
    filter_mode      TEXT NOT NULL,          -- NONE | ADX | ATR
    filter_threshold DOUBLE PRECISION,       -- ADX threshold; NULL for NONE and ATR
    -- Canonical sorted subset of the four entry toggles, e.g. 'E,M,R' (the shipped
    -- default). Sorted so that {R,M,E} and {E,R,M} cannot become two different rows.
    entry_toggles    TEXT NOT NULL,
    eval_window      TEXT NOT NULL CHECK (eval_window IN ('train', 'test', 'full')),
    -- NULL is the aggregate over all types. A non-NULL value attributes this cell to
    -- one signal type WITHIN that run -- which is a different question from running a
    -- subset that contains only that type, because the trigger chain returns on first
    -- match and disabling an earlier trigger re-labels bars rather than removing them.
    signal_type      TEXT,

    -- ── provenance ──
    tier             CHAR(1) NOT NULL,
    data_source      TEXT NOT NULL,          -- 'venue' | 'proxy'
    -- The registry's own field: tier='A' AND costs_modelled. Carries NO interval
    -- condition, so it is true for 79 rows at 4h.
    may_gate_capital BOOLEAN NOT NULL,
    -- Phase 7's stricter rule: may_gate_capital AND interval='1d'. Distinct from the
    -- column above precisely so the divergence stays visible instead of being quietly
    -- reconciled -- mirroring may_gate_capital would silently admit every 4h row.
    capital_eligible BOOLEAN NOT NULL,
    -- 'engine' (this row came from its own replay) | 'python-posthoc' (filtered in
    -- Python, a lower bound on signal count -- see the design's Stage C).
    filter_fidelity  TEXT NOT NULL CHECK (filter_fidelity IN ('engine', 'python-posthoc')),
    costs_modelled   BOOLEAN NOT NULL,

    -- ── results ──
    -- compute_stats counts trades; a filter's or a toggle's effect shows up in the
    -- signal count first, so it is stored alongside rather than derived from metrics.
    signals          INTEGER NOT NULL,
    -- compute_stats()'s own return dict, verbatim. Stored whole so the schema cannot
    -- drift from what the analyzer computes.
    metrics          JSONB NOT NULL
);

-- COALESCE in the uniqueness rule rather than sentinel values in the columns: NULL
-- filter_threshold means "this filter has no threshold" and NULL signal_type means
-- "aggregate", and both readings are worth keeping in the data.
CREATE UNIQUE INDEX IF NOT EXISTS backtest_result_cell_uq ON backtest_result (
    run_id, symbol, "interval", variant, stop_strategy, filter_mode,
    (COALESCE(filter_threshold, -1.0)), entry_toggles, eval_window,
    (COALESCE(signal_type, '*'))
);

CREATE INDEX IF NOT EXISTS backtest_result_symbol_idx
    ON backtest_result (run_id, symbol, "interval");
CREATE INDEX IF NOT EXISTS backtest_result_eligible_idx
    ON backtest_result (run_id, capital_eligible, eval_window)
    WHERE signal_type IS NULL;

-- ─────────────────────────────────────────────────────────────────────────────
-- instrument_best_config: the selection, at six granularities.
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS instrument_best_config (
    id                  BIGSERIAL PRIMARY KEY,
    run_id              INTEGER NOT NULL REFERENCES backtest_run(id) ON DELETE CASCADE,
    -- L0 shipped baseline · L1 global · L2 per interval · L3 per family
    -- L4 per cluster · L5 per instrument
    granularity_level   TEXT NOT NULL CHECK (granularity_level IN ('L0','L1','L2','L3','L4','L5')),
    -- '*' at L0/L1, '1d' at L2, 'crypto' at L3, the cluster id at L4,
    -- 'SYMBOL:interval' at L5.
    scope_key           TEXT NOT NULL,
    symbol              TEXT,                -- non-NULL only at L5
    "interval"          TEXT,

    -- ── the winning configuration ──
    variant             TEXT NOT NULL,
    stop_strategy       TEXT NOT NULL,
    filter_mode         TEXT NOT NULL,
    filter_threshold    DOUBLE PRECISION,
    entry_toggles       TEXT NOT NULL,

    -- ── the evidence ──
    train_signals       INTEGER NOT NULL,
    train_trades        INTEGER NOT NULL,
    train_profit_factor DOUBLE PRECISION,
    train_return_pct    DOUBLE PRECISION,
    test_signals        INTEGER NOT NULL,
    test_trades         INTEGER NOT NULL,
    test_profit_factor  DOUBLE PRECISION,
    test_return_pct     DOUBLE PRECISION,
    train_test_gap      DOUBLE PRECISION,
    -- Recorded deliberately: a reader must be able to see that a row is the best of
    -- 270, which is what makes the holdout necessary rather than pedantic.
    -- NOT MEANINGFUL FOR L0: L0 is SHIPPED_CONFIG, a constant used as-is and
    -- never selected from any candidate set (see selection.py's module
    -- docstring, and run_selection.py's build_evidence_rows). L0's row here
    -- carries the same count as L1's scope '*' guard-survivor count -- the
    -- pool L1 was actually chosen from, not L0. Read this column as "best of
    -- N" for L1-L5 only; for L0 it answers a question nobody asked, and a UI
    -- built on this table should not display it next to L0 the same way it
    -- does for L1-L5. (The live L0 row still reads 3621, unchanged: this
    -- column is NOT NULL, so nulling it out would need a schema change, not
    -- a data fix -- this comment is the mitigation.)
    candidates_considered INTEGER NOT NULL,

    -- ── the gate ──
    -- Set true ONLY where the config cleared the gate out-of-sample. Defaults false so
    -- that forgetting to set it fails closed. The registry's universe_member column of
    -- the same name is what the engine ultimately reads.
    overrides_verified  BOOLEAN NOT NULL DEFAULT false,
    published_at        TIMESTAMPTZ,

    UNIQUE (run_id, granularity_level, scope_key)
);

COMMIT;
