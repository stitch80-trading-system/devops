-- 008-best-config-series-count.sql
--
-- instrument_best_config gains train_series_count and test_series_count.
--
-- L0's train PF of 1.763 pools 27 series over 1173 trades. L1's train PF of 5.887
-- pools 9 series over 211 trades. Side by side in one table -- the only place a
-- reader ever sees these figures together -- they read as comparable portfolios.
-- They are not: a winner backed by 27 series is far better evidenced than one
-- backed by 9, and an L5 winner (always exactly 1 series -- see selection.py's
-- select_best docstring, TIE-BREAK CASCADE section) is not evidenced across
-- series at all. select_best already computes this figure (the series_count
-- field on every L1-L5 winner) and run_selection.py's own evidence_for already
-- computes the train-side equivalent for L0 via contributors_for (select_best
-- never runs for L0); neither had a column to land in, so both were discarded
-- before this migration. This field measures BREADTH, not concentration: it
-- counts how many series were pooled, not how much of the pooled gross
-- profit any single one of them accounts for. L1's train_series_count is 9,
-- and that same pooled figure is 78% one series (DOGEUSDT -- see the Phase 7
-- outcome handoff, section 4); this column shows the 9 and says nothing
-- about the 78%. Seeing concentration still means going back to
-- backtest_result and computing each contributing series' share of pooled
-- gross_profit by hand -- that figure has no column anywhere in this table
-- (see ema_wave/selection.py's _pool docstring for where one would go, what
-- it would catch, and the measured instances it would have caught).
--
-- Additive and idempotent: ADD COLUMN IF NOT EXISTS, safe to apply by hand to a
-- running stack and safe to re-apply. Mirrors 007's own header. Nullable, no
-- default: instrument_best_config already holds rows written before this
-- column existed (this is applied to a running stack, same as 006/007), and a
-- 0 default would misleadingly read as "zero series contributed" rather than
-- "not recorded, this row predates this column". run_selection.py itself never
-- writes NULL here -- every row it inserts states both counts explicitly (see
-- evidence_for's own docstring) -- so NULL in this column can only mean a row
-- from before this migration was applied.

BEGIN;

ALTER TABLE instrument_best_config
    ADD COLUMN IF NOT EXISTS train_series_count INTEGER,
    ADD COLUMN IF NOT EXISTS test_series_count  INTEGER;

COMMENT ON COLUMN instrument_best_config.train_series_count IS
    'How many distinct symbol:interval series were pooled into train_profit_factor '
    '-- e.g. L0''s 27 vs L1''s 9, even though both surface as a single PF number on '
    'the same scale. Always 1 at L5 (one scope is one series). NULL only for a row '
    'written before this column existed; run_selection.py always states it explicitly.';
COMMENT ON COLUMN instrument_best_config.test_series_count IS
    'The same count on the test-window side: how many of train_series_count''s series '
    'also had a matching test-window row with usable metrics. Can be less than '
    'train_series_count (a series can clear min_trades on the longer train window '
    'while having too few, or zero, signals in the shorter test window) but never more.';

COMMIT;
