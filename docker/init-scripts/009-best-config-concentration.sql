-- 009-best-config-concentration.sql
--
-- instrument_best_config records how much of each pooled result one series
-- carries. *_series_count (008) measures breadth only. Additive and idempotent,
-- like 008: safe to apply by hand to a running stack and to re-apply.

BEGIN;

ALTER TABLE instrument_best_config
    ADD COLUMN IF NOT EXISTS train_top_series           TEXT,
    ADD COLUMN IF NOT EXISTS train_top_series_share     DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS train_ex_top_profit_factor DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS test_top_series            TEXT,
    ADD COLUMN IF NOT EXISTS test_top_series_share      DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS test_ex_top_profit_factor  DOUBLE PRECISION;

COMMENT ON COLUMN instrument_best_config.train_top_series IS
    'The ''symbol:interval'' series with the largest share of pooled gross profit on the '
    'train window, the one guard 7 in selection.py acts on. NULL when the pool has no '
    'winning trade, and for rows written before this column existed.';
COMMENT ON COLUMN instrument_best_config.train_top_series_share IS
    'train_top_series'' share (0..1) of pooled gross PROFIT, not of the edge. Train is the '
    'window guard 7 acts on. NULL whenever train_top_series is.';
COMMENT ON COLUMN instrument_best_config.train_ex_top_profit_factor IS
    'Pooled train PF with train_top_series removed. NULL when train_top_series is, when only one series is pooled or '
    'the remainder has no losing trade (tell apart by train_series_count), and for rows '
    'written before this column existed.';
COMMENT ON COLUMN instrument_best_config.test_top_series IS
    'The ''symbol:interval'' series with the largest share of pooled gross profit on the '
    'test window. Report-only. NULL when the pool is empty or has no winning trade, and '
    'for rows written before this column existed.';
COMMENT ON COLUMN instrument_best_config.test_top_series_share IS
    'test_top_series'' share (0..1) of pooled gross PROFIT, not of the edge. Report-only. '
    'NULL whenever test_top_series is.';
COMMENT ON COLUMN instrument_best_config.test_ex_top_profit_factor IS
    'Pooled test PF with test_top_series removed. NULL when test_top_series is, when only one series is pooled or '
    'the remainder has no losing trade (tell apart by test_series_count), and for rows '
    'written before this column existed. Report-only.';
COMMENT ON COLUMN instrument_best_config.overrides_verified IS
    'True only when test_profit_factor >= 1.5 AND there are at least 20 independent test '
    'trades: per underlying the largest count among its pooled series, summed over '
    'underlyings.';

COMMIT;
