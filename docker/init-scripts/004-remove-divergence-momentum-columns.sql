-- Removes the Divergence+Momentum strategy's columns now that the strategy has been
-- removed from trading-data-processing-core. The original columns are declared in
-- 001-schema.sql, left untouched there as history — this migration only drops them.
-- atr, adx, all ew_* (EMA Wave) columns, and all OHLCV columns are untouched.

-- ============================================================================
-- enriched_klines (real-time)
-- ============================================================================

-- These partial indexes predicate on columns being dropped below; PostgreSQL drops
-- an index automatically when a column it depends on is dropped, but they are named
-- here explicitly so the drop is visible rather than implicit.
DROP INDEX IF EXISTS idx_enriched_signals;
DROP INDEX IF EXISTS idx_enriched_divergences;

-- Indicators
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS rsi;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS stoch_k;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS stoch_d;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS ao;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS ema_20;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS ema_50;

-- Signals
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS signal;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS signal_type;

-- Stop-loss parameters
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS sl_strategy;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS sl_pct;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS sl_price;

-- Take-profit target levels
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS tp1_price;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS tp2_price;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS tp3_price;

-- Divergence flags
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS bullish_divergence;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS bearish_divergence;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS hidden_bullish_divergence;
ALTER TABLE enriched_klines DROP COLUMN IF EXISTS hidden_bearish_divergence;

-- ============================================================================
-- enriched_klines_backtest
-- ============================================================================

DROP INDEX IF EXISTS idx_backtest_signals;
DROP INDEX IF EXISTS idx_backtest_divergences;

-- Indicators
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS rsi;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS stoch_k;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS stoch_d;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS ao;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS ema_20;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS ema_50;

-- Signals
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS signal;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS signal_type;

-- Stop-loss parameters
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS sl_strategy;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS sl_pct;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS sl_price;

-- Take-profit target levels
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS tp1_price;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS tp2_price;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS tp3_price;

-- Divergence flags
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS bullish_divergence;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS bearish_divergence;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS hidden_bullish_divergence;
ALTER TABLE enriched_klines_backtest DROP COLUMN IF EXISTS hidden_bearish_divergence;
