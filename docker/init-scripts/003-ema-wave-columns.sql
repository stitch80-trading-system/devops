-- EMA Wave strategy columns for enriched klines tables
-- Adds EMA Wave indicators, signal fields, and indexes

-- ============================================================================
-- enriched_klines (real-time)
-- ============================================================================

-- EMA Wave indicators
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ema_34_high     DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ema_34_close    DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ema_34_low      DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ema_8           DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ema_21          DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS adx             DOUBLE PRECISION;

-- EMA Wave signals
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_signal       TEXT;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_signal_type  TEXT;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_strategy  TEXT;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_pct       DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_price     DOUBLE PRECISION;

-- What each EMA Wave SL strategy would independently place (multi-strategy backtest prep)
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_atr_price    DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_atr_pct      DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_swing_price  DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_swing_pct    DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_ribbon_price DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_sl_ribbon_pct   DOUBLE PRECISION;

ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_tp1_price    DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_tp2_price    DOUBLE PRECISION;
ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS ew_tp3_price    DOUBLE PRECISION;

-- Index for EMA Wave signal queries (Grafana annotations)
CREATE INDEX IF NOT EXISTS idx_enriched_ew_signals
    ON enriched_klines (symbol, interval, open_time DESC)
    WHERE ew_signal IS NOT NULL;

-- ============================================================================
-- enriched_klines_backtest
-- ============================================================================

-- EMA Wave indicators
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ema_34_high     DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ema_34_close    DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ema_34_low      DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ema_8           DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ema_21          DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS adx             DOUBLE PRECISION;

-- EMA Wave signals
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_signal       TEXT;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_signal_type  TEXT;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_strategy  TEXT;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_pct       DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_price     DOUBLE PRECISION;

-- What each EMA Wave SL strategy would independently place (multi-strategy backtest prep)
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_atr_price    DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_atr_pct      DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_swing_price  DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_swing_pct    DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_ribbon_price DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_sl_ribbon_pct   DOUBLE PRECISION;

ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_tp1_price    DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_tp2_price    DOUBLE PRECISION;
ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS ew_tp3_price    DOUBLE PRECISION;

-- Index for EMA Wave signal queries (Grafana annotations)
CREATE INDEX IF NOT EXISTS idx_backtest_ew_signals
    ON enriched_klines_backtest (symbol, interval, open_time DESC)
    WHERE ew_signal IS NOT NULL;
