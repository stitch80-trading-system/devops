-- TimescaleDB schema for enriched kline data
-- This script runs automatically on first container startup

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Main enriched klines table
CREATE TABLE IF NOT EXISTS enriched_klines (
    symbol              TEXT            NOT NULL,
    interval            TEXT            NOT NULL,
    open_time           TIMESTAMPTZ     NOT NULL,
    close_time          TIMESTAMPTZ     NOT NULL,
    open                NUMERIC         NOT NULL,
    high                NUMERIC         NOT NULL,
    low                 NUMERIC         NOT NULL,
    close               NUMERIC         NOT NULL,
    base_volume         NUMERIC,
    quote_volume        NUMERIC,
    number_of_trades    BIGINT,

    -- Indicators
    rsi                 DOUBLE PRECISION,
    stoch_k             DOUBLE PRECISION,
    stoch_d             DOUBLE PRECISION,
    ao                  DOUBLE PRECISION,
    ema_20              DOUBLE PRECISION,
    ema_50              DOUBLE PRECISION,
    atr                 DOUBLE PRECISION,

    -- Signals
    signal              TEXT,           -- 'BUY', 'SELL', or NULL
    signal_type         TEXT,           -- 'DIVERGENCE', 'MOMENTUM', 'HIDDEN_DIVERGENCE'

    -- Stop-loss parameters (populated only on signal candles)
    sl_strategy         TEXT,           -- 'NONE', 'FIXED_PCT', 'ATR', 'TIME_DECAY'
    sl_pct              DOUBLE PRECISION,  -- SL distance as %
    sl_price            DOUBLE PRECISION,  -- initial SL price level

    -- Take-profit target levels (populated only on signal candles)
    tp1_price           DOUBLE PRECISION,  -- conservative target (1:1 R:R)
    tp2_price           DOUBLE PRECISION,  -- standard target (2× ATR)
    tp3_price           DOUBLE PRECISION,  -- extended target (3:1 R:R)

    -- Divergence flags
    bullish_divergence          BOOLEAN DEFAULT FALSE,
    bearish_divergence          BOOLEAN DEFAULT FALSE,
    hidden_bullish_divergence   BOOLEAN DEFAULT FALSE,
    hidden_bearish_divergence   BOOLEAN DEFAULT FALSE,

    -- Metadata
    processing_time     TIMESTAMPTZ     NOT NULL,

    PRIMARY KEY (symbol, interval, open_time)
);

-- Convert to TimescaleDB hypertable (time-partitioned by open_time)
SELECT create_hypertable(
    'enriched_klines',
    'open_time',
    if_not_exists => TRUE,
    migrate_data  => TRUE
);

-- Index for Grafana time-series queries (symbol + interval filtered, ordered by time)
CREATE INDEX IF NOT EXISTS idx_enriched_symbol_interval_time
    ON enriched_klines (symbol, interval, open_time DESC);

-- Index for signal queries (Grafana annotations)
CREATE INDEX IF NOT EXISTS idx_enriched_signals
    ON enriched_klines (symbol, interval, open_time DESC)
    WHERE signal IS NOT NULL;

-- Index for divergence queries
CREATE INDEX IF NOT EXISTS idx_enriched_divergences
    ON enriched_klines (symbol, interval, open_time DESC)
    WHERE bullish_divergence = TRUE
       OR bearish_divergence = TRUE
       OR hidden_bullish_divergence = TRUE
       OR hidden_bearish_divergence = TRUE;

-- Enable compression on chunks older than 7 days
ALTER TABLE enriched_klines SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol, interval',
    timescaledb.compress_orderby = 'open_time DESC'
);

SELECT add_compression_policy('enriched_klines', INTERVAL '7 days', if_not_exists => TRUE);

-- ============================================================================
-- Backtest enriched klines table (identical schema, separate storage)
-- ============================================================================

CREATE TABLE IF NOT EXISTS enriched_klines_backtest (
    symbol              TEXT            NOT NULL,
    interval            TEXT            NOT NULL,
    open_time           TIMESTAMPTZ     NOT NULL,
    close_time          TIMESTAMPTZ     NOT NULL,
    open                NUMERIC         NOT NULL,
    high                NUMERIC         NOT NULL,
    low                 NUMERIC         NOT NULL,
    close               NUMERIC         NOT NULL,
    base_volume         NUMERIC,
    quote_volume        NUMERIC,
    number_of_trades    BIGINT,

    -- Indicators
    rsi                 DOUBLE PRECISION,
    stoch_k             DOUBLE PRECISION,
    stoch_d             DOUBLE PRECISION,
    ao                  DOUBLE PRECISION,
    ema_20              DOUBLE PRECISION,
    ema_50              DOUBLE PRECISION,
    atr                 DOUBLE PRECISION,

    -- Signals
    signal              TEXT,           -- 'BUY', 'SELL', or NULL
    signal_type         TEXT,           -- 'DIVERGENCE', 'MOMENTUM', 'HIDDEN_DIVERGENCE'

    -- Stop-loss parameters (populated only on signal candles)
    sl_strategy         TEXT,           -- 'NONE', 'FIXED_PCT', 'ATR', 'TIME_DECAY'
    sl_pct              DOUBLE PRECISION,  -- SL distance as %
    sl_price            DOUBLE PRECISION,  -- initial SL price level

    -- Take-profit target levels (populated only on signal candles)
    tp1_price           DOUBLE PRECISION,  -- conservative target (1:1 R:R)
    tp2_price           DOUBLE PRECISION,  -- standard target (2x ATR)
    tp3_price           DOUBLE PRECISION,  -- extended target (3:1 R:R)

    -- Divergence flags
    bullish_divergence          BOOLEAN DEFAULT FALSE,
    bearish_divergence          BOOLEAN DEFAULT FALSE,
    hidden_bullish_divergence   BOOLEAN DEFAULT FALSE,
    hidden_bearish_divergence   BOOLEAN DEFAULT FALSE,

    -- Metadata
    processing_time     TIMESTAMPTZ     NOT NULL,

    PRIMARY KEY (symbol, interval, open_time)
);

-- Convert to TimescaleDB hypertable (time-partitioned by open_time)
SELECT create_hypertable(
    'enriched_klines_backtest',
    'open_time',
    if_not_exists => TRUE,
    migrate_data  => TRUE
);

-- Index for Grafana time-series queries (symbol + interval filtered, ordered by time)
CREATE INDEX IF NOT EXISTS idx_backtest_symbol_interval_time
    ON enriched_klines_backtest (symbol, interval, open_time DESC);

-- Index for signal queries (Grafana annotations)
CREATE INDEX IF NOT EXISTS idx_backtest_signals
    ON enriched_klines_backtest (symbol, interval, open_time DESC)
    WHERE signal IS NOT NULL;

-- Index for divergence queries
CREATE INDEX IF NOT EXISTS idx_backtest_divergences
    ON enriched_klines_backtest (symbol, interval, open_time DESC)
    WHERE bullish_divergence = TRUE
       OR bearish_divergence = TRUE
       OR hidden_bullish_divergence = TRUE
       OR hidden_bearish_divergence = TRUE;

-- Enable compression on chunks older than 7 days
ALTER TABLE enriched_klines_backtest SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'symbol, interval',
    timescaledb.compress_orderby = 'open_time DESC'
);

SELECT add_compression_policy('enriched_klines_backtest', INTERVAL '7 days', if_not_exists => TRUE);
