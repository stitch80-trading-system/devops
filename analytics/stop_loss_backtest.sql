-- =============================================================================
-- Stop-Loss Backtest Analysis
-- =============================================================================
-- Evaluates fixed % and ATR-based stop-loss strategies for BUY and SELL signals
-- independently, across all symbol/interval combinations.
--
-- Usage:
--   docker cp devops/analytics/stop_loss_backtest.sql timescaledb:/tmp/
--   docker exec timescaledb psql -U trading -d trading_data -f /tmp/stop_loss_backtest.sql
--
-- Output: comparison table with win rate, avg PnL, total PnL per strategy
-- =============================================================================

\timing on
\pset format aligned
\pset border 1

-- ---------------------------------------------------------------------------
-- 1. Base data: all candles with True Range, then ATR(14)
-- ---------------------------------------------------------------------------
WITH candles_with_tr AS (
    SELECT
        symbol,
        interval,
        open_time,
        close_time,
        open::double precision AS open,
        high::double precision AS high,
        low::double precision AS low,
        close::double precision AS close,
        signal,
        signal_type,
        rsi,
        stoch_k,
        -- True Range (needs previous close via LAG)
        GREATEST(
            high::double precision - low::double precision,
            ABS(high::double precision - LAG(close::double precision) OVER w),
            ABS(low::double precision - LAG(close::double precision) OVER w)
        ) AS tr,
        ROW_NUMBER() OVER w AS rn
    FROM enriched_klines
    WHERE interval IN ('1h', '4h')
    WINDOW w AS (PARTITION BY symbol, interval ORDER BY open_time)
),

-- ATR(14) = 14-bar simple moving average of TR
base_data AS (
    SELECT
        *,
        AVG(tr) OVER (
            PARTITION BY symbol, interval
            ORDER BY open_time
            ROWS BETWEEN 13 PRECEDING AND CURRENT ROW
        ) AS atr_14
    FROM candles_with_tr
),

-- ---------------------------------------------------------------------------
-- 2. Signals with entry price, ATR, and holding period
-- ---------------------------------------------------------------------------
signals AS (
    SELECT
        symbol,
        interval,
        open_time AS signal_time,
        close AS entry_price,
        signal,
        signal_type,
        rsi,
        stoch_k,
        atr_14,
        atr_14 / NULLIF(close, 0) * 100 AS atr_pct,
        rn,
        -- Holding period: 10 bars for 1h, 5 bars for 4h
        CASE WHEN interval = '1h' THEN 10 ELSE 5 END AS hold_bars
    FROM base_data
    WHERE signal IS NOT NULL
      AND atr_14 IS NOT NULL
      AND rn > 14  -- skip warmup
),

-- ---------------------------------------------------------------------------
-- 3. Forward bars: for each signal, get the next N bars with high/low/close
-- ---------------------------------------------------------------------------
forward_bars AS (
    SELECT
        s.symbol,
        s.interval,
        s.signal_time,
        s.entry_price,
        s.signal,
        s.signal_type,
        s.atr_14,
        s.atr_pct,
        s.hold_bars,
        b.open_time AS bar_time,
        b.high,
        b.low,
        b.close AS bar_close,
        b.rn - s.rn AS bars_after
    FROM signals s
    JOIN base_data b ON b.symbol = s.symbol
                    AND b.interval = s.interval
                    AND b.rn > s.rn
                    AND b.rn <= s.rn + s.hold_bars
),

-- ---------------------------------------------------------------------------
-- 4. SL strategies: generate all combinations
-- ---------------------------------------------------------------------------
sl_levels AS (
    -- No SL (baseline)
    SELECT 'none' AS sl_type, 0.0 AS sl_param, 0.0 AS sl_label
    UNION ALL
    -- Fixed percentage
    SELECT 'fixed_pct', v, v
    FROM (VALUES (0.5),(1.0),(1.5),(2.0),(2.5),(3.0),(4.0),(5.0)) AS t(v)
    UNION ALL
    -- ATR multiplier
    SELECT 'atr_mult', v, v
    FROM (VALUES (0.5),(1.0),(1.5),(2.0),(2.5),(3.0)) AS t(v)
),

-- ---------------------------------------------------------------------------
-- 5. For each signal × SL level, find the first bar where SL is hit
-- ---------------------------------------------------------------------------
sl_hits AS (
    SELECT
        fb.symbol,
        fb.interval,
        fb.signal_time,
        fb.entry_price,
        fb.signal,
        fb.signal_type,
        fb.atr_14,
        fb.atr_pct,
        fb.hold_bars,
        sl.sl_type,
        sl.sl_param,
        sl.sl_label,
        -- Compute SL price
        CASE
            WHEN sl.sl_type = 'none' THEN NULL
            WHEN sl.sl_type = 'fixed_pct' AND fb.signal = 'BUY'  THEN fb.entry_price * (1 - sl.sl_param / 100.0)
            WHEN sl.sl_type = 'fixed_pct' AND fb.signal = 'SELL' THEN fb.entry_price * (1 + sl.sl_param / 100.0)
            WHEN sl.sl_type = 'atr_mult'  AND fb.signal = 'BUY'  THEN fb.entry_price - sl.sl_param * fb.atr_14
            WHEN sl.sl_type = 'atr_mult'  AND fb.signal = 'SELL' THEN fb.entry_price + sl.sl_param * fb.atr_14
        END AS sl_price,
        fb.bars_after,
        fb.high,
        fb.low,
        fb.bar_close,
        -- Was SL hit on this bar?
        CASE
            WHEN sl.sl_type = 'none' THEN FALSE
            WHEN fb.signal = 'BUY'  AND fb.low  <= fb.entry_price * (1 - CASE WHEN sl.sl_type = 'fixed_pct' THEN sl.sl_param / 100.0 ELSE 0 END)
                                                                        - CASE WHEN sl.sl_type = 'atr_mult' THEN sl.sl_param * fb.atr_14 ELSE 0 END
                THEN TRUE
            WHEN fb.signal = 'SELL' AND fb.high >= fb.entry_price * (1 + CASE WHEN sl.sl_type = 'fixed_pct' THEN sl.sl_param / 100.0 ELSE 0 END)
                                                                        + CASE WHEN sl.sl_type = 'atr_mult' THEN sl.sl_param * fb.atr_14 ELSE 0 END
                THEN TRUE
            ELSE FALSE
        END AS sl_triggered
    FROM forward_bars fb
    CROSS JOIN sl_levels sl
),

-- First SL hit bar per signal × strategy
first_sl_hit AS (
    SELECT DISTINCT ON (symbol, interval, signal_time, signal, sl_type, sl_param)
        symbol, interval, signal_time, entry_price, signal, signal_type,
        atr_14, atr_pct, hold_bars, sl_type, sl_param, sl_label, sl_price,
        bars_after AS sl_hit_bar
    FROM sl_hits
    WHERE sl_triggered = TRUE
    ORDER BY symbol, interval, signal_time, signal, sl_type, sl_param, bars_after
),

-- Exit bar close (the last bar in the hold window)
exit_bars AS (
    SELECT DISTINCT ON (symbol, interval, signal_time, signal)
        symbol, interval, signal_time, signal,
        bar_close AS exit_close
    FROM forward_bars
    WHERE bars_after = hold_bars
    ORDER BY symbol, interval, signal_time, signal
),

-- ---------------------------------------------------------------------------
-- 6. Combine: for each signal × strategy, compute PnL
-- ---------------------------------------------------------------------------
trades AS (
    SELECT
        s.symbol,
        s.interval,
        s.signal_time,
        s.entry_price,
        s.signal,
        s.signal_type,
        s.atr_14,
        s.atr_pct,
        s.hold_bars,
        sl.sl_type,
        sl.sl_param,
        sl.sl_label,
        fh.sl_hit_bar,
        fh.sl_price,
        e.exit_close,
        -- Was this trade stopped out?
        CASE WHEN fh.sl_hit_bar IS NOT NULL THEN TRUE ELSE FALSE END AS stopped_out,
        -- Actual exit price
        CASE
            WHEN fh.sl_hit_bar IS NOT NULL THEN fh.sl_price  -- exited at SL
            ELSE e.exit_close                                  -- held to end
        END AS actual_exit,
        -- PnL calculation
        CASE
            WHEN s.signal = 'BUY' THEN
                (CASE WHEN fh.sl_hit_bar IS NOT NULL THEN fh.sl_price ELSE e.exit_close END - s.entry_price) / s.entry_price * 100
            WHEN s.signal = 'SELL' THEN
                (s.entry_price - CASE WHEN fh.sl_hit_bar IS NOT NULL THEN fh.sl_price ELSE e.exit_close END) / s.entry_price * 100
        END AS pnl_pct,
        -- Would this have been a winner WITHOUT any SL? (for "winners killed" metric)
        CASE
            WHEN s.signal = 'BUY'  AND e.exit_close > s.entry_price THEN TRUE
            WHEN s.signal = 'SELL' AND e.exit_close < s.entry_price THEN TRUE
            ELSE FALSE
        END AS would_have_won
    FROM signals s
    CROSS JOIN sl_levels sl
    LEFT JOIN first_sl_hit fh ON fh.symbol = s.symbol
                              AND fh.interval = s.interval
                              AND fh.signal_time = s.signal_time
                              AND fh.signal = s.signal
                              AND fh.sl_type = sl.sl_type
                              AND fh.sl_param = sl.sl_param
    LEFT JOIN exit_bars e ON e.symbol = s.symbol
                          AND e.interval = s.interval
                          AND e.signal_time = s.signal_time
                          AND e.signal = s.signal
    WHERE e.exit_close IS NOT NULL  -- skip signals too close to end of data
),

-- ---------------------------------------------------------------------------
-- 7. Baseline PnL (no SL) for computing vs_baseline
-- ---------------------------------------------------------------------------
baseline AS (
    SELECT
        symbol, interval, signal,
        SUM(pnl_pct) AS baseline_total_pnl,
        AVG(pnl_pct) AS baseline_avg_pnl,
        COUNT(*) AS baseline_count,
        ROUND(100.0 * SUM(CASE WHEN pnl_pct > 0 THEN 1 ELSE 0 END)::numeric / COUNT(*), 1) AS baseline_wr
    FROM trades
    WHERE sl_type = 'none'
    GROUP BY symbol, interval, signal
),

-- ---------------------------------------------------------------------------
-- 8. Aggregate metrics per strategy
-- ---------------------------------------------------------------------------
metrics AS (
    SELECT
        t.symbol,
        t.interval,
        t.signal,
        t.sl_type,
        t.sl_param,
        t.sl_label,
        COUNT(*) AS total_signals,
        SUM(CASE WHEN t.stopped_out THEN 1 ELSE 0 END) AS stopped_out,
        SUM(CASE WHEN t.stopped_out AND t.would_have_won THEN 1 ELSE 0 END) AS winners_killed,
        ROUND(100.0 * SUM(CASE WHEN t.pnl_pct > 0 THEN 1 ELSE 0 END)::numeric / COUNT(*), 1) AS win_rate,
        ROUND(AVG(t.pnl_pct)::numeric, 3) AS avg_pnl,
        ROUND(SUM(t.pnl_pct)::numeric, 1) AS total_pnl,
        ROUND(AVG(CASE WHEN t.pnl_pct > 0 THEN t.pnl_pct END)::numeric, 3) AS avg_win,
        ROUND(AVG(CASE WHEN t.pnl_pct <= 0 THEN t.pnl_pct END)::numeric, 3) AS avg_loss
    FROM trades t
    GROUP BY t.symbol, t.interval, t.signal, t.sl_type, t.sl_param, t.sl_label
)

-- ---------------------------------------------------------------------------
-- 9. Final output: comparison table
-- ---------------------------------------------------------------------------
SELECT
    m.symbol,
    m.interval AS tf,
    m.signal AS dir,
    CASE
        WHEN m.sl_type = 'none'      THEN 'BASELINE'
        WHEN m.sl_type = 'fixed_pct' THEN 'Fixed ' || m.sl_label || '%'
        WHEN m.sl_type = 'atr_mult'  THEN m.sl_label || 'x ATR'
    END AS strategy,
    m.total_signals AS "N",
    m.stopped_out AS "stopped",
    m.winners_killed AS "W_killed",
    m.win_rate AS "WR%",
    m.avg_pnl AS "avg_PnL%",
    m.total_pnl AS "tot_PnL%",
    m.avg_win AS "avg_win%",
    m.avg_loss AS "avg_loss%",
    ROUND((m.total_pnl - b.baseline_total_pnl)::numeric, 1) AS "vs_base"
FROM metrics m
JOIN baseline b ON b.symbol = m.symbol
              AND b.interval = m.interval
              AND b.signal = m.signal
ORDER BY
    m.symbol,
    m.interval,
    m.signal,
    CASE m.sl_type WHEN 'none' THEN 0 WHEN 'fixed_pct' THEN 1 WHEN 'atr_mult' THEN 2 END,
    m.sl_param;
