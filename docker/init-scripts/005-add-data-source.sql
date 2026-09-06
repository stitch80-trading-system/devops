-- Adds the data_source column that enforces the three-tier evidence model
-- (docs/plans/2026-09-02-universe-scale-up-plan.md §4): every enriched row is labelled with
-- where its underlying candle came from, so proxy data can never be mistaken for venue data.
--
-- Value set: 'venue' | 'proxy' | 'unknown'
--   venue   - a real venue API (Binance, Hyperliquid) ingested the bar. Tier A: may gate capital.
--   proxy   - Yahoo daily proxy data. Tier B: may NEVER gate capital.
--   unknown - not labelled at ingestion (e.g. the realtime path, which does not yet set
--             dataSource). Fails safe: treated as NOT Tier A, same as proxy, until proven
--             otherwise. A row must never be 'venue' unless a real venue API produced it.
--
-- The value is set at ingestion by the producer/loader and carried unchanged through the
-- engine (trading-data-processing-core) into this column — never derived here or anywhere
-- downstream from the symbol or topic name.
--
-- Not part of the primary key: current symbol conventions already keep sources distinct
-- (e.g. NVDAUSDT vs XYZ:NVDA vs NVDA), so this column is descriptive metadata, not identity.

-- ============================================================================
-- enriched_klines (real-time)
-- ============================================================================

ALTER TABLE enriched_klines ADD COLUMN IF NOT EXISTS data_source TEXT;

-- ============================================================================
-- enriched_klines_backtest
-- ============================================================================

ALTER TABLE enriched_klines_backtest ADD COLUMN IF NOT EXISTS data_source TEXT;
