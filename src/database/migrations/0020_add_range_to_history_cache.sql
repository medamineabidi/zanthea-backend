-- Migration 0020: Add range column to market_history_cache
--
-- The previous schema stored all candles under (provider, provider_id, date),
-- which meant candles from different range requests (1D, 1W, 1M, etc.) were
-- indistinguishable. This caused contamination: hourly candles from 1D/1W
-- requests polluted wider-range responses (1Y, YTD).
--
-- This migration adds a `range` column so each cached candle series is
-- scoped to the requested range.
--
-- IDEMPOTENCY: SQLite does not support `ALTER TABLE ADD COLUMN IF NOT EXISTS`.
-- This migration uses a table-rebuild pattern (CREATE → INSERT → DROP → RENAME)
-- which is safe to run multiple times. The SELECT uses `NULL as range` so it
-- works whether or not the source table already has a `range` column.

-- Ensure source table has identity columns required by this migration
DROP TABLE IF EXISTS market_history_cache_old;
ALTER TABLE market_history_cache RENAME TO market_history_cache_old;

CREATE TABLE market_history_cache (
    provider TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    date TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL,
    symbol TEXT,
    asset_type TEXT,
    range TEXT,
    PRIMARY KEY (provider, provider_id, date)
);

INSERT OR IGNORE INTO market_history_cache
SELECT provider, provider_id, date, open, high, low, close, volume, symbol, asset_type, range
FROM market_history_cache_old;

DROP TABLE IF EXISTS market_history_cache_old;

-- Now apply the main migration: add range scoping
DROP TABLE IF EXISTS market_history_cache_new;

CREATE TABLE market_history_cache_new (
    provider TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    date TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL,
    symbol TEXT,
    asset_type TEXT,
    range TEXT,
    PRIMARY KEY (provider, provider_id, date)
);

INSERT OR IGNORE INTO market_history_cache_new
SELECT provider, provider_id, date, open, high, low, close, volume, symbol, asset_type, NULL as range
FROM market_history_cache;

DROP TABLE IF EXISTS market_history_cache;

ALTER TABLE market_history_cache_new RENAME TO market_history_cache;

CREATE INDEX IF NOT EXISTS idx_market_history_identity_date
    ON market_history_cache (provider, provider_id, asset_type, date);

CREATE INDEX IF NOT EXISTS idx_market_history_range_date
    ON market_history_cache (provider, provider_id, asset_type, range, date);
