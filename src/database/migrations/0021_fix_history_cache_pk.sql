-- Migration 0021: Fix primary key on market_history_cache to include range
--
-- The previous schema used (provider, provider_id, date) as the primary key,
-- which allowed candles from different range requests (1M, 1Y, etc.) to
-- overwrite each other. This caused wider-range writes to clobber narrower
-- range data, leading to missing or stale candles for shorter ranges.
--
-- This migration rebuilds the table with (provider, provider_id, range, date)
-- as the primary key so each range's candle series is isolated.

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
    PRIMARY KEY (provider, provider_id, range, date)
);

INSERT OR IGNORE INTO market_history_cache_new
SELECT provider, provider_id, date, open, high, low, close, volume, symbol, asset_type, range
FROM market_history_cache;

DROP TABLE IF EXISTS market_history_cache;

ALTER TABLE market_history_cache_new RENAME TO market_history_cache;

CREATE INDEX IF NOT EXISTS idx_market_history_identity_date
    ON market_history_cache (provider, provider_id, asset_type, date);

CREATE INDEX IF NOT EXISTS idx_market_history_range_date
    ON market_history_cache (provider, provider_id, asset_type, range, date);
