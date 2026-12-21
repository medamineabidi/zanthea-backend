-- Migration 0017: Ensure market_history_cache has identity columns
--
-- This migration rebuilds market_history_cache with the identity columns
-- required by the current cache architecture: symbol, asset_type, and range.
-- It uses the table-rebuild pattern which is safe to run multiple times.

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
SELECT provider, provider_id, date, open, high, low, close, volume,
       NULL as symbol, NULL as asset_type, NULL as range
FROM market_history_cache;

DROP TABLE IF EXISTS market_history_cache;

ALTER TABLE market_history_cache_new RENAME TO market_history_cache;

CREATE INDEX IF NOT EXISTS idx_market_history_identity_date
    ON market_history_cache (provider, provider_id, asset_type, date);
