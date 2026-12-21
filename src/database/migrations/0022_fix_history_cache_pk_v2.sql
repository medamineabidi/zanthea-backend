-- Migration 0022: Rebuild market_history_cache with correct primary key
--
-- Migration 0021 was modified after being applied. This migration safely
-- rebuilds the table with the correct primary key:
-- (provider, provider_id, symbol, range, date)
--
-- This ensures each asset's candle series is fully isolated by symbol
-- and range, preventing cross-symbol data contamination.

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
    PRIMARY KEY (provider, provider_id, symbol, range, date)
);

INSERT OR IGNORE INTO market_history_cache_new
SELECT provider, provider_id, date, open, high, low, close, volume, symbol, asset_type, range
FROM market_history_cache;

DROP TABLE IF EXISTS market_history_cache;

ALTER TABLE market_history_cache_new RENAME TO market_history_cache;

CREATE INDEX IF NOT EXISTS idx_market_history_identity_date
    ON market_history_cache (provider, provider_id, asset_type, date);

CREATE INDEX IF NOT EXISTS idx_market_history_range_date
    ON market_history_cache (provider, provider_id, symbol, range, date);
