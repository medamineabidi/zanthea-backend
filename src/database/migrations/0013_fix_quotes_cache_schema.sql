-- Migration 0013: Fix market_quotes_cache to use provider-aware primary key
--
-- The previous schema used only `ticker` as PRIMARY KEY, which caused
-- cross-provider contamination when two providers returned quotes for
-- the same ticker (e.g. Finnhub:MIDD:Stock vs TwelveData:MIDD:ETF).
--
-- This migration recreates the table with (ticker, provider, provider_id)
-- as the composite primary key.

CREATE TABLE IF NOT EXISTS market_quotes_cache_new (
    ticker TEXT NOT NULL,
    provider TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    price REAL NOT NULL,
    previous_close REAL,
    change_percent REAL,
    market_cap REAL,
    volume REAL,
    retrieved_at TEXT NOT NULL,
    PRIMARY KEY (ticker, provider, provider_id)
);

INSERT OR IGNORE INTO market_quotes_cache_new
    (ticker, provider, provider_id, price, previous_close, change_percent, market_cap, volume, retrieved_at)
SELECT ticker, '', '', price, previous_close, change_percent, market_cap, volume, retrieved_at
FROM market_quotes_cache;

DROP TABLE market_quotes_cache;

ALTER TABLE market_quotes_cache_new RENAME TO market_quotes_cache;
