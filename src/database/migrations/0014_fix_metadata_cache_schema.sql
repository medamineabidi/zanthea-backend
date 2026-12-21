-- Migration 0014: Fix market_metadata_cache to use asset-class-aware primary key
--
-- The previous schema used only (provider, provider_id) as PRIMARY KEY,
-- which caused cross-asset-class contamination when the same provider
-- returned different instruments with the same provider_id but different
-- asset classes (e.g. TwelveData:MIDD:Stock vs TwelveData:MIDD:ETF).
--
-- This migration recreates the table with (provider, provider_id, asset_class)
-- as the composite primary key.

CREATE TABLE IF NOT EXISTS market_metadata_cache_new (
    provider TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    asset_class TEXT NOT NULL,
    exchange TEXT,
    ath REAL,
    atl REAL,
    market_cap REAL,
    volume REAL,
    pe_ratio REAL,
    beta REAL,
    week_52_high REAL,
    week_52_low REAL,
    ipo_date TEXT,
    sector TEXT,
    industry TEXT,
    country TEXT,
    fdv REAL,
    circulating_supply REAL,
    market_cap_rank REAL,
    total_supply REAL,
    max_supply REAL,
    genesis_date TEXT,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (provider, provider_id, asset_class)
);

INSERT OR IGNORE INTO market_metadata_cache_new
    (provider, provider_id, symbol, name, asset_class, exchange, ath, atl, market_cap, volume, pe_ratio, beta, week_52_high, week_52_low, ipo_date, sector, industry, country, fdv, circulating_supply, market_cap_rank, total_supply, max_supply, genesis_date, updated_at)
SELECT provider, provider_id, symbol, name, asset_class, exchange, ath, atl, market_cap, volume, pe_ratio, beta, week_52_high, week_52_low, ipo_date, sector, industry, country, fdv, circulating_supply, market_cap_rank, total_supply, max_supply, genesis_date, updated_at
FROM market_metadata_cache;

DROP TABLE market_metadata_cache;

ALTER TABLE market_metadata_cache_new RENAME TO market_metadata_cache;
