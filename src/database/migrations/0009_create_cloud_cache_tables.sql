CREATE TABLE IF NOT EXISTS market_quotes_cache (
    ticker TEXT PRIMARY KEY,
    price REAL NOT NULL,
    previous_close REAL,
    change_percent REAL,
    market_cap REAL,
    volume REAL,
    retrieved_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS market_history_cache (
    provider TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    date TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL,
    PRIMARY KEY (provider, provider_id, date)
);

CREATE TABLE IF NOT EXISTS market_metadata_cache (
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
    PRIMARY KEY (provider, provider_id)
);
