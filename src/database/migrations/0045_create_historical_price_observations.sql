CREATE TABLE historical_price_observations (
    provider TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    asset_type TEXT NOT NULL,
    currency TEXT NOT NULL,
    unit TEXT NOT NULL,
    adjustment_basis TEXT NOT NULL,
    actual_date TEXT NOT NULL,
    price REAL NOT NULL,
    source_timestamp TEXT,
    retrieved_at TEXT NOT NULL,
    PRIMARY KEY (
        provider,
        provider_id,
        symbol,
        currency,
        unit,
        adjustment_basis,
        actual_date
    )
);

CREATE INDEX idx_historical_price_provider_asset
ON historical_price_observations(provider, provider_id, actual_date);

CREATE INDEX idx_historical_price_asset_date
ON historical_price_observations(symbol, asset_type, actual_date);
