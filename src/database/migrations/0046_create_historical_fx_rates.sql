CREATE TABLE historical_fx_rates (
    base_currency TEXT NOT NULL,
    quote_currency TEXT NOT NULL,
    actual_rate_date TEXT NOT NULL,
    rate REAL NOT NULL,
    provider TEXT NOT NULL,
    retrieved_at TEXT NOT NULL,
    PRIMARY KEY (base_currency, quote_currency, actual_rate_date, provider)
);

CREATE INDEX idx_historical_fx_lookup
ON historical_fx_rates(base_currency, quote_currency, actual_rate_date);
