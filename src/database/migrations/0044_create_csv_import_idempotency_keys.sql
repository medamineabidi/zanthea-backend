-- Migration 0044: CSV import idempotency keys
CREATE TABLE IF NOT EXISTS csv_import_idempotency_keys (
    import_id TEXT PRIMARY KEY,
    portfolio_id INTEGER NOT NULL,
    request_hash TEXT NOT NULL,
    imported INTEGER NOT NULL,
    failed INTEGER NOT NULL,
    errors TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_csv_import_idempotency_portfolio_id
    ON csv_import_idempotency_keys(portfolio_id);
