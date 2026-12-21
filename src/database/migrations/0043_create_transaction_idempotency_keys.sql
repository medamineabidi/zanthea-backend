-- Migration 0043: Transaction idempotency keys
CREATE TABLE IF NOT EXISTS transaction_idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    portfolio_id INTEGER NOT NULL,
    request_hash TEXT NOT NULL,
    transaction_id INTEGER,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    FOREIGN KEY (transaction_id) REFERENCES transactions(id) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS idx_transaction_idempotency_portfolio_id
    ON transaction_idempotency_keys(portfolio_id);
