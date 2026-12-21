CREATE TABLE IF NOT EXISTS portfolio_snapshots (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    total_value REAL NOT NULL,
    total_cost_basis REAL NOT NULL,
    total_pnl REAL NOT NULL,
    daily_pnl REAL,
    daily_pnl_percent REAL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (portfolio_id, date),
    FOREIGN KEY (portfolio_id) REFERENCES portfolios(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_portfolio_id_date
    ON portfolio_snapshots (portfolio_id, date);
