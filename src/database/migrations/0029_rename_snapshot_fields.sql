CREATE TABLE portfolio_snapshots_new (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    total_value REAL NOT NULL,
    total_cost_basis REAL NOT NULL,
    total_pnl REAL NOT NULL,
    value_change REAL,
    value_change_percent REAL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (portfolio_id, date),
    FOREIGN KEY (portfolio_id) REFERENCES portfolios(id) ON DELETE CASCADE
);

INSERT INTO portfolio_snapshots_new (portfolio_id, date, total_value, total_cost_basis, total_pnl, value_change, value_change_percent, created_at)
SELECT portfolio_id, date, total_value, total_cost_basis, total_pnl, daily_pnl, daily_pnl_percent, created_at
FROM portfolio_snapshots;

DROP TABLE portfolio_snapshots;

ALTER TABLE portfolio_snapshots_new RENAME TO portfolio_snapshots;

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_portfolio_id_date
    ON portfolio_snapshots (portfolio_id, date);
