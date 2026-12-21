CREATE TABLE IF NOT EXISTS latest_quotes (
    asset_id INTEGER PRIMARY KEY,
    price REAL NOT NULL,
    change_percent REAL,
    market_cap REAL,
    volume REAL,
    timestamp TEXT NOT NULL DEFAULT (datetime('now'))
);
