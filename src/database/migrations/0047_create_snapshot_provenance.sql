ALTER TABLE portfolios ADD COLUMN deleted_at TEXT;

CREATE TABLE portfolio_snapshot_versions (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    generation INTEGER NOT NULL,
    holdings_market_value REAL NOT NULL,
    cash_balance REAL NOT NULL,
    portfolio_value_cash_inclusive REAL NOT NULL,
    total_cost_basis REAL NOT NULL,
    total_pnl REAL NOT NULL,
    realized_pnl REAL,
    unrealized_pnl REAL,
    dividends REAL,
    value_change REAL,
    value_change_percent REAL,
    holdings_completeness_status TEXT NOT NULL,
    cash_completeness_status TEXT NOT NULL,
    portfolio_completeness_status TEXT NOT NULL,
    invalidation_generation INTEGER NOT NULL,
    valuation_algorithm_version TEXT NOT NULL,
    accounting_methodology_version TEXT NOT NULL,
    transaction_cutoff_date TEXT NOT NULL,
    transaction_ordering_version TEXT NOT NULL,
    price_adjustment_policy TEXT NOT NULL,
    fx_conversion_convention TEXT NOT NULL,
    quote_observation_set_id INTEGER NOT NULL,
    fx_observation_set_id INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (portfolio_id, date, generation),
    FOREIGN KEY (portfolio_id) REFERENCES portfolios(id) ON DELETE RESTRICT,
    FOREIGN KEY (quote_observation_set_id)
        REFERENCES quote_observation_sets(quote_observation_set_id),
    FOREIGN KEY (fx_observation_set_id)
        REFERENCES fx_observation_sets(fx_observation_set_id),
    UNIQUE (quote_observation_set_id),
    UNIQUE (fx_observation_set_id)
);

CREATE TABLE portfolio_snapshot_inputs (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    generation INTEGER NOT NULL,
    portfolio_config_hash TEXT NOT NULL,
    opening_balance REAL NOT NULL,
    base_currency TEXT NOT NULL,
    asset_metadata_version TEXT NOT NULL,
    ledger_revision TEXT NOT NULL,
    transaction_cutoff_date TEXT NOT NULL,
    transaction_ordering_version TEXT NOT NULL,
    first_transaction_date TEXT,
    cash_history_status TEXT NOT NULL,
    invalidation_generation INTEGER NOT NULL,
    valuation_algorithm_version TEXT NOT NULL,
    accounting_methodology_version TEXT NOT NULL,
    price_adjustment_policy TEXT NOT NULL,
    fx_conversion_convention TEXT NOT NULL,
    quote_observation_set_id INTEGER NOT NULL,
    fx_observation_set_id INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (portfolio_id, date, generation),
    FOREIGN KEY (portfolio_id, date, generation)
        REFERENCES portfolio_snapshot_versions(portfolio_id, date, generation)
        ON DELETE RESTRICT,
    FOREIGN KEY (quote_observation_set_id)
        REFERENCES quote_observation_sets(quote_observation_set_id),
    FOREIGN KEY (fx_observation_set_id)
        REFERENCES fx_observation_sets(fx_observation_set_id)
);

CREATE TABLE snapshot_transaction_inputs (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    generation INTEGER NOT NULL,
    position_in_replay INTEGER NOT NULL,
    transaction_id INTEGER NOT NULL,
    transaction_type TEXT NOT NULL,
    shares REAL NOT NULL,
    price REAL NOT NULL,
    normalized_price REAL NOT NULL,
    fees REAL NOT NULL,
    exchange_rate REAL NOT NULL,
    executed_at TEXT NOT NULL,
    asset_id INTEGER,
    asset_currency TEXT,
    asset_unit TEXT,
    PRIMARY KEY (portfolio_id, date, generation, transaction_id),
    UNIQUE (portfolio_id, date, generation, position_in_replay),
    FOREIGN KEY (portfolio_id, date, generation)
        REFERENCES portfolio_snapshot_versions(portfolio_id, date, generation)
        ON DELETE RESTRICT
);

CREATE TABLE quote_observation_sets (
    quote_observation_set_id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL
);

CREATE TABLE quote_observation_set_members (
    quote_observation_set_id INTEGER NOT NULL,
    asset_id INTEGER NOT NULL,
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
    source_observation_key TEXT,
    PRIMARY KEY (quote_observation_set_id, asset_id),
    FOREIGN KEY (quote_observation_set_id)
        REFERENCES quote_observation_sets(quote_observation_set_id)
        ON DELETE RESTRICT
);

CREATE TABLE fx_observation_sets (
    fx_observation_set_id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL
);

CREATE TABLE fx_observation_set_members (
    fx_observation_set_id INTEGER NOT NULL,
    base_currency TEXT NOT NULL,
    quote_currency TEXT NOT NULL,
    actual_rate_date TEXT NOT NULL,
    rate REAL NOT NULL,
    provider TEXT NOT NULL,
    retrieved_at TEXT NOT NULL,
    source_observation_key TEXT,
    PRIMARY KEY (fx_observation_set_id, base_currency, quote_currency, actual_rate_date),
    FOREIGN KEY (fx_observation_set_id)
        REFERENCES fx_observation_sets(fx_observation_set_id)
        ON DELETE RESTRICT
);

CREATE TABLE portfolio_snapshot_position_inputs (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    generation INTEGER NOT NULL,
    asset_id INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    asset_type TEXT NOT NULL,
    quantity_used REAL NOT NULL,
    cost_basis_used REAL NOT NULL,
    valuation_currency TEXT,
    valuation_unit TEXT,
    price_status TEXT NOT NULL,
    price_provider TEXT,
    price_provider_id TEXT,
    price_actual_date TEXT,
    price REAL,
    price_currency TEXT,
    price_unit TEXT,
    price_adjustment_basis TEXT,
    fx_status TEXT NOT NULL,
    fx_base_currency TEXT,
    fx_quote_currency TEXT,
    fx_actual_rate_date TEXT,
    fx_rate REAL,
    fx_provider TEXT,
    market_value REAL,
    unrealized_pnl REAL,
    valuation_status TEXT NOT NULL,
    quote_observation_set_id INTEGER,
    fx_observation_set_id INTEGER,
    PRIMARY KEY (portfolio_id, date, generation, asset_id),
    FOREIGN KEY (portfolio_id, date, generation)
        REFERENCES portfolio_snapshot_versions(portfolio_id, date, generation)
        ON DELETE RESTRICT,
    FOREIGN KEY (quote_observation_set_id, asset_id)
        REFERENCES quote_observation_set_members(quote_observation_set_id, asset_id)
        ON DELETE RESTRICT,
    FOREIGN KEY (fx_observation_set_id, fx_base_currency, fx_quote_currency, fx_actual_rate_date)
        REFERENCES fx_observation_set_members(fx_observation_set_id, base_currency, quote_currency, actual_rate_date)
        ON DELETE RESTRICT
);

CREATE TABLE portfolio_snapshot_position_issues (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    generation INTEGER NOT NULL,
    asset_id INTEGER NOT NULL,
    issue_code TEXT NOT NULL,
    issue_detail TEXT,
    PRIMARY KEY (portfolio_id, date, generation, asset_id, issue_code),
    FOREIGN KEY (portfolio_id, date, generation, asset_id)
        REFERENCES portfolio_snapshot_position_inputs(portfolio_id, date, generation, asset_id)
        ON DELETE RESTRICT
);

CREATE TABLE portfolio_snapshot_completeness_issues (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    generation INTEGER NOT NULL,
    issue_code TEXT NOT NULL,
    issue_detail TEXT,
    PRIMARY KEY (portfolio_id, date, generation, issue_code),
    FOREIGN KEY (portfolio_id, date, generation)
        REFERENCES portfolio_snapshot_versions(portfolio_id, date, generation)
        ON DELETE RESTRICT
);

CREATE TABLE portfolio_snapshots_new (
    portfolio_id INTEGER NOT NULL,
    date TEXT NOT NULL,
    total_value REAL NOT NULL,
    total_cost_basis REAL NOT NULL,
    total_pnl REAL NOT NULL,
    value_change REAL,
    value_change_percent REAL,
    cash_balance REAL,
    portfolio_value_cash_inclusive REAL,
    realized_pnl REAL,
    unrealized_pnl REAL,
    dividends REAL,
    holdings_completeness_status TEXT NOT NULL DEFAULT 'legacy',
    cash_completeness_status TEXT NOT NULL DEFAULT 'legacy',
    portfolio_completeness_status TEXT NOT NULL DEFAULT 'legacy',
    selection_stale INTEGER NOT NULL DEFAULT 1,
    current_generation INTEGER,
    created_at TEXT NOT NULL,
    PRIMARY KEY (portfolio_id, date),
    FOREIGN KEY (portfolio_id) REFERENCES portfolios(id) ON DELETE RESTRICT,
    FOREIGN KEY (portfolio_id, date, current_generation)
        REFERENCES portfolio_snapshot_versions(portfolio_id, date, generation)
);

INSERT INTO portfolio_snapshots_new (
    portfolio_id, date, total_value, total_cost_basis, total_pnl,
    value_change, value_change_percent, cash_balance,
    portfolio_value_cash_inclusive, realized_pnl, unrealized_pnl,
    dividends, holdings_completeness_status, cash_completeness_status,
    portfolio_completeness_status, selection_stale, current_generation,
    created_at
)
SELECT
    portfolio_id, date, total_value, total_cost_basis, total_pnl,
    value_change, value_change_percent, NULL, NULL, NULL, NULL, NULL,
    'legacy', 'legacy', 'legacy', 1, NULL, created_at
FROM portfolio_snapshots;

DROP TABLE portfolio_snapshots;

ALTER TABLE portfolio_snapshots_new RENAME TO portfolio_snapshots;

CREATE INDEX IF NOT EXISTS idx_portfolio_snapshots_portfolio_id_date
    ON portfolio_snapshots (portfolio_id, date);

CREATE TRIGGER portfolio_snapshots_legacy_mutation_invalidates_selection
AFTER UPDATE OF total_value, total_cost_basis, total_pnl, value_change, value_change_percent, created_at
ON portfolio_snapshots
WHEN OLD.current_generation IS NOT NULL
  AND OLD.current_generation = NEW.current_generation
BEGIN
    UPDATE portfolio_snapshots
    SET current_generation = NULL,
        selection_stale = 1
    WHERE portfolio_id = NEW.portfolio_id
      AND date = NEW.date;
END;

CREATE TRIGGER portfolio_snapshot_versions_no_update
BEFORE UPDATE ON portfolio_snapshot_versions
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_versions is immutable');
END;

CREATE TRIGGER portfolio_snapshot_versions_no_delete
BEFORE DELETE ON portfolio_snapshot_versions
BEGIN
    SELECT RAISE(ABORT, 'portfolio_snapshot_versions is immutable');
END;

