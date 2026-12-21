ALTER TABLE portfolios ADD COLUMN portfolio_revision INTEGER NOT NULL DEFAULT 0;

CREATE TABLE portfolio_revisions (
    portfolio_id INTEGER PRIMARY KEY REFERENCES portfolios(id) ON DELETE RESTRICT,
    revision INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL
);

INSERT OR IGNORE INTO portfolio_revisions (portfolio_id, revision, updated_at)
SELECT id, 0, datetime('now') FROM portfolios;

CREATE TRIGGER portfolios_revision_init
AFTER INSERT ON portfolios
BEGIN
    INSERT INTO portfolio_revisions (portfolio_id, revision, updated_at)
    VALUES (NEW.id, 0, datetime('now'))
    ON CONFLICT (portfolio_id) DO NOTHING;
END;

CREATE TRIGGER portfolios_revision_bump
AFTER UPDATE OF name, base_currency, opening_balance ON portfolios
BEGIN
    INSERT INTO portfolio_revisions (portfolio_id, revision, updated_at)
    VALUES (NEW.id, 1, datetime('now'))
    ON CONFLICT (portfolio_id) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
END;

CREATE TRIGGER transactions_portfolio_revision_same_portfolio
AFTER UPDATE ON transactions
WHEN OLD.portfolio_id = NEW.portfolio_id
BEGIN
    INSERT INTO portfolio_revisions (portfolio_id, revision, updated_at)
    VALUES (NEW.portfolio_id, 1, datetime('now'))
    ON CONFLICT (portfolio_id) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
END;

CREATE TRIGGER transactions_portfolio_revision_changed_portfolio
AFTER UPDATE ON transactions
WHEN OLD.portfolio_id <> NEW.portfolio_id
BEGIN
    INSERT INTO portfolio_revisions (portfolio_id, revision, updated_at)
    VALUES (OLD.portfolio_id, 1, datetime('now'))
    ON CONFLICT (portfolio_id) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
    INSERT INTO portfolio_revisions (portfolio_id, revision, updated_at)
    VALUES (NEW.portfolio_id, 1, datetime('now'))
    ON CONFLICT (portfolio_id) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
END;

CREATE TRIGGER transactions_portfolio_revision_insert
AFTER INSERT ON transactions
BEGIN
    INSERT INTO portfolio_revisions (portfolio_id, revision, updated_at)
    VALUES (NEW.portfolio_id, 1, datetime('now'))
    ON CONFLICT (portfolio_id) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
END;

CREATE TRIGGER transactions_portfolio_revision_delete
AFTER DELETE ON transactions
BEGIN
    INSERT INTO portfolio_revisions (portfolio_id, revision, updated_at)
    VALUES (OLD.portfolio_id, 1, datetime('now'))
    ON CONFLICT (portfolio_id) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
END;

CREATE TABLE valuation_input_revisions (
    scope TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    updated_at TEXT NOT NULL
);

INSERT INTO valuation_input_revisions (scope, revision, updated_at)
VALUES ('global', 0, datetime('now'))
ON CONFLICT (scope) DO NOTHING;

CREATE TABLE valuation_invalidation_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    valuation_revision INTEGER NOT NULL,
    provider TEXT NOT NULL,
    provider_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    asset_type TEXT NOT NULL,
    actual_date TEXT NOT NULL,
    created_at TEXT NOT NULL,
    processed_at TEXT
);

CREATE TABLE valuation_invalidation_portfolio_state (
    event_id INTEGER NOT NULL REFERENCES valuation_invalidation_events(event_id) ON DELETE RESTRICT,
    portfolio_id INTEGER NOT NULL REFERENCES portfolios(id) ON DELETE RESTRICT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'processed')),
    processed_at TEXT,
    PRIMARY KEY (event_id, portfolio_id)
);

CREATE TRIGGER historical_price_observation_changed_insert
AFTER INSERT ON historical_price_observations
BEGIN
    INSERT INTO valuation_input_revisions (scope, revision, updated_at)
    VALUES ('global', 1, datetime('now'))
    ON CONFLICT (scope) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
    INSERT INTO valuation_invalidation_events (
        valuation_revision, provider, provider_id, symbol, asset_type, actual_date, created_at
    )
    VALUES (
        (SELECT revision FROM valuation_input_revisions WHERE scope = 'global'),
        NEW.provider, NEW.provider_id, NEW.symbol, NEW.asset_type, NEW.actual_date, datetime('now')
    );
END;

CREATE TRIGGER historical_price_observation_changed_update
AFTER UPDATE ON historical_price_observations
BEGIN
    INSERT INTO valuation_input_revisions (scope, revision, updated_at)
    VALUES ('global', 1, datetime('now'))
    ON CONFLICT (scope) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
    INSERT INTO valuation_invalidation_events (
        valuation_revision, provider, provider_id, symbol, asset_type, actual_date, created_at
    )
    VALUES (
        (SELECT revision FROM valuation_input_revisions WHERE scope = 'global'),
        NEW.provider, NEW.provider_id, NEW.symbol, NEW.asset_type, NEW.actual_date, datetime('now')
    );
END;

CREATE TRIGGER historical_fx_rate_changed_insert
AFTER INSERT ON historical_fx_rates
BEGIN
    INSERT INTO valuation_input_revisions (scope, revision, updated_at)
    VALUES ('global', 1, datetime('now'))
    ON CONFLICT (scope) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
    INSERT INTO valuation_invalidation_events (
        valuation_revision, provider, provider_id, symbol, asset_type, actual_date, created_at
    )
    VALUES (
        (SELECT revision FROM valuation_input_revisions WHERE scope = 'global'),
        NEW.provider, NEW.base_currency || '/' || NEW.quote_currency, NEW.base_currency, 'FX', NEW.actual_rate_date, datetime('now')
    );
END;

CREATE TRIGGER historical_fx_rate_changed_update
AFTER UPDATE ON historical_fx_rates
BEGIN
    INSERT INTO valuation_input_revisions (scope, revision, updated_at)
    VALUES ('global', 1, datetime('now'))
    ON CONFLICT (scope) DO UPDATE SET
        revision = revision + 1,
        updated_at = excluded.updated_at;
    INSERT INTO valuation_invalidation_events (
        valuation_revision, provider, provider_id, symbol, asset_type, actual_date, created_at
    )
    VALUES (
        (SELECT revision FROM valuation_input_revisions WHERE scope = 'global'),
        NEW.provider, NEW.base_currency || '/' || NEW.quote_currency, NEW.base_currency, 'FX', NEW.actual_rate_date, datetime('now')
    );
END;

CREATE TABLE portfolio_snapshot_generation_counters (
    portfolio_id INTEGER NOT NULL REFERENCES portfolios(id) ON DELETE RESTRICT,
    valuation_date TEXT NOT NULL,
    next_generation INTEGER NOT NULL,
    PRIMARY KEY (portfolio_id, valuation_date)
);

CREATE TABLE portfolio_rebuild_jobs (
    job_id INTEGER PRIMARY KEY AUTOINCREMENT,
    portfolio_id INTEGER NOT NULL REFERENCES portfolios(id) ON DELETE RESTRICT,
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed', 'superseded')),
    trigger_reason TEXT NOT NULL,
    dirty_start_date TEXT NOT NULL,
    dirty_end_date TEXT NOT NULL,
    portfolio_revision INTEGER NOT NULL,
    valuation_revision INTEGER NOT NULL,
    request_sequence INTEGER NOT NULL,
    worker_id TEXT,
    lease_token TEXT,
    lease_expires_at TEXT,
    claimed_at TEXT,
    completed_at TEXT,
    failed_at TEXT,
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    next_retry_at TEXT,
    last_error_code TEXT,
    last_error_detail TEXT,
    superseded_by_job_id INTEGER REFERENCES portfolio_rebuild_jobs(job_id) ON DELETE RESTRICT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (portfolio_id, request_sequence)
);

CREATE UNIQUE INDEX portfolio_rebuild_jobs_one_pending
ON portfolio_rebuild_jobs (portfolio_id)
WHERE status = 'pending';

CREATE UNIQUE INDEX portfolio_rebuild_jobs_one_running
ON portfolio_rebuild_jobs (portfolio_id)
WHERE status = 'running';

CREATE TABLE portfolio_rebuild_job_dates (
    job_id INTEGER NOT NULL REFERENCES portfolio_rebuild_jobs(job_id) ON DELETE RESTRICT,
    valuation_date TEXT NOT NULL,
    assigned_generation INTEGER,
    PRIMARY KEY (job_id, valuation_date)
);

