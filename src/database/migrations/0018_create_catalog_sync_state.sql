CREATE TABLE IF NOT EXISTS catalog_sync_state (
    provider TEXT PRIMARY KEY NOT NULL,
    last_sync INTEGER NOT NULL DEFAULT 0,
    sync_status TEXT NOT NULL DEFAULT 'idle',
    asset_count INTEGER NOT NULL DEFAULT 0,
    next_sync INTEGER NOT NULL DEFAULT 0,
    last_error TEXT
);
