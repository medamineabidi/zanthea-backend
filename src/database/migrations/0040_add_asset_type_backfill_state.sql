-- ============================================================
-- Migration 0040: Asset type backfill tracking
-- ============================================================
-- Creates a tracking table for the asset classification backfill.
-- The actual corrections are applied by the Rust
-- `asset_type_backfill` module which runs after migrations.
--
-- This table ensures the backfill runs at most once per database.

CREATE TABLE IF NOT EXISTS asset_type_backfill_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    applied_at TEXT NOT NULL,
    corrections INTEGER NOT NULL,
    version TEXT NOT NULL
);
