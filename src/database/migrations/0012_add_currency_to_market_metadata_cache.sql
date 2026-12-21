-- ============================================================
-- Migration 0010: Add currency column to market_metadata_cache
-- ============================================================
-- Adds the missing currency field so that provider-specific
-- currency information (e.g. USD, EUR) can be persisted
-- alongside other static metadata fields.
-- ============================================================

ALTER TABLE market_metadata_cache
ADD COLUMN currency TEXT;
