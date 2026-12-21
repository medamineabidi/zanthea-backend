-- Migration 0035: Preserve currency and unit in market_quotes_cache
--
-- The market_quotes_cache table previously stored only numerical fields,
-- silently dropping the source/listing currency and monetary unit when
-- a MarketQuote was persisted to SQLite. This caused the cloud-cache
-- fallback to always return currency=None and unit=Standard.
--
-- This migration adds nullable `currency` (TEXT) and `unit` (TEXT,
-- defaults to 'standard') columns to preserve the exact quote semantics.

ALTER TABLE market_quotes_cache ADD COLUMN currency TEXT;
ALTER TABLE market_quotes_cache ADD COLUMN unit TEXT NOT NULL DEFAULT 'standard';
