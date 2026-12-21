-- Migration 0034: Preserve currency and unit in latest_quotes
--
-- The latest_quotes table previously stored only numerical fields,
-- silently dropping the source/listing currency and monetary unit
-- when a MarketQuote was persisted. This caused the PortfolioService
-- fallback to re-derive currency/unit from asset exchange metadata
-- instead of trusting the quote's own values.
--
-- This migration adds nullable `currency` (TEXT) and `unit` (TEXT,
-- defaults to 'standard') columns so that the exact quote semantics
-- survive a database round trip.

ALTER TABLE latest_quotes ADD COLUMN currency TEXT;
ALTER TABLE latest_quotes ADD COLUMN unit TEXT NOT NULL DEFAULT 'standard';
