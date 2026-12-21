-- Migration 0033: Re-add currency column to market_metadata_cache
--
-- Migration 0014 recreated the market_metadata_cache table without the
-- `currency` column that migration 0012 had added via ALTER TABLE.
-- This migration re-adds the column so that currency information
-- (e.g. "USD", "EUR") can be persisted alongside other metadata.

ALTER TABLE market_metadata_cache ADD COLUMN currency TEXT;
