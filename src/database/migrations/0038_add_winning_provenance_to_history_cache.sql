-- Migration 0038: Add winning provider provenance to market_history_cache
--
-- Historical candles cached in SQLite may have been produced by a different
-- provider than the one the caller requested (fallback scenario). This migration
-- adds two nullable columns to preserve the winning provider identity alongside
-- the existing requested-identity columns, so cache hits can return correct
-- provenance.

ALTER TABLE market_history_cache ADD COLUMN winning_provider TEXT;
ALTER TABLE market_history_cache ADD COLUMN winning_provider_id TEXT;
