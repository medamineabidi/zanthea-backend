-- Migration 0023: Add market_cap_rank to assets table
--
-- The assets table previously only stored basic identity fields (symbol, name,
-- provider, provider_id). This migration adds market_cap_rank so that search
-- ranking can differentiate canonical underlying assets (low rank number) from
-- derivatives, wrapped tokens, and scam tokens (no rank or high rank number).

ALTER TABLE assets ADD COLUMN market_cap_rank REAL;
