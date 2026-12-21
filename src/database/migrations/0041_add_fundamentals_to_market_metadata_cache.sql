-- ============================================================
-- Migration 0041: Add fundamentals columns to market_metadata_cache
-- ============================================================
-- Adds eps, dividend_yield, and shares_outstanding columns
-- so that fundamentals data (EPS, dividend yield, shares outstanding)
-- can be persisted alongside other static metadata.

ALTER TABLE market_metadata_cache
ADD COLUMN eps REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN dividend_yield REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN shares_outstanding REAL;
