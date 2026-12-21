-- ============================================================
-- Migration 0042: Add fundamental ratios to market_metadata_cache
-- ============================================================
-- Adds forward_pe, ev_revenue, ev_ebitda, gross_margin,
-- operating_margin, net_profit_margin, revenue_growth_yoy,
-- eps_growth_yoy, current_ratio, and debt_equity_ratio columns
-- so that additional Finnhub asset metrics can be persisted
-- alongside other static metadata.

ALTER TABLE market_metadata_cache
ADD COLUMN forward_pe REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN ev_revenue REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN ev_ebitda REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN gross_margin REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN operating_margin REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN net_profit_margin REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN revenue_growth_yoy REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN eps_growth_yoy REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN current_ratio REAL;

ALTER TABLE market_metadata_cache
ADD COLUMN debt_equity_ratio REAL;
