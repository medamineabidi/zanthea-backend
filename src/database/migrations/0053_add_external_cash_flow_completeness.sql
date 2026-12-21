-- Add external cash-flow completeness tracking to portfolios.
ALTER TABLE portfolios ADD COLUMN external_cash_flow_status TEXT NOT NULL DEFAULT 'unknown';
ALTER TABLE portfolios ADD COLUMN external_cash_flow_complete_through TEXT;