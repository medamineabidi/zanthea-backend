-- ============================================================
-- Migration 0016: Add indexes for local asset registry search
-- ============================================================
-- Enable LIKE optimization for symbol prefix search
CREATE INDEX IF NOT EXISTS idx_assets_symbol ON assets(symbol);
-- Enable fast name search for local registry
CREATE INDEX IF NOT EXISTS idx_assets_name ON assets(name);
-- Enable fast asset_type filtering
CREATE INDEX IF NOT EXISTS idx_assets_asset_type ON assets(asset_type);
-- Composite index for common search patterns
CREATE INDEX IF NOT EXISTS idx_assets_symbol_provider ON assets(symbol, provider);
