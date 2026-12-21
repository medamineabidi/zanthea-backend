-- ============================================================
-- Migration 0019: Fix assets table unique constraint
-- ============================================================
-- The assets table previously used UNIQUE(symbol, provider), which
-- caused identity collisions when the same provider returned multiple
-- assets with the same symbol but different provider_ids (e.g.,
-- CoinGecko "BTC" for Bitcoin vs "osmosis-allbtc"). The true identity
-- is (provider, provider_id), so we change the constraint accordingly.
--
-- This migration:
-- 1. Creates a new assets table with UNIQUE(provider, provider_id)
-- 2. Deduplicates by keeping the most descriptive entry per identity
-- 3. Preserves watchlist foreign keys by keeping original IDs
-- 4. Recreates indexes

CREATE TABLE assets_new (
    id INTEGER PRIMARY KEY,
    symbol TEXT NOT NULL,
    name TEXT NOT NULL,
    asset_type TEXT NOT NULL,
    currency TEXT,
    exchange TEXT,
    provider_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(provider, provider_id)
);

WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY provider, provider_id
            ORDER BY
                CASE WHEN LOWER(symbol) = LOWER(provider_id) THEN 0 ELSE 1 END,
                LENGTH(COALESCE(name, '')) DESC,
                id ASC
        ) AS rn
    FROM assets
)
INSERT INTO assets_new (id, symbol, name, asset_type, currency, exchange, provider_id, provider, updated_at)
SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, updated_at
FROM ranked
WHERE rn = 1;

-- Preserve dependent records for duplicate asset rows before dropping them.
DELETE FROM latest_quotes
WHERE asset_id NOT IN (SELECT id FROM assets_new);

DELETE FROM candles
WHERE asset_id NOT IN (SELECT id FROM assets_new);

DELETE FROM watchlist_items
WHERE asset_id NOT IN (SELECT id FROM assets_new)
  AND EXISTS (
      SELECT 1
      FROM watchlist_items AS w2
      WHERE w2.watchlist_id = watchlist_items.watchlist_id
        AND w2.asset_id = (
            SELECT k.id
            FROM assets AS k
            JOIN assets AS d
              ON d.provider = k.provider
             AND d.provider_id = k.provider_id
            WHERE d.id = watchlist_items.asset_id
            ORDER BY
                CASE WHEN LOWER(k.symbol) = LOWER(k.provider_id) THEN 0 ELSE 1 END,
                LENGTH(COALESCE(k.name, '')) DESC,
                k.id ASC
            LIMIT 1
        )
  );

UPDATE watchlist_items
SET asset_id = (
    SELECT k.id
    FROM assets AS k
    JOIN assets AS d
      ON d.provider = k.provider
     AND d.provider_id = k.provider_id
    WHERE d.id = watchlist_items.asset_id
    ORDER BY
        CASE WHEN LOWER(k.symbol) = LOWER(k.provider_id) THEN 0 ELSE 1 END,
        LENGTH(COALESCE(k.name, '')) DESC,
        k.id ASC
    LIMIT 1
)
WHERE asset_id NOT IN (SELECT id FROM assets_new);

UPDATE transactions
SET asset_id = (
    SELECT k.id
    FROM assets AS k
    JOIN assets AS d
      ON d.provider = k.provider
     AND d.provider_id = k.provider_id
    WHERE d.id = transactions.asset_id
    ORDER BY
        CASE WHEN LOWER(k.symbol) = LOWER(k.provider_id) THEN 0 ELSE 1 END,
        LENGTH(COALESCE(k.name, '')) DESC,
        k.id ASC
    LIMIT 1
)
WHERE asset_id NOT IN (SELECT id FROM assets_new);

DROP TABLE assets;
ALTER TABLE assets_new RENAME TO assets;

CREATE INDEX IF NOT EXISTS idx_assets_symbol ON assets(symbol);
CREATE INDEX IF NOT EXISTS idx_assets_name ON assets(name);
CREATE INDEX IF NOT EXISTS idx_assets_asset_type ON assets(asset_type);
CREATE INDEX IF NOT EXISTS idx_assets_symbol_provider ON assets(symbol, provider);
CREATE INDEX IF NOT EXISTS idx_assets_provider_provider_id ON assets(provider, provider_id);

