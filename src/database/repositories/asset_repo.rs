use anyhow::Context;
use sqlx::FromRow;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

#[derive(Debug, Clone, FromRow)]
pub struct Asset {
    pub id: Option<i64>,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub currency: Option<String>,
    pub exchange: Option<String>,
    pub provider_id: String,
    pub provider: String,
    pub market_cap_rank: Option<f64>,
    pub logo_url: Option<String>,
    pub catalog_name: Option<String>,
    pub updated_at: String,
}

pub trait AssetRepository: Send + Sync {
    async fn find_by_symbol(&self, symbol: &str, provider: &str) -> anyhow::Result<Option<Asset>>;
    async fn find_by_symbol_any(&self, symbol: &str) -> anyhow::Result<Option<Asset>>;
    async fn find_all_by_logical_identity(
        &self,
        symbol: &str,
        asset_type: &str,
        provider_id: Option<&str>,
    ) -> anyhow::Result<Vec<Asset>>;
    async fn find_by_prefix(&self, prefix: &str) -> anyhow::Result<Vec<Asset>>;
    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Asset>>;
    async fn find_by_provider_id(
        &self,
        provider: &str,
        provider_id: &str,
    ) -> anyhow::Result<Option<Asset>>;
    async fn find_duplicates_by_logical_identity(&self) -> anyhow::Result<Vec<Asset>>;
    async fn search_local(
        &self,
        query: &str,
        asset_type: Option<&str>,
        limit: u32,
    ) -> anyhow::Result<Vec<Asset>>;
    async fn upsert(&self, asset: &Asset) -> anyhow::Result<()>;
    async fn upsert_catalog(&self, asset: &Asset) -> anyhow::Result<()>;
    async fn update_logo(
        &self,
        symbol: &str,
        provider: &str,
        provider_id: &str,
        logo_url: &str,
    ) -> anyhow::Result<()>;
    async fn reassign_asset_references(&self, from_id: i64, to_id: i64) -> anyhow::Result<()>;
    async fn delete_asset_by_id(&self, id: i64) -> anyhow::Result<()>;
    async fn update_provider_identity(
        &self,
        id: i64,
        provider: &str,
        provider_id: &str,
    ) -> anyhow::Result<()>;
    async fn merge_catalog_name(&self, id: i64, catalog_name: &str) -> anyhow::Result<()>;
    async fn list(&self) -> anyhow::Result<Vec<Asset>>;
    async fn count(&self) -> anyhow::Result<i32>;

    /// Update the name and catalog_name of a crypto asset row by its asset id.
    /// Used during crypto identity repair to restore canonical names after
    /// a non-canonical provider_id was wrongly chosen as canonical.
    async fn update_crypto_name(
        &self,
        id: i64,
        name: &str,
        catalog_name: &str,
    ) -> anyhow::Result<()>;
}

impl Asset {
    pub fn from_profile(profile: &crate::models::AssetProfile) -> Self {
        Self {
            id: Some(0),
            symbol: profile.symbol.clone(),
            name: profile.name.clone(),
            asset_type: profile.asset_type.clone(),
            currency: profile.currency.clone(),
            exchange: profile.exchange.clone(),
            provider_id: profile.provider_id.clone(),
            provider: profile.provider.clone(),
            market_cap_rank: profile.market_cap_rank,
            logo_url: profile.logo_url.clone(),
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        }
    }

    pub fn from_metadata(metadata: &crate::models::AssetMetadata) -> Self {
        Self {
            id: Some(0),
            symbol: metadata.ticker.clone(),
            name: metadata.name.clone(),
            asset_type: match metadata.asset_class {
                crate::models::asset_metadata::AssetClass::Crypto => "Crypto".to_string(),
                crate::models::asset_metadata::AssetClass::Stock => "Stock".to_string(),
                crate::models::asset_metadata::AssetClass::Etf => "ETF".to_string(),
                crate::models::asset_metadata::AssetClass::Commodity => "Commodity".to_string(),
                crate::models::asset_metadata::AssetClass::Forex => "Forex".to_string(),
                crate::models::asset_metadata::AssetClass::Index => "Index".to_string(),
                crate::models::asset_metadata::AssetClass::Other => "Other".to_string(),
            },
            currency: if metadata.currency.is_empty() {
                None
            } else {
                Some(metadata.currency.clone())
            },
            exchange: if metadata.exchange.is_empty() {
                None
            } else {
                Some(metadata.exchange.clone())
            },
            provider_id: metadata.provider_id.clone(),
            provider: metadata.provider.clone(),
            market_cap_rank: metadata.market_cap_rank,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        }
    }
}

impl From<crate::models::AssetProfile> for Asset {
    fn from(profile: crate::models::AssetProfile) -> Self {
        Self {
            id: Some(0),
            symbol: profile.symbol,
            name: profile.name,
            asset_type: profile.asset_type,
            currency: profile.currency,
            exchange: profile.exchange,
            provider_id: profile.provider_id,
            provider: profile.provider,
            market_cap_rank: profile.market_cap_rank,
            logo_url: profile.logo_url,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        }
    }
}

impl From<Asset> for crate::models::AssetProfile {
    fn from(asset: Asset) -> Self {
        Self {
            symbol: asset.symbol,
            name: asset.name,
            asset_type: asset.asset_type,
            exchange: asset.exchange,
            currency: asset.currency,
            provider: asset.provider,
            provider_id: asset.provider_id,
            description: None,
            logo_url: asset.logo_url,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: asset.market_cap_rank,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
            beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct SqliteAssetRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteAssetRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl AssetRepository for SqliteAssetRepository {
    async fn find_by_symbol(&self, symbol: &str, provider: &str) -> anyhow::Result<Option<Asset>> {
        sqlx::query_as!(
            Asset,
            "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE symbol = ? AND provider = ?",
            symbol,
            provider
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find asset by symbol")
    }

    async fn find_by_symbol_any(&self, symbol: &str) -> anyhow::Result<Option<Asset>> {
        sqlx::query_as!(
            Asset,
            r#"
            SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at
            FROM assets
            WHERE symbol = ?
              ORDER BY
                  CASE
                      WHEN asset_type IN ('Stock', 'ETF') THEN 200
                      WHEN asset_type = 'Commodity' THEN 150
                      ELSE 100
                  END DESC,
                  CASE
                      WHEN asset_type = 'Crypto' THEN
                          CASE provider
                              WHEN 'CoinGecko' THEN 100
                              WHEN 'Finnhub' THEN 80
                              WHEN 'TwelveData' THEN 60
                              ELSE 0
                          END
                      WHEN asset_type = 'Commodity' THEN
                          CASE provider
                              WHEN 'TwelveData' THEN 100
                              ELSE 0
                          END
                      WHEN asset_type IN ('Stock', 'ETF') THEN
                          CASE provider
                              WHEN 'Finnhub' THEN 100
                              WHEN 'TwelveData' THEN 80
                              ELSE 0
                          END
                      ELSE 0
                  END DESC,
                  id ASC
             LIMIT 1
            "#,
            symbol
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find asset by symbol")
    }

    async fn find_by_prefix(&self, prefix: &str) -> anyhow::Result<Vec<Asset>> {
        let pattern = format!("{}%", prefix.to_uppercase());
        sqlx::query_as!(
            Asset,
            "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE UPPER(symbol) LIKE ? ORDER BY symbol",
            pattern
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to find assets by prefix")
    }

    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Asset>> {
        sqlx::query_as!(
            Asset,
            "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE id = ?",
            id
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find asset by id")
    }

    async fn find_by_provider_id(
        &self,
        provider: &str,
        provider_id: &str,
    ) -> anyhow::Result<Option<Asset>> {
        sqlx::query_as!(
            Asset,
            "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE provider = ? AND provider_id = ?",
            provider,
            provider_id
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find asset by provider id")
    }

    async fn upsert(&self, asset: &Asset) -> anyhow::Result<()> {
        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) ON CONFLICT(provider, provider_id) DO UPDATE SET symbol = excluded.symbol, name = CASE WHEN excluded.name != '' AND excluded.name != excluded.symbol THEN excluded.name ELSE assets.name END, asset_type = excluded.asset_type, currency = CASE WHEN excluded.currency IS NOT NULL AND excluded.currency != '' THEN excluded.currency ELSE assets.currency END, exchange = CASE WHEN excluded.exchange IS NOT NULL AND excluded.exchange != '' THEN excluded.exchange ELSE assets.exchange END, market_cap_rank = excluded.market_cap_rank, logo_url = CASE WHEN excluded.logo_url IS NOT NULL THEN excluded.logo_url ELSE assets.logo_url END, catalog_name = assets.catalog_name, updated_at = excluded.updated_at",
            asset.symbol,
            asset.name,
            asset.asset_type,
            asset.currency,
            asset.exchange,
            asset.provider_id,
            asset.provider,
            asset.market_cap_rank,
            asset.logo_url,
            asset.catalog_name,
            asset.updated_at
        )
        .execute(&*self.pool)
        .await
        .context("Failed to upsert asset")?;

        Ok(())
    }

    async fn upsert_catalog(&self, asset: &Asset) -> anyhow::Result<()> {
        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11) ON CONFLICT(provider, provider_id) DO UPDATE SET symbol = excluded.symbol, name = assets.name, asset_type = excluded.asset_type, currency = excluded.currency, exchange = excluded.exchange, market_cap_rank = excluded.market_cap_rank, logo_url = CASE WHEN excluded.logo_url IS NOT NULL THEN excluded.logo_url ELSE assets.logo_url END, catalog_name = CASE WHEN excluded.catalog_name IS NOT NULL THEN excluded.catalog_name ELSE assets.catalog_name END, updated_at = excluded.updated_at",
            asset.symbol,
            asset.name,
            asset.asset_type,
            asset.currency,
            asset.exchange,
            asset.provider_id,
            asset.provider,
            asset.market_cap_rank,
            asset.logo_url,
            asset.catalog_name,
            asset.updated_at
        )
        .execute(&*self.pool)
        .await
        .context("Failed to upsert catalog asset")?;

        Ok(())
    }

    async fn update_logo(
        &self,
        symbol: &str,
        provider: &str,
        provider_id: &str,
        logo_url: &str,
    ) -> anyhow::Result<()> {
        let updated_at = chrono::Utc::now().to_rfc3339();
        sqlx::query!(
            "UPDATE assets SET logo_url = ?1, updated_at = ?2 WHERE provider = ?3 AND provider_id = ?4",
            logo_url,
            updated_at,
            provider,
            provider_id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to update asset logo")?;

        Ok(())
    }

    async fn search_local(
        &self,
        query: &str,
        asset_type: Option<&str>,
        limit: u32,
    ) -> anyhow::Result<Vec<Asset>> {
        let like_pattern = format!("%{}%", query.to_uppercase());
        let exact = query.to_uppercase();
        let prefix = format!("{}%", query.to_uppercase());
        let pool = &*self.pool;
        let limit_i32 = limit as i32;

        match asset_type {
            Some(t) if !t.is_empty() => {
                let sql = "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE (UPPER(symbol) LIKE ? OR UPPER(name) LIKE ?) AND asset_type = ? ORDER BY CASE WHEN UPPER(name) = ? THEN 0 WHEN UPPER(name) LIKE ? THEN 1 WHEN UPPER(symbol) = ? AND UPPER(name) != UPPER(symbol) THEN 2 WHEN UPPER(symbol) = ? THEN 3 WHEN UPPER(symbol) LIKE ? THEN 4 WHEN UPPER(name) LIKE ? THEN 5 ELSE 6 END, symbol LIMIT ?";
                sqlx::query_as::<_, Asset>(sql)
                    .bind(like_pattern.clone())
                    .bind(like_pattern.clone())
                    .bind(t)
                    .bind(exact.clone())
                    .bind(prefix.clone())
                    .bind(exact.clone())
                    .bind(exact.clone())
                    .bind(prefix.clone())
                    .bind(prefix.clone())
                    .bind(limit_i32)
                    .fetch_all(pool)
                    .await
                    .context("Failed to search assets locally")
            }
            _ => {
                let sql = "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE (UPPER(symbol) LIKE ? OR UPPER(name) LIKE ?) ORDER BY CASE WHEN UPPER(name) = ? THEN 0 WHEN UPPER(name) LIKE ? THEN 1 WHEN UPPER(symbol) = ? AND UPPER(name) != UPPER(symbol) THEN 2 WHEN UPPER(symbol) = ? THEN 3 WHEN UPPER(symbol) LIKE ? THEN 4 WHEN UPPER(name) LIKE ? THEN 5 ELSE 6 END, symbol LIMIT ?";
                sqlx::query_as::<_, Asset>(sql)
                    .bind(like_pattern.clone())
                    .bind(like_pattern.clone())
                    .bind(exact.clone())
                    .bind(prefix.clone())
                    .bind(exact.clone())
                    .bind(exact.clone())
                    .bind(prefix.clone())
                    .bind(prefix.clone())
                    .bind(limit_i32)
                    .fetch_all(pool)
                    .await
                    .context("Failed to search assets locally")
            }
        }
    }

    async fn list(&self) -> anyhow::Result<Vec<Asset>> {
        sqlx::query_as!(
            Asset,
            "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets"
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to list assets")
    }

    async fn count(&self) -> anyhow::Result<i32> {
        let row = sqlx::query!("SELECT COUNT(*) as count FROM assets")
            .fetch_one(&*self.pool)
            .await
            .context("Failed to count assets")?;
        Ok(row.count as i32)
    }

    async fn find_all_by_logical_identity(
        &self,
        symbol: &str,
        asset_type: &str,
        provider_id: Option<&str>,
    ) -> anyhow::Result<Vec<Asset>> {
        if crate::services::asset_type_norm::is_crypto_asset_type(asset_type) {
            if let Some(pid) = provider_id {
                sqlx::query_as!(
                    Asset,
                    "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE UPPER(symbol) = UPPER(?) AND asset_type = ? AND provider_id = ? ORDER BY id",
                    symbol,
                    asset_type,
                    pid
                )
                .fetch_all(&*self.pool)
                .await
                .context("Failed to find crypto assets by logical identity")
            } else {
                sqlx::query_as!(
                    Asset,
                    "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE UPPER(symbol) = UPPER(?) AND asset_type = ? ORDER BY id",
                    symbol,
                    asset_type
                )
                .fetch_all(&*self.pool)
                .await
                .context("Failed to find assets by logical identity")
            }
        } else {
            sqlx::query_as!(
                Asset,
                "SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider, market_cap_rank, logo_url, catalog_name, updated_at FROM assets WHERE UPPER(symbol) = UPPER(?) AND asset_type = ? ORDER BY id",
                symbol,
                asset_type
            )
            .fetch_all(&*self.pool)
            .await
            .context("Failed to find assets by logical identity")
        }
    }

    async fn find_duplicates_by_logical_identity(&self) -> anyhow::Result<Vec<Asset>> {
        sqlx::query_as!(
            Asset,
            r#"
            WITH cte AS (
                SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider,
                       market_cap_rank, logo_url, catalog_name, updated_at,
                       (CASE WHEN asset_type = 'Crypto'
                             THEN UPPER(symbol) || '|' || asset_type || '|' || provider_id
                             ELSE UPPER(symbol) || '|' || asset_type
                        END) AS identity_key
                FROM assets
            )
            SELECT id, symbol, name, asset_type, currency, exchange, provider_id, provider,
                   market_cap_rank, logo_url, catalog_name, updated_at
            FROM cte
            WHERE identity_key IN (
                SELECT identity_key
                FROM cte
                GROUP BY identity_key
                HAVING COUNT(*) > 1
            )
            ORDER BY symbol, provider, provider_id
            "#,
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to find duplicate logical assets")
    }

    async fn reassign_asset_references(&self, from_id: i64, to_id: i64) -> anyhow::Result<()> {
        if from_id == to_id {
            return Ok(());
        }
        sqlx::query!(
            "UPDATE watchlist_items SET asset_id = ?1 WHERE asset_id = ?2 AND asset_id != ?1",
            to_id,
            from_id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to reassign watchlist_items.asset_id during reconciliation")?;

        sqlx::query!(
            "UPDATE transactions SET asset_id = ?1 WHERE asset_id = ?2 AND asset_id != ?1",
            to_id,
            from_id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to reassign transactions.asset_id during reconciliation")?;

        // Preserve historical quote data when the canonical asset has none.
        sqlx::query(
            "INSERT OR IGNORE INTO latest_quotes (asset_id, price, change_percent, market_cap, volume, timestamp)
             SELECT ?1, price, change_percent, market_cap, volume, timestamp
             FROM latest_quotes
             WHERE asset_id = ?2",
        )
        .bind(to_id)
        .bind(from_id)
        .execute(&*self.pool)
        .await
        .context("Failed to preserve latest_quotes during reconciliation")?;

        sqlx::query!("DELETE FROM latest_quotes WHERE asset_id = ?1", from_id)
            .execute(&*self.pool)
            .await
            .context("Failed to remove duplicate latest_quotes during reconciliation")?;

        // Preserve non-conflicting historical candles.
        sqlx::query(
            "INSERT OR IGNORE INTO candles (asset_id, timestamp, open, high, low, close, volume)
             SELECT ?1, timestamp, open, high, low, close, volume
             FROM candles
             WHERE asset_id = ?2",
        )
        .bind(to_id)
        .bind(from_id)
        .execute(&*self.pool)
        .await
        .context("Failed to preserve candles during reconciliation")?;

        sqlx::query!("DELETE FROM candles WHERE asset_id = ?1", from_id)
            .execute(&*self.pool)
            .await
            .context("Failed to remove duplicate candles during reconciliation")?;

        Ok(())
    }

    async fn delete_asset_by_id(&self, id: i64) -> anyhow::Result<()> {
        let mut tx = self
            .pool
            .begin()
            .await
            .context("Failed to begin delete transaction")?;
        sqlx::query!("DELETE FROM latest_quotes WHERE asset_id = ?1", id)
            .execute(&mut *tx)
            .await
            .context("Failed to delete latest_quotes for asset")?;
        sqlx::query!("DELETE FROM candles WHERE asset_id = ?1", id)
            .execute(&mut *tx)
            .await
            .context("Failed to delete candles for asset")?;
        sqlx::query!("DELETE FROM assets WHERE id = ?1", id)
            .execute(&mut *tx)
            .await
            .context("Failed to delete asset")?;
        tx.commit()
            .await
            .context("Failed to commit delete transaction")?;
        Ok(())
    }

    async fn update_provider_identity(
        &self,
        id: i64,
        provider: &str,
        provider_id: &str,
    ) -> anyhow::Result<()> {
        let updated_at = chrono::Utc::now().to_rfc3339();
        sqlx::query!(
            "UPDATE assets SET provider = ?1, provider_id = ?2, updated_at = ?3 WHERE id = ?4",
            provider,
            provider_id,
            updated_at,
            id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to update asset provider identity")?;
        Ok(())
    }

    async fn merge_catalog_name(&self, id: i64, catalog_name: &str) -> anyhow::Result<()> {
        let updated_at = chrono::Utc::now().to_rfc3339();
        sqlx::query!(
            "UPDATE assets SET catalog_name = ?1, updated_at = ?2 WHERE id = ?3 AND (catalog_name IS NULL OR catalog_name = '')",
            catalog_name,
            updated_at,
            id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to merge catalog name")?;
        Ok(())
    }

    async fn update_crypto_name(
        &self,
        id: i64,
        name: &str,
        catalog_name: &str,
    ) -> anyhow::Result<()> {
        let updated_at = chrono::Utc::now().to_rfc3339();
        sqlx::query!(
            "UPDATE assets SET name = ?1, catalog_name = ?2, updated_at = ?3 WHERE id = ?4",
            name,
            catalog_name,
            updated_at,
            id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to update crypto asset name")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePool;

    async fn setup_test_db() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");
        pool
    }

    #[tokio::test]
    async fn test_find_by_symbol_any_prefers_stock_over_crypto() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('AAPL', 'Apple CoinGecko', 'Crypto', 'apple-cg', 'CoinGecko', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert cg");

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('AAPL', 'Apple Finnhub', 'Stock', 'AAPL', 'Finnhub', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert fh");

        let result = repo.find_by_symbol_any("AAPL").await.expect("query ok");
        assert!(result.is_some());
        let asset = result.unwrap();
        assert_eq!(asset.symbol, "AAPL");
        assert_eq!(asset.provider, "Finnhub");
        assert_eq!(asset.asset_type, "Stock");
    }

    #[tokio::test]
    async fn test_find_by_symbol_any_deterministic_canonical_selection() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('DUPTEST', 'Dup Test', 'Stock', 'DUPTEST', 'TwelveData', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert td");

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('DUPTEST', 'Dup Finnhub', 'Stock', 'DUPTEST-FH', 'Finnhub', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert fh");

        for _ in 0..3 {
            let result = repo.find_by_symbol_any("DUPTEST").await.expect("query ok");
            assert!(result.is_some());
            let asset = result.unwrap();
            assert_eq!(asset.symbol, "DUPTEST");
            assert_eq!(
                asset.provider, "Finnhub",
                "canonical provider for Stock must be Finnhub (quality=100), not TwelveData"
            );
            assert_eq!(
                asset.provider_id, "DUPTEST-FH",
                "provider_id must be from the canonical Finnhub row, not an arbitrary duplicate row"
            );
        }
    }

    #[tokio::test]
    async fn test_find_by_symbol_any_deterministic_crypto_canonical() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('DUPTEST', 'Dup Finnhub Crypto', 'Crypto', 'dumbfinnhub', 'Finnhub', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert fh crypto");

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('DUPTEST', 'Dup CoinGecko Crypto', 'Crypto', 'dumbcg', 'CoinGecko', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert cg crypto");

        for _ in 0..3 {
            let result = repo.find_by_symbol_any("DUPTEST").await.expect("query ok");
            assert!(result.is_some());
            let asset = result.unwrap();
            assert_eq!(asset.symbol, "DUPTEST");
            assert_eq!(
                asset.provider, "CoinGecko",
                "canonical provider for Crypto must be CoinGecko (quality=100), not Finnhub"
            );
            assert_eq!(
                asset.provider_id, "dumbcg",
                "provider_id must be from the canonical CoinGecko row"
            );
        }
    }

    #[tokio::test]
    async fn test_find_by_symbol_any_deterministic_single_row() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('SINGLE', 'Single Row', 'Stock', 'SINGLE', 'Finnhub', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert single");

        for _ in 0..3 {
            let result = repo.find_by_symbol_any("SINGLE").await.expect("query ok");
            assert!(result.is_some());
            let asset = result.unwrap();
            assert_eq!(asset.symbol, "SINGLE");
            assert_eq!(asset.provider, "Finnhub");
            assert_eq!(asset.provider_id, "SINGLE");
        }
    }

    #[tokio::test]
    async fn test_find_by_symbol_requires_provider() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('AAPL', 'Apple CoinGecko', 'Crypto', 'apple-cg', 'CoinGecko', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert cg");

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('AAPL', 'Apple Finnhub', 'Stock', 'AAPL', 'Finnhub', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert fh");

        let result = repo
            .find_by_symbol("AAPL", "Finnhub")
            .await
            .expect("query ok");
        assert!(result.is_some());
        let asset = result.unwrap();
        assert_eq!(asset.provider, "Finnhub");
        assert_eq!(asset.name, "Apple Finnhub");
    }

    #[tokio::test]
    async fn test_find_by_symbol_any_selects_crypto_when_only_crypto_exists() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'Bitcoin', 'Crypto', 'bitcoin', 'CoinGecko', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert btc");

        let result = repo.find_by_symbol_any("BTC").await.expect("query ok");
        assert!(result.is_some());
        let asset = result.unwrap();
        assert_eq!(asset.symbol, "BTC");
        assert_eq!(asset.provider, "CoinGecko");
        assert_eq!(asset.asset_type, "Crypto");
    }

    #[tokio::test]
    async fn test_find_by_symbol_any_cryptos_stay_crypto_with_finnhub_present() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'Bitcoin', 'Crypto', 'bitcoin', 'CoinGecko', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert cg btc");

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'Bitcoin Finnhub', 'Crypto', 'BTC', 'Finnhub', datetime('now'))"
        )
        .execute(&*repo.pool)
        .await
        .expect("insert fh btc");

        let result = repo.find_by_symbol_any("BTC").await.expect("query ok");
        assert!(result.is_some());
        let asset = result.unwrap();
        assert_eq!(asset.symbol, "BTC");
        assert_eq!(asset.asset_type, "Crypto");
        assert_eq!(
            asset.provider, "CoinGecko",
            "canonical crypto provider must remain CoinGecko"
        );
    }

    #[tokio::test]
    async fn test_find_by_symbol_any_multiple_tickers_stock_over_crypto() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        // Insert both Crypto and Stock representations for several tickers
        let tickers = ["MSFT", "GOOGL", "AMZN", "TSLA"];
        for &ticker in &tickers {
            let crypto_name = format!("{} Token", ticker);
            let crypto_provider_id = format!("{}-token", ticker.to_lowercase());
            sqlx::query(
                "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?1, ?2, 'Crypto', ?3, 'CoinGecko', datetime('now'))",
            )
            .bind(ticker)
            .bind(crypto_name)
            .bind(crypto_provider_id)
            .execute(&*repo.pool)
            .await
            .expect("insert crypto");

            let stock_name = format!("{} Corp", ticker);
            sqlx::query(
                "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?1, ?2, 'Stock', ?3, 'Finnhub', datetime('now'))",
            )
            .bind(ticker)
            .bind(stock_name)
            .bind(ticker)
            .execute(&*repo.pool)
            .await
            .expect("insert stock");
        }

        for &ticker in &tickers {
            let result = repo.find_by_symbol_any(ticker).await.expect("query ok");
            assert!(result.is_some(), "ticker {} should resolve", ticker);
            let asset = result.unwrap();
            assert_eq!(
                asset.asset_type, "Stock",
                "ticker {} should resolve to Stock, not Crypto", ticker
            );
            assert_eq!(
                asset.provider, "Finnhub",
                "ticker {} should resolve to Finnhub provider", ticker
            );
        }
    }

    #[tokio::test]
    async fn test_find_by_provider_id_returns_canonical_bitcoin() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'Bitcoin', 'Crypto', 'bitcoin', 'CoinGecko', datetime('now'))",
        )
        .execute(&*repo.pool)
        .await
        .expect("insert bitcoin");

        let result = repo
            .find_by_provider_id("CoinGecko", "bitcoin")
            .await
            .expect("query ok");
        assert!(result.is_some(), "bitcoin must be found by provider_id");
        let asset = result.unwrap();
        assert_eq!(asset.provider_id, "bitcoin");
        assert_eq!(asset.provider, "CoinGecko");
        assert_eq!(asset.asset_type, "Crypto");
    }

    #[tokio::test]
    async fn test_find_by_provider_id_does_not_select_wrong_coin() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'Bitcoin', 'Crypto', 'bitcoin', 'CoinGecko', datetime('now'))",
        )
        .execute(&*repo.pool)
        .await
        .expect("insert bitcoin");

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'BTC Wallet', 'Crypto', 'btc-wallet', 'CoinGecko', datetime('now'))",
        )
        .execute(&*repo.pool)
        .await
        .expect("insert btc-wallet");

        let result = repo
            .find_by_provider_id("CoinGecko", "bitcoin")
            .await
            .expect("query ok");
        assert!(result.is_some(), "bitcoin must be found");
        let asset = result.unwrap();
        assert_eq!(asset.provider_id, "bitcoin", "must select canonical bitcoin, not btct-wallet");
    }

    #[tokio::test]
    async fn test_find_by_symbol_filters_by_provider() {
        let pool = setup_test_db().await;
        let repo = SqliteAssetRepository::new(Arc::new(pool));

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'Bitcoin', 'Crypto', 'bitcoin', 'CoinGecko', datetime('now'))",
        )
        .execute(&*repo.pool)
        .await
        .expect("insert cg btc");

        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('BTC', 'Bitcoin Finnhub', 'Crypto', 'BTC', 'Finnhub', datetime('now'))",
        )
        .execute(&*repo.pool)
        .await
        .expect("insert fh btc");

        let result = repo.find_by_symbol("BTC", "CoinGecko").await.expect("query ok");
        assert!(result.is_some(), "BTC CoinGecko must be found");
        let asset = result.unwrap();
        assert_eq!(asset.provider, "CoinGecko");
        assert_eq!(asset.provider_id, "bitcoin");
    }
}
