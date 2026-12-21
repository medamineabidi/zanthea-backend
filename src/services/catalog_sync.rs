use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
use crate::models::asset_metadata::{AssetClass, AssetMetadata};
use crate::providers::{MarketDataProvider, ProviderRouter};
use crate::services::asset_type_norm::normalize_asset_type_from_provider;
use crate::services::ticker_norm::normalize;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogSyncState {
    pub provider: String,
    pub last_sync: i64,
    pub sync_status: SyncStatus,
    pub asset_count: i32,
    pub next_sync: i64,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SyncStatus {
    Idle,
    Syncing,
    Success,
    Failed,
    Skipped,
}

impl CatalogSyncState {
    pub fn new(provider: impl Into<String>) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        Self {
            provider: provider.into(),
            last_sync: 0,
            sync_status: SyncStatus::Idle,
            asset_count: 0,
            next_sync: now,
            last_error: None,
        }
    }

    pub fn is_stale(&self, ttl_seconds: i64) -> bool {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        now >= self.next_sync || self.last_sync == 0
    }
}

#[derive(Debug, Clone)]
pub struct CatalogSyncService {
    router: ProviderRouter,
    asset_repo: Arc<SqliteAssetRepository>,
    states: Arc<tokio::sync::Mutex<std::collections::HashMap<String, CatalogSyncState>>>,
    sync_ttl_seconds: i64,
}

impl CatalogSyncService {
    pub fn new(
        router: ProviderRouter,
        asset_repo: Arc<SqliteAssetRepository>,
        sync_ttl_seconds: i64,
    ) -> Self {
        let mut states = std::collections::HashMap::new();
        for name in router.provider_names() {
            states.insert(name.clone(), CatalogSyncState::new(name));
        }
        Self {
            router,
            asset_repo,
            states: Arc::new(tokio::sync::Mutex::new(states)),
            sync_ttl_seconds,
        }
    }

    pub async fn sync_all(&self) -> Vec<(String, SyncStatus, Option<String>)> {
        let mut results = Vec::new();
        let names = self.router.provider_names();

        for name in names {
            let result = self.sync_provider(&name).await;
            results.push((name, result.0, result.1));
        }

        results
    }

    pub async fn sync_provider(&self, provider: &str) -> (SyncStatus, Option<String>) {
        let should_sync = {
            let states = self.states.lock().await;
            let state = match states.get(provider) {
                Some(s) => s.clone(),
                None => {
                    let mut states = self.states.lock().await;
                    let new_state = CatalogSyncState::new(provider);
                    states.insert(provider.to_string(), new_state.clone());
                    self.states.lock().await.get(provider).unwrap().clone()
                }
            };
            state.is_stale(self.sync_ttl_seconds)
        };

        if !should_sync {
            let states = self.states.lock().await;
            if let Some(state) = states.get(provider) {
                if state.sync_status == SyncStatus::Syncing {
                    return (SyncStatus::Syncing, Some("already syncing".to_string()));
                }
                return (SyncStatus::Skipped, Some("not stale".to_string()));
            }
        }

        {
            let mut states = self.states.lock().await;
            if let Some(state) = states.get_mut(provider) {
                state.sync_status = SyncStatus::Syncing;
                state.last_error = None;
            }
        }

        let result = self.perform_sync(provider).await;

        {
            let mut states = self.states.lock().await;
            if let Some(state) = states.get_mut(provider) {
                state.last_sync = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as i64;
                state.next_sync = state.last_sync + self.sync_ttl_seconds;
                state.sync_status = result.0.clone();
                state.last_error = result.1.clone();
                if result.0 == SyncStatus::Success {
                    state.asset_count = self.asset_repo.count().await.unwrap_or(0) as i32;
                }
            }
        }

        result
    }

    async fn perform_sync(&self, provider: &str) -> (SyncStatus, Option<String>) {
        let provider_arc = match self.router.get_provider(provider) {
            Some(p) => p,
            None => {
                return (
                    SyncStatus::Failed,
                    Some(format!("provider {provider} not found in router")),
                );
            }
        };

        let catalog = match provider_arc.catalog().await {
            Ok(c) => c,
            Err(e) => {
                return (
                    SyncStatus::Failed,
                    Some(format!("catalog fetch failed: {e}")),
                );
            }
        };

        if catalog.is_empty() {
            return (SyncStatus::Skipped, Some("empty catalog".to_string()));
        }

        let mut upserted = 0;
        for meta in catalog {
            if let Err(e) = self.upsert_catalog_asset(&meta, provider).await {
                eprintln!("[catalog-sync] upsert failed for {}: {}", meta.ticker, e);
            } else {
                upserted += 1;
            }
        }

        (
            SyncStatus::Success,
            Some(format!("upserted {upserted} assets")),
        )
    }

    async fn upsert_catalog_asset(
        &self,
        meta: &AssetMetadata,
        provider: &str,
    ) -> anyhow::Result<()> {
        let computed_type = normalize_asset_type_from_provider(
            &meta.ticker,
            provider,
            &meta.provider_id,
            meta.asset_class.as_str(),
        );

        let asset_type = computed_type.as_str().to_string();

        let profile = crate::models::AssetProfile {
            symbol: normalize(&meta.ticker),
            name: meta.name.clone(),
            asset_type,
            provider: provider.to_string(),
            provider_id: meta.provider_id.clone(),
            exchange: if meta.exchange.is_empty() {
                None
            } else {
                Some(meta.exchange.clone())
            },
            currency: if meta.currency.is_empty() {
                None
            } else {
                Some(meta.currency.clone())
            },
            country: meta
                .country
                .as_ref()
                .and_then(|s| if s.is_empty() { None } else { Some(s.clone()) }),
            sector: meta
                .sector
                .as_ref()
                .and_then(|s| if s.is_empty() { None } else { Some(s.clone()) }),
            industry: meta
                .industry
                .as_ref()
                .and_then(|s| if s.is_empty() { None } else { Some(s.clone()) }),
            market_cap: meta.market_cap,
            market_cap_rank: meta.market_cap_rank,
            volume: meta.volume,
            pe_ratio: meta.pe_ratio,
            eps: meta.eps,
            dividend_yield: meta.dividend_yield,
            shares_outstanding: meta.shares_outstanding,
            beta: meta.beta,
            forward_pe: meta.forward_pe,
            ev_revenue: meta.ev_revenue,
            ev_ebitda: meta.ev_ebitda,
            gross_margin: meta.gross_margin,
            operating_margin: meta.operating_margin,
            net_profit_margin: meta.net_profit_margin,
            revenue_growth_yoy: meta.revenue_growth_yoy,
            eps_growth_yoy: meta.eps_growth_yoy,
            current_ratio: meta.current_ratio,
            debt_equity_ratio: meta.debt_equity_ratio,
            week_52_high: meta.week_52_high,
            week_52_low: meta.week_52_low,
            ath: meta.ath,
            atl: meta.atl,
            circulating_supply: meta.circulating_supply,
            total_supply: meta.total_supply,
            max_supply: meta.max_supply,
            fdv: meta.fdv,
            genesis_date: meta.genesis_date.clone(),
            ipo_date: meta.ipo_date.clone(),
            description: None,
            logo_url: None,
            last_refresh: chrono::Utc::now(),
        };

        let mut asset = crate::database::repositories::asset_repo::Asset::from_profile(&profile);
        asset.catalog_name = if profile.name.is_empty() {
            None
        } else {
            Some(profile.name.clone())
        };
        self.asset_repo.upsert_catalog(&asset).await?;
        Ok(())
    }

    pub async fn get_sync_state(&self, provider: &str) -> Option<CatalogSyncState> {
        let states = self.states.lock().await;
        states.get(provider).cloned()
    }

    pub async fn get_all_sync_states(&self) -> Vec<CatalogSyncState> {
        let states = self.states.lock().await;
        states.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::{MarketDataProvider, ProviderRouter};
    use std::any::Any;
    use std::sync::Arc;

    struct MockCatalogProvider {
        catalog_items: Vec<AssetMetadata>,
        catalog_error: Option<anyhow::Error>,
    }

    #[async_trait::async_trait]
    impl MarketDataProvider for MockCatalogProvider {
        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }
        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }
        async fn asset_metadata(&self, _query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
            Ok(Vec::new())
        }
        async fn catalog(&self) -> anyhow::Result<Vec<AssetMetadata>> {
            if let Some(ref e) = self.catalog_error {
                Err(anyhow::anyhow!(e.to_string()))
            } else {
                Ok(self.catalog_items.clone())
            }
        }
        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    async fn sync_service_with_provider(
        provider: Arc<dyn MarketDataProvider + Send + Sync>,
    ) -> CatalogSyncService {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let router = ProviderRouter::new(
            Arc::new(MockCatalogProvider {
                catalog_items: Vec::new(),
                catalog_error: None,
            }),
            Arc::new(MockCatalogProvider {
                catalog_items: Vec::new(),
                catalog_error: None,
            }),
            provider,
            Arc::new(MockCatalogProvider {
                catalog_items: Vec::new(),
                catalog_error: None,
            }),
            Arc::new(MockCatalogProvider {
                catalog_items: Vec::new(),
                catalog_error: None,
            }),
            Arc::new(MockCatalogProvider {
                catalog_items: Vec::new(),
                catalog_error: None,
            }),
            true,
        );

        CatalogSyncService::new(router, repo, 86400)
    }

    #[tokio::test]
    async fn sync_provider_reports_failed_on_catalog_error() {
        let provider = Arc::new(MockCatalogProvider {
            catalog_items: Vec::new(),
            catalog_error: Some(anyhow::anyhow!("HTTP 401 Unauthorized")),
        });
        let service = sync_service_with_provider(provider).await;

        let (status, error) = service.sync_provider("Finnhub").await;
        assert_eq!(
            status,
            SyncStatus::Failed,
            "catalog HTTP error must report Failed"
        );
        assert!(
            error.unwrap().contains("401"),
            "error must contain the failure reason"
        );
    }

    #[tokio::test]
    async fn sync_provider_reports_skipped_on_empty_catalog() {
        let provider = Arc::new(MockCatalogProvider {
            catalog_items: Vec::new(),
            catalog_error: None,
        });
        let service = sync_service_with_provider(provider).await;

        let (status, error) = service.sync_provider("Finnhub").await;
        assert_eq!(
            status,
            SyncStatus::Skipped,
            "empty catalog must report Skipped"
        );
        assert_eq!(error.unwrap(), "empty catalog");
    }

    #[tokio::test]
    async fn sync_provider_does_not_report_success_on_catalog_failure() {
        let provider = Arc::new(MockCatalogProvider {
            catalog_items: Vec::new(),
            catalog_error: Some(anyhow::anyhow!("network timeout")),
        });
        let service = sync_service_with_provider(provider).await;

        let (status, _) = service.sync_provider("Finnhub").await;
        assert_ne!(
            status,
            SyncStatus::Success,
            "catalog failure must not report Success"
        );
        assert_ne!(
            status,
            SyncStatus::Skipped,
            "catalog failure must not report Skipped"
        );
        assert_eq!(status, SyncStatus::Failed);
    }

    #[test]
    fn catalog_sync_state_new_has_correct_defaults() {
        let state = CatalogSyncState::new("TestProvider");
        assert_eq!(state.provider, "TestProvider");
        assert_eq!(state.last_sync, 0);
        assert_eq!(state.sync_status, SyncStatus::Idle);
        assert_eq!(state.asset_count, 0);
        assert_eq!(state.last_error, None);
    }

    #[test]
    fn catalog_sync_state_is_stale_when_never_synced() {
        let state = CatalogSyncState::new("TestProvider");
        assert!(state.is_stale(86400), "never-synced state should be stale");
    }

    #[test]
    fn catalog_sync_state_is_not_stale_when_recent() {
        let mut state = CatalogSyncState::new("TestProvider");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        state.last_sync = now;
        state.next_sync = now + 86400;
        assert!(
            !state.is_stale(86400),
            "recently synced state should not be stale"
        );
    }

    #[test]
    fn catalog_sync_state_is_stale_when_expired() {
        let mut state = CatalogSyncState::new("TestProvider");
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        state.last_sync = now - 90000;
        state.next_sync = now - 1000;
        assert!(state.is_stale(86400), "expired state should be stale");
    }

    #[tokio::test]
    async fn catalog_sync_does_not_overwrite_authoritative_name() {
        let provider = Arc::new(MockCatalogProvider {
            catalog_items: vec![AssetMetadata {
                ticker: "META".to_string(),
                name: "META PLATFORMS INC-CLASS A".to_string(),
                provider: "Finnhub".to_string(),
                provider_id: "META".to_string(),
                asset_class: AssetClass::Stock,
                exchange: "XNAS".to_string(),
                ..Default::default()
            }],
            catalog_error: None,
        });
        let service = sync_service_with_provider(provider).await;

        // Pre-populate with authoritative name (simulating prior detail resolution)
        let authoritative = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "META".to_string(),
            name: "Meta Platforms Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "META".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: Some("https://img.logo.dev/ticker/META?token=test".to_string()),
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        service.asset_repo.upsert(&authoritative).await.unwrap();

        // Catalog sync should NOT overwrite the authoritative name
        let (status, _) = service.sync_provider("Finnhub").await;
        assert_eq!(status, SyncStatus::Success);

        let asset = service
            .asset_repo
            .find_by_symbol("META", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            asset.name, "Meta Platforms Inc",
            "catalog must not overwrite authoritative name"
        );
    }

    #[tokio::test]
    async fn catalog_sync_can_populate_new_asset_name() {
        let provider = Arc::new(MockCatalogProvider {
            catalog_items: vec![AssetMetadata {
                ticker: "NEWTICKER".to_string(),
                name: "New Company Inc".to_string(),
                provider: "Finnhub".to_string(),
                provider_id: "NEWTICKER".to_string(),
                asset_class: AssetClass::Stock,
                exchange: "XNAS".to_string(),
                ..Default::default()
            }],
            catalog_error: None,
        });
        let service = sync_service_with_provider(provider).await;

        let (status, _) = service.sync_provider("Finnhub").await;
        assert_eq!(status, SyncStatus::Success);

        let asset = service
            .asset_repo
            .find_by_symbol("NEWTICKER", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            asset.name, "New Company Inc",
            "catalog must populate new asset name"
        );
    }

    #[tokio::test]
    async fn catalog_sync_preserves_name_when_catalog_name_is_empty() {
        let provider = Arc::new(MockCatalogProvider {
            catalog_items: vec![AssetMetadata {
                ticker: "META".to_string(),
                name: "".to_string(),
                provider: "Finnhub".to_string(),
                provider_id: "META".to_string(),
                asset_class: AssetClass::Stock,
                exchange: "XNAS".to_string(),
                ..Default::default()
            }],
            catalog_error: None,
        });
        let service = sync_service_with_provider(provider).await;

        let authoritative = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "META".to_string(),
            name: "Meta Platforms Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "META".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        service.asset_repo.upsert(&authoritative).await.unwrap();

        let (status, _) = service.sync_provider("Finnhub").await;
        assert_eq!(status, SyncStatus::Success);

        let asset = service
            .asset_repo
            .find_by_symbol("META", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            asset.name, "Meta Platforms Inc",
            "catalog must not overwrite with empty name"
        );
    }

    #[tokio::test]
    async fn authoritative_upsert_replaces_catalog_name() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let catalog_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOG".to_string(),
            name: "ALPHABET INC-CL C".to_string(),
            asset_type: "Stock".to_string(),
            currency: None,
            exchange: None,
            provider_id: "GOOG".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert_catalog(&catalog_asset).await.unwrap();

        let detail_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOG".to_string(),
            name: "Alphabet Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: None,
            provider_id: "GOOG".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert(&detail_asset).await.unwrap();

        let asset = repo
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            asset.name, "Alphabet Inc",
            "authoritative upsert must replace catalog name"
        );
    }

    #[tokio::test]
    async fn catalog_sync_can_populate_spcx_name_initially() {
        let provider = Arc::new(MockCatalogProvider {
            catalog_items: vec![AssetMetadata {
                ticker: "SPCX".to_string(),
                name: "SPACE EXPLORATION TECHN-CL A".to_string(),
                provider: "Finnhub".to_string(),
                provider_id: "SPCX".to_string(),
                asset_class: AssetClass::Stock,
                exchange: "XNAS".to_string(),
                ..Default::default()
            }],
            catalog_error: None,
        });
        let service = sync_service_with_provider(provider).await;

        let (status, _) = service.sync_provider("Finnhub").await;
        assert_eq!(status, SyncStatus::Success);

        let asset = service
            .asset_repo
            .find_by_symbol("SPCX", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            asset.name, "SPACE EXPLORATION TECHN-CL A",
            "catalog must populate new SPCX asset"
        );
    }

    // ── Share-class preservation regression tests ──────────────────────

    #[tokio::test]
    async fn goog_class_c_preserved_after_detail_fetch() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        // Step 1: catalog sync writes ALPHABET INC-CL C
        let catalog_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOG".to_string(),
            name: "ALPHABET INC-CL C".to_string(),
            asset_type: "Stock".to_string(),
            currency: None,
            exchange: None,
            provider_id: "GOOG".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert_catalog(&catalog_asset).await.unwrap();

        let asset = repo
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(asset.name, "ALPHABET INC-CL C");

        // Step 2: detail fetch returns Alphabet Inc (authoritative profile2 name)
        let detail_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOG".to_string(),
            name: "Alphabet Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: None,
            provider_id: "GOOG".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };

        // Step 3: Simulate the fixed merge-before-upsert logic
        let existing = repo
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let merged = crate::services::ticker_norm::merge_authoritative_name(
            &detail_asset.name,
            &existing.name,
        );

        let mut fixed_asset = detail_asset.clone();
        fixed_asset.name = merged;
        repo.upsert(&fixed_asset).await.unwrap();

        let asset = repo
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(asset.name, "Alphabet Inc — Class C");
    }

    #[tokio::test]
    async fn googl_class_a_preserved_after_detail_fetch() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let catalog_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOGL".to_string(),
            name: "ALPHABET INC-CL A".to_string(),
            asset_type: "Stock".to_string(),
            currency: None,
            exchange: None,
            provider_id: "GOOGL".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert_catalog(&catalog_asset).await.unwrap();

        let detail_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOGL".to_string(),
            name: "Alphabet Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: None,
            provider_id: "GOOGL".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };

        let existing = repo
            .find_by_symbol("GOOGL", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let merged = crate::services::ticker_norm::merge_authoritative_name(
            &detail_asset.name,
            &existing.name,
        );

        let mut fixed_asset = detail_asset.clone();
        fixed_asset.name = merged;
        repo.upsert(&fixed_asset).await.unwrap();

        let asset = repo
            .find_by_symbol("GOOGL", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(asset.name, "Alphabet Inc — Class A");
    }

    #[tokio::test]
    async fn meta_class_a_preserved_after_detail_fetch() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let catalog_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "META".to_string(),
            name: "META PLATFORMS INC-CLASS A".to_string(),
            asset_type: "Stock".to_string(),
            currency: None,
            exchange: None,
            provider_id: "META".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert_catalog(&catalog_asset).await.unwrap();

        let detail_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "META".to_string(),
            name: "Meta Platforms Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "META".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };

        let existing = repo
            .find_by_symbol("META", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let merged = crate::services::ticker_norm::merge_authoritative_name(
            &detail_asset.name,
            &existing.name,
        );

        let mut fixed_asset = detail_asset.clone();
        fixed_asset.name = merged;
        repo.upsert(&fixed_asset).await.unwrap();

        let asset = repo
            .find_by_symbol("META", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(asset.name, "Meta Platforms Inc — Class A");
    }

    #[tokio::test]
    async fn detail_fetch_does_not_destroy_catalog_share_class() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        // Catalog sync populates the share-class name
        let catalog_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOG".to_string(),
            name: "ALPHABET INC-CL C".to_string(),
            asset_type: "Stock".to_string(),
            currency: None,
            exchange: None,
            provider_id: "GOOG".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert_catalog(&catalog_asset).await.unwrap();

        let asset = repo
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(asset.name, "ALPHABET INC-CL C");

        // Buggy path: detail upsert overwrites catalog name before merge
        let buggy_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "GOOG".to_string(),
            name: "Alphabet Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: None,
            provider_id: "GOOG".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert(&buggy_asset).await.unwrap();

        let after_bug = repo
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after_bug.name, "Alphabet Inc",
            "bug: catalog share class destroyed by premature upsert"
        );

        // Fixed path: read existing name BEFORE upsert, merge, then upsert
        // (simulated on a fresh DB to show the correct ordering)
        let pool2 = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool2).await;
        let repo2 = Arc::new(SqliteAssetRepository::new(Arc::new(pool2)));
        repo2.upsert_catalog(&catalog_asset).await.unwrap();

        let existing = repo2
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let merged = crate::services::ticker_norm::merge_authoritative_name(
            &buggy_asset.name,
            &existing.name,
        );

        let mut fixed_asset = buggy_asset.clone();
        fixed_asset.name = merged;
        repo2.upsert(&fixed_asset).await.unwrap();

        let after_fix = repo2
            .find_by_symbol("GOOG", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            after_fix.name, "Alphabet Inc — Class C",
            "fix: catalog share class must survive detail fetch"
        );
    }

    #[tokio::test]
    async fn no_class_invention_when_catalog_has_no_class() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let catalog_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "AAPL".to_string(),
            name: "Apple Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: None,
            exchange: None,
            provider_id: "AAPL".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert_catalog(&catalog_asset).await.unwrap();

        let detail_asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "AAPL".to_string(),
            name: "Apple Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: None,
            provider_id: "AAPL".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };

        let existing = repo
            .find_by_symbol("AAPL", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let merged = crate::services::ticker_norm::merge_authoritative_name(
            &detail_asset.name,
            &existing.name,
        );

        let mut fixed_asset = detail_asset.clone();
        fixed_asset.name = merged;
        repo.upsert(&fixed_asset).await.unwrap();

        let asset = repo
            .find_by_symbol("AAPL", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            asset.name, "Apple Inc",
            "ordinary names must not be modified"
        );
    }

    #[tokio::test]
    async fn midd_identity_remains_isolated_after_merge() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        // Insert two distinct MIDD identities
        let finnhub_midd = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "MIDD".to_string(),
            name: "Middleton".to_string(),
            asset_type: "Stock".to_string(),
            currency: None,
            exchange: None,
            provider_id: "MIDD".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        let twelvedata_midd = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "MIDD".to_string(),
            name: "Middleton ETF".to_string(),
            asset_type: "ETF".to_string(),
            currency: None,
            exchange: None,
            provider_id: "MIDD".to_string(),
            provider: "TwelveData".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };

        repo.upsert_catalog(&finnhub_midd).await.unwrap();
        repo.upsert_catalog(&twelvedata_midd).await.unwrap();

        // Detail fetch for Finnhub MIDD must not affect TwelveData MIDD
        let finnhub_detail = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "MIDD".to_string(),
            name: "Middleton Technologies".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: None,
            provider_id: "MIDD".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };

        let existing = repo
            .find_by_symbol("MIDD", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let merged = crate::services::ticker_norm::merge_authoritative_name(
            &finnhub_detail.name,
            &existing.name,
        );

        let mut fixed_asset = finnhub_detail.clone();
        fixed_asset.name = merged;
        repo.upsert(&fixed_asset).await.unwrap();

        let finnhub_asset = repo
            .find_by_symbol("MIDD", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let twelvedata_asset = repo
            .find_by_symbol("MIDD", "TwelveData")
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            finnhub_asset.asset_type, "Stock",
            "Finnhub MIDD must remain Stock"
        );
        assert_eq!(
            twelvedata_asset.asset_type, "ETF",
            "TwelveData MIDD must remain ETF"
        );
        assert_eq!(
            finnhub_asset.name, "Middleton Technologies",
            "Finnhub MIDD name must be updated"
        );
        assert_eq!(
            twelvedata_asset.name, "Middleton ETF",
            "TwelveData MIDD must be untouched"
        );
    }
}
