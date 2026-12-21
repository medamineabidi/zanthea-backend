use crate::database::repositories::{AssetRepository, SqliteAssetRepository};
use crate::models::{
    AssetProfile,
    asset_identity::AssetIdentity,
    asset_metadata::{AssetClass, AssetMetadata},
};
use crate::services::logo_resolver::LogoResolver;
use crate::services::provider_manager::ProviderManager;
use crate::services::ticker_norm::{canonical_name, normalize_display_name};
use std::sync::Arc;

#[derive(Clone)]
pub struct AssetProfileService {
    provider_manager: ProviderManager,
    logo_resolver: LogoResolver,
    asset_repo: Arc<SqliteAssetRepository>,
}

impl AssetProfileService {
    pub fn new(
        provider_manager: ProviderManager,
        logo_resolver: LogoResolver,
        asset_repo: Arc<SqliteAssetRepository>,
    ) -> Self {
        Self {
            provider_manager,
            logo_resolver,
            asset_repo,
        }
    }

    pub fn logo_resolver(&self) -> &LogoResolver {
        &self.logo_resolver
    }

    /// Get profile for an asset identity.
    ///
    /// Uses the provider manager to resolve metadata through the correct provider chain.
    pub async fn get_profile(
        &self,
        identity: &AssetIdentity,
    ) -> anyhow::Result<Option<AssetProfile>> {
        let rid = crate::trace::request_id();
        eprintln!(
            "[RID={}] [ENTER] service=AssetProfileService::get_profile",
            rid
        );
        let t0 = std::time::Instant::now();

        let meta: Option<AssetProfile> = self
            .provider_manager
            .get_metadata(
                &identity.symbol,
                &identity.provider,
                &identity.provider_id,
                &identity.asset_type,
                identity.exchange.as_deref(),
            )
            .await?
            .map(|m| m.into());
        let mut result = Ok(meta);
        eprintln!(
            "[RID={}] [EXIT] service=AssetProfileService::get_profile elapsed_ms={}",
            rid,
            t0.elapsed().as_millis()
        );

        if let Ok(Some(ref mut profile)) = result {
            if profile.logo_url.is_none() {
                if let Some(url) = self
                    .logo_resolver
                    .resolve(&profile.symbol, &profile.asset_type)
                    .await
                {
                    profile.logo_url = Some(url);
                } else if let Ok(Some(existing)) = self
                    .asset_repo
                    .find_by_provider_id(&identity.provider, &identity.provider_id)
                    .await
                {
                    if existing.logo_url.is_some() {
                        profile.logo_url = existing.logo_url;
                    }
                }
            }
        }

        result
    }

    /// Get or refresh profile.
    ///
    /// Returns the cached profile if available, otherwise fetches from providers.
    /// This is the preferred entry point for metadata retrieval.
    pub async fn get_or_refresh(
        &self,
        identity: &AssetIdentity,
    ) -> anyhow::Result<Option<AssetProfile>> {
        self.get_profile(identity).await
    }
}

impl From<AssetMetadata> for AssetProfile {
    fn from(meta: AssetMetadata) -> Self {
        let canonical = canonical_name(&meta.ticker);
        let display_name = canonical.unwrap_or_else(|| normalize_display_name(&meta.name));
        Self {
            symbol: meta.ticker,
            asset_type: match meta.asset_class {
                AssetClass::Crypto => "Crypto".to_string(),
                AssetClass::Stock => "Stock".to_string(),
                AssetClass::Etf => "ETF".to_string(),
                AssetClass::Commodity => "Commodity".to_string(),
                AssetClass::Forex => "Forex".to_string(),
                AssetClass::Index => "Index".to_string(),
                AssetClass::Other => "Other".to_string(),
            },
            provider: meta.provider,
            provider_id: meta.provider_id,
            name: display_name,
            description: None,
            logo_url: meta.logo_url,
            exchange: if meta.exchange.is_empty() {
                None
            } else {
                Some(meta.exchange)
            },
            currency: if meta.currency.is_empty()
                || meta.currency.eq_ignore_ascii_case("Unknown")
            {
                None
            } else {
                Some(meta.currency)
            },
            country: meta.country,
            sector: meta.sector,
            industry: meta.industry,
            volume: meta.volume,
            market_cap: meta.market_cap,
            market_cap_rank: meta.market_cap_rank,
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
            genesis_date: meta.genesis_date,
            ipo_date: meta.ipo_date,
            last_refresh: chrono::Utc::now(),
        }
    }
}

impl From<AssetProfile> for AssetMetadata {
    fn from(profile: AssetProfile) -> Self {
        let asset_class = match profile.asset_type.as_str() {
            "Crypto" => AssetClass::Crypto,
            "Stock" => AssetClass::Stock,
            "ETF" => AssetClass::Etf,
            "Commodity" => AssetClass::Commodity,
            "Forex" => AssetClass::Forex,
            "Index" => AssetClass::Index,
            _ => AssetClass::Other,
        };

        Self {
            ticker: profile.symbol,
            name: profile.name,
            provider: profile.provider,
            provider_id: profile.provider_id,
            asset_class,
            exchange: profile.exchange.unwrap_or_default(),
            currency: profile.currency.unwrap_or_default(),
            ath: profile.ath,
            atl: profile.atl,
            market_cap: profile.market_cap,
            volume: profile.volume,
            pe_ratio: profile.pe_ratio,
            eps: profile.eps,
            dividend_yield: profile.dividend_yield,
            shares_outstanding: profile.shares_outstanding,
            beta: profile.beta,
            forward_pe: profile.forward_pe,
            ev_revenue: profile.ev_revenue,
            ev_ebitda: profile.ev_ebitda,
            gross_margin: profile.gross_margin,
            operating_margin: profile.operating_margin,
            net_profit_margin: profile.net_profit_margin,
            revenue_growth_yoy: profile.revenue_growth_yoy,
            eps_growth_yoy: profile.eps_growth_yoy,
            current_ratio: profile.current_ratio,
            debt_equity_ratio: profile.debt_equity_ratio,
            week_52_high: profile.week_52_high,
            week_52_low: profile.week_52_low,
            ipo_date: profile.ipo_date,
            sector: profile.sector,
            industry: profile.industry,
            country: profile.country,
            fdv: profile.fdv,
            circulating_supply: profile.circulating_supply,
            market_cap_rank: profile.market_cap_rank,
            total_supply: profile.total_supply,
            max_supply: profile.max_supply,
            genesis_date: profile.genesis_date,
            logo_url: profile.logo_url,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::MarketDbCache;
    use crate::database::repositories::{AssetRepository, SqliteAssetRepository};
    use crate::providers::{MarketDataProvider, ProviderRouter};
    use crate::services::logo_resolver::LogoResolver;
    use crate::services::provider_manager::ProviderManager;
    use async_trait::async_trait;
    use sqlx::sqlite::SqlitePool;
    use std::collections::HashMap;
    use std::sync::Arc;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[derive(Clone)]
    struct FakeProvider {
        details: HashMap<String, crate::models::AssetDetails>,
    }

    #[async_trait]
    impl MarketDataProvider for FakeProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _t: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(&self, _t: &str, _d: &str) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _q: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            ticker: &str,
            provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            let key = format!("{}:{}", ticker, provider_id);
            Ok(self.details.get(&key).cloned())
        }

        async fn fetch_historical_range(
            &self,
            _t: &str,
            _p: &str,
            _s: &str,
            _e: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _t: &str,
            _p: &str,
            _s: &str,
            _e: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Ok(Vec::new())
        }
    }

    async fn setup_test_env(
        details: HashMap<String, crate::models::AssetDetails>,
        logo_base_url: impl Into<String> + Clone,
    ) -> (SqlitePool, Arc<SqliteAssetRepository>, AssetProfileService) {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        let asset_repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool.clone())));
        let cache = Arc::new(MarketDbCache::new(Arc::new(pool.clone())));

        let fake = FakeProvider { details };
        let router = ProviderRouter::new(
            Arc::new(fake.clone()),
            Arc::new(fake.clone()),
            Arc::new(fake.clone()),
            Arc::new(fake.clone()),
            Arc::new(fake.clone()),
            Arc::new(fake.clone()),
            true,
        );
        let pm = ProviderManager::new(router, cache);

        let resolver =
            LogoResolver::new_with_base_url("test-key".to_string(), logo_base_url.clone());
        let service = AssetProfileService::new(pm, resolver, asset_repo.clone());

        (pool, asset_repo, service)
    }

    fn meta(provider: &str, provider_id: &str, asset_class: AssetClass) -> AssetMetadata {
        AssetMetadata {
            ticker: provider_id.to_string(),
            name: format!(
                "{} {}",
                provider_id,
                match asset_class {
                    AssetClass::Stock => "Corp",
                    AssetClass::Etf => "ETF",
                    _ => "",
                }
            ),
            provider: provider.to_string(),
            provider_id: provider_id.to_string(),
            asset_class,
            exchange: "XNAS".into(),
            currency: "USD".into(),
            logo_url: None,
            ..Default::default()
        }
    }

    #[test]
    fn asset_metadata_logo_url_propagates_to_asset_profile() {
        let meta = AssetMetadata {
            ticker: "BTC".to_string(),
            name: "Bitcoin".to_string(),
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
            asset_class: AssetClass::Crypto,
            exchange: String::new(),
            currency: String::new(),
            logo_url: Some("https://example.com/btc.png".to_string()),
            ..Default::default()
        };

        let profile: AssetProfile = meta.into();
        assert_eq!(
            profile.logo_url,
            Some("https://example.com/btc.png".to_string())
        );
    }

    #[test]
    fn asset_metadata_missing_logo_url_produces_none_in_profile() {
        let meta = AssetMetadata {
            ticker: "AAPL".to_string(),
            name: "Apple Inc.".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "AAPL".to_string(),
            asset_class: AssetClass::Stock,
            exchange: String::new(),
            currency: String::new(),
            logo_url: None,
            ..Default::default()
        };

        let profile: AssetProfile = meta.into();
        assert_eq!(profile.logo_url, None);
    }

    #[test]
    fn asset_metadata_currency_unknown_becomes_none_in_profile() {
        let meta = AssetMetadata {
            ticker: "QQQ".to_string(),
            name: "Invesco QQQ Trust".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "QQQ".to_string(),
            asset_class: AssetClass::Etf,
            exchange: String::new(),
            currency: "Unknown".to_string(),
            logo_url: None,
            ..Default::default()
        };

        let profile: AssetProfile = meta.into();
        assert_eq!(
            profile.currency, None,
            "currency string 'Unknown' must not propagate to AssetProfile"
        );
    }

    #[test]
    fn asset_metadata_valid_currency_preserved_in_profile() {
        let meta = AssetMetadata {
            ticker: "QQQ".to_string(),
            name: "Invesco QQQ Trust".to_string(),
            provider: "TwelveData".to_string(),
            provider_id: "QQQ".to_string(),
            asset_class: AssetClass::Etf,
            exchange: String::new(),
            currency: "USD".to_string(),
            logo_url: None,
            ..Default::default()
        };

        let profile: AssetProfile = meta.into();
        assert_eq!(profile.currency, Some("USD".to_string()));
    }

    #[tokio::test]
    async fn existing_logo_preserved_when_metadata_logo_is_none() {
        let (pool, _repo, service) = setup_test_env(HashMap::new(), "https://img.logo.dev").await;

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, logo_url, updated_at) VALUES ('AAPL', 'Apple Inc', 'Stock', 'AAPL', 'Finnhub', 'https://old.example.com/aapl.png', datetime('now'))"
        )
        .execute(&pool)
        .await
        .expect("insert asset");

        let cache_key = "Finnhub:AAPL:Stock".to_string();
        service
            .provider_manager
            .put_test_metadata(cache_key, meta("Finnhub", "AAPL", AssetClass::Stock))
            .await;

        let identity = AssetIdentity::new("AAPL", "Finnhub", "AAPL", "Stock");
        let profile = service.get_profile(&identity).await.unwrap();

        assert!(profile.is_some());
        assert_eq!(
            profile.unwrap().logo_url,
            Some("https://old.example.com/aapl.png".to_string())
        );
    }

    #[tokio::test]
    async fn newly_resolved_logo_replaces_existing_logo() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/AAPL"))
            .respond_with(ResponseTemplate::new(200).insert_header("content-type", "image/jpeg"))
            .mount(&mock)
            .await;

        let (pool, _repo, service) = setup_test_env(HashMap::new(), mock.uri()).await;

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, logo_url, updated_at) VALUES ('AAPL', 'Apple Inc', 'Stock', 'AAPL', 'Finnhub', 'https://old.example.com/aapl.png', datetime('now'))"
        )
        .execute(&pool)
        .await
        .expect("insert asset");

        let cache_key = "Finnhub:AAPL:Stock".to_string();
        service
            .provider_manager
            .put_test_metadata(cache_key, meta("Finnhub", "AAPL", AssetClass::Stock))
            .await;

        let identity = AssetIdentity::new("AAPL", "Finnhub", "AAPL", "Stock");
        let profile = service.get_profile(&identity).await.unwrap();

        assert!(profile.is_some());
        let logo = profile.unwrap().logo_url;
        assert!(logo.is_some());
        let url = logo.unwrap();
        assert!(url.contains("/api/v1/logos/logo.dev/AAPL"), "URL must be a proxy path");
        assert!(!url.contains("token="), "URL must not contain API key");
    }

    #[tokio::test]
    async fn no_existing_logo_and_no_resolution_remains_none() {
        let (pool, _repo, service) = setup_test_env(HashMap::new(), "https://img.logo.dev").await;

        let cache_key = "Finnhub:AAPL:Stock".to_string();
        service
            .provider_manager
            .put_test_metadata(cache_key, meta("Finnhub", "AAPL", AssetClass::Stock))
            .await;

        let identity = AssetIdentity::new("AAPL", "Finnhub", "AAPL", "Stock");
        let profile = service.get_profile(&identity).await.unwrap();

        assert!(profile.is_some());
        assert_eq!(profile.unwrap().logo_url, None);
    }

    #[tokio::test]
    async fn midd_stock_and_etf_remain_isolated() {
        let (pool, _repo, service) = setup_test_env(HashMap::new(), "https://img.logo.dev").await;

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, logo_url, updated_at) VALUES ('MIDD', 'MIDD Stock', 'Stock', 'MIDD', 'Finnhub', 'https://old.example.com/midd-stock.png', datetime('now'))"
        )
        .execute(&pool)
        .await
        .expect("insert stock");

        sqlx::query!(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, logo_url, updated_at) VALUES ('MIDD', 'MIDD ETF', 'ETF', 'MIDD', 'TwelveData', 'https://old.example.com/midd-etf.png', datetime('now'))"
        )
        .execute(&pool)
        .await
        .expect("insert etf");

        let stock_key = "Finnhub:MIDD:Stock".to_string();
        service
            .provider_manager
            .put_test_metadata(stock_key, meta("Finnhub", "MIDD", AssetClass::Stock))
            .await;

        let etf_key = "TwelveData:MIDD:ETF".to_string();
        service
            .provider_manager
            .put_test_metadata(etf_key, meta("TwelveData", "MIDD", AssetClass::Etf))
            .await;

        let stock_identity = AssetIdentity::new("MIDD", "Finnhub", "MIDD", "Stock");
        let stock_profile = service.get_profile(&stock_identity).await.unwrap();
        assert!(stock_profile.is_some());
        assert_eq!(
            stock_profile.unwrap().logo_url,
            Some("https://old.example.com/midd-stock.png".to_string())
        );

        let etf_identity = AssetIdentity::new("MIDD", "TwelveData", "MIDD", "ETF");
        let etf_profile = service.get_profile(&etf_identity).await.unwrap();
        assert!(etf_profile.is_some());
        assert_eq!(
            etf_profile.unwrap().logo_url,
            Some("https://old.example.com/midd-etf.png".to_string())
        );
    }
}
