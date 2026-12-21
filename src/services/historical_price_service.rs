use crate::database::repositories::asset_repo::Asset;
use crate::database::repositories::historical_price_repo::SqliteHistoricalPriceRepository;
use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;
use crate::providers::router::ProviderRouter;
use chrono::Datelike;
use chrono::NaiveDate;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceAdjustmentBasis {
    Raw,
    SplitAdjusted,
    DividendAdjusted,
    TotalReturn,
    Unknown,
}

impl PriceAdjustmentBasis {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::SplitAdjusted => "split_adjusted",
            Self::DividendAdjusted => "dividend_adjusted",
            Self::TotalReturn => "total_return",
            Self::Unknown => "unknown",
        }
    }

    pub fn from_str(value: &str) -> Self {
        match value {
            "raw" => Self::Raw,
            "split_adjusted" => Self::SplitAdjusted,
            "dividend_adjusted" => Self::DividendAdjusted,
            "total_return" => Self::TotalReturn,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationStaleness {
    Exact,
    PreviousTradingDay,
}

#[derive(Debug, Clone)]
pub struct HistoricalPriceObservation {
    pub provider: String,
    pub provider_id: String,
    pub symbol: String,
    pub asset_type: String,
    pub currency: CurrencyCode,
    pub unit: MoneyUnit,
    pub adjustment_basis: PriceAdjustmentBasis,
    pub actual_date: String,
    pub price: f64,
    pub retrieved_at: String,
}

#[derive(Debug, Clone)]
pub enum HistoricalPriceError {
    IncompleteMissingPrice,
    IncompatibleAdjustment,
    UnknownCurrency,
    StaleObservation,
    UnsupportedAssetClass,
    ProviderUnavailable,
    InvalidResponse,
}

pub struct HistoricalPriceService {
    pool: Arc<sqlx::sqlite::SqlitePool>,
    repo: Arc<SqliteHistoricalPriceRepository>,
    router: Arc<ProviderRouter>,
}

impl HistoricalPriceService {
    pub fn new(pool: Arc<sqlx::sqlite::SqlitePool>, router: Arc<ProviderRouter>) -> Self {
        Self {
            pool: pool.clone(),
            repo: Arc::new(SqliteHistoricalPriceRepository::new(pool)),
            router,
        }
    }

    pub fn adjustment_basis(provider: &str) -> PriceAdjustmentBasis {
        match provider {
            "CoinGecko" | "CoinCap" | "EODHD" => PriceAdjustmentBasis::Raw,
            "Finnhub" | "TwelveData" | "Massive" => PriceAdjustmentBasis::SplitAdjusted,
            _ => PriceAdjustmentBasis::Unknown,
        }
    }

    pub fn eligible(provider: &str) -> bool {
        matches!(provider, "CoinGecko" | "CoinCap" | "EODHD")
    }

    fn supported_asset_type(asset_type: &str) -> bool {
        matches!(asset_type, "Stock" | "ETF" | "Crypto" | "Commodity" | "Index")
    }

    pub async fn get_price(
        &self,
        asset: &Asset,
        requested_date: &str,
        force_refresh: bool,
    ) -> Result<Option<HistoricalPriceObservation>, HistoricalPriceError> {
        let currency = if let Some(currency) = asset.currency.as_deref() {
            CurrencyCode::from_str(currency).ok_or(HistoricalPriceError::UnknownCurrency)?
        } else if asset.asset_type.eq_ignore_ascii_case("Crypto") {
            CurrencyCode::USD
        } else {
            return Err(HistoricalPriceError::UnknownCurrency);
        };

        if !Self::supported_asset_type(&asset.asset_type) {
            return Err(HistoricalPriceError::UnsupportedAssetClass);
        }

        let unit = if asset.currency.as_deref() == Some("GBP")
            && asset.exchange.as_deref() == Some("LSE")
        {
            MoneyUnit::Minor
        } else {
            MoneyUnit::Standard
        };

        let chain = self
            .router
            .provider_chain_for_history(&asset.provider, &asset.asset_type);
        let eligible: Vec<_> = chain
            .into_iter()
            .filter(|(name, _)| Self::eligible(name))
            .collect();

        if eligible.is_empty() {
            return Err(HistoricalPriceError::IncompatibleAdjustment);
        }

        let is_crypto = asset.asset_type.eq_ignore_ascii_case("Crypto");

        if !force_refresh {
            for (provider_name, _) in &eligible {
                let basis = Self::adjustment_basis(provider_name);
                let candidates = self
                    .repo
                    .find_candidates(
                        provider_name,
                        &asset.provider_id,
                        &asset.symbol,
                        currency,
                        unit,
                        basis,
                        requested_date,
                    )
                    .await
                    .map_err(|_| HistoricalPriceError::ProviderUnavailable)?;
                let has_stale_candidates =
                    !candidates.is_empty() && candidates.iter().any(|o| o.actual_date.as_str() < requested_date);
                if let Some(cached) =
                    select_cached_price(candidates, requested_date, is_crypto)
                {
                    return Ok(Some(cached));
                }
                if has_stale_candidates {
                    return Err(HistoricalPriceError::StaleObservation);
                }
            }
        }

        let mut candidate_dates = vec![requested_date.to_string()];
        if !is_crypto {
            for days in 1..=2 {
                let Some(date) = subtract_days(requested_date, days) else {
                    break;
                };
                candidate_dates.push(date);
            }
        }

        for (provider_name, provider) in eligible {
            let basis = Self::adjustment_basis(&provider_name);
            for candidate in &candidate_dates {
                let price = match provider
                    .fetch_close_price(&asset.symbol, candidate)
                    .await
                {
                    Ok(price) => price,
                    Err(_) => continue,
                };
                if let Some(price) = price {
                    if price <= 0.0 || !price.is_finite() {
                        continue;
                    }

                    let actual_date = candidate.clone();
                    if actual_date != requested_date
                        && (!all_weekend_between(&actual_date, requested_date)
                            || date_gap_days(&actual_date, requested_date) > 2)
                    {
                        return Err(HistoricalPriceError::StaleObservation);
                    }

                    let observation = HistoricalPriceObservation {
                        provider: provider_name.clone(),
                        provider_id: asset.provider_id.clone(),
                        symbol: asset.symbol.clone(),
                        asset_type: asset.asset_type.clone(),
                        currency,
                        unit,
                        adjustment_basis: basis,
                        actual_date: actual_date.clone(),
                        price,
                        retrieved_at: chrono::Utc::now().to_rfc3339(),
                    };

                    let _ = self.repo.upsert(&observation).await;

                    return Ok(Some(observation));
                }
            }
        }

        Ok(None)
    }
}

fn subtract_days(date: &str, days: i64) -> Option<String> {
    let parsed = NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
    Some((parsed - chrono::Duration::days(days)).format("%Y-%m-%d").to_string())
}

fn all_weekend_between(start: &str, end: &str) -> bool {
    let Ok(start) = NaiveDate::parse_from_str(start, "%Y-%m-%d") else {
        return false;
    };
    let Ok(end) = NaiveDate::parse_from_str(end, "%Y-%m-%d") else {
        return false;
    };
    if start >= end {
        return false;
    }
    let mut date = start.succ_opt().unwrap_or(start);
    while date < end {
        let weekday = date.weekday();
        if weekday != chrono::Weekday::Sat && weekday != chrono::Weekday::Sun {
            return false;
        }
        date = date.succ_opt().unwrap_or(date);
    }
    true
}

fn select_cached_price(
    candidates: Vec<HistoricalPriceObservation>,
    requested_date: &str,
    is_crypto: bool,
) -> Option<HistoricalPriceObservation> {
    let exact = candidates.iter().find(|o| o.actual_date == requested_date);
    if let Some(obs) = exact {
        return Some(obs.clone());
    }
    if is_crypto {
        return None;
    }
    candidates.into_iter().find(|o| {
        o.actual_date.as_str() < requested_date
            && all_weekend_between(&o.actual_date, requested_date)
            && date_gap_days(&o.actual_date, requested_date) <= 2
    })
}

fn date_gap_days(start: &str, end: &str) -> i64 {
    let Ok(start) = NaiveDate::parse_from_str(start, "%Y-%m-%d") else {
        return i64::MAX;
    };
    let Ok(end) = NaiveDate::parse_from_str(end, "%Y-%m-%d") else {
        return i64::MAX;
    };
    (end - start).num_days()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::repositories::asset_repo::Asset;
    use crate::providers::router::ProviderRouter;
    use async_trait::async_trait;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockProvider {
        prices: std::collections::HashMap<String, Option<f64>>,
        calls: AtomicUsize,
        refresh_prices: Vec<Option<f64>>,
        error: bool,
    }

    impl MockProvider {
        fn constant(price: Option<f64>) -> Self {
            Self {
                prices: std::collections::HashMap::new(),
                calls: AtomicUsize::new(0),
                refresh_prices: vec![price],
                error: false,
            }
        }

        fn by_date(prices: std::collections::HashMap<String, Option<f64>>) -> Self {
            Self {
                prices,
                calls: AtomicUsize::new(0),
                refresh_prices: Vec::new(),
                error: false,
            }
        }

        fn failing() -> Self {
            Self {
                prices: std::collections::HashMap::new(),
                calls: AtomicUsize::new(0),
                refresh_prices: Vec::new(),
                error: true,
            }
        }

        fn with_refresh_prices(refresh_prices: Vec<Option<f64>>) -> Self {
            Self {
                prices: std::collections::HashMap::new(),
                calls: AtomicUsize::new(0),
                refresh_prices,
                error: false,
            }
        }
    }

    #[async_trait]
    impl crate::providers::MarketDataProvider for MockProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(&self, _tickers: &[String]) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(&self, _ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.error {
                return Err(anyhow::anyhow!("provider unavailable"));
            }
            if !self.refresh_prices.is_empty() {
                let idx = self.calls.load(Ordering::SeqCst).saturating_sub(1);
                if idx < self.refresh_prices.len() {
                    return Ok(self.refresh_prices[idx]);
                }
                return Ok(*self.refresh_prices.last().unwrap());
            }
            Ok(self.prices.get(date).copied().flatten())
        }

        async fn asset_metadata(&self, _query: &str) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }
    }

    struct MockDateProvider {
        prices: HashMap<String, Option<f64>>,
        calls: AtomicUsize,
        refresh_prices: Vec<Option<f64>>,
        error: bool,
    }

    impl MockDateProvider {
        fn new(prices: HashMap<String, Option<f64>>) -> Self {
            Self { prices, calls: AtomicUsize::new(0), refresh_prices: Vec::new(), error: false }
        }

        fn with_price(date: &str, price: f64) -> Self {
            let mut prices = HashMap::new();
            prices.insert(date.to_string(), Some(price));
            Self { prices, calls: AtomicUsize::new(0), refresh_prices: Vec::new(), error: false }
        }

        fn by_date(prices: HashMap<String, Option<f64>>) -> Self {
            Self { prices, calls: AtomicUsize::new(0), refresh_prices: Vec::new(), error: false }
        }

        fn constant(price: Option<f64>) -> Self {
            Self { prices: HashMap::new(), calls: AtomicUsize::new(0), refresh_prices: vec![price], error: false }
        }

        fn with_refresh_prices(refresh_prices: Vec<Option<f64>>) -> Self {
            Self { prices: HashMap::new(), calls: AtomicUsize::new(0), refresh_prices, error: false }
        }

        fn failing() -> Self {
            Self { prices: HashMap::new(), calls: AtomicUsize::new(0), refresh_prices: Vec::new(), error: true }
        }
    }

    #[async_trait]
    impl crate::providers::MarketDataProvider for MockDateProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(&self, _tickers: &[String]) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(&self, _ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.error {
                return Err(anyhow::anyhow!("provider unavailable"));
            }
            if !self.refresh_prices.is_empty() {
                let idx = self.calls.load(Ordering::SeqCst).saturating_sub(1);
                if idx < self.refresh_prices.len() {
                    return Ok(self.refresh_prices[idx]);
                }
                return Ok(*self.refresh_prices.last().unwrap());
            }
            Ok(self.prices.get(date).copied().flatten())
        }

        async fn asset_metadata(&self, _query: &str) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }
    }

    fn test_router(price: Option<f64>) -> Arc<ProviderRouter> {
        let provider = Arc::new(MockProvider::constant(price));
        Arc::new(ProviderRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            true,
        ))
    }

    fn stock_asset() -> Asset {
        Asset {
            id: Some(1),
            symbol: "AAPL".to_string(),
            name: "Apple".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "AAPL".to_string(),
            provider: "CoinGecko".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: "2024-01-01T00:00:00Z".to_string(),
        }
    }

    #[tokio::test]
    async fn historical_price_exact_date() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let service = HistoricalPriceService::new(Arc::new(pool), test_router(Some(100.0)));
        let asset = stock_asset();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap().unwrap();
        assert_eq!(result.actual_date, "2024-01-05");
        assert_eq!(result.price, 100.0);
        assert_eq!(result.adjustment_basis, PriceAdjustmentBasis::Raw);
    }

    #[tokio::test]
    async fn historical_price_missing_returns_none() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let service = HistoricalPriceService::new(Arc::new(pool), test_router(None));
        let asset = stock_asset();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn historical_price_weekend_fallback() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let mut prices = HashMap::new();
        prices.insert("2024-01-07".to_string(), None);
        prices.insert("2024-01-06".to_string(), None);
        prices.insert("2024-01-05".to_string(), Some(95.0));
        let provider = Arc::new(MockProvider::by_date(prices));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), true,
        )));
        let asset = stock_asset();

        let result = service.get_price(&asset, "2024-01-07", false).await.unwrap().unwrap();
        assert_eq!(result.actual_date, "2024-01-05");
        assert_eq!(result.price, 95.0);
    }

    #[tokio::test]
    async fn historical_price_missing_weekday_is_not_treated_as_holiday() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let mut prices = HashMap::new();
        prices.insert("2024-01-10".to_string(), None);
        prices.insert("2024-01-09".to_string(), None);
        prices.insert("2024-01-08".to_string(), Some(95.0));
        let provider = Arc::new(MockProvider::by_date(prices));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), true,
        )));
        let asset = stock_asset();

        let result = service.get_price(&asset, "2024-01-10", false).await;
        assert!(matches!(result, Err(HistoricalPriceError::StaleObservation)));
    }

    #[tokio::test]
    async fn historical_price_excessive_gap_returns_none() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let mut prices = HashMap::new();
        prices.insert("2024-01-05".to_string(), None);
        prices.insert("2024-01-04".to_string(), None);
        prices.insert("2024-01-03".to_string(), None);
        prices.insert("2024-01-02".to_string(), Some(95.0));
        let provider = Arc::new(MockProvider::by_date(prices));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), true,
        )));
        let asset = stock_asset();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn historical_price_crypto_requires_exact_date() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let mut prices = HashMap::new();
        prices.insert("2024-01-04".to_string(), Some(95.0));
        let provider = Arc::new(MockProvider::by_date(prices));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), true,
        )));
        let mut asset = stock_asset();
        asset.asset_type = "Crypto".to_string();
        asset.provider = "CoinGecko".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn historical_price_crypto_exact_date() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let mut prices = HashMap::new();
        prices.insert("2024-01-05".to_string(), Some(100.0));
        let provider = Arc::new(MockProvider::by_date(prices));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), true,
        )));
        let mut asset = stock_asset();
        asset.asset_type = "Crypto".to_string();
        asset.provider = "CoinGecko".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap().unwrap();
        assert_eq!(result.actual_date, "2024-01-05");
        assert_eq!(result.price, 100.0);
    }

    #[tokio::test]
    async fn historical_price_incompatible_adjustment() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            true,
        )));
        let mut asset = stock_asset();
        asset.provider = "TwelveData".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await;
        assert!(matches!(result, Err(HistoricalPriceError::IncompatibleAdjustment)));
    }

    #[tokio::test]
    async fn historical_price_unknown_currency() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            true,
        )));
        let mut asset = stock_asset();
        asset.currency = None;
        asset.asset_type = "Stock".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await;
        assert!(matches!(result, Err(HistoricalPriceError::UnknownCurrency)));
    }

    #[tokio::test]
    async fn historical_price_unsupported_asset_class() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            Arc::new(MockProvider::constant(Some(100.0))),
            true,
        )));
        let mut asset = stock_asset();
        asset.asset_type = "Unsupported".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await;
        assert!(matches!(result, Err(HistoricalPriceError::UnsupportedAssetClass)));
    }

    #[tokio::test]
    async fn historical_price_cache_reuse() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let provider = Arc::new(MockProvider::constant(Some(100.0)));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), true,
        )));
        let asset = stock_asset();

        let first = service.get_price(&asset, "2024-01-05", false).await.unwrap().unwrap();
        let second = service.get_price(&asset, "2024-01-06", false).await.unwrap().unwrap();
        assert_eq!(first.actual_date, "2024-01-05");
        assert_eq!(second.actual_date, "2024-01-05");
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn historical_price_force_refresh_replaces() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let provider = Arc::new(MockProvider {
            prices: std::collections::HashMap::new(),
            calls: std::sync::atomic::AtomicUsize::new(0),
            refresh_prices: vec![Some(100.0), Some(110.0)],
            error: false,
        });
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), provider.clone(), true,
        )));
        let asset = stock_asset();

        let first = service.get_price(&asset, "2024-01-05", false).await.unwrap().unwrap();
        let second = service.get_price(&asset, "2024-01-05", true).await.unwrap().unwrap();
        assert_eq!(first.price, 100.0);
        assert_eq!(second.price, 110.0);
    }

    #[tokio::test]
    async fn historical_price_provider_fallback_empty_response() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let empty = Arc::new(MockDateProvider::by_date(std::collections::HashMap::new()));
        let fallback = Arc::new(MockDateProvider::with_price("2024-01-05", 99.0));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            empty.clone(),
            fallback.clone(),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            true,
        )));
        let mut asset = stock_asset();
        asset.provider = "CoinGecko".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap().unwrap();
        assert_eq!(result.provider, "CoinCap");
        assert_eq!(result.price, 99.0);
        assert_eq!(result.actual_date, "2024-01-05");
    }

    #[tokio::test]
    async fn historical_price_provider_fallback_retryable_error() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let failing = Arc::new(MockDateProvider::failing());
        let fallback = Arc::new(MockDateProvider::with_price("2024-01-05", 99.0));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            failing.clone(),
            fallback.clone(),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            true,
        )));
        let mut asset = stock_asset();
        asset.provider = "CoinGecko".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap().unwrap();
        assert_eq!(result.provider, "CoinCap");
        assert_eq!(result.price, 99.0);
    }

    #[tokio::test]
    async fn historical_price_crypto_does_not_fallback_to_coincap() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let empty = Arc::new(MockDateProvider::by_date(std::collections::HashMap::new()));
        let fallback = Arc::new(MockDateProvider::with_price("2024-01-05", 99.0));
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            empty.clone(),
            fallback.clone(),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            Arc::new(MockDateProvider::by_date(std::collections::HashMap::new())),
            true,
        )));
        let mut asset = stock_asset();
        asset.asset_type = "Crypto".to_string();
        asset.provider = "CoinGecko".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn historical_price_incompatible_adjustment_provider() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let service = HistoricalPriceService::new(Arc::new(pool), Arc::new(ProviderRouter::new(
            Arc::new(MockDateProvider::constant(Some(100.0))),
            Arc::new(MockDateProvider::constant(Some(100.0))),
            Arc::new(MockDateProvider::constant(Some(100.0))),
            Arc::new(MockDateProvider::constant(Some(100.0))),
            Arc::new(MockDateProvider::constant(Some(100.0))),
            Arc::new(MockDateProvider::constant(Some(100.0))),
            true,
        )));
        let mut asset = stock_asset();
        asset.provider = "TwelveData".to_string();

        let result = service.get_price(&asset, "2024-01-05", false).await;
        assert!(matches!(result, Err(HistoricalPriceError::IncompatibleAdjustment)));
    }
}
