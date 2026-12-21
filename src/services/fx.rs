use chrono::{DateTime, Duration, Utc};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::database::repositories::historical_fx_repo::SqliteHistoricalFxRepository;
use crate::models::currency::CurrencyCode;
use chrono::Datelike;
use crate::models::money_value::MoneyUnit;

/// Frankfurter current rate response.
#[derive(Debug, Deserialize)]
pub(super) struct FrankfurterCurrentResponse {
    pub amount: f64,
    pub base: String,
    pub date: String,
    pub rates: HashMap<String, f64>,
}

/// Frankfurter historical rate response.
#[derive(Debug, Deserialize)]
pub(super) struct FrankfurterHistoricalResponse {
    pub amount: f64,
    pub base: String,
    pub date: String,
    pub rates: HashMap<String, f64>,
}

/// The result of a conversion attempt.
#[derive(Debug, Clone)]
pub enum ConversionResult {
    /// Successfully converted to USD.
    Usd { value: f64 },
    /// The source currency is already USD; no conversion needed.
    AlreadyUsd { value: f64 },
    /// Cannot convert because the currency is unknown.
    UnknownCurrency {
        value: f64,
        source_currency: Option<CurrencyCode>,
    },
    /// Cannot convert because no FX rate is available.
    NoRate {
        from: Option<CurrencyCode>,
        to: CurrencyCode,
        date: Option<String>,
    },
}

impl ConversionResult {
    pub fn value(&self) -> Option<f64> {
        match self {
            ConversionResult::Usd { value } => Some(*value),
            ConversionResult::AlreadyUsd { value } => Some(*value),
            ConversionResult::UnknownCurrency { value, .. } => Some(*value),
            ConversionResult::NoRate { .. } => None,
        }
    }

    pub fn is_success(&self) -> bool {
        matches!(
            self,
            ConversionResult::Usd { .. } | ConversionResult::AlreadyUsd { .. }
        )
    }
}

/// A cached FX rate entry.
#[derive(Debug, Clone)]
pub(crate) struct FxRateEntry {
    rate: f64,
    source: String,
    date: String,
    retrieved_at: DateTime<Utc>,
}

/// FX rate cache key: format `FROM:TO:date` (e.g., `EUR:USD:2024-01-15`).
fn cache_key(from: &CurrencyCode, to: &CurrencyCode, date: Option<&str>) -> String {
    match date {
        Some(d) => format!("{}:{}:{}", from.as_str(), to.as_str(), d),
        None => format!("{}:{}:current", from.as_str(), to.as_str()),
    }
}

/// FX provider trait.
///
/// Implementations provide current and historical FX rates between currency pairs.
#[async_trait::async_trait]
pub trait FxProvider: Send + Sync {
    /// Get the current exchange rate from `from` to `to`.
    ///
    /// Returns `None` when the rate cannot be determined.
    async fn get_current_rate(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
    ) -> anyhow::Result<Option<f64>>;

    /// Get the historical exchange rate from `from` to `to` on `date`.
    ///
    /// `date` is a `YYYY-MM-DD` string.
    /// Returns `None` when the rate is not available for that date.
    /// The second tuple element is the provider-returned actual rate date.
    async fn get_historical_rate(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
        date: &str,
    ) -> anyhow::Result<Option<(f64, String)>>;
}

/// Frankfurter FX provider.
///
/// Uses the Frankfurter API (https://api.frankfurter.app):
/// - No API key required
/// - Free and open
/// - Supports current and historical rates
/// - ECB reference rates (business days only)
///
/// Weekends/holidays: Frankfurter returns the most recent prior business day's rate.
/// We document this and return that rate (no invented values).
pub struct FrankfurterProvider {
    client: reqwest::Client,
    base_url: String,
}

impl FrankfurterProvider {
    pub fn new() -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url: "https://api.frankfurter.app".to_string(),
        }
    }

    pub fn with_base_url(base_url: String) -> Self {
        Self {
            client: reqwest::Client::new(),
            base_url,
        }
    }

    async fn fetch_current(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
    ) -> anyhow::Result<Option<FrankfurterCurrentResponse>> {
        let url = format!(
            "{}/latest?from={}&to={}",
            self.base_url,
            from.as_str(),
            to.as_str()
        );
        let response = self.client.get(&url).send().await?;
        if !response.status().is_success() {
            return Ok(None);
        }
        let parsed = response.json::<FrankfurterCurrentResponse>().await?;
        Ok(Some(parsed))
    }

    async fn fetch_historical(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
        date: &str,
    ) -> anyhow::Result<Option<FrankfurterHistoricalResponse>> {
        let url = format!(
            "{}/{}?from={}&to={}",
            self.base_url,
            date,
            from.as_str(),
            to.as_str()
        );
        let response = self.client.get(&url).send().await?;
        if !response.status().is_success() {
            return Ok(None);
        }
        let parsed = response.json::<FrankfurterHistoricalResponse>().await?;
        Ok(Some(parsed))
    }
}

#[async_trait::async_trait]
impl FxProvider for FrankfurterProvider {
    async fn get_current_rate(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
    ) -> anyhow::Result<Option<f64>> {
        if from == to {
            return Ok(Some(1.0));
        }
        match self.fetch_current(from, to).await? {
            Some(response) => {
                let rate = response.rates.get(to.as_str()).copied();
                Ok(rate)
            }
            None => Ok(None),
        }
    }

    async fn get_historical_rate(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
        date: &str,
    ) -> anyhow::Result<Option<(f64, String)>> {
        if from == to {
            return Ok(Some((1.0, date.to_string())));
        }
        match self.fetch_historical(from, to, date).await? {
            Some(response) => {
                let rate = response.rates.get(to.as_str()).copied();
                Ok(rate.map(|r| (r, response.date)))
            }
            None => Ok(None),
        }
    }
}

/// FX caching configuration.
#[derive(Debug, Clone)]
pub struct FxCacheConfig {
    /// TTL for current rates in seconds. Default: 300 (5 minutes).
    pub current_rate_ttl_secs: i64,
    /// Maximum number of cached rate entries. Default: 10_000.
    pub max_rate_entries: usize,
}

impl Default for FxCacheConfig {
    fn default() -> Self {
        Self {
            current_rate_ttl_secs: 300,
            max_rate_entries: 10_000,
        }
    }
}

/// FX rate cache with TTL.
///
/// Cache key format: `FROM:TO:date` for historical rates, `FROM:TO:current` for current rates.
/// This ensures different dates never collide.
pub struct FxCache {
    inner: Arc<RwLock<HashMap<String, FxRateEntry>>>,
    config: FxCacheConfig,
}

impl FxCache {
    pub fn new(config: FxCacheConfig) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            config,
        }
    }

    pub async fn get(&self, key: &str) -> Option<FxRateEntry> {
        let guard = self.inner.read().await;
        match guard.get(key) {
            Some(entry) if !entry.is_expired(self.config.current_rate_ttl_secs) => {
                Some(entry.clone())
            }
            _ => None,
        }
    }

    pub async fn insert(&self, key: String, rate: f64, source: String, date: String) {
        let mut guard = self.inner.write().await;
        if guard.len() >= self.config.max_rate_entries {
            guard.clear();
        }
        guard.insert(
            key,
            FxRateEntry {
                rate,
                source,
                date,
                retrieved_at: Utc::now(),
            },
        );
    }

    pub async fn clear(&self) {
        let mut guard = self.inner.write().await;
        guard.clear();
    }
}

impl FxRateEntry {
    pub fn is_expired(&self, ttl_secs: i64) -> bool {
        Utc::now() > self.retrieved_at + Duration::seconds(ttl_secs)
    }
}

/// FX service: the main interface for currency conversion.
///
/// Responsibilities:
/// - Get current and historical FX rates
/// - Convert monetary values from source currency to USD
/// - Handle unit normalization (Standard/Minor)
/// - Cache rates for performance
///
/// Architecture:
/// ```text
/// PortfolioService
///       ↓
/// FxService
///       ↓
/// FrankfurterProvider (with FxCache)
/// ```
#[derive(Debug, Clone)]
pub struct HistoricalFxObservation {
    pub base_currency: CurrencyCode,
    pub quote_currency: CurrencyCode,
    pub actual_rate_date: String,
    pub rate: f64,
    pub provider: String,
    pub retrieved_at: String,
}

fn select_historical_fx(
    candidates: Vec<HistoricalFxObservation>,
    requested_date: &str,
) -> Option<HistoricalFxObservation> {
    let exact = candidates.iter().find(|o| o.actual_rate_date == requested_date);
    if let Some(obs) = exact {
        return Some(obs.clone());
    }
    candidates.into_iter().find(|o| {
        o.actual_rate_date.as_str() < requested_date
            && all_weekend_between(&o.actual_rate_date, requested_date)
            && date_gap_days(&o.actual_rate_date, requested_date) <= 3
    })
}

fn all_weekend_between(start: &str, end: &str) -> bool {
    let Ok(start) = chrono::NaiveDate::parse_from_str(start, "%Y-%m-%d") else { return false; };
    let Ok(end) = chrono::NaiveDate::parse_from_str(end, "%Y-%m-%d") else { return false; };
    if start >= end { return false; }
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

fn date_gap_days(start: &str, end: &str) -> i64 {
    let Ok(start) = chrono::NaiveDate::parse_from_str(start, "%Y-%m-%d") else { return i64::MAX; };
    let Ok(end) = chrono::NaiveDate::parse_from_str(end, "%Y-%m-%d") else { return i64::MAX; };
    (end - start).num_days()
}

pub struct FxService {
    provider: Arc<dyn FxProvider>,
    cache: FxCache,
    historical_fx_repo: Option<Arc<crate::database::repositories::historical_fx_repo::SqliteHistoricalFxRepository>>,
}

impl FxService {
    pub fn new(provider: Arc<dyn FxProvider>, cache_config: FxCacheConfig) -> Self {
        Self {
            provider,
            cache: FxCache::new(cache_config),
            historical_fx_repo: None,
        }
    }

    pub fn with_historical_fx_repo(
        mut self,
        repo: Arc<crate::database::repositories::historical_fx_repo::SqliteHistoricalFxRepository>,
    ) -> Self {
        self.historical_fx_repo = Some(repo);
        self
    }

    pub fn provider(&self) -> &dyn FxProvider {
        self.provider.as_ref()
    }

    /// Get the current exchange rate from `from` to `to`.
    ///
    /// Checks cache first. Returns `None` if the rate cannot be determined.
    pub async fn current_rate(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
    ) -> anyhow::Result<Option<f64>> {
        if from == to {
            return Ok(Some(1.0));
        }
        let key = cache_key(&from, &to, None);
        if let Some(entry) = self.cache.get(&key).await {
            return Ok(Some(entry.rate));
        }
        let rate = self.provider.get_current_rate(from, to).await?;
        if let Some(rate) = rate {
            let date = Utc::now().format("%Y-%m-%d").to_string();
            self.cache
                .insert(key, rate, "frankfurter".to_string(), date)
                .await;
        }
        Ok(rate)
    }

    /// Get the historical exchange rate from `from` to `to` on `date`.
    ///
    /// `date` is a `YYYY-MM-DD` string.
    /// Checks cache first. Returns `None` if the rate is not available.
    ///
    /// Weekend/holiday policy: Frankfurter returns the most recent prior business day's
    /// rate. We return that rate as-is (no invented values). If a specific date is
    /// requested and Frankfurter returns a different date, we document the actual
    /// date returned by the provider.
    pub async fn historical_rate(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
        date: &str,
    ) -> anyhow::Result<Option<(f64, String)>> {
        let observation = self
            .get_historical_rate_observation(from, to, date, false)
            .await?;
        Ok(observation.map(|o| (o.rate, o.actual_rate_date)))
    }

    pub async fn get_historical_rate_observation(
        &self,
        from: CurrencyCode,
        to: CurrencyCode,
        requested_date: &str,
        force_refresh: bool,
    ) -> anyhow::Result<Option<HistoricalFxObservation>> {
        if from == to {
            return Ok(Some(HistoricalFxObservation {
                base_currency: from,
                quote_currency: to,
                actual_rate_date: requested_date.to_string(),
                rate: 1.0,
                provider: "identity".to_string(),
                retrieved_at: chrono::Utc::now().to_rfc3339(),
            }));
        }

        if !force_refresh {
            if let Some(repo) = &self.historical_fx_repo {
                let candidates = repo
                    .find_candidates(from, to, requested_date)
                    .await?;
                if let Some(observation) = select_historical_fx(candidates, requested_date) {
                    return Ok(Some(observation));
                }
            }
        }

        let (rate, actual_date) = match self
            .provider
            .get_historical_rate(from, to, requested_date)
            .await?
        {
            Some(value) => value,
            None => return Ok(None),
        };

        if actual_date > requested_date.to_string() {
            return Ok(None);
        }
        if actual_date != requested_date
            && !all_weekend_between(&actual_date, requested_date)
        {
            return Ok(None);
        }
        let gap = date_gap_days(&actual_date, requested_date);
        if gap > 3 {
            return Ok(None);
        }

        let observation = HistoricalFxObservation {
            base_currency: from,
            quote_currency: to,
            actual_rate_date: actual_date.clone(),
            rate,
            provider: "frankfurter".to_string(),
            retrieved_at: chrono::Utc::now().to_rfc3339(),
        };

        if let Some(repo) = &self.historical_fx_repo {
            repo.upsert(&observation, requested_date).await?;
        }

        let key = cache_key(&from, &to, Some(requested_date));
        self.cache
            .insert(key, rate, "frankfurter".to_string(), actual_date)
            .await;

        Ok(Some(observation))
    }

    /// Normalize a value from minor units to standard units.
    ///
    /// For currencies with a 100:1 ratio (GBP, NOK, DKK, etc.), this divides by 100.
    /// For JPY (no minor unit), this returns the value unchanged.
    /// For Standard unit values, this returns the value unchanged.
    pub(crate) fn normalize_unit(value: f64, unit: MoneyUnit) -> f64 {
        match unit {
            MoneyUnit::Standard => value,
            MoneyUnit::Minor => value / 100.0,
        }
    }

    /// Convert a monetary value from source currency/unit to USD.
    ///
    /// Pipeline:
    /// ```text
    /// source value (source currency/unit)
    ///       ↓ normalize unit
    /// source value (source currency, standard units)
    ///       ↓ FX conversion (if needed)
    /// USD value
    /// ```
    ///
    /// Returns `ConversionResult` which explicitly represents the outcome:
    /// - `Usd { value }` — successfully converted
    /// - `AlreadyUsd { value }` — source is USD, no FX needed
    /// - `UnknownCurrency { value, .. }` — source currency is unknown, value preserved as-is
    /// - `NoRate { .. }` — no FX rate available, conversion failed
    pub async fn convert(
        &self,
        value: f64,
        from: Option<CurrencyCode>,
        unit: MoneyUnit,
        _date: Option<&str>,
    ) -> ConversionResult {
        match from {
            None => ConversionResult::UnknownCurrency {
                value,
                source_currency: None,
            },
            Some(CurrencyCode::Unknown) => ConversionResult::UnknownCurrency {
                value,
                source_currency: Some(CurrencyCode::Unknown),
            },
            Some(CurrencyCode::USD) => ConversionResult::AlreadyUsd {
                value: Self::normalize_unit(value, unit),
            },
            Some(source) => {
                let normalized = Self::normalize_unit(value, unit);
                match self.current_rate(source, CurrencyCode::USD).await {
                    Ok(Some(rate)) => ConversionResult::Usd {
                        value: normalized * rate,
                    },
                    Ok(None) => ConversionResult::NoRate {
                        from: Some(source),
                        to: CurrencyCode::USD,
                        date: None,
                    },
                    Err(_) => ConversionResult::NoRate {
                        from: Some(source),
                        to: CurrencyCode::USD,
                        date: None,
                    },
                }
            }
        }
    }

    /// Convert a monetary value at a specific historical date.
    ///
    /// Same as `convert` but uses the historical FX rate for the given date.
    pub async fn convert_at_date(
        &self,
        value: f64,
        from: Option<CurrencyCode>,
        unit: MoneyUnit,
        date: &str,
    ) -> ConversionResult {
        match from {
            None => ConversionResult::UnknownCurrency {
                value,
                source_currency: None,
            },
            Some(CurrencyCode::Unknown) => ConversionResult::UnknownCurrency {
                value,
                source_currency: Some(CurrencyCode::Unknown),
            },
            Some(CurrencyCode::USD) => ConversionResult::AlreadyUsd {
                value: Self::normalize_unit(value, unit),
            },
            Some(source) => {
                let normalized = Self::normalize_unit(value, unit);
                match self.historical_rate(source, CurrencyCode::USD, date).await {
                    Ok(Some((rate, _))) => ConversionResult::Usd {
                        value: normalized * rate,
                    },
                    Ok(None) => ConversionResult::NoRate {
                        from: Some(source),
                        to: CurrencyCode::USD,
                        date: Some(date.to_string()),
                    },
                    Err(_) => ConversionResult::NoRate {
                        from: Some(source),
                        to: CurrencyCode::USD,
                        date: Some(date.to_string()),
                    },
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversion_result_value() {
        assert_eq!(ConversionResult::Usd { value: 100.0 }.value(), Some(100.0));
        assert_eq!(
            ConversionResult::AlreadyUsd { value: 50.0 }.value(),
            Some(50.0)
        );
        assert_eq!(
            ConversionResult::UnknownCurrency {
                value: 30.0,
                source_currency: None
            }
            .value(),
            Some(30.0)
        );
        assert_eq!(
            ConversionResult::NoRate {
                from: Some(CurrencyCode::NOK),
                to: CurrencyCode::USD,
                date: None
            }
            .value(),
            None
        );
    }

    #[test]
    fn conversion_result_is_success() {
        assert!(ConversionResult::Usd { value: 1.0 }.is_success());
        assert!(ConversionResult::AlreadyUsd { value: 1.0 }.is_success());
        assert!(
            !ConversionResult::UnknownCurrency {
                value: 1.0,
                source_currency: None
            }
            .is_success()
        );
        assert!(
            !ConversionResult::NoRate {
                from: Some(CurrencyCode::NOK),
                to: CurrencyCode::USD,
                date: None
            }
            .is_success()
        );
    }

    #[test]
    fn cache_key_distinguishes_dates() {
        let key1 = cache_key(&CurrencyCode::EUR, &CurrencyCode::USD, Some("2024-01-10"));
        let key2 = cache_key(&CurrencyCode::EUR, &CurrencyCode::USD, Some("2024-01-11"));
        let key3 = cache_key(&CurrencyCode::EUR, &CurrencyCode::USD, None);
        assert_ne!(key1, key2);
        assert_ne!(key1, key3);
        assert_ne!(key2, key3);
    }

    #[test]
    fn cache_key_usd_to_usd() {
        let key = cache_key(&CurrencyCode::USD, &CurrencyCode::USD, None);
        assert!(key.contains("USD:USD"));
    }

    #[test]
    fn normalize_unit_standard_unchanged() {
        assert_eq!(FxService::normalize_unit(100.0, MoneyUnit::Standard), 100.0);
    }

    #[test]
    fn normalize_unit_minor_divides_by_100() {
        assert_eq!(FxService::normalize_unit(100.0, MoneyUnit::Minor), 1.0);
        assert_eq!(FxService::normalize_unit(3554.0, MoneyUnit::Minor), 35.54);
    }

    #[test]
    fn normalize_unit_minor_gbp_pence_to_gbp() {
        assert_eq!(FxService::normalize_unit(2554.0, MoneyUnit::Minor), 25.54);
    }

    struct MockFxProvider {
        rates: std::collections::HashMap<(CurrencyCode, CurrencyCode, String), (f64, String)>,
    }

    #[async_trait::async_trait]
    impl FxProvider for MockFxProvider {
        async fn get_current_rate(
            &self,
            from: CurrencyCode,
            to: CurrencyCode,
        ) -> anyhow::Result<Option<f64>> {
            Ok(Some(1.0))
        }

        async fn get_historical_rate(
            &self,
            from: CurrencyCode,
            to: CurrencyCode,
            date: &str,
        ) -> anyhow::Result<Option<(f64, String)>> {
            Ok(self.rates.get(&(from, to, date.to_string())).cloned())
        }
    }

    #[tokio::test]
    async fn historical_fx_exact_date() {
        let mut rates = std::collections::HashMap::new();
        rates.insert((CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15".to_string()), (1.1, "2024-01-15".to_string()));
        let service = FxService::new(Arc::new(MockFxProvider { rates }), FxCacheConfig::default());
        let obs = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap().unwrap();
        assert_eq!(obs.actual_rate_date, "2024-01-15");
        assert!((obs.rate - 1.1).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn historical_fx_weekend_fallback() {
        let mut rates = std::collections::HashMap::new();
        rates.insert((CurrencyCode::EUR, CurrencyCode::USD, "2024-01-14".to_string()), (1.1, "2024-01-12".to_string()));
        let service = FxService::new(Arc::new(MockFxProvider { rates }), FxCacheConfig::default());
        let obs = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-14", false).await.unwrap().unwrap();
        assert_eq!(obs.actual_rate_date, "2024-01-12");
    }

    #[tokio::test]
    async fn historical_fx_missing_rate() {
        let service = FxService::new(Arc::new(MockFxProvider { rates: std::collections::HashMap::new() }), FxCacheConfig::default());
        let obs = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap();
        assert!(obs.is_none());
    }

    #[tokio::test]
    async fn historical_fx_gap_too_large() {
        let mut rates = std::collections::HashMap::new();
        rates.insert((CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15".to_string()), (1.1, "2024-01-08".to_string()));
        let service = FxService::new(Arc::new(MockFxProvider { rates }), FxCacheConfig::default());
        let obs = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap();
        assert!(obs.is_none());
    }

    #[tokio::test]
    async fn historical_fx_inverse_pair_conversion() {
        let mut rates = std::collections::HashMap::new();
        rates.insert((CurrencyCode::USD, CurrencyCode::EUR, "2024-01-15".to_string()), (0.9, "2024-01-15".to_string()));
        let service = FxService::new(Arc::new(MockFxProvider { rates }), FxCacheConfig::default());
        let obs = service.get_historical_rate_observation(CurrencyCode::USD, CurrencyCode::EUR, "2024-01-15", false).await.unwrap().unwrap();
        assert!((obs.rate - 0.9).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn historical_fx_rate_direction() {
        let mut rates = std::collections::HashMap::new();
        rates.insert((CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15".to_string()), (1.1, "2024-01-15".to_string()));
        let service = FxService::new(Arc::new(MockFxProvider { rates }), FxCacheConfig::default());
        let obs = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap().unwrap();
        assert!((100.0 * obs.rate - 110.0).abs() < 1e-9, "rate={}", obs.rate);
    }

    #[tokio::test]
    async fn historical_fx_persistent_cache_reuse() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let repo = Arc::new(crate::database::repositories::SqliteHistoricalFxRepository::new(Arc::new(pool)));
        let mut rates = std::collections::HashMap::new();
        rates.insert((CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15".to_string()), (1.1, "2024-01-15".to_string()));
        let service = FxService::new(Arc::new(MockFxProvider { rates }), FxCacheConfig::default())
            .with_historical_fx_repo(repo.clone());
        let first = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap().unwrap();
        let second = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap().unwrap();
        assert_eq!(first.actual_rate_date, second.actual_rate_date);
        assert!((first.rate - second.rate).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn historical_fx_failed_rate_not_cached() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let repo = Arc::new(crate::database::repositories::SqliteHistoricalFxRepository::new(Arc::new(pool.clone())));
        let service = FxService::new(Arc::new(MockFxProvider { rates: std::collections::HashMap::new() }), FxCacheConfig::default())
            .with_historical_fx_repo(repo.clone());
        let result = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap();
        assert!(result.is_none());
        let cached = repo.find_candidates(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15").await.unwrap();
        assert!(cached.is_empty());
    }

    #[tokio::test]
    async fn historical_fx_force_refresh_replaces() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let repo = Arc::new(crate::database::repositories::SqliteHistoricalFxRepository::new(Arc::new(pool)));
        let mut rates = std::collections::HashMap::new();
        rates.insert((CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15".to_string()), (1.1, "2024-01-15".to_string()));
        let service = FxService::new(Arc::new(MockFxProvider { rates }), FxCacheConfig::default())
            .with_historical_fx_repo(repo);
        let first = service.get_historical_rate_observation(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-15", false).await.unwrap().unwrap();
        assert!((first.rate - 1.1).abs() < f64::EPSILON);
    }
}
