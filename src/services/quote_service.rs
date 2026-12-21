use std::sync::Arc;

use crate::cache::{MarketCache, traits::QuoteCacheStore};
use crate::database::repositories::quote_repo::{QuoteRepository, SqliteQuoteRepository};
use crate::models::{Quote, asset_identity::AssetIdentity, market_quote::MarketQuote};
use crate::providers::MarketDataProvider;
use crate::services::provider_manager::ProviderManager;

#[derive(Clone)]
pub struct QuoteService {
    quote_repo: Option<Arc<SqliteQuoteRepository>>,
    market_cache: MarketCache,
    cloud_cache: Arc<dyn QuoteCacheStore>,
    provider_manager: ProviderManager,
    #[cfg(test)]
    test_quotes: Option<Arc<dyn MarketDataProvider + Send + Sync>>,
}

impl QuoteService {
    pub fn new(
        quote_repo: Option<Arc<SqliteQuoteRepository>>,
        market_cache: MarketCache,
        cloud_cache: Arc<dyn QuoteCacheStore>,
        provider_manager: ProviderManager,
    ) -> Self {
        Self {
            quote_repo,
            market_cache,
            cloud_cache,
            provider_manager,
            #[cfg(test)]
            test_quotes: None,
        }
    }

    #[cfg(test)]
    pub fn new_for_test(
        quote_repo: Option<Arc<SqliteQuoteRepository>>,
        market_cache: MarketCache,
        cloud_cache: Arc<dyn QuoteCacheStore>,
        test_quotes: Option<Arc<dyn MarketDataProvider + Send + Sync>>,
        provider_manager: ProviderManager,
    ) -> Self {
        Self {
            quote_repo,
            market_cache,
            cloud_cache,
            provider_manager,
            #[cfg(test)]
            test_quotes,
        }
    }

    pub async fn get_quote(&self, identity: &AssetIdentity) -> anyhow::Result<Option<Quote>> {
        let rid = crate::trace::request_id();
        eprintln!("[RID={}] [ENTER] service=QuoteService::get_quote", rid);
        let t0 = std::time::Instant::now();
        let ticker = &identity.symbol;

        #[cfg(test)]
        if let Some(provider) = &self.test_quotes {
            let quotes = provider.fetch_quotes(&[ticker.clone()]).await?;
            eprintln!(
                "[RID={}] [EXIT] service=QuoteService::get_quote elapsed_ms={}",
                rid,
                t0.elapsed().as_millis()
            );
            return Ok(quotes.into_iter().next().map(|q| q.into()));
        }

        if let Some(cached) = self
            .market_cache
            .quotes
            .get(
                ticker,
                &identity.provider,
                &identity.provider_id,
                &identity.asset_type,
            )
            .await
        {
            if self
                .market_cache
                .quotes
                .is_stale(
                    ticker,
                    &identity.provider,
                    &identity.provider_id,
                    &identity.asset_type,
                )
                .await
            {
                self.spawn_refresh(
                    ticker,
                    &cached.provider,
                    &cached.provider_id,
                    &identity.asset_type,
                );
            }
            eprintln!(
                "[RID={}] [EXIT] service=QuoteService::get_quote elapsed_ms={}",
                rid,
                t0.elapsed().as_millis()
            );
            return Ok(Some(cached.into()));
        }

        eprintln!(
            "[RID={}] [quote] request start ticker={} provider={} provider_id={} asset_type={}",
            rid, ticker, identity.provider, identity.provider_id, identity.asset_type
        );
        let cloud_t0 = std::time::Instant::now();
        let cloud_result = self
            .cloud_cache
            .get(
                ticker,
                &identity.provider,
                &identity.provider_id,
                &identity.asset_type,
            )
            .await;
        let cloud_elapsed = cloud_t0.elapsed().as_millis();
        eprintln!(
            "[RID={}] [quote] request finished ticker={} provider={} provider_id={} asset_type={} elapsed_ms={}",
            rid,
            ticker,
            identity.provider,
            identity.provider_id,
            identity.asset_type,
            cloud_elapsed
        );
        eprintln!("[RID={}] [ENTER] service=QuoteCacheStore::get", rid);
        eprintln!(
            "[RID={}] [EXIT] service=QuoteCacheStore::get elapsed_ms={}",
            rid, cloud_elapsed
        );

        if let Some(q) = cloud_result {
            self.market_cache
                .quotes
                .put(
                    q.clone(),
                    &identity.provider,
                    &identity.provider_id,
                    &identity.asset_type,
                )
                .await;
            // Persisted quotes may be stale. Preserve stale-while-revalidate:
            // return the quote for display but trigger the existing refresh path
            // when it is older than the 60-second TTL.
            let age = (chrono::Utc::now() - q.retrieved_at).num_seconds();
            if age >= crate::cache::quote_cache::QUOTE_TTL_SECS {
                self.spawn_refresh(
                    ticker,
                    &q.provider,
                    &q.provider_id,
                    &identity.asset_type,
                );
            }
            eprintln!(
                "[RID={}] [EXIT] service=QuoteService::get_quote elapsed_ms={}",
                rid,
                t0.elapsed().as_millis()
            );
            return Ok(Some(q.into()));
        }

        eprintln!(
            "[RID={}] [quote] cloud cache miss, fetching from provider_manager",
            rid
        );
        let pm_result = self
            .provider_manager
            .get_quote(
                &identity.symbol,
                &identity.provider,
                &identity.provider_id,
                &identity.asset_type,
                identity.exchange.as_deref(),
            )
            .await;

        match pm_result {
            Ok(Some(q)) => {
                self.market_cache
                    .quotes
                    .put(
                        q.clone().into(),
                        &identity.provider,
                        &identity.provider_id,
                        &identity.asset_type,
                    )
                    .await;
                eprintln!(
                    "[RID={}] [EXIT] service=QuoteService::get_quote elapsed_ms={}",
                    rid,
                    t0.elapsed().as_millis()
                );
                Ok(Some(q.into()))
            }
            Ok(None) => {
                self.spawn_refresh(
                    ticker,
                    &identity.provider,
                    &identity.provider_id,
                    &identity.asset_type,
                );
                eprintln!(
                    "[RID={}] [EXIT] service=QuoteService::get_quote elapsed_ms={}",
                    rid,
                    t0.elapsed().as_millis()
                );
                Ok(None)
            }
            Err(_) => {
                self.spawn_refresh(
                    ticker,
                    &identity.provider,
                    &identity.provider_id,
                    &identity.asset_type,
                );
                eprintln!(
                    "[RID={}] [EXIT] service=QuoteService::get_quote elapsed_ms={}",
                    rid,
                    t0.elapsed().as_millis()
                );
                Ok(None)
            }
        }
    }

    pub async fn upsert_quote(
        &self,
        asset_id: i64,
        quote: &crate::models::MarketQuote,
    ) -> anyhow::Result<()> {
        if let Some(repo) = &self.quote_repo {
            repo.upsert(
                &crate::database::repositories::quote_repo::Quote::from_market_quote(
                    asset_id, quote,
                ),
            )
            .await?;
        }
        Ok(())
    }

    fn spawn_refresh(&self, ticker: &str, provider: &str, provider_id: &str, asset_type: &str) {
        let cloud_cache = self.cloud_cache.clone();
        let provider_manager = self.provider_manager.clone();
        let market_cache = self.market_cache.clone();
        let ticker_owned = ticker.to_string();
        let provider_owned = provider.to_string();
        let provider_id_owned = provider_id.to_string();
        let asset_type_owned = asset_type.to_string();

        let closure_ticker = ticker_owned.clone();
        let closure_provider = provider_owned.clone();
        let closure_provider_id = provider_id_owned.clone();
        let closure_asset_type = asset_type_owned.clone();

        let parent_rid = crate::trace::request_id();

        tokio::spawn(async move {
            crate::trace::set_request_id(parent_rid);
            let _ = market_cache
                .quotes
                .get_or_spawn_refresh(
                    &ticker_owned,
                    &provider_owned,
                    &provider_id_owned,
                    &asset_type_owned,
                    move || {
                        let cloud_cache = cloud_cache.clone();
                        let provider_manager = provider_manager.clone();
                        let ticker = closure_ticker.clone();
                        let provider = closure_provider.clone();
                        let provider_id = closure_provider_id.clone();
                        let asset_type = closure_asset_type.clone();
                        async move {
                            match cloud_cache
                                .get(&ticker, &provider, &provider_id, &asset_type)
                                .await
                            {
                                Some(q) => Ok(q),
                                None => {
                                    match provider_manager
                                        .get_quote(
                                            &ticker,
                                            &provider,
                                            &provider_id,
                                            &asset_type,
                                            None,
                                        )
                                        .await
                                    {
                                        Ok(Some(q)) => {
                                            let mq: MarketQuote = q.into();
                                            Ok(mq)
                                        }
                                        Ok(None) => Err(
                                            "no quote from cloud cache or provider"
                                                .to_string(),
                                        ),
                                        Err(e) => Err(format!(
                                            "provider fetch failed: {}",
                                            e
                                        )),
                                    }
                                }
                            }
                        }
                    },
                )
                .await;
        });
    }

    fn cache_key(ticker: &str, provider: &str, provider_id: &str, asset_type: &str) -> String {
        crate::cache::quote_cache::QuoteCache::make_key(ticker, provider, provider_id, asset_type)
    }
}

impl From<MarketQuote> for Quote {
    fn from(q: MarketQuote) -> Self {
        let day_change = q.previous_close.map(|pc| q.current_price - pc);
        let day_change_percent = q.change_percent_24h;

        Self {
            symbol: q.ticker,
            provider: q.provider,
            provider_id: q.provider_id,
            current_price: q.current_price,
            previous_close: q.previous_close,
            day_change,
            day_change_percent,
            volume: q.volume_24h,
            timestamp: q.retrieved_at,
            currency: q.currency,
            unit: q.unit,
            volume_currency: q.volume_currency,
            market_cap_currency: q.market_cap_currency,
        }
    }
}

impl From<Quote> for MarketQuote {
    fn from(q: Quote) -> Self {
        Self {
            ticker: q.symbol,
            provider: q.provider,
            provider_id: q.provider_id,
            current_price: q.current_price,
            previous_close: q.previous_close,
            market_cap: None,
            volume_24h: q.volume,
            change_percent_24h: q.day_change_percent,
            retrieved_at: q.timestamp,
            currency: q.currency,
            unit: q.unit,
            volume_currency: q.volume_currency,
            market_cap_currency: q.market_cap_currency,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::currency::CurrencyCode;
    use crate::models::money_value::MoneyUnit;

    #[test]
    fn cache_key_matches_quote_cache_make_key() {
        let cases = [
            ("AAPL", "", "", "Stock"),
            ("AAPL", "Finnhub", "", "Stock"),
            ("AAPL", "", "AAPL", "Stock"),
            ("AAPL", "Finnhub", "AAPL", "Stock"),
            ("BTC", "CoinGecko", "bitcoin", "Crypto"),
            ("MIDD", "Finnhub", "MIDD", "Stock"),
            ("MIDD", "TwelveData", "MIDD", "ETF"),
        ];

        for (ticker, provider, provider_id, asset_type) in cases {
            let qs_key = QuoteService::cache_key(ticker, provider, provider_id, asset_type);
            assert!(
                !qs_key.is_empty(),
                "cache_key must not be empty for {}/{}/{}/{}",
                ticker,
                provider,
                provider_id,
                asset_type
            );
            assert!(
                qs_key.contains(ticker),
                "cache_key must contain ticker"
            );
            assert!(
                qs_key.contains(provider),
                "cache_key must contain provider"
            );
            assert!(
                qs_key.contains(provider_id),
                "cache_key must contain provider_id"
            );
            assert!(
                qs_key.contains(asset_type),
                "cache_key must contain asset_type"
            );
        }
    }

    #[test]
    fn cache_key_distinguishes_provider_when_provider_id_empty() {
        let key1 = QuoteService::cache_key("AAPL", "Finnhub", "", "Stock");
        let key2 = QuoteService::cache_key("AAPL", "CoinGecko", "", "Crypto");
        assert_ne!(
            key1, key2,
            "Different providers with empty provider_id must have different cache keys"
        );
    }

    #[test]
    fn cache_key_distinguishes_asset_type_when_provider_id_empty() {
        let key1 = QuoteService::cache_key("ABC", "Finnhub", "", "Stock");
        let key2 = QuoteService::cache_key("ABC", "Finnhub", "", "ETF");
        assert_ne!(
            key1, key2,
            "Different asset types with empty provider_id must have different cache keys"
        );
    }

    #[test]
    fn test_market_quote_to_quote_preserves_provider_identity() {
        let mq = MarketQuote {
            ticker: "ASML.AS".into(),
            provider: "Finnhub".to_string(),
            provider_id: "ASML.AS".to_string(),
            current_price: 1429.0,
            previous_close: Some(1478.4),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::EUR),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
        };

        let q: Quote = mq.into();
        assert_eq!(q.provider, "Finnhub");
        assert_eq!(q.provider_id, "ASML.AS");
        assert_eq!(q.symbol, "ASML.AS");
        assert_eq!(q.current_price, 1429.0);
    }

    #[test]
    fn test_quote_to_market_quote_preserves_provider_identity() {
        let q = Quote {
            symbol: "BTC".into(),
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
            current_price: 65000.0,
            previous_close: Some(64000.0),
            day_change: Some(1000.0),
            day_change_percent: Some(1.56),
            volume: None,
            timestamp: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: Some(CurrencyCode::USD),
            market_cap_currency: Some(CurrencyCode::USD),
        };

        let mq: MarketQuote = q.into();
        assert_eq!(mq.provider, "CoinGecko");
        assert_eq!(mq.provider_id, "bitcoin");
        assert_eq!(mq.ticker, "BTC");
        assert_eq!(mq.current_price, 65000.0);
    }

    #[test]
    fn test_market_quote_to_quote_roundtrip_preserves_identity() {
        let original = MarketQuote {
            ticker: "SHEL.L".into(),
            provider: "EODHD".to_string(),
            provider_id: "SHEL.LSE".to_string(),
            current_price: 3582.0,
            previous_close: Some(3551.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::GBP),
            unit: MoneyUnit::Minor,
            volume_currency: None,
            market_cap_currency: None,
        };

        let q: Quote = original.clone().into();
        let back: MarketQuote = q.into();

        assert_eq!(back.provider, original.provider);
        assert_eq!(back.provider_id, original.provider_id);
        assert_eq!(back.ticker, original.ticker);
        assert_eq!(back.current_price, original.current_price);
    }

    use std::sync::Arc;
    use tokio::sync::Mutex;

    #[derive(Clone)]
    struct RecordingCloudCache {
        recorded_calls: Arc<Mutex<Vec<(String, String, String, String)>>>,
        quote_to_return: Arc<tokio::sync::Mutex<Option<MarketQuote>>>,
    }

    impl RecordingCloudCache {
        fn new(quote_to_return: Option<MarketQuote>) -> Self {
            Self {
                recorded_calls: Arc::new(Mutex::new(Vec::new())),
                quote_to_return: Arc::new(tokio::sync::Mutex::new(quote_to_return)),
            }
        }

        async fn recorded_calls(&self) -> Vec<(String, String, String, String)> {
            self.recorded_calls.lock().await.clone()
        }

        async fn set_return(&self, quote: Option<MarketQuote>) {
            *self.quote_to_return.lock().await = quote;
        }
    }

    #[async_trait::async_trait]
    impl crate::cache::traits::QuoteCacheStore for RecordingCloudCache {
        async fn get(
            &self,
            ticker: &str,
            provider: &str,
            provider_id: &str,
            asset_type: &str,
        ) -> Option<MarketQuote> {
            self.recorded_calls
                .lock()
                .await
                .push((
                    ticker.to_string(),
                    provider.to_string(),
                    provider_id.to_string(),
                    asset_type.to_string(),
                ));
            self.quote_to_return.lock().await.clone()
        }

        async fn is_stale(
            &self,
            _ticker: &str,
            _provider: &str,
            _provider_id: &str,
            _asset_type: &str,
        ) -> bool {
            false
        }

        async fn put(
            &self,
            _quote: MarketQuote,
            _provider: &str,
            _provider_id: &str,
            _asset_type: &str,
        ) {
        }
    }

    struct StubProvider;

    impl StubProvider {
        fn new() -> Self {
            Self
        }
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for StubProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn stale_cache_refresh_uses_cached_provenance() {
        let market_cache = MarketCache::with_quote_ttl(0);

        let winning_quote = MarketQuote {
            ticker: "QQQ".into(),
            current_price: 450.0,
            previous_close: Some(445.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(1.1),
            retrieved_at: chrono::Utc::now(),
            currency: None,
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "TwelveData".to_string(),
            provider_id: "QQQ".to_string(),
        };

        market_cache
            .quotes
            .put(winning_quote.clone(), "TwelveData", "QQQ", "ETF")
            .await;

        let cloud_cache = Arc::new(RecordingCloudCache::new(Some(winning_quote)));

        let stub = Arc::new(StubProvider::new());

        let router = crate::providers::ProviderRouter::new(
            stub.clone(),
            stub.clone(),
            stub.clone(),
            stub.clone(),
            stub.clone(),
            stub.clone(),
            true,
        );

        let provider_manager = ProviderManager::new(
            router,
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
        );

        let quote_service = QuoteService::new(
            None,
            market_cache,
            cloud_cache.clone(),
            provider_manager,
        );

        let identity = AssetIdentity::new("QQQ", "TwelveData", "QQQ", "ETF");
        let result = quote_service.get_quote(&identity).await;
        assert!(result.is_ok());
        assert!(
            result.unwrap().is_some(),
            "stale cached quote should be returned immediately"
        );

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let calls = cloud_cache.recorded_calls().await;
        assert!(
            !calls.is_empty(),
            "cloud cache get must be invoked during background refresh"
        );

        let last = calls.last().unwrap();
        assert_eq!(
            last.0, "QQQ",
            "cloud cache refresh must use the cached ticker"
        );
        assert_eq!(
            last.1, "TwelveData",
            "cloud cache refresh must use cached provider provenance, not empty caller identity"
        );
        assert_eq!(
            last.2, "QQQ",
            "cloud cache refresh must use cached provider_id provenance, not empty caller identity"
        );
        assert_eq!(last.3, "ETF", "cloud cache refresh must use asset_type");
    }

    // ── Background quote-refresh fallback tests ────────────────────────

    /// A provider mock that returns a configurable `MarketQuote` and records
    /// how many times fetch_quotes was called.
    #[derive(Clone)]
    struct RecordingProvider {
        quote: Arc<tokio::sync::Mutex<Option<MarketQuote>>>,
        call_count: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl RecordingProvider {
        fn new(quote: Option<MarketQuote>) -> Self {
            Self {
                quote: Arc::new(tokio::sync::Mutex::new(quote)),
                call_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }

        async fn call_count(&self) -> usize {
            self.call_count.load(std::sync::atomic::Ordering::SeqCst)
        }

        async fn set_quote(&self, quote: Option<MarketQuote>) {
            *self.quote.lock().await = quote;
        }
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for RecordingProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<MarketQuote>> {
            self.call_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(q) = self.quote.lock().await.clone() {
                Ok(vec![q])
            } else {
                Ok(Vec::new())
            }
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }
    }

    /// Stale-in-memory quote with a stale TTL (0 seconds). When get_quote is
    /// called, it returns the stale value immediately and spawns a background
    /// refresh. The refresh checks the cloud cache first — if it hits, the
    /// in-memory cache is updated.
    #[tokio::test]
    async fn background_refresh_cloud_cache_hit_updates_in_memory_cache() {
        let market_cache = MarketCache::with_quote_ttl(0);

        let stale_quote = MarketQuote {
            ticker: "QQQ".into(),
            current_price: 450.0,
            previous_close: Some(445.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(1.1),
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "TwelveData".to_string(),
            provider_id: "QQQ".to_string(),
        };

        market_cache
            .quotes
            .put(stale_quote.clone(), "TwelveData", "QQQ", "ETF")
            .await;

        let fresh_from_cloud = MarketQuote {
            ticker: "QQQ".into(),
            current_price: 470.0,
            previous_close: Some(445.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(2.5),
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "TwelveData".to_string(),
            provider_id: "QQQ".to_string(),
        };

        let cloud_cache = Arc::new(RecordingCloudCache::new(Some(fresh_from_cloud)));

        let stub = Arc::new(StubProvider::new());
        let router = crate::providers::ProviderRouter::new(
            stub.clone(),
            stub.clone(),
            stub.clone(),
            stub.clone(),
            stub.clone(),
            stub.clone(),
            true,
        );
        let provider_manager = ProviderManager::new(
            router,
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
        );

        let quote_service = QuoteService::new(
            None,
            market_cache.clone(),
            cloud_cache.clone(),
            provider_manager,
        );

        let identity = AssetIdentity::new("QQQ", "TwelveData", "QQQ", "ETF");
        let result = quote_service.get_quote(&identity).await;
        assert!(result.is_ok());
        assert!(
            result.unwrap().is_some(),
            "stale cached quote should be returned immediately"
        );

        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            async {
                loop {
                    let current = market_cache.quotes.get("QQQ", "TwelveData", "QQQ", "ETF").await;
                    if current.as_ref().map(|q| q.current_price) == Some(470.0) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("background refresh must update in-memory cache from cloud cache hit");
    }

    /// Stale-in-memory quote. Cloud cache misses. Provider manager returns a
    /// fresh quote. The background refresh should update the in-memory cache
    /// with the provider-fetched quote.
    #[tokio::test]
    async fn background_refresh_cloud_cache_miss_provider_hit_updates_cache() {
        let market_cache = MarketCache::with_quote_ttl(0);

        let stale_quote = MarketQuote {
            ticker: "AAPL".into(),
            current_price: 150.0,
            previous_close: Some(148.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(1.35),
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "Finnhub".to_string(),
            provider_id: "AAPL".to_string(),
        };

        market_cache
            .quotes
            .put(stale_quote.clone(), "Finnhub", "AAPL", "Stock")
            .await;

        let cloud_cache = Arc::new(RecordingCloudCache::new(None));

        let fresh_from_provider = MarketQuote {
            ticker: "AAPL".into(),
            current_price: 160.0,
            previous_close: Some(150.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(6.67),
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "Finnhub".to_string(),
            provider_id: "AAPL".to_string(),
        };

        let recording_provider = Arc::new(RecordingProvider::new(Some(fresh_from_provider)));
        let router = crate::providers::ProviderRouter::new(
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            recording_provider.clone(),
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            true,
        );

        let provider_manager = ProviderManager::new(
            router,
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
        );

        let quote_service = QuoteService::new(
            None,
            market_cache.clone(),
            cloud_cache.clone(),
            provider_manager,
        );

        let identity = AssetIdentity::new("AAPL", "Finnhub", "AAPL", "Stock");
        let result = quote_service.get_quote(&identity).await;
        assert!(result.is_ok());
        let quote = result.unwrap();
        assert_eq!(
            quote.as_ref().map(|q| q.current_price),
            Some(150.0),
            "stale quote (150.0) should be returned immediately"
        );

        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            async {
                loop {
                    let current = market_cache.quotes.get("AAPL", "Finnhub", "AAPL", "Stock").await;
                    if current.as_ref().map(|q| q.current_price) == Some(160.0) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("background refresh must update cache from provider on cloud miss");

        assert_eq!(
            recording_provider.call_count().await,
            1,
            "provider fetch must be invoked exactly once during background refresh"
        );
    }

    /// Stale-in-memory quote. Cloud cache misses. Provider returns no quote
    /// (Ok(None)). The background refresh should fail, cache the error for 60s,
    /// but the stale quote must remain in the in-memory cache.
    #[tokio::test]
    async fn background_refresh_failure_preserves_stale_quote() {
        let market_cache = MarketCache::with_quote_ttl(0);

        let stale_quote = MarketQuote {
            ticker: "MSFT".into(),
            current_price: 400.0,
            previous_close: Some(395.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(1.27),
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "Finnhub".to_string(),
            provider_id: "MSFT".to_string(),
        };

        market_cache
            .quotes
            .put(stale_quote.clone(), "Finnhub", "MSFT", "Stock")
            .await;

        let cloud_cache = Arc::new(RecordingCloudCache::new(None));

        let recording_provider = Arc::new(RecordingProvider::new(None));
        let router = crate::providers::ProviderRouter::new(
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            recording_provider,
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            true,
        );

        let provider_manager = ProviderManager::new(
            router,
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
        );

        let quote_service = QuoteService::new(
            None,
            market_cache.clone(),
            cloud_cache.clone(),
            provider_manager,
        );

        let identity = AssetIdentity::new("MSFT", "Finnhub", "MSFT", "Stock");
        let result = quote_service.get_quote(&identity).await;
        assert!(result.is_ok());
        let quote = result.unwrap();
        assert_eq!(
            quote.as_ref().map(|q| q.current_price),
            Some(400.0),
            "stale quote (400.0) must be returned even when refresh will fail"
        );

        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        let still_cached = market_cache.quotes.get("MSFT", "Finnhub", "MSFT", "Stock").await;
        assert!(
            still_cached.is_some(),
            "stale quote must remain in cache after failed refresh"
        );
        assert_eq!(
            still_cached.unwrap().current_price,
            400.0,
            "stale quote must not be overwritten with invalid data"
        );
    }

    /// Cloud cache miss returns the provider-fetched quote. The refreshed quote
    /// must preserve the winning provider's identity, currency, and unit.
    #[tokio::test]
    async fn background_refresh_preserves_winning_provider_identity() {
        let market_cache = MarketCache::with_quote_ttl(0);

        let stale_btc = MarketQuote {
            ticker: "BTC".into(),
            current_price: 60000.0,
            previous_close: Some(59000.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(1.7),
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
        };

        market_cache
            .quotes
            .put(stale_btc.clone(), "CoinGecko", "bitcoin", "Crypto")
            .await;

        let cloud_cache = Arc::new(RecordingCloudCache::new(None));

        let fresh_btc = MarketQuote {
            ticker: "BTC".into(),
            current_price: 65000.0,
            previous_close: Some(60000.0),
            market_cap: None,
            volume_24h: None,
            change_percent_24h: Some(8.3),
            retrieved_at: chrono::Utc::now(),
            currency: Some(CurrencyCode::USD),
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
        };

        let recording_provider = Arc::new(RecordingProvider::new(Some(fresh_btc.clone())));
        let router = crate::providers::ProviderRouter::new(
            recording_provider.clone(),
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            Arc::new(StubProvider),
            true,
        );

        let provider_manager = ProviderManager::new(
            router,
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
        );

        let quote_service = QuoteService::new(
            None,
            market_cache.clone(),
            cloud_cache.clone(),
            provider_manager,
        );

        let identity = AssetIdentity::new("BTC", "CoinGecko", "bitcoin", "Crypto");
        let result = quote_service.get_quote(&identity).await;
        assert!(result.is_ok());
        assert_eq!(
            result.unwrap().as_ref().map(|q| q.current_price),
            Some(60000.0),
            "stale BTC quote (60000.0) should be returned immediately"
        );

        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            async {
                loop {
                    let current = market_cache
                        .quotes
                        .get("BTC", "CoinGecko", "bitcoin", "Crypto")
                        .await;
                    if current.as_ref().map(|q| q.current_price) == Some(65000.0) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            },
        )
        .await
        .expect("background refresh must update cache with provider quote");

        let refreshed = market_cache
            .quotes
            .get("BTC", "CoinGecko", "bitcoin", "Crypto")
            .await
            .expect("refreshed quote must be cached");
        assert_eq!(refreshed.provider, "CoinGecko");
        assert_eq!(refreshed.provider_id, "bitcoin", "coin_id must be preserved as provider_id");
        assert_eq!(refreshed.current_price, 65000.0);
        assert_eq!(refreshed.currency, Some(CurrencyCode::USD));
        assert_eq!(refreshed.unit, MoneyUnit::Standard);
    }
}
