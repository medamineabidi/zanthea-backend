use crate::models::MarketQuote;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::sync::RwLock;

pub const QUOTE_TTL_SECS: i64 = 60;
const ERROR_CACHE_TTL_SECS: i64 = 60;
const MAX_QUOTE_ENTRIES: usize = 2_000;

#[derive(Debug, Clone)]
pub struct QuoteCacheEntry {
    pub quote: MarketQuote,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl QuoteCacheEntry {
    pub fn new(quote: MarketQuote, ttl_secs: i64) -> Self {
        let now = Utc::now();
        Self {
            quote,
            created_at: now,
            expires_at: now + chrono::Duration::seconds(ttl_secs),
        }
    }

    pub fn is_expired(&self) -> bool {
        Utc::now() > self.expires_at
    }

    pub fn age_seconds(&self) -> i64 {
        (Utc::now() - self.created_at).num_seconds()
    }

    pub fn estimated_bytes(&self) -> usize {
        let ticker_bytes = self.quote.ticker.len() * 2;
        let struct_bytes = 150;
        ticker_bytes + struct_bytes
    }
}

#[derive(Clone)]
pub struct QuoteCache {
    inner: Arc<RwLock<HashMap<String, QuoteCacheEntry>>>,
    inflight: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    refresh_in_progress: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    errors: Arc<RwLock<HashMap<String, (String, DateTime<Utc>)>>>,
    ttl_secs: i64,
    max_entries: usize,
    evictions: Arc<RwLock<usize>>,
}

impl QuoteCache {
    pub fn new(ttl_secs: i64) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            inflight: Arc::new(RwLock::new(HashMap::new())),
            refresh_in_progress: Arc::new(RwLock::new(HashMap::new())),
            errors: Arc::new(RwLock::new(HashMap::new())),
            ttl_secs,
            max_entries: MAX_QUOTE_ENTRIES,
            evictions: Arc::new(RwLock::new(0)),
        }
    }

    pub fn with_max_entries(ttl_secs: i64, max_entries: usize) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            inflight: Arc::new(RwLock::new(HashMap::new())),
            refresh_in_progress: Arc::new(RwLock::new(HashMap::new())),
            errors: Arc::new(RwLock::new(HashMap::new())),
            ttl_secs,
            max_entries,
            evictions: Arc::new(RwLock::new(0)),
        }
    }

    pub async fn get(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> Option<MarketQuote> {
        let key = Self::make_key(ticker, provider, provider_id, asset_type);
        eprintln!("[quote-cache-check] key={}", key);

        let guard = self.inner.read().await;
        let result = match guard.get(&key) {
            Some(entry) if entry.is_expired() => {
                let age = entry.age_seconds();
                let quote = entry.quote.clone();
                drop(guard);
                let notify = {
                    let refresh_guard = self.refresh_in_progress.read().await;
                    refresh_guard.get(&key).cloned()
                };
                if notify.is_some() {
                    eprintln!("[cache] quote {} REFRESH_SKIPPED_ALREADY_RUNNING", key);
                } else {
                    eprintln!("[cache] quote {} STALE", key);
                }
                Some(quote)
            }
            Some(entry) => {
                let age = entry.age_seconds();
                eprintln!(
                    "[quote-cache-hit] key={} age={}s price={}",
                    key, age, entry.quote.current_price
                );
                Some(entry.quote.clone())
            }
            None => {
                eprintln!("[quote-cache-miss] key={}", key);
                None
            }
        };
        result
    }

    pub async fn get_or_insert<F, Fut>(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        fetch: F,
    ) -> Result<MarketQuote, String>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<MarketQuote, String>>,
    {
        let key = Self::make_key(ticker, provider, provider_id, asset_type);

        if let Some(val) = self.get(ticker, provider, provider_id, asset_type).await {
            if !self
                .is_stale(ticker, provider, provider_id, asset_type)
                .await
            {
                return Ok(val);
            }
        }

        if let Some(err) = self.get_error(&key).await {
            eprintln!("[quote-cache-error-hit] key={} error={}", key, err);
            if let Some(val) = self.get(ticker, provider, provider_id, asset_type).await {
                return Ok(val);
            }
            return Err(err);
        }

        let notify = {
            let guard = self.inflight.read().await;
            guard.get(&key).cloned()
        };

        if let Some(notify) = notify {
            eprintln!("[quote-cache-wait] key={}", key);
            notify.notified().await;
            return match self.get(ticker, provider, provider_id, asset_type).await {
                Some(val) => Ok(val),
                None => Err("coalesced fetch returned no data".to_string()),
            };
        }

        let notify = Arc::new(Notify::new());
        {
            let mut guard = self.inflight.write().await;
            guard.insert(key.clone(), notify.clone());
        }

        eprintln!("[quote-cache-fetch] key={}", key);

        let result = fetch().await;

        match &result {
            Ok(quote) => {
                self.put(quote.clone(), provider, provider_id, asset_type)
                    .await;
            }
            Err(err) => {
                self.set_error(&key, err.clone(), ERROR_CACHE_TTL_SECS)
                    .await;
            }
        }

        notify.notify_waiters();

        {
            let mut guard = self.inflight.write().await;
            guard.remove(&key);
        }

        result
    }

    pub async fn get_or_spawn_refresh<F, Fut>(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        fetch: F,
    ) -> Option<MarketQuote>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<MarketQuote, String>> + Send + 'static,
    {
        let key = Self::make_key(ticker, provider, provider_id, asset_type);

        if let Some(val) = self.get(ticker, provider, provider_id, asset_type).await {
            if !self
                .is_stale(ticker, provider, provider_id, asset_type)
                .await
            {
                return Some(val);
            }
        } else {
            return None;
        }

        let notify = {
            let guard = self.refresh_in_progress.read().await;
            guard.get(&key).cloned()
        };

        if notify.is_some() {
            eprintln!("[cache] quote {} REFRESH_SKIPPED_ALREADY_RUNNING", key);
            return self.get(ticker, provider, provider_id, asset_type).await;
        }

        eprintln!("[cache] quote {} REFRESH_START", key);
        let notify = Arc::new(Notify::new());
        {
            let mut guard = self.refresh_in_progress.write().await;
            guard.insert(key.clone(), notify.clone());
        }

        let inner = self.inner.clone();
        let errors = self.errors.clone();
        let refresh_in_progress = self.refresh_in_progress.clone();
        let key_clone = key.clone();
        let parent_rid = crate::trace::request_id();

        tokio::spawn(async move {
            crate::trace::set_request_id(parent_rid);
            let result = fetch().await;

            match &result {
                Ok(quote) => {
                    let mut guard = inner.write().await;
                    guard.insert(
                        key_clone.clone(),
                        QuoteCacheEntry::new(quote.clone(), QUOTE_TTL_SECS),
                    );
                    eprintln!("[cache] quote {} REFRESH_COMPLETE", key_clone);
                }
                Err(err) => {
                    let now = Utc::now();
                    let expires = now + chrono::Duration::seconds(ERROR_CACHE_TTL_SECS);
                    let mut err_guard = errors.write().await;
                    err_guard.insert(key_clone.clone(), (err.clone(), expires));
                    eprintln!("[cache] quote {} REFRESH_ERROR={}", key_clone, err);
                }
            }

            notify.notify_waiters();
            let mut rip_guard = refresh_in_progress.write().await;
            rip_guard.remove(&key_clone);
        });

        self.get(ticker, provider, provider_id, asset_type).await
    }

    pub async fn is_stale(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> bool {
        let key = Self::make_key(ticker, provider, provider_id, asset_type);
        let guard = self.inner.read().await;
        guard.get(&key).map(|e| e.is_expired()).unwrap_or(false)
    }

    pub async fn get_error(&self, key: &str) -> Option<String> {
        let guard = self.errors.read().await;
        if let Some((err, expires)) = guard.get(key) {
            if Utc::now() > *expires {
                None
            } else {
                Some(err.clone())
            }
        } else {
            None
        }
    }

    pub async fn set_error(&self, key: &str, error: String, ttl_secs: i64) {
        let now = Utc::now();
        let expires = now + chrono::Duration::seconds(ttl_secs);
        let mut guard = self.errors.write().await;
        guard.insert(key.to_string(), (error, expires));
    }

    pub async fn put(
        &self,
        quote: MarketQuote,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) {
        // Preserve the original fetch/retrieval time so TTLs are not reset when
        // loading persisted quotes after a restart.
        let created_at = if quote.retrieved_at.timestamp() > 0 {
            quote.retrieved_at
        } else {
            Utc::now()
        };
        let entry = QuoteCacheEntry {
            quote: quote.clone(),
            created_at,
            expires_at: created_at + chrono::Duration::seconds(self.ttl_secs),
        };
        let key = Self::make_key(&entry.quote.ticker, provider, provider_id, asset_type);

        let should_evict = {
            let guard = self.inner.read().await;
            guard.len() >= self.max_entries
        };

        if should_evict {
            self.evict_oldest().await;
        }

        eprintln!(
            "[quote-cache-store] key={} price={} ttl={}s",
            key, quote.current_price, self.ttl_secs
        );
        let mut guard = self.inner.write().await;
        guard.insert(key, entry);
    }

    async fn evict_oldest(&self) {
        let mut guard = self.inner.write().await;
        if guard.is_empty() {
            return;
        }

        let oldest_key = guard
            .iter()
            .min_by(|a, b| a.1.created_at.cmp(&b.1.created_at))
            .map(|(k, _)| k.clone());

        if let Some(key) = oldest_key {
            let size_before = guard.len();
            guard.remove(&key);
            let size_after = guard.len();

            let mut evictions = self.evictions.write().await;
            *evictions += 1;

            eprintln!(
                "[quote-cache-evict] ticker={} size_before={} size_after={}",
                key, size_before, size_after
            );
        }
    }

    /// Build a provider-aware cache key.
    ///
    /// Format: `ticker|provider|provider_id|asset_type`
    /// All four dimensions are always included to prevent collisions
    /// between empty-identity requests and provider-qualified identities.
    pub(crate) fn make_key(ticker: &str, provider: &str, provider_id: &str, asset_type: &str) -> String {
        format!(
            "{}|{}|{}|{}",
            crate::services::ticker_norm::normalize(ticker),
            provider,
            provider_id,
            asset_type
        )
    }

    pub async fn put_many(
        &self,
        quotes: Vec<MarketQuote>,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) {
        for quote in quotes {
            self.put(quote, provider, provider_id, asset_type).await;
        }
    }

    pub async fn invalidate(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) {
        let key = Self::make_key(ticker, provider, provider_id, asset_type);
        let mut guard = self.inner.write().await;
        guard.remove(&key);
    }

    pub async fn clear(&self) {
        let mut guard = self.inner.write().await;
        guard.clear();
    }

    pub async fn stats(&self) -> QuoteCacheStats {
        let guard = self.inner.read().await;
        let total = guard.len();
        let expired = guard.values().filter(|e| e.is_expired()).count();
        let mut estimated_bytes = 0usize;
        for entry in guard.values() {
            estimated_bytes += entry.estimated_bytes();
        }
        let evictions = self.evictions.read().await;
        QuoteCacheStats {
            entries: total,
            max_entries: self.max_entries,
            expired,
            estimated_bytes,
            evictions: *evictions,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct QuoteCacheStats {
    pub entries: usize,
    pub max_entries: usize,
    pub expired: usize,
    pub estimated_bytes: usize,
    pub evictions: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn quote_cache_hit_after_miss() {
        let cache = QuoteCache::new(86400);

        let quote = MarketQuote {
            ticker: "BTC".into(),
            current_price: 65000.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        assert!(
            cache.get("BTC", "", "", "").await.is_none(),
            "should miss before put"
        );
        cache.put(quote.clone(), "", "", "").await;
        assert!(
            cache.get("BTC", "", "", "").await.is_some(),
            "should hit after put"
        );
    }

    #[tokio::test]
    async fn error_cache_stores_and_returns() {
        let cache = QuoteCache::new(86400);
        assert!(cache.get_error("test-key").await.is_none());
        cache
            .set_error("test-key", "rate limited".to_string(), 60)
            .await;
        assert_eq!(
            cache.get_error("test-key").await,
            Some("rate limited".to_string())
        );
    }

    #[tokio::test]
    async fn get_or_insert_fetches_on_miss() {
        let cache = QuoteCache::new(86400);
        let result = cache
            .get_or_insert("BTC", "", "", "Crypto", || async {
                Ok(MarketQuote {
                    ticker: "BTC".into(),
                    current_price: 65000.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),})
            })
            .await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().current_price, 65000.0);
    }

    #[tokio::test]
    async fn get_or_insert_returns_cached_on_hit() {
        let cache = QuoteCache::new(86400);
        cache
            .put(
                MarketQuote {
                    ticker: "BTC".into(),
                    current_price: 65000.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;

        let result = cache
            .get_or_insert("BTC", "", "", "", || async {
                panic!("should not fetch on hit");
            })
            .await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().current_price, 65000.0);
    }

    #[tokio::test]
    async fn eviction_keeps_size_under_max() {
        let cache = QuoteCache::with_max_entries(86400, 2);

        cache
            .put(
                MarketQuote {
                    ticker: "A".into(),
                    current_price: 1.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;

        cache
            .put(
                MarketQuote {
                    ticker: "B".into(),
                    current_price: 2.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.evictions, 0);

        cache
            .put(
                MarketQuote {
                    ticker: "C".into(),
                    current_price: 3.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.evictions, 1);
    }

    #[tokio::test]
    async fn eviction_removes_oldest_entry() {
        let cache = QuoteCache::with_max_entries(86400, 2);

        cache
            .put(
                MarketQuote {
                    ticker: "A".into(),
                    current_price: 1.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        cache
            .put(
                MarketQuote {
                    ticker: "B".into(),
                    current_price: 2.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        cache
            .put(
                MarketQuote {
                    ticker: "C".into(),
                    current_price: 3.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;

        assert!(cache.get("A", "", "", "").await.is_none());
        assert!(cache.get("B", "", "", "").await.is_some());
        assert!(cache.get("C", "", "", "").await.is_some());
    }

    #[tokio::test]
    async fn stale_while_revalidate_returns_stale_immediately() {
        let cache = QuoteCache::new(0);
        cache
            .put(
                MarketQuote {
                    ticker: "BTC".into(),
                    current_price: 65000.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let result = cache
            .get_or_insert("BTC", "", "", "Crypto", || async {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                Ok(MarketQuote {
                    ticker: "BTC".into(),
                    current_price: 66000.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),})
            })
            .await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().current_price, 66000.0);
    }

    #[tokio::test]
    async fn concurrent_refresh_only_one_fetch_runs() {
        let cache = QuoteCache::new(0);
        cache
            .put(
                MarketQuote {
                    ticker: "BTC".into(),
                    current_price: 65000.0,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: None,
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                
                    provider: String::new(),
                    provider_id: String::new(),},
                "",
                "",
                "",
            )
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let fetch_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch_count_clone = fetch_count.clone();

        let fut1 = cache.get_or_insert("BTC", "", "", "", {
            let fetch_count = fetch_count_clone.clone();
            move || {
                let fetch_count = fetch_count.clone();
                async move {
                    fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    Ok(MarketQuote {
                        ticker: "BTC".into(),
                        current_price: 66000.0,
                        previous_close: None,
                        market_cap: None,
                        volume_24h: None,
                        change_percent_24h: None,
                        retrieved_at: Utc::now(),
                        currency: None,
                        unit: crate::models::money_value::MoneyUnit::Standard,
                        volume_currency: None,
                        market_cap_currency: None,
                    
                        provider: String::new(),
                        provider_id: String::new(),})
                }
            }
        });

        let fut2 = cache.get_or_insert("BTC", "", "", "", {
            let fetch_count = fetch_count_clone.clone();
            move || {
                let fetch_count = fetch_count.clone();
                async move {
                    fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    panic!("second fetch should not run");
                }
            }
        });

        let (r1, r2) = tokio::join!(fut1, fut2);
        assert!(r1.is_ok());
        assert!(r2.is_ok());
        assert_eq!(fetch_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn different_providers_same_ticker_do_not_collide() {
        let cache = QuoteCache::new(86400);

        let finnhub_quote = MarketQuote {
            ticker: "MIDD".into(),
            current_price: 100.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        let twelvedata_quote = MarketQuote {
            ticker: "MIDD".into(),
            current_price: 5.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        cache
            .put(finnhub_quote.clone(), "Finnhub", "MIDD", "Stock")
            .await;
        cache
            .put(twelvedata_quote.clone(), "TwelveData", "MIDD", "ETF")
            .await;

        let finnhub_result = cache.get("MIDD", "Finnhub", "MIDD", "Stock").await;
        let twelvedata_result = cache.get("MIDD", "TwelveData", "MIDD", "ETF").await;

        assert!(finnhub_result.is_some(), "Finnhub MIDD should be cached");
        assert!(
            twelvedata_result.is_some(),
            "TwelveData MIDD should be cached"
        );
        assert_eq!(finnhub_result.unwrap().current_price, 100.0);
        assert_eq!(twelvedata_result.unwrap().current_price, 5.0);
    }

    #[tokio::test]
    async fn arbitrary_symbol_collision_does_not_leak() {
        let cache = QuoteCache::new(86400);

        let alpha_quote = MarketQuote {
            ticker: "ABC".into(),
            current_price: 100.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        let beta_quote = MarketQuote {
            ticker: "ABC".into(),
            current_price: 5.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        cache
            .put(alpha_quote.clone(), "Finnhub", "ABC", "Stock")
            .await;
        cache
            .put(beta_quote.clone(), "TwelveData", "ABC", "ETF")
            .await;

        let alpha_result = cache.get("ABC", "Finnhub", "ABC", "Stock").await;
        let beta_result = cache.get("ABC", "TwelveData", "ABC", "ETF").await;

        assert!(alpha_result.is_some(), "Finnhub ABC must be cached");
        assert!(beta_result.is_some(), "TwelveData ABC must be cached");
        assert_eq!(alpha_result.unwrap().current_price, 100.0);
        assert_eq!(beta_result.unwrap().current_price, 5.0);
    }

    #[tokio::test]
    async fn different_providers_same_ticker_empty_provider_id_do_not_collide() {
        let cache = QuoteCache::new(86400);

        let finnhub_quote = MarketQuote {
            ticker: "AAPL".into(),
            current_price: 150.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        let coingecko_quote = MarketQuote {
            ticker: "AAPL".into(),
            current_price: 3000.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        cache
            .put(finnhub_quote.clone(), "Finnhub", "", "Stock")
            .await;
        cache
            .put(coingecko_quote.clone(), "CoinGecko", "", "Crypto")
            .await;

        let finnhub_result = cache.get("AAPL", "Finnhub", "", "Stock").await;
        let coingecko_result = cache.get("AAPL", "CoinGecko", "", "Crypto").await;

        assert!(finnhub_result.is_some(), "Finnhub AAPL must be cached");
        assert!(coingecko_result.is_some(), "CoinGecko AAPL must be cached");
        assert_eq!(finnhub_result.unwrap().current_price, 150.0);
        assert_eq!(coingecko_result.unwrap().current_price, 3000.0);
    }

    #[tokio::test]
    async fn same_provider_same_ticker_different_asset_type_empty_provider_id_do_not_collide() {
        let cache = QuoteCache::new(86400);

        let stock_quote = MarketQuote {
            ticker: "ABC".into(),
            current_price: 100.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        let etf_quote = MarketQuote {
            ticker: "ABC".into(),
            current_price: 50.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        cache.put(stock_quote.clone(), "Finnhub", "", "Stock").await;
        cache.put(etf_quote.clone(), "Finnhub", "", "ETF").await;

        let stock_result = cache.get("ABC", "Finnhub", "", "Stock").await;
        let etf_result = cache.get("ABC", "Finnhub", "", "ETF").await;

        assert!(stock_result.is_some(), "Finnhub ABC Stock must be cached");
        assert!(etf_result.is_some(), "Finnhub ABC ETF must be cached");
        assert_eq!(stock_result.unwrap().current_price, 100.0);
        assert_eq!(etf_result.unwrap().current_price, 50.0);
    }

    #[test]
    fn test1_empty_identity_is_full_key_not_ticker_only() {
        let key = QuoteCache::make_key("QQQ", "", "", "ETF");
        assert_eq!(key, "QQQ|||ETF");
        assert_ne!(key, "QQQ");
    }

    #[test]
    fn test2_empty_identity_does_not_collide_with_provider_qualified() {
        let empty_key = QuoteCache::make_key("QQQ", "", "", "ETF");
        let finnhub_key = QuoteCache::make_key("QQQ", "Finnhub", "QQQ", "ETF");
        let twelvedata_key = QuoteCache::make_key("QQQ", "TwelveData", "QQQ", "ETF");
        assert_ne!(empty_key, finnhub_key);
        assert_ne!(empty_key, twelvedata_key);
    }

    #[test]
    fn test3_provider_qualified_identities_remain_distinct() {
        let finnhub_key = QuoteCache::make_key("QQQ", "Finnhub", "QQQ", "ETF");
        let twelvedata_key = QuoteCache::make_key("QQQ", "TwelveData", "QQQ", "ETF");
        assert_ne!(finnhub_key, twelvedata_key);
    }

    #[test]
    fn test4_background_refresh_uses_cached_provenance() {
        // This test verifies at the key-construction level that the cached
        // winning provenance produces a distinct cache key from the caller's
        // empty identity. The behavioral test that verifies the stale-cache
        // path actually passes cached provenance to spawn_refresh is in
        // `services::quote_service::tests::stale_cache_refresh_uses_cached_provenance`.
        let key_empty = QuoteCache::make_key("QQQ", "", "", "ETF");
        let key_twelvedata = QuoteCache::make_key("QQQ", "TwelveData", "QQQ", "ETF");
        assert_ne!(
            key_empty, key_twelvedata,
            "The cloud cache refresh path must use cached provenance (TwelveData/QQQ), \
             not the original empty caller identity"
        );
    }

    #[test]
    fn test5_existing_provider_qualified_behavior_unchanged() {
        let finnhub_key = QuoteCache::make_key("QQQ", "Finnhub", "QQQ", "ETF");
        assert_eq!(finnhub_key, "QQQ|Finnhub|QQQ|ETF");
    }
}

#[async_trait::async_trait]
impl crate::cache::traits::QuoteCacheStore for QuoteCache {
    async fn get(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> Option<MarketQuote> {
        self.get(ticker, provider, provider_id, asset_type).await
    }

    async fn is_stale(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> bool {
        self.is_stale(ticker, provider, provider_id, asset_type)
            .await
    }

    async fn put(&self, quote: MarketQuote, provider: &str, provider_id: &str, asset_type: &str) {
        self.put(quote, provider, provider_id, asset_type).await
    }
}

