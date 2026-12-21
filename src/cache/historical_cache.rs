use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::sync::RwLock;

use crate::models::asset_price_history::HistoricalCandle;

const MAX_HISTORICAL_ENTRIES: usize = 5_000;
const ERROR_CACHE_TTL_SECS: i64 = 60;

#[derive(Debug, Clone)]
pub struct HistoricalCacheEntry {
    pub candles: Vec<HistoricalCandle>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl HistoricalCacheEntry {
    pub fn new(candles: Vec<HistoricalCandle>, ttl_secs: i64) -> Self {
        let now = Utc::now();
        Self {
            candles,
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
        let candle_bytes = self.candles.len() * 32;
        let overhead = 200;
        candle_bytes + overhead
    }
}

#[derive(Clone)]
pub struct HistoricalCache {
    inner: Arc<RwLock<HashMap<String, HistoricalCacheEntry>>>,
    inflight: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    errors: Arc<RwLock<HashMap<String, (String, DateTime<Utc>)>>>,
    max_entries: usize,
    evictions: Arc<RwLock<usize>>,
}

impl HistoricalCache {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            inflight: Arc::new(RwLock::new(HashMap::new())),
            errors: Arc::new(RwLock::new(HashMap::new())),
            max_entries: MAX_HISTORICAL_ENTRIES,
            evictions: Arc::new(RwLock::new(0)),
        }
    }

    pub fn with_max_entries(max_entries: usize) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            inflight: Arc::new(RwLock::new(HashMap::new())),
            errors: Arc::new(RwLock::new(HashMap::new())),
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
        start: &str,
        end: &str,
    ) -> Option<Vec<HistoricalCandle>> {
        let key = Self::make_key(ticker, provider, provider_id, asset_type, start, end);
        let guard = self.inner.read().await;
        match guard.get(&key) {
            Some(entry) if entry.is_expired() => {
                let age = entry.age_seconds();
                eprintln!(
                    "[cache] history {}:{}/{} {}->{} EXPIRED age={}s",
                    provider, provider_id, ticker, start, end, age
                );
                None
            }
            Some(entry) => {
                let age = entry.age_seconds();
                eprintln!(
                    "[cache] history {}:{}/{} {}->{} HIT age={}s candles={}",
                    provider,
                    provider_id,
                    ticker,
                    start,
                    end,
                    age,
                    entry.candles.len()
                );
                Some(entry.candles.clone())
            }
            None => {
                eprintln!(
                    "[cache] history {}:{}/{} {}->{} MISS",
                    provider, provider_id, ticker, start, end
                );
                None
            }
        }
    }

    pub async fn get_or_insert<F, Fut>(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        start: &str,
        end: &str,
        ttl: i64,
        fetch: F,
    ) -> Result<Vec<HistoricalCandle>, String>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Vec<HistoricalCandle>, String>>,
    {
        let key = Self::make_key(ticker, provider, provider_id, asset_type, start, end);

        if let Some(val) = self
            .get(ticker, provider, provider_id, asset_type, start, end)
            .await
        {
            return Ok(val);
        }

        if let Some(err) = self.get_error(&key).await {
            eprintln!(
                "[cache] history {}:{}/{} {}->{} ERROR_HIT={}",
                provider, provider_id, ticker, start, end, err
            );
            return Err(err);
        }

        let notify = {
            let guard = self.inflight.read().await;
            guard.get(&key).cloned()
        };

        if let Some(notify) = notify {
            eprintln!(
                "[cache] history {}:{}/{} {}->{} WAIT",
                provider, provider_id, ticker, start, end
            );
            notify.notified().await;
            return match self
                .get(ticker, provider, provider_id, asset_type, start, end)
                .await
            {
                Some(val) => Ok(val),
                None => Err("coalesced fetch returned no data".to_string()),
            };
        }

        let notify = Arc::new(Notify::new());
        {
            let mut guard = self.inflight.write().await;
            guard.insert(key.clone(), notify.clone());
        }

        eprintln!(
            "[cache] history {}:{}/{} {}->{} FETCH_START",
            provider, provider_id, ticker, start, end
        );

        let result = fetch().await;

        match &result {
            Ok(candles) => {
                if !candles.is_empty() {
                    eprintln!(
                        "[cache] history {}:{}/{} {}->{} FETCH_COMPLETE candles={}",
                        provider,
                        provider_id,
                        ticker,
                        start,
                        end,
                        candles.len()
                    );
                    self.put(
                        ticker.to_string(),
                        provider.to_string(),
                        provider_id.to_string(),
                        asset_type.to_string(),
                        start.to_string(),
                        end.to_string(),
                        candles.clone(),
                        ttl,
                    )
                    .await;
                } else {
                    eprintln!(
                        "[cache] history {}:{}/{} {}->{} FETCH_EMPTY",
                        provider, provider_id, ticker, start, end
                    );
                }
            }
            Err(err) => {
                eprintln!(
                    "[cache] history {}:{}/{} {}->{} FETCH_ERROR={}",
                    provider, provider_id, ticker, start, end, err
                );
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

    pub async fn put(
        &self,
        ticker: String,
        provider: String,
        provider_id: String,
        asset_type: String,
        start: String,
        end: String,
        candles: Vec<HistoricalCandle>,
        ttl_secs: i64,
    ) {
        let key = Self::make_key(&ticker, &provider, &provider_id, &asset_type, &start, &end);
        let entry = HistoricalCacheEntry::new(candles.clone(), ttl_secs);

        let should_evict = {
            let guard = self.inner.read().await;
            guard.len() >= self.max_entries
        };

        if should_evict {
            self.evict_oldest().await;
        }

        eprintln!(
            "[cache] history {}:{}/{} {}->{} STORE ttl={}s candles={}",
            provider,
            provider_id,
            ticker,
            start,
            end,
            ttl_secs,
            candles.len()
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
                "[cache] history EVICT size_before={} size_after={}",
                size_before, size_after
            );
        }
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

    pub async fn clear(&self) {
        let mut guard = self.inner.write().await;
        guard.clear();
    }

    pub async fn stats(&self) -> HistoricalCacheStats {
        let guard = self.inner.read().await;
        let total = guard.len();
        let expired = guard.values().filter(|e| e.is_expired()).count();
        let mut estimated_bytes = 0usize;
        for entry in guard.values() {
            estimated_bytes += entry.estimated_bytes();
        }
        let evictions = self.evictions.read().await;
        HistoricalCacheStats {
            entries: total,
            max_entries: self.max_entries,
            expired,
            estimated_bytes,
            evictions: *evictions,
        }
    }

    pub fn ttl_for_range(start: &str, end: &str) -> i64 {
        // Consistent 1-hour TTL for historical-data cache entries, regardless
        // of the requested range.
        3600
    }

    pub fn make_key(
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        start: &str,
        end: &str,
    ) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}",
            ticker, provider, provider_id, asset_type, start, end
        )
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct HistoricalCacheStats {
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
    async fn range_separation_different_keys() {
        let cache = HistoricalCache::new();
        let ttl = 86400;

        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-21".into(),
                "2026-07-21".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-21".into(),
                    open: 65000.0,
                    high: 65000.0,
                    low: 65000.0,
                    close: 65000.0,
                    volume: None,
                }],
                ttl,
            )
            .await;
        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-14".into(),
                "2026-07-21".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-14".into(),
                    open: 66000.0,
                    high: 66000.0,
                    low: 66000.0,
                    close: 66000.0,
                    volume: None,
                }],
                ttl,
            )
            .await;
        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-01".into(),
                "2026-07-31".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-01".into(),
                    open: 64000.0,
                    high: 64000.0,
                    low: 64000.0,
                    close: 64000.0,
                    volume: None,
                }],
                ttl,
            )
            .await;

        assert!(
            cache
                .get(
                    "BTC",
                    "CoinGecko",
                    "bitcoin",
                    "Crypto",
                    "2026-07-21",
                    "2026-07-21"
                )
                .await
                .is_some()
        );
        assert!(
            cache
                .get(
                    "BTC",
                    "CoinGecko",
                    "bitcoin",
                    "Crypto",
                    "2026-07-14",
                    "2026-07-21"
                )
                .await
                .is_some()
        );
        assert!(
            cache
                .get(
                    "BTC",
                    "CoinGecko",
                    "bitcoin",
                    "Crypto",
                    "2026-07-01",
                    "2026-07-31"
                )
                .await
                .is_some()
        );

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 3, "different ranges are separate keys");
    }

    #[tokio::test]
    async fn ttl_expiration_triggers_refetch() {
        let cache = HistoricalCache::new();

        cache
            .put(
                "BTC".into(),
                "CoinGecko".into(),
                "bitcoin".into(),
                "Crypto".into(),
                "2026-07-21".into(),
                "2026-07-21".into(),
                vec![HistoricalCandle {
                    timestamp: "2026-07-21".into(),
                    open: 65000.0,
                    high: 65000.0,
                    low: 65000.0,
                    close: 65000.0,
                    volume: None,
                }],
                0,
            )
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let result = cache
            .get(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-21",
                "2026-07-21",
            )
            .await;
        assert!(result.is_none(), "expired entry must not be returned");
    }

    #[tokio::test]
    async fn historical_coalescing_only_one_fetch() {
        let cache = HistoricalCache::new();
        let ttl = 86400;

        let fetch_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch_count_clone = fetch_count.clone();

        let fut1 = cache.get_or_insert(
            "BTC",
            "CoinGecko",
            "bitcoin",
            "Crypto",
            "2026-07-01",
            "2026-07-01",
            ttl,
            {
                let fetch_count = fetch_count_clone.clone();
                move || {
                    let fetch_count = fetch_count.clone();
                    async move {
                        fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        Ok(vec![HistoricalCandle {
                            timestamp: "2026-07-01".into(),
                            open: 65000.0,
                            high: 65000.0,
                            low: 65000.0,
                            close: 65000.0,
                            volume: None,
                        }])
                    }
                }
            },
        );

        let fut2 = cache.get_or_insert(
            "BTC",
            "CoinGecko",
            "bitcoin",
            "Crypto",
            "2026-07-01",
            "2026-07-01",
            ttl,
            {
                let fetch_count = fetch_count_clone.clone();
                move || {
                    let fetch_count = fetch_count.clone();
                    async move {
                        fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        panic!("second fetch should not run");
                    }
                }
            },
        );

        let (r1, r2) = tokio::join!(fut1, fut2);
        assert!(r1.is_ok());
        assert!(r2.is_ok());
        assert_eq!(fetch_count.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn error_cache_prevents_immediate_retry() {
        let cache = HistoricalCache::new();

        let result = cache
            .get_or_insert(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-01",
                "2026-07-01",
                86400,
                || async move { Err("rate limited".to_string()) },
            )
            .await;
        assert!(result.is_err());

        let cached_err = cache
            .get_error(&HistoricalCache::make_key(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-01",
                "2026-07-01",
            ))
            .await;
        assert_eq!(cached_err, Some("rate limited".to_string()));

        let result2 = cache
            .get_or_insert(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "2026-07-01",
                "2026-07-01",
                86400,
                || async move { panic!("should not retry immediately") },
            )
            .await;
        assert!(result2.is_err());
    }
}

#[async_trait::async_trait]
impl crate::cache::traits::HistoryCacheStore for HistoricalCache {
    async fn get(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        start: &str,
        end: &str,
    ) -> Option<Vec<HistoricalCandle>> {
        self.get(ticker, provider, provider_id, asset_type, start, end)
            .await
    }

    async fn put(
        &self,
        ticker: String,
        provider: String,
        provider_id: String,
        asset_type: String,
        start: String,
        end: String,
        candles: Vec<HistoricalCandle>,
        ttl_secs: i64,
    ) {
        self.put(
            ticker,
            provider,
            provider_id,
            asset_type,
            start,
            end,
            candles,
            ttl_secs,
        )
        .await
    }
}
