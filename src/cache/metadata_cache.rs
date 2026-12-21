use crate::models::AssetMetadata;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::sync::RwLock;

pub const METADATA_TTL_SECS: i64 = 3_600; // 1 hour — watchlist metadata freshness target
const ERROR_CACHE_TTL_SECS: i64 = 60;
const MAX_METADATA_ENTRIES: usize = 2_000;

#[derive(Debug, Clone)]
pub struct MetadataCacheEntry {
    pub metadata: AssetMetadata,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl MetadataCacheEntry {
    pub fn new(metadata: AssetMetadata, ttl_secs: i64) -> Self {
        let now = Utc::now();
        Self {
            metadata,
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
        let key_bytes = format!(
            "{}:{}:{}",
            self.metadata.provider,
            self.metadata.provider_id,
            self.metadata.asset_class.as_str()
        )
        .len()
            * 2;
        let data_bytes = self.metadata.ticker.len()
            + self.metadata.name.len()
            + self.metadata.provider_id.len()
            + 100;
        key_bytes + data_bytes
    }
}

#[derive(Clone)]
pub struct MetadataCache {
    inner: Arc<RwLock<HashMap<String, MetadataCacheEntry>>>,
    inflight: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    refresh_in_progress: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    errors: Arc<RwLock<HashMap<String, (String, DateTime<Utc>)>>>,
    ttl_secs: i64,
    max_entries: usize,
    evictions: Arc<RwLock<usize>>,
}

impl MetadataCache {
    pub fn new(ttl_secs: i64) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            inflight: Arc::new(RwLock::new(HashMap::new())),
            refresh_in_progress: Arc::new(RwLock::new(HashMap::new())),
            errors: Arc::new(RwLock::new(HashMap::new())),
            ttl_secs,
            max_entries: MAX_METADATA_ENTRIES,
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
        _ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> Option<AssetMetadata> {
        let key = format!("{}:{}:{}", provider, provider_id, asset_type);
        eprintln!("[metadata-cache-check] key={}", key);

        let guard = self.inner.read().await;
        let result = match guard.get(&key) {
            Some(entry) if entry.is_expired() => {
                let age = entry.age_seconds();
                let metadata = entry.metadata.clone();
                drop(guard);
                let notify = {
                    let refresh_guard = self.refresh_in_progress.read().await;
                    refresh_guard.get(&key).cloned()
                };
                if notify.is_some() {
                    eprintln!("[cache] metadata {} REFRESH_SKIPPED_ALREADY_RUNNING", key);
                } else {
                    eprintln!("[cache] metadata {} STALE", key);
                }
                Some(metadata)
            }
            Some(entry) => {
                let age = entry.age_seconds();
                eprintln!("[metadata-cache-hit] key={} age={}s", key, age);
                Some(entry.metadata.clone())
            }
            None => {
                eprintln!("[metadata-cache-miss] key={}", key);
                None
            }
        };
        result
    }

    pub async fn get_or_insert<F, Fut>(
        &self,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        _ttl: i64,
        fetch: F,
    ) -> Result<AssetMetadata, String>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<AssetMetadata, String>>,
    {
        let key = format!("{}:{}:{}", provider, provider_id, asset_type);

        if let Some(val) = self.get("", provider, provider_id, asset_type).await {
            if !self.is_stale(provider, provider_id, asset_type).await {
                return Ok(val);
            }
        }

        if let Some(err) = self.get_error(&key).await {
            eprintln!("[metadata-cache-error-hit] key={} error={}", key, err);
            if let Some(val) = self.get("", provider, provider_id, asset_type).await {
                return Ok(val);
            }
            return Err(err);
        }

        let notify = {
            let guard = self.inflight.read().await;
            guard.get(&key).cloned()
        };

        if let Some(notify) = notify {
            eprintln!("[metadata-cache-wait] key={}", key);
            notify.notified().await;
            return match self.get("", provider, provider_id, asset_type).await {
                Some(val) => Ok(val),
                None => Err("coalesced fetch returned no data".to_string()),
            };
        }

        let notify = Arc::new(Notify::new());
        {
            let mut guard = self.inflight.write().await;
            guard.insert(key.clone(), notify.clone());
        }

        eprintln!("[metadata-cache-fetch] key={}", key);

        let result = fetch().await;

        match &result {
            Ok(meta) => {
                self.put(meta.clone()).await;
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
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        fetch: F,
    ) -> Option<AssetMetadata>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<AssetMetadata, String>> + Send + 'static,
    {
        let key = format!("{}:{}:{}", provider, provider_id, asset_type);

        if let Some(val) = self.get("", provider, provider_id, asset_type).await {
            if !self.is_stale(provider, provider_id, asset_type).await {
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
            eprintln!("[cache] metadata {} REFRESH_SKIPPED_ALREADY_RUNNING", key);
            return self.get("", provider, provider_id, asset_type).await;
        }

        eprintln!("[cache] metadata {} REFRESH_START", key);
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
                Ok(meta) => {
                    let mut guard = inner.write().await;
                    guard.insert(
                        key_clone.clone(),
                        MetadataCacheEntry::new(meta.clone(), METADATA_TTL_SECS),
                    );
                    eprintln!("[cache] metadata {} REFRESH_COMPLETE", key_clone);
                }
                Err(err) => {
                    let now = Utc::now();
                    let expires = now + chrono::Duration::seconds(ERROR_CACHE_TTL_SECS);
                    let mut err_guard = errors.write().await;
                    err_guard.insert(key_clone.clone(), (err.clone(), expires));
                    eprintln!("[cache] metadata {} REFRESH_ERROR={}", key_clone, err);
                }
            }

            notify.notify_waiters();
            let mut rip_guard = refresh_in_progress.write().await;
            rip_guard.remove(&key_clone);
        });

        self.get("", provider, provider_id, asset_type).await
    }

    async fn is_stale(&self, provider: &str, provider_id: &str, asset_type: &str) -> bool {
        let key = format!("{}:{}:{}", provider, provider_id, asset_type);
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

    pub async fn put(&self, metadata: AssetMetadata) {
        let entry = MetadataCacheEntry::new(metadata.clone(), self.ttl_secs);
        let key = format!(
            "{}:{}:{}",
            entry.metadata.provider,
            entry.metadata.provider_id,
            entry.metadata.asset_class.as_str()
        );

        let should_evict = {
            let guard = self.inner.read().await;
            guard.len() >= self.max_entries
        };

        if should_evict {
            self.evict_oldest().await;
        }

        eprintln!("[metadata-cache-store] key={} ttl={}s", key, self.ttl_secs);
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
                "[metadata-cache-evict] key={} size_before={} size_after={}",
                key, size_before, size_after
            );
        }
    }

    pub async fn put_many(&self, metadata_list: Vec<AssetMetadata>) {
        for metadata in metadata_list {
            self.put(metadata).await;
        }
    }

    pub async fn invalidate(&self, provider: &str, provider_id: &str) {
        let key = format!("{}:{}", provider, provider_id);
        let mut guard = self.inner.write().await;
        guard.remove(&key);
    }

    pub async fn invalidate_by_provider(&self, provider: &str) {
        let prefix = format!("{}:", provider);
        let mut guard = self.inner.write().await;
        guard.retain(|key, _| !key.starts_with(&prefix));
    }

    pub async fn clear(&self) {
        let mut guard = self.inner.write().await;
        guard.clear();
    }

    pub async fn stats(&self) -> MetadataCacheStats {
        let guard = self.inner.read().await;
        let total = guard.len();
        let expired = guard.values().filter(|e| e.is_expired()).count();
        let mut estimated_bytes = 0usize;
        for entry in guard.values() {
            estimated_bytes += entry.estimated_bytes();
        }
        let evictions = self.evictions.read().await;
        MetadataCacheStats {
            entries: total,
            max_entries: self.max_entries,
            expired,
            estimated_bytes,
            evictions: *evictions,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct MetadataCacheStats {
    pub entries: usize,
    pub max_entries: usize,
    pub expired: usize,
    pub estimated_bytes: usize,
    pub evictions: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::asset_metadata::AssetClass;

    #[tokio::test]
    async fn metadata_cache_hit_after_miss() {
        let cache = MetadataCache::new(86400);

        let meta = AssetMetadata {
            ticker: "BTC".into(),
            name: "Bitcoin".into(),
            provider: "CoinGecko".into(),
            provider_id: "bitcoin".into(),
            asset_class: AssetClass::Crypto,
            exchange: "CCCAGG".into(),
            ath: Some(73800.0),
            atl: Some(67.0),
            ..Default::default()
        };

        assert!(
            cache
                .get("", "CoinGecko", "bitcoin", "Crypto")
                .await
                .is_none(),
            "should miss before put"
        );
        cache.put(meta.clone()).await;
        assert!(
            cache
                .get("", "CoinGecko", "bitcoin", "Crypto")
                .await
                .is_some(),
            "should hit after put"
        );
    }

    #[tokio::test]
    async fn error_cache_stores_and_returns() {
        let cache = MetadataCache::new(86400);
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
        let cache = MetadataCache::new(86400);
        let result = cache
            .get_or_insert("CoinGecko", "bitcoin", "Crypto", 86400, || async {
                Ok(AssetMetadata {
                    ticker: "BTC".into(),
                    name: "Bitcoin".into(),
                    provider: "CoinGecko".into(),
                    provider_id: "bitcoin".into(),
                    asset_class: AssetClass::Crypto,
                    exchange: "CCCAGG".into(),
                    ath: Some(73800.0),
                    atl: Some(67.0),
                    ..Default::default()
                })
            })
            .await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().name, "Bitcoin");
    }

    #[tokio::test]
    async fn get_or_insert_returns_cached_on_hit() {
        let cache = MetadataCache::new(86400);
        cache
            .put(AssetMetadata {
                ticker: "BTC".into(),
                name: "Bitcoin".into(),
                provider: "CoinGecko".into(),
                provider_id: "bitcoin".into(),
                asset_class: AssetClass::Crypto,
                exchange: "CCCAGG".into(),
                ath: Some(73800.0),
                atl: Some(67.0),
                ..Default::default()
            })
            .await;

        let result = cache
            .get_or_insert("CoinGecko", "bitcoin", "Crypto", 86400, || async {
                panic!("should not fetch on hit");
            })
            .await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().name, "Bitcoin");
    }

    #[tokio::test]
    async fn eviction_keeps_size_under_max() {
        let cache = MetadataCache::with_max_entries(86400, 2);

        cache
            .put(AssetMetadata {
                ticker: "A".into(),
                name: "A".into(),
                provider: "P".into(),
                provider_id: "a".into(),
                asset_class: AssetClass::Crypto,
                exchange: "".into(),
                ath: None,
                atl: None,
                ..Default::default()
            })
            .await;

        cache
            .put(AssetMetadata {
                ticker: "B".into(),
                name: "B".into(),
                provider: "P".into(),
                provider_id: "b".into(),
                asset_class: AssetClass::Crypto,
                exchange: "".into(),
                ath: None,
                atl: None,
                ..Default::default()
            })
            .await;

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.evictions, 0);

        cache
            .put(AssetMetadata {
                ticker: "C".into(),
                name: "C".into(),
                provider: "P".into(),
                provider_id: "c".into(),
                asset_class: AssetClass::Crypto,
                exchange: "".into(),
                ath: None,
                atl: None,
                ..Default::default()
            })
            .await;

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.evictions, 1);
    }

    #[tokio::test]
    async fn eviction_removes_oldest_entry() {
        let cache = MetadataCache::with_max_entries(86400, 2);

        cache
            .put(AssetMetadata {
                ticker: "A".into(),
                name: "A".into(),
                provider: "P".into(),
                provider_id: "a".into(),
                asset_class: AssetClass::Crypto,
                exchange: "".into(),
                ath: None,
                atl: None,
                ..Default::default()
            })
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        cache
            .put(AssetMetadata {
                ticker: "B".into(),
                name: "B".into(),
                provider: "P".into(),
                provider_id: "b".into(),
                asset_class: AssetClass::Crypto,
                exchange: "".into(),
                ath: None,
                atl: None,
                ..Default::default()
            })
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        cache
            .put(AssetMetadata {
                ticker: "C".into(),
                name: "C".into(),
                provider: "P".into(),
                provider_id: "c".into(),
                asset_class: AssetClass::Crypto,
                exchange: "".into(),
                ath: None,
                atl: None,
                ..Default::default()
            })
            .await;

        assert!(cache.get("", "P", "a", "Crypto").await.is_none());
        assert!(cache.get("", "P", "b", "Crypto").await.is_some());
        assert!(cache.get("", "P", "c", "Crypto").await.is_some());
    }

    #[tokio::test]
    async fn stale_while_revalidate_returns_stale_immediately() {
        let cache = MetadataCache::new(0);
        cache
            .put(AssetMetadata {
                ticker: "BTC".into(),
                name: "Bitcoin".into(),
                provider: "CoinGecko".into(),
                provider_id: "bitcoin".into(),
                asset_class: AssetClass::Crypto,
                exchange: "CCCAGG".into(),
                ath: Some(73800.0),
                atl: Some(67.0),
                ..Default::default()
            })
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let result = cache
            .get_or_insert("CoinGecko", "bitcoin", "Crypto", 86400, || async {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                Ok(AssetMetadata {
                    ticker: "BTC".into(),
                    name: "Bitcoin Updated".into(),
                    provider: "CoinGecko".into(),
                    provider_id: "bitcoin".into(),
                    asset_class: AssetClass::Crypto,
                    exchange: "CCCAGG".into(),
                    ath: Some(73800.0),
                    atl: Some(67.0),
                    ..Default::default()
                })
            })
            .await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap().name, "Bitcoin Updated");
    }

    #[tokio::test]
    async fn concurrent_refresh_only_one_fetch_runs() {
        let cache = MetadataCache::new(0);
        cache
            .put(AssetMetadata {
                ticker: "BTC".into(),
                name: "Bitcoin".into(),
                provider: "CoinGecko".into(),
                provider_id: "bitcoin".into(),
                asset_class: AssetClass::Crypto,
                exchange: "CCCAGG".into(),
                ath: Some(73800.0),
                atl: Some(67.0),
                ..Default::default()
            })
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let fetch_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetch_count_clone = fetch_count.clone();

        let fut1 = cache.get_or_insert("CoinGecko", "bitcoin", "Crypto", 86400, {
            let fetch_count = fetch_count_clone.clone();
            move || {
                let fetch_count = fetch_count.clone();
                async move {
                    fetch_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    Ok(AssetMetadata {
                        ticker: "BTC".into(),
                        name: "Bitcoin Updated".into(),
                        provider: "CoinGecko".into(),
                        provider_id: "bitcoin".into(),
                        asset_class: AssetClass::Crypto,
                        exchange: "CCCAGG".into(),
                        ath: Some(73800.0),
                        atl: Some(67.0),
                        ..Default::default()
                    })
                }
            }
        });

        let fut2 = cache.get_or_insert("CoinGecko", "bitcoin", "Crypto", 86400, {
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
}

#[async_trait::async_trait]
impl crate::cache::traits::MetadataCacheStore for MetadataCache {
    async fn get_metadata(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> Option<AssetMetadata> {
        self.get(ticker, provider, provider_id, asset_type).await
    }

    async fn put_metadata(&self, metadata: &AssetMetadata) {
        self.put(metadata.clone()).await;
    }
}
