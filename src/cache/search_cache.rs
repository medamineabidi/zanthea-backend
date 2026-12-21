use crate::models::AssetProfile;
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub struct SearchCacheKey {
    pub normalized_query: String,
    pub provider: String,
    pub asset_type: String,
}

impl SearchCacheKey {
    pub fn new(normalized_query: &str, provider: &str, asset_type: &str) -> Self {
        Self {
            normalized_query: normalized_query.to_lowercase(),
            provider: provider.to_string(),
            asset_type: asset_type.to_string(),
        }
    }

    pub fn as_str(&self) -> String {
        format!(
            "{}:{}:{}",
            self.normalized_query, self.provider, self.asset_type
        )
    }
}

const MAX_SEARCH_ENTRIES: usize = 500;
const SEARCH_CACHE_TTL_SECS: i64 = 1800;

#[derive(Debug, Clone)]
pub struct SearchCacheEntry {
    pub results: Vec<AssetProfile>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub validated_at: Option<DateTime<Utc>>,
}

impl SearchCacheEntry {
    pub fn new(results: Vec<AssetProfile>, ttl_secs: i64) -> Self {
        let now = Utc::now();
        Self {
            results,
            created_at: now,
            expires_at: now + chrono::Duration::seconds(ttl_secs),
            validated_at: Some(now),
        }
    }

    pub fn is_expired(&self) -> bool {
        Utc::now() > self.expires_at
    }

    pub fn is_validated(&self) -> bool {
        self.validated_at.is_some()
    }

    pub fn age_seconds(&self) -> i64 {
        (Utc::now() - self.created_at).num_seconds()
    }

    pub fn estimated_bytes(&self) -> usize {
        self.results
            .iter()
            .map(|r| r.symbol.len() + r.name.len() + r.provider.len() + r.provider_id.len() + 100)
            .sum()
    }
}

#[derive(Clone)]
pub struct SearchCache {
    inner: Arc<RwLock<HashMap<String, SearchCacheEntry>>>,
    ttl_secs: i64,
    max_entries: usize,
    evictions: Arc<RwLock<usize>>,
}

impl SearchCache {
    pub fn new(ttl_secs: i64) -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            ttl_secs,
            max_entries: MAX_SEARCH_ENTRIES,
            evictions: Arc::new(RwLock::new(0)),
        }
    }

    pub async fn get(
        &self,
        query: &str,
        provider: &str,
        asset_type: &str,
    ) -> Option<Vec<AssetProfile>> {
        let key = SearchCacheKey::new(query, provider, asset_type).as_str();

        let guard = self.inner.read().await;
        match guard.get(&key) {
            Some(entry) if entry.is_expired() => None,
            Some(entry) if !entry.is_validated() => None,
            Some(entry) => Some(entry.results.clone()),
            None => None,
        }
    }

    pub async fn put(
        &self,
        query: &str,
        provider: &str,
        asset_type: &str,
        results: Vec<AssetProfile>,
    ) {
        let key = SearchCacheKey::new(query, provider, asset_type).as_str();
        let entry = SearchCacheEntry::new(results, self.ttl_secs);

        let should_evict = {
            let guard = self.inner.read().await;
            guard.len() >= self.max_entries
        };

        if should_evict {
            self.evict_oldest().await;
        }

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
            guard.remove(&key);
            let mut evictions = self.evictions.write().await;
            *evictions += 1;
        }
    }

    pub async fn clear(&self) {
        let mut guard = self.inner.write().await;
        guard.clear();
    }

    pub async fn invalidate(
        &self,
        symbol: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) {
        let mut guard = self.inner.write().await;
        guard.retain(|_, entry| {
            !entry.results.iter().any(|result| {
                result.symbol.eq_ignore_ascii_case(symbol)
                    && result.provider.eq_ignore_ascii_case(provider)
                    && result.provider_id.eq_ignore_ascii_case(provider_id)
                    && result.asset_type.eq_ignore_ascii_case(asset_type)
            })
        });
    }

    /// Invalidate all cached search results that contain an asset for the given
    /// symbol + asset_type, regardless of provider. Used during provider
    /// reconciliation when a logical asset's provider identity changes.
    pub async fn invalidate_by_symbol_and_type(&self, symbol: &str, asset_type: &str) {
        let mut guard = self.inner.write().await;
        guard.retain(|_, entry| {
            !entry.results.iter().any(|result| {
                result.symbol.eq_ignore_ascii_case(symbol)
                    && result.asset_type.eq_ignore_ascii_case(asset_type)
            })
        });
    }

    pub async fn stats(&self) -> SearchCacheStats {
        let guard = self.inner.read().await;
        let total = guard.len();
        let expired = guard.values().filter(|e| e.is_expired()).count();
        let mut estimated_bytes = 0usize;
        for entry in guard.values() {
            estimated_bytes += entry.estimated_bytes();
        }
        let evictions = self.evictions.read().await;
        SearchCacheStats {
            entries: total,
            max_entries: self.max_entries,
            expired,
            estimated_bytes,
            evictions: *evictions,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct SearchCacheStats {
    pub entries: usize,
    pub max_entries: usize,
    pub expired: usize,
    pub estimated_bytes: usize,
    pub evictions: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::asset_profile::AssetProfile;

    fn meta(
        ticker: &str,
        name: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> AssetProfile {
        AssetProfile {
            symbol: ticker.to_string(),
            name: name.to_string(),
            provider: provider.to_string(),
            provider_id: provider_id.to_string(),
            asset_type: asset_type.to_string(),
            exchange: Some("CCCAGG".to_string()),
            currency: None,
            description: None,
            logo_url: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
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

    #[tokio::test]
    async fn search_cache_hit_after_miss() {
        let cache = SearchCache::new(86400);
        let results = vec![meta("BTC", "Bitcoin", "CoinGecko", "bitcoin", "Crypto")];

        assert!(
            cache.get("btc", "CoinGecko", "Crypto").await.is_none(),
            "should miss before put"
        );
        cache
            .put("btc", "CoinGecko", "Crypto", results.clone())
            .await;
        let cached = cache.get("btc", "CoinGecko", "Crypto").await;
        assert!(cached.is_some(), "should hit after put");
        assert_eq!(cached.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn search_cache_key_is_case_insensitive() {
        let cache = SearchCache::new(86400);
        let results = vec![meta("BTC", "Bitcoin", "CoinGecko", "bitcoin", "Crypto")];

        cache.put("BTC", "CoinGecko", "Crypto", results).await;
        assert!(
            cache.get("btc", "CoinGecko", "Crypto").await.is_some(),
            "lowercase query should hit"
        );
        assert!(
            cache.get("Btc", "CoinGecko", "Crypto").await.is_some(),
            "mixed case query should hit"
        );
    }

    #[tokio::test]
    async fn search_cache_empty_results_are_stored() {
        let cache = SearchCache::new(86400);

        assert!(cache.get("nope", "CoinGecko", "Crypto").await.is_none());
        cache.put("nope", "CoinGecko", "Crypto", vec![]).await;
        let cached = cache.get("nope", "CoinGecko", "Crypto").await;
        assert!(cached.is_some(), "empty results should be cached");
        assert_eq!(cached.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn search_cache_eviction_keeps_size_under_max() {
        let mut cache = SearchCache::new(86400);
        cache.max_entries = 2;

        cache
            .put(
                "A",
                "Finnhub",
                "Stock",
                vec![meta("A", "A", "P", "a", "Stock")],
            )
            .await;
        cache
            .put(
                "B",
                "Finnhub",
                "Stock",
                vec![meta("B", "B", "P", "b", "Stock")],
            )
            .await;

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.evictions, 0);

        cache
            .put(
                "C",
                "Finnhub",
                "Stock",
                vec![meta("C", "C", "P", "c", "Stock")],
            )
            .await;

        let stats = cache.stats().await;
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.evictions, 1);
    }

    #[tokio::test]
    async fn search_cache_clear_empties_all() {
        let cache = SearchCache::new(86400);
        cache
            .put(
                "BTC",
                "CoinGecko",
                "Crypto",
                vec![meta("BTC", "Bitcoin", "CoinGecko", "bitcoin", "Crypto")],
            )
            .await;
        cache
            .put(
                "ETH",
                "CoinGecko",
                "Crypto",
                vec![meta("ETH", "Ethereum", "CoinGecko", "ethereum", "Crypto")],
            )
            .await;

        cache.clear().await;
        assert!(cache.get("BTC", "CoinGecko", "Crypto").await.is_none());
        assert!(cache.get("ETH", "CoinGecko", "Crypto").await.is_none());
    }

    #[tokio::test]
    async fn search_cache_invalidate_removes_matching_asset() {
        let cache = SearchCache::new(86400);
        cache
            .put(
                "btc",
                "CoinGecko",
                "Crypto",
                vec![meta("BTC", "Bitcoin", "CoinGecko", "bitcoin", "Crypto")],
            )
            .await;
        cache
            .put(
                "eth",
                "CoinGecko",
                "Crypto",
                vec![meta("ETH", "Ethereum", "CoinGecko", "ethereum", "Crypto")],
            )
            .await;

        cache
            .invalidate("BTC", "CoinGecko", "bitcoin", "Crypto")
            .await;

        assert!(
            cache.get("btc", "CoinGecko", "Crypto").await.is_none(),
            "BTC entry should be invalidated"
        );
        assert!(
            cache.get("eth", "CoinGecko", "Crypto").await.is_some(),
            "ETH entry should remain"
        );
    }

    #[tokio::test]
    async fn search_cache_invalidate_is_case_insensitive() {
        let cache = SearchCache::new(86400);
        cache
            .put(
                "btc",
                "CoinGecko",
                "Crypto",
                vec![meta("BTC", "Bitcoin", "CoinGecko", "bitcoin", "Crypto")],
            )
            .await;

        cache
            .invalidate("btc", "coingecko", "bitcoin", "crypto")
            .await;

        assert!(
            cache.get("btc", "CoinGecko", "Crypto").await.is_none(),
            "case-insensitive invalidation should work"
        );
    }

    #[tokio::test]
    async fn search_cache_invalidate_respects_composite_identity() {
        let cache = SearchCache::new(86400);
        cache
            .put(
                "midd",
                "Finnhub",
                "Stock",
                vec![meta("MIDD", "MIDD", "Finnhub", "MIDD", "Stock")],
            )
            .await;
        cache
            .put(
                "midd",
                "TwelveData",
                "ETF",
                vec![meta("MIDD", "MIDD ETF", "TwelveData", "MIDD", "ETF")],
            )
            .await;

        cache.invalidate("MIDD", "Finnhub", "MIDD", "Stock").await;

        assert!(
            cache.get("midd", "Finnhub", "Stock").await.is_none(),
            "Finnhub Stock should be invalidated"
        );
        assert!(
            cache.get("midd", "TwelveData", "ETF").await.is_some(),
            "TwelveData ETF should remain"
        );
    }

    #[tokio::test]
    async fn search_cache_invalidate_does_not_affect_unrelated_queries() {
        let cache = SearchCache::new(86400);
        cache
            .put(
                "goog",
                "Finnhub",
                "Stock",
                vec![meta("GOOG", "Alphabet Inc", "Finnhub", "GOOG", "Stock")],
            )
            .await;
        cache
            .put(
                "meta",
                "Finnhub",
                "Stock",
                vec![meta(
                    "META",
                    "Meta Platforms Inc",
                    "Finnhub",
                    "META",
                    "Stock",
                )],
            )
            .await;

        cache.invalidate("GOOG", "Finnhub", "GOOG", "Stock").await;

        assert!(
            cache.get("goog", "Finnhub", "Stock").await.is_none(),
            "GOOG entry should be invalidated"
        );
        assert!(
            cache.get("meta", "Finnhub", "Stock").await.is_some(),
            "META entry should remain"
        );
    }
}



