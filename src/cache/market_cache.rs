use super::metadata_cache::{MetadataCache, MetadataCacheStats, METADATA_TTL_SECS};
use super::historical_cache::{HistoricalCache, HistoricalCacheStats};
use super::quote_cache::{QuoteCache, QuoteCacheStats};
use super::search_cache::{SearchCache, SearchCacheStats};

const SEARCH_TTL_SECS: i64 = 86400;

#[derive(Clone)]
pub struct MarketCache {
    pub historical: HistoricalCache,
    pub quotes: QuoteCache,
    pub metadata: MetadataCache,
    pub search: SearchCache,
}

impl MarketCache {
    pub fn new() -> Self {
        Self {
            historical: HistoricalCache::new(),
            quotes: QuoteCache::new(60),
            metadata: MetadataCache::new(METADATA_TTL_SECS),
            search: SearchCache::new(SEARCH_TTL_SECS),
        }
    }

    pub fn with_quote_ttl(quote_ttl_secs: i64) -> Self {
        Self {
            historical: HistoricalCache::new(),
            quotes: QuoteCache::new(quote_ttl_secs),
            metadata: MetadataCache::new(METADATA_TTL_SECS),
            search: SearchCache::new(SEARCH_TTL_SECS),
        }
    }

    pub fn with_ttls(quote_ttl_secs: i64, metadata_ttl_secs: i64) -> Self {
        Self {
            historical: HistoricalCache::new(),
            quotes: QuoteCache::new(quote_ttl_secs),
            metadata: MetadataCache::new(metadata_ttl_secs),
            search: SearchCache::new(SEARCH_TTL_SECS),
        }
    }

    pub async fn clear(&self) {
        self.historical.clear().await;
        self.quotes.clear().await;
        self.metadata.clear().await;
        self.search.clear().await;
    }

    pub async fn stats(&self) -> MarketCacheStats {
        let quote_stats = self.quotes.stats().await;
        let hist_stats = self.historical.stats().await;
        let meta_stats = self.metadata.stats().await;
        let search_stats = self.search.stats().await;
        MarketCacheStats {
            quotes: quote_stats.clone(),
            historical: hist_stats.clone(),
            metadata: meta_stats.clone(),
            search: search_stats.clone(),
            total_estimated_memory_bytes: quote_stats.estimated_bytes
                + hist_stats.estimated_bytes
                + meta_stats.estimated_bytes
                + search_stats.estimated_bytes,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct MarketCacheStats {
    pub quotes: QuoteCacheStats,
    pub historical: HistoricalCacheStats,
    pub metadata: MetadataCacheStats,
    pub search: SearchCacheStats,
    pub total_estimated_memory_bytes: usize,
}
