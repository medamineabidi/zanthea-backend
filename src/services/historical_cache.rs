use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use tokio::sync::RwLock;

/// One cached historical closing price.
///
/// Only market price data is stored here. This is intentionally NOT a
/// portfolio snapshot: it holds a single asset's close for a single date,
/// exactly as returned by a provider.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoricalPrice {
    pub asset_id: String,
    pub date: String,
    pub close_price: f64,
    pub provider: String,
}

/// On-disk representation of the rolling cache: the single date it belongs
/// to plus the closes for that date. Anything not matching the current UTC
/// "yesterday" is discarded on load/access.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct RollingCacheFile {
    /// The UTC date (YYYY-MM-DD) these prices are the close for. `None`
    /// means the cache is empty / never populated.
    cached_date: Option<String>,
    /// Closes for `cached_date`, keyed by asset_id.
    prices: HashMap<String, HistoricalPrice>,
}

fn persistence_file() -> std::path::PathBuf {
    crate::config::app_data_dir().join("data").join("historical_prices.json")
}

/// Rolling one-day cache of historical closing prices.
///
/// This cache holds **at most one day's** worth of closes — the closes for
/// the current UTC "yesterday". It never accumulates history:
///
///   * When the requested date differs from the date the cache currently
///     holds (e.g. a new UTC day began, or the app was closed for several
///     days), the entire cache is cleared before anything new is stored.
///   * Only the requested (yesterday) date is ever fetched and kept. Missing
///     intermediate days are ignored on purpose.
///
/// It persists to a JSON file (same style as the CoinGecko symbol map) so it
/// survives restarts, but on disk it still only ever contains a single day.
#[derive(Clone)]
pub struct HistoricalPriceCache {
    inner: Arc<RwLock<RollingCacheFile>>,
    /// When false, writes update memory only (used by tests).
    persist_to_disk: bool,
}

impl HistoricalPriceCache {
    /// Load the cache from disk, or start empty if the file is missing or
    /// unreadable. A missing/corrupt cache is never fatal.
    pub fn load() -> Self {
        let inner = match Self::load_from_disk() {
            Ok(file) => {
                eprintln!(
                    "[historical] cache loaded from {}: cached_date={:?} entries={}",
                     persistence_file().display(),

                    file.cached_date,
                    file.prices.len()
                );
                file
            }
            Err(_) => {
                eprintln!(
                    "[historical] no persisted cache at {} (missing or unreadable); starting empty",
                     persistence_file().display()

                );
                RollingCacheFile::default()
            }
        };

        Self {
            inner: Arc::new(RwLock::new(inner)),
            persist_to_disk: true,
        }
    }

    fn load_from_disk() -> anyhow::Result<RollingCacheFile> {
        let content = fs::read_to_string(persistence_file())
            .context("Failed to read persisted historical price cache")?;
        let file: RollingCacheFile = serde_json::from_str(&content)
            .context("Failed to deserialize historical price cache")?;
        Ok(file)
    }

    /// Create an empty, non-persisting cache instance for tests.
    #[cfg(test)]
    pub(crate) fn in_memory() -> Self {
        Self {
            inner: Arc::new(RwLock::new(RollingCacheFile::default())),
            persist_to_disk: false,
        }
    }

    /// The date this cache currently holds prices for, if any.
    pub async fn cached_date(&self) -> Option<String> {
        self.inner.read().await.cached_date.clone()
    }

    /// Ensure the cache belongs to `expected_date`. If it holds a different
    /// (or no) date, wipe it completely and stamp it with `expected_date`.
    ///
    /// This is the rolling behaviour: only one day ever lives in the cache,
    /// and switching days throws the previous day away entirely.
    ///
    /// Returns `true` if the cache was invalidated (date changed).
    pub async fn ensure_date(&self, expected_date: &str) -> anyhow::Result<bool> {
        let invalidated = {
            let mut guard = self.inner.write().await;
            match &guard.cached_date {
                Some(d) if d == expected_date => false,
                _ => {
                    // Different day (or empty): drop everything and re-stamp.
                    guard.cached_date = Some(expected_date.to_string());
                    guard.prices.clear();
                    true
                }
            }
        };

        if invalidated && self.persist_to_disk {
            self.persist().await?;
        }

        Ok(invalidated)
    }

    /// Look up a cached close for an asset, but only if the cache currently
    /// belongs to `expected_date`. If the cache holds a different date this
    /// returns `None` (the caller is expected to have called `ensure_date`).
    pub async fn get(&self, expected_date: &str, asset_id: &str) -> Option<HistoricalPrice> {
        let normalized = crate::services::ticker_norm::normalize(asset_id);
        let guard = self.inner.read().await;
        match &guard.cached_date {
            Some(d) if d == expected_date => guard.prices.get(&normalized).cloned(),
            _ => None,
        }
    }

    /// Store a successfully-resolved close for the current cached day.
    ///
    /// The price's `date` must match the day the cache currently holds; if it
    /// doesn't, the cache is first rolled over to that date (clearing the old
    /// day). Only real provider results should ever reach this method — no
    /// fake or fallback prices are cached.
    pub async fn put(&self, mut price: HistoricalPrice) -> anyhow::Result<()> {
        price.asset_id = crate::services::ticker_norm::normalize(&price.asset_id);
        {
            let mut guard = self.inner.write().await;
            if guard.cached_date.as_deref() != Some(price.date.as_str()) {
                guard.cached_date = Some(price.date.clone());
                guard.prices.clear();
            }
            guard.prices.insert(price.asset_id.clone(), price);
        }
        if self.persist_to_disk {
            self.persist().await?;
        }
        Ok(())
    }

    async fn persist(&self) -> anyhow::Result<()> {
        let snapshot = { self.inner.read().await.clone() };
        let content = serde_json::to_string_pretty(&snapshot)
            .context("Failed to serialize historical price cache")?;
        if let Some(parent) = persistence_file().parent() {
            fs::create_dir_all(parent)
                .context("Failed to create historical price cache directory")?;
        }
        fs::write(persistence_file(), content)
            .context("Failed to write historical price cache to file")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistence_file_is_under_app_data() {
        let path = persistence_file();
        assert!(path.starts_with(crate::config::app_data_dir().join("data")));
        assert_eq!(path.file_name().unwrap(), "historical_prices.json");
    }

    fn price(asset: &str, date: &str, close: f64) -> HistoricalPrice {
        HistoricalPrice {
            asset_id: asset.to_string(),
            date: date.to_string(),
            close_price: close,
            provider: "CoinGecko".to_string(),
        }
    }

    #[tokio::test]
    async fn get_returns_none_when_empty() {
        let cache = HistoricalPriceCache::in_memory();
        assert!(cache.get("2026-07-15", "ETH").await.is_none());
    }

    #[tokio::test]
    async fn put_then_get_roundtrips_for_same_date() {
        let cache = HistoricalPriceCache::in_memory();
        cache.ensure_date("2026-07-15").await.unwrap();
        cache
            .put(price("ETH", "2026-07-15", 1889.48))
            .await
            .unwrap();

        let hit = cache.get("2026-07-15", "ETH").await.unwrap();
        assert_eq!(hit.close_price, 1889.48);
        assert_eq!(hit.provider, "CoinGecko");
    }

    #[tokio::test]
    async fn lookup_for_other_date_is_a_miss() {
        let cache = HistoricalPriceCache::in_memory();
        cache.ensure_date("2026-07-15").await.unwrap();
        cache
            .put(price("ETH", "2026-07-15", 1889.48))
            .await
            .unwrap();

        // The cache belongs to 2026-07-15, so a query for another date misses.
        assert!(cache.get("2026-07-14", "ETH").await.is_none());
    }

    #[tokio::test]
    async fn ensure_date_invalidates_when_day_changes() {
        let cache = HistoricalPriceCache::in_memory();

        // Day 1: populate.
        assert!(cache.ensure_date("2026-07-15").await.unwrap());
        cache
            .put(price("ETH", "2026-07-15", 1889.48))
            .await
            .unwrap();
        cache
            .put(price("BTC", "2026-07-15", 65000.0))
            .await
            .unwrap();
        assert!(cache.get("2026-07-15", "ETH").await.is_some());
        assert!(cache.get("2026-07-15", "BTC").await.is_some());

        // Same day again -> not invalidated, contents preserved.
        assert!(!cache.ensure_date("2026-07-15").await.unwrap());
        assert!(cache.get("2026-07-15", "ETH").await.is_some());

        // New day -> invalidated, EVERYTHING from the old day is gone.
        assert!(cache.ensure_date("2026-07-16").await.unwrap());
        assert_eq!(cache.cached_date().await.as_deref(), Some("2026-07-16"));
        assert!(cache.get("2026-07-16", "ETH").await.is_none());
        assert!(cache.get("2026-07-16", "BTC").await.is_none());
        // And the old day is definitively not retrievable.
        assert!(cache.get("2026-07-15", "ETH").await.is_none());
    }

    #[tokio::test]
    async fn cache_never_holds_more_than_one_day() {
        let cache = HistoricalPriceCache::in_memory();

        // Skip ahead several days at once (app not opened for a while).
        cache.ensure_date("2026-07-10").await.unwrap();
        cache.put(price("ETH", "2026-07-10", 1000.0)).await.unwrap();

        // Jump straight to a much later "yesterday": old day dropped entirely.
        cache.ensure_date("2026-07-15").await.unwrap();
        cache
            .put(price("ETH", "2026-07-15", 1889.48))
            .await
            .unwrap();

        let snapshot = cache.inner.read().await.clone();
        assert_eq!(snapshot.cached_date.as_deref(), Some("2026-07-15"));
        // Exactly one asset for exactly one day; no accumulation.
        assert_eq!(snapshot.prices.len(), 1);
        assert!(snapshot.prices.contains_key("ETH"));
    }
}
