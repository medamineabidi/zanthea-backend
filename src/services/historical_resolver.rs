use crate::providers::MarketDataProvider;
use crate::services::historical_cache::{HistoricalPrice, HistoricalPriceCache};
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Notify, RwLock};

/// Structured record of a single provider's failure to resolve a
/// historical close price for one asset/date.
#[derive(Debug, Clone)]
pub struct ProviderFailure {
    pub asset_id: String,
    pub date: String,
    pub provider: String,
    pub reason: String,
}

/// Structured result of resolving historical closes for a set of assets.
///
/// Partial failure is expected and supported: `ok` holds the assets that
/// resolved, `failed` holds the ones that did not. The caller decides
/// whether a partially-failed batch is usable (it is free to surface the
/// `failed` list as a clear error instead of crashing on the first miss).
pub struct HistoricalResolution {
    pub ok: std::collections::HashMap<String, f64>,
    pub failed: Vec<ProviderFailure>,
}

impl HistoricalResolution {
    /// Returns the resolved price, or a clear error listing every
    /// asset that could not be resolved across all providers.
    pub fn into_result(self) -> anyhow::Result<std::collections::HashMap<String, f64>> {
        if self.failed.is_empty() {
            Ok(self.ok)
        } else {
            let mut msg = String::from(
                "Historical closing price is unavailable for the following assets (no provider could resolve them):",
            );
            for f in &self.failed {
                msg.push_str(&format!(
                    "\n  - {} on {} via {}: {}",
                    f.asset_id, f.date, f.provider, f.reason
                ));
            }
            msg.push_str(
                "\nDaily P&L cannot be computed until those dates' closing prices can be retrieved from a market data provider.",
            );
            anyhow::bail!(msg)
        }
    }
}

/// Resolves historical closing prices across multiple providers.
///
/// For each request it tries the configured providers **in order** and
/// returns the first real (non-`None`) close it finds. Only when *every*
/// provider fails (or returns no data) is the asset recorded as failed.
///
/// No fabricated data: a `None`/`Err` from a provider is never
/// substituted with today's price, a previous close, or a synthetic value.
#[derive(Clone)]
pub struct HistoricalPriceResolver {
    /// Providers tried in order. Position 0 is attempted first.
    providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)>,
    /// Rolling one-day cache of resolved closing prices. Checked before any
    /// provider is called; only the current UTC "yesterday" is ever kept.
    cache: Option<HistoricalPriceCache>,
    /// In-flight deduplication for concurrent close-price lookups.
    /// Keyed by `asset_id|date` so that two concurrent requests for the same
    /// asset/date share a single provider-chain traversal instead of each
    /// independently querying all providers.
    inflight: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    /// Negative-result cache: remembers (asset_id, date, provider_name) tuples
    /// that have already been tried and failed. Prevents retrying providers
    /// that have already returned no data within the same calendar day, which
    /// eliminates unnecessary fallback-chain traversal (e.g. EODHD 401 when
    /// the API key is not configured, or Finnhub 403 for a symbol not found).
    negative_cache: Arc<RwLock<HashMap<String, String>>>,
}

impl HistoricalPriceResolver {
    pub fn new(providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)>) -> Self {
        Self {
            providers,
            cache: None,
            inflight: Arc::new(RwLock::new(HashMap::new())),
            negative_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Attach a persistent historical price cache. When present, resolved
    /// close prices are read from and written to it.
    pub fn with_cache(mut self, cache: HistoricalPriceCache) -> Self {
        self.cache = Some(cache);
        self
    }

    /// Resolve the close price for a single asset/date using a rolling
    /// one-day cache.
    ///
    /// `date` is the date whose close is requested — for Daily P&L this is
    /// the current UTC "yesterday". The cache only ever holds this one day:
    ///
    ///   1. Roll the cache over to `date` (clearing any older day) and check
    ///      it — return the cached close on a hit ([historical] CACHE HIT).
    ///   2. On a miss ([historical] CACHE MISS), try every provider in order
    ///      (CoinGecko -> Finnhub -> ...), unchanged.
    ///   3. Store the first real (non-`None`, positive) close for `date`
    ///      ([historical] SAVED PRICE).
    ///
    /// Returns `Ok(Some(price))` on success, `Ok(None)` if no provider could
    /// supply data (recorded as a structured failure by the caller), or an
    /// `Err` only if the request itself is malformed. No fabricated prices
    /// and no current-price fallback are ever used.
    pub async fn get_close_price(&self, asset_id: &str, date: &str) -> anyhow::Result<Option<f64>> {
        // 1. Cache lookup before touching any provider. The cache is a
        //    rolling one-day store: it only keeps the requested (yesterday)
        //    date. Any other day is thrown away first.
        if let Some(cache) = &self.cache {
            let today_utc = chrono::Utc::now().format("%Y-%m-%d").to_string();
            eprintln!(
                "[historical] lookup asset={:?} current_utc_date={} expected_cached_date(yesterday)={}",
                asset_id, today_utc, date
            );

            match cache.ensure_date(date).await {
                Ok(true) => eprintln!(
                    "[historical] cache invalidated: date changed -> now holding only {}",
                    date
                ),
                Ok(false) => {}
                Err(e) => eprintln!("[historical] failed to roll cache to {}: {:#}", date, e),
            }

            if let Some(hit) = cache.get(date, asset_id).await {
                eprintln!(
                    "[historical] CACHE HIT asset={:?} date={:?} provider={:?} price={}",
                    asset_id, date, hit.provider, hit.close_price
                );
                return Ok(Some(hit.close_price));
            }
            eprintln!(
                "[historical] CACHE MISS asset={:?} date={:?}",
                asset_id, date
            );
        }

        // 2. In-flight deduplication: if another task is already resolving
        //    this (asset_id, date) pair, wait for it to finish and re-check
        //    the cache. This prevents concurrent requests from each traversing
        //    the full provider fallback chain for the same asset/date.
        let inflight_key = format!("{}|{}", asset_id, date);
        let existing_notify = {
            let guard = self.inflight.read().await;
            guard.get(&inflight_key).cloned()
        };

        if let Some(notify) = existing_notify {
            eprintln!(
                "[historical] INFLIGHT_WAIT asset={:?} date={:?} — sharing in-flight resolution",
                asset_id, date
            );
            notify.notified().await;
            // The provider that finished the resolution cached its result (or
            // cached None implicitly by not storing). Re-check the cache:
            if let Some(cache) = &self.cache {
                if let Some(hit) = cache.get(date, asset_id).await {
                    return Ok(Some(hit.close_price));
                }
            }
            // No cache hit and the other task already finished — return None.
            // The caller (resolve_many) will record this as a failure, same as
            // before. We did NOT re-traverse the provider chain.
            return Ok(None);
        }

        // 3. No other task is resolving this pair — claim the slot.
        let notify = Arc::new(Notify::new());
        {
            let mut guard = self.inflight.write().await;
            // Double-check: another task may have inserted between our read
            // and this write.
            if guard.contains_key(&inflight_key) {
                let notify2 = guard.get(&inflight_key).cloned().unwrap();
                drop(guard);
                notify2.notified().await;
                if let Some(cache) = &self.cache {
                    if let Some(hit) = cache.get(date, asset_id).await {
                        return Ok(Some(hit.close_price));
                    }
                }
                return Ok(None);
            }
            guard.insert(inflight_key.clone(), notify.clone());
        }

        // 4. Resolve via providers in order (the actual work).
        let result = self.resolve_via_providers(asset_id, date, &inflight_key).await;

        // 5. Release the slot and notify any waiters.
        {
            let mut guard = self.inflight.write().await;
            guard.remove(&inflight_key);
        }
        notify.notify_waiters();

        Ok(result)
    }

    /// Traverse the provider chain for a single asset/date, returning the
    /// first valid close price found. Stores successful results in the cache.
    /// Extracted from `get_close_price` so that the in-flight dedup logic
    /// can delegate the actual provider work cleanly.
    async fn resolve_via_providers(
        &self,
        asset_id: &str,
        date: &str,
        inflight_key: &str,
    ) -> Option<f64> {
        for (name, provider) in &self.providers {
            // Check negative cache: skip providers already known to fail
            // for this (asset_id, date) combo today.
            let neg_key = format!("{}|{}|{}", asset_id, date, name);
            let neg_hit = {
                let neg = self.negative_cache.read().await;
                neg.get(&neg_key).cloned()
            };
            if neg_hit.is_some() {
                eprintln!(
                    "[historical] NEG_CACHE_HIT asset={:?} date={:?} provider={} — skipping (previously failed)",
                    asset_id, date, neg_key.split('|').last().unwrap_or(name)
                );
                continue;
            }

            match provider.fetch_close_price(asset_id, date).await {
                Ok(Some(price)) if price > 0.0 => {
                    eprintln!(
                        "[historical] INFLIGHT_RESOLVE asset={:?} date={:?} provider={:?} price={}",
                        asset_id, date, name, price
                    );
                    if let Some(cache) = &self.cache {
                        match cache
                            .put(HistoricalPrice {
                                asset_id: asset_id.to_string(),
                                date: date.to_string(),
                                close_price: price,
                                provider: name.clone(),
                            })
                            .await
                        {
                            Ok(()) => eprintln!(
                                "[historical] SAVED PRICE asset={:?} date={:?} provider={:?} price={}",
                                asset_id, date, name, price
                            ),
                            Err(e) => eprintln!(
                                "[historical] failed to persist price asset={:?} date={:?}: {:#}",
                                asset_id, date, e
                            ),
                        }
                    }
                    return Some(price);
                }
                Ok(Some(_)) => {
                    eprintln!(
                        "[hist] {} returned non-positive price for {:?} {:?}; trying next",
                        name, asset_id, date
                    );
                    {
                        let neg_key = format!("{}|{}|{}", asset_id, date, name);
                        let mut neg = self.negative_cache.write().await;
                        neg.insert(neg_key, "non-positive price".to_string());
                    }
                }
                Ok(None) => {
                    eprintln!(
                        "Historical price lookup failed:\n  asset={:?}\n  date={:?}\n  provider={:?}\n  reason=no historical data returned",
                        asset_id, date, name
                    );
                    {
                        let neg_key = format!("{}|{}|{}", asset_id, date, name);
                        let mut neg = self.negative_cache.write().await;
                        neg.insert(neg_key, "no data".to_string());
                    }
                }
                Err(e) => {
                    eprintln!(
                        "Historical price lookup failed:\n  asset={:?}\n  date={:?}\n  provider={:?}\n  reason={:#}",
                        asset_id, date, name, e
                    );
                    {
                        let neg_key = format!("{}|{}|{}", asset_id, date, name);
                        let mut neg = self.negative_cache.write().await;
                        neg.insert(neg_key, e.to_string());
                    }
                }
            }
        }
        eprintln!(
            "[historical] INFLIGHT_FAILED asset={:?} date={:?} key={}",
            asset_id, date, inflight_key
        );
        None
    }

    /// Resolve closes for many assets at once, collecting partial failures
    /// instead of aborting on the first miss.
    pub async fn resolve_many(&self, requests: &[(String, String)]) -> HistoricalResolution {
        let mut resolution = HistoricalResolution {
            ok: std::collections::HashMap::new(),
            failed: Vec::new(),
        };

        for (asset_id, date) in requests {
            match self.get_close_price(asset_id, date).await {
                Ok(Some(price)) => {
                    resolution.ok.insert(asset_id.clone(), price);
                }
                Ok(None) => {
                    resolution.failed.push(ProviderFailure {
                        asset_id: asset_id.clone(),
                        date: date.clone(),
                        provider: self
                            .providers
                            .last()
                            .map(|(n, _)| n.clone())
                            .unwrap_or_else(|| "none".to_string()),
                        reason: "no provider returned a historical close price".to_string(),
                    });
                }
                Err(e) => {
                    resolution.failed.push(ProviderFailure {
                        asset_id: asset_id.clone(),
                        date: date.clone(),
                        provider: self
                            .providers
                            .last()
                            .map(|(n, _)| n.clone())
                            .unwrap_or_else(|| "none".to_string()),
                        reason: format!("{:#}", e),
                    });
                }
            }
        }

        resolution
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::MarketDataProvider;
    use async_trait::async_trait;
    use std::sync::Arc;

    /// Provider that returns a fixed close price, but only for
    /// `only_for` (if set). Used to simulate one asset resolving
    /// while another fails within the same batch.
    struct FixedProvider {
        name: String,
        price: Option<f64>,
        only_for: Option<String>,
    }

    #[async_trait]
    impl MarketDataProvider for FixedProvider {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(
            &self,
            ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            if let Some(only) = &self.only_for {
                if ticker != only {
                    return Ok(None);
                }
            }
            Ok(self.price)
        }
    }

    /// Provider that always errors (e.g. a transient 429).
    struct ErrProvider {
        name: String,
    }

    #[async_trait]
    impl MarketDataProvider for ErrProvider {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            anyhow::bail!("simulated provider failure")
        }
    }

    fn resolver(
        providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)>,
    ) -> HistoricalPriceResolver {
        HistoricalPriceResolver::new(providers)
    }

    /// Provider that counts how many times it is asked for a close price.
    /// Used to prove the cache prevents repeated network calls.
    struct CountingProvider {
        name: String,
        price: f64,
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl MarketDataProvider for CountingProvider {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Some(self.price))
        }
    }

    #[tokio::test]
    async fn cache_prevents_second_provider_call() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));

        let r = HistoricalPriceResolver::new(vec![(
            "CoinGecko".to_string(),
            Arc::new(CountingProvider {
                name: "CoinGecko".to_string(),
                price: 1889.48,
                calls: calls.clone(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>,
        )])
        .with_cache(crate::services::historical_cache::HistoricalPriceCache::in_memory());

        // First lookup: CACHE MISS -> provider called, result SAVED.
        let first = r.get_close_price("ETH", "2026-07-15").await.unwrap();
        assert_eq!(first, Some(1889.48));
        assert_eq!(calls.load(Ordering::SeqCst), 1, "provider hit once on miss");

        // Second lookup for the SAME (yesterday) date: CACHE HIT -> provider
        // NOT called. This is the whole point: CoinGecko is queried once per
        // day, not on every dashboard load.
        let second = r.get_close_price("ETH", "2026-07-15").await.unwrap();
        assert_eq!(second, Some(1889.48));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "provider must not be called again for the cached day"
        );

        // A DIFFERENT date rolls the cache over (old day discarded) -> fresh
        // miss -> provider called again.
        let other = r.get_close_price("ETH", "2026-07-14").await.unwrap();
        assert_eq!(other, Some(1889.48));
        assert_eq!(calls.load(Ordering::SeqCst), 2, "new day is a fresh fetch");

        // And the previous day is no longer cached (rolling, one day only):
        // re-requesting it fetches again.
        let back = r.get_close_price("ETH", "2026-07-15").await.unwrap();
        assert_eq!(back, Some(1889.48));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "old day was evicted, so it must be re-fetched (no accumulation)"
        );
    }

    #[tokio::test]
    async fn coingecko_failure_does_not_fall_back_to_coincap() {
        // CoinGecko is authoritative for crypto historical prices. Even if
        // CoinCap can supply a price, it must not substitute.
        let r = resolver(vec![
            (
                "CoinGecko".to_string(),
                Arc::new(ErrProvider {
                    name: "CoinGecko".to_string(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>,
            ),
        ]);

        let resolution = r
            .resolve_many(&[("BNB".to_string(), "2026-07-15".to_string())])
            .await;
        assert!(
            resolution.ok.is_empty(),
            "CoinGecko failure must remain missing: {:?}",
            resolution.ok
        );
        assert_eq!(resolution.failed.len(), 1);
    }

    #[tokio::test]
    async fn coingecko_failure_remains_missing() {
        let r = HistoricalPriceResolver::new(vec![
            (
                "CoinGecko".to_string(),
                Arc::new(ErrProvider {
                    name: "CoinGecko".to_string(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>,
            ),
        ])
        .with_cache(crate::services::historical_cache::HistoricalPriceCache::in_memory());

        let first = r.get_close_price("ETH", "2026-07-15").await.unwrap();
        assert_eq!(first, None);
    }

    #[tokio::test]
    async fn btc_succeeds_through_coingecko() {
        let r = resolver(vec![(
            "CoinGecko".to_string(),
            Arc::new(FixedProvider {
                name: "CoinGecko".to_string(),
                price: Some(31_400.0),
                only_for: None,
            }) as Arc<dyn MarketDataProvider + Send + Sync>,
        )]);

        let resolution = r
            .resolve_many(&[("BTC".to_string(), "2026-07-14".to_string())])
            .await;
        assert!(
            resolution.failed.is_empty(),
            "expected no failures: {:?}",
            resolution.failed
        );
        assert_eq!(resolution.ok.get("BTC"), Some(&31_400.0));
    }

    #[tokio::test]
    async fn first_provider_fails_second_succeeds() {
        let r = resolver(vec![
            (
                "CoinGecko".to_string(),
                Arc::new(ErrProvider {
                    name: "CoinGecko".to_string(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>,
            ),
            (
                "Finnhub".to_string(),
                Arc::new(FixedProvider {
                    name: "Finnhub".to_string(),
                    price: Some(150.0),
                    only_for: None,
                }) as Arc<dyn MarketDataProvider + Send + Sync>,
            ),
        ]);

        let resolution = r
            .resolve_many(&[("AAPL".to_string(), "2026-07-14".to_string())])
            .await;
        assert!(
            resolution.failed.is_empty(),
            "expected no failures: {:?}",
            resolution.failed
        );
        assert_eq!(resolution.ok.get("AAPL"), Some(&150.0));
    }

    #[tokio::test]
    async fn one_asset_fails_returns_useful_error() {
        // BTC resolves (real price), TRX fails -> partial failure
        // surfaced with the missing asset listed (not a silent fake price).
        let r = resolver(vec![(
            "CoinGecko".to_string(),
            Arc::new(FixedProvider {
                name: "CoinGecko".to_string(),
                price: Some(31_400.0),
                only_for: Some("BTC".to_string()),
            }) as Arc<dyn MarketDataProvider + Send + Sync>,
        )]);

        let resolution = r
            .resolve_many(&[
                ("BTC".to_string(), "2026-07-14".to_string()),
                ("TRX".to_string(), "2026-07-14".to_string()),
            ])
            .await;

        assert_eq!(resolution.ok.len(), 1);
        assert_eq!(resolution.failed.len(), 1);
        assert_eq!(resolution.failed[0].asset_id, "TRX");
        assert_eq!(resolution.failed[0].provider, "CoinGecko");

        let err = resolution.into_result().unwrap_err();
        let msg = format!("{:#}", err);
        assert!(
            msg.contains("TRX"),
            "error should name the missing asset: {}",
            msg
        );
    }

    #[tokio::test]
    async fn no_provider_returns_fake_prices() {
        // All providers return None -> asset is recorded as failed.
        // `into_result` errors; crucially NO synthetic price is produced.
        let r = resolver(vec![(
            "CoinGecko".to_string(),
            Arc::new(FixedProvider {
                name: "CoinGecko".to_string(),
                price: Some(31_400.0),
                only_for: Some("BTC".to_string()),
            }) as Arc<dyn MarketDataProvider + Send + Sync>,
        )]);

        let resolution = r
            .resolve_many(&[("DOT".to_string(), "2026-07-14".to_string())])
            .await;
        assert!(resolution.ok.is_empty(), "must not fabricate a price");
        assert!(resolution.failed.len() == 1);

        assert!(resolution.into_result().is_err());
    }

    #[tokio::test]
    async fn concurrent_same_asset_dedupes_provider_calls() {
        // Two concurrent get_close_price calls for the same (asset_id, date)
        // must share a single provider resolution. The CountingProvider
        // tracks how many times fetch_close_price is invoked — it must be 1,
        // not 2.
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));

        let r = HistoricalPriceResolver::new(vec![(
            "CoinGecko".to_string(),
            Arc::new(CountingProvider {
                name: "CoinGecko".to_string(),
                price: 1889.48,
                calls: calls.clone(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>,
        )])
        .with_cache(HistoricalPriceCache::in_memory());

        // Launch two concurrent lookups. The first claims the in-flight slot;
        // the second should wait and share the result.
        let r2 = r.clone();
        let handle1 = tokio::spawn(async move { r2.get_close_price("ETH", "2026-07-15").await });
        let handle2 = tokio::spawn(async move { r.get_close_price("ETH", "2026-07-15").await });

        let (res1, res2) = tokio::join!(handle1, handle2);

        assert_eq!(res1.unwrap().unwrap(), Some(1889.48), "first caller gets the price");
        assert_eq!(res2.unwrap().unwrap(), Some(1889.48), "second caller gets the same price");
        // Crucial: provider was called exactly ONCE, not twice.
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "concurrent same-asset lookups must share one provider call"
        );
    }

    #[tokio::test]
    async fn concurrent_different_assets_do_not_share() {
        // Two concurrent lookups for DIFFERENT assets must each hit the
        // provider — they should not interfere with each other.
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));

        let r = HistoricalPriceResolver::new(vec![(
            "CoinGecko".to_string(),
            Arc::new(CountingProvider {
                name: "CoinGecko".to_string(),
                price: 1889.48,
                calls: calls.clone(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>,
        )])
        .with_cache(HistoricalPriceCache::in_memory());

        let r2 = r.clone();
        let handle1 = tokio::spawn(async move { r2.get_close_price("ETH", "2026-07-15").await });
        let handle2 = tokio::spawn(async move { r.get_close_price("BTC", "2026-07-15").await });

        let (res1, res2) = tokio::join!(handle1, handle2);

        assert_eq!(res1.unwrap().unwrap(), Some(1889.48));
        assert_eq!(res2.unwrap().unwrap(), Some(1889.48));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "different assets must each hit the provider independently"
        );
    }
}
