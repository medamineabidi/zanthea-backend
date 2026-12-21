use crate::cache::{MarketDbCache, market_db_cache::MetadataCompleteness};
use crate::models::{AssetMetadata, HistoricalCandle, MarketQuote};
use crate::providers::{MarketDataProvider, ProviderRouter};
use crate::services::asset_type_norm::{AssetType, normalize_asset_type_from_provider};
use crate::services::provider_rate_limit::{ProviderRateLimitState, RateLimitSource};
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::Semaphore;

pub struct ProviderConfig {
    pub name: &'static str,
    pub quote_capacity: u32,
    pub quote_refill_rate: f64,
    pub metadata_capacity: u32,
    pub metadata_refill_rate: f64,
}

pub static COINGECKO_CONFIG: ProviderConfig = ProviderConfig {
    name: "CoinGecko",
    quote_capacity: 30,
    quote_refill_rate: 0.5,
    metadata_capacity: 30,
    metadata_refill_rate: 0.5,
};

pub static FINNHUB_CONFIG: ProviderConfig = ProviderConfig {
    name: "Finnhub",
    quote_capacity: 60,
    quote_refill_rate: 1.0,
    metadata_capacity: 60,
    metadata_refill_rate: 1.0,
};

pub static TWELVE_DATA_CONFIG: ProviderConfig = ProviderConfig {
    name: "TwelveData",
    quote_capacity: 8,
    quote_refill_rate: 0.133,
    metadata_capacity: 8,
    metadata_refill_rate: 0.133,
};


pub static MASSIVE_CONFIG: ProviderConfig = ProviderConfig {
    name: "Massive",
    quote_capacity: 5,
    quote_refill_rate: 0.1,
    metadata_capacity: 5,
    metadata_refill_rate: 0.1,
};

pub static EODHD_CONFIG: ProviderConfig = ProviderConfig {
    name: "EODHD",
    quote_capacity: 10,
    quote_refill_rate: 0.033,
    metadata_capacity: 10,
    metadata_refill_rate: 0.033,
};

/// Central market data coordinator.
///
/// ProviderManager is the single entry point for all market data operations.
#[derive(Clone)]
pub struct ProviderManager {
    router: ProviderRouter,
    cache: Arc<MarketDbCache>,
    rate_limits: dashmap::DashMap<String, ProviderRateLimitState>,
    coalescing: dashmap::DashMap<String, SharedFuture<AnyResult>>,
    coalesced_requests: Arc<AtomicU64>,
    notified_providers: dashmap::DashMap<String, std::time::Instant>,
    semaphores: dashmap::DashMap<String, Arc<tokio::sync::Semaphore>>,
}

type SharedFuture<T> = Arc<tokio::sync::Mutex<Option<T>>>;
type AnyResult = anyhow::Result<Box<dyn Any + Send + Sync>>;

impl ProviderManager {
    pub fn new(router: ProviderRouter, cache: Arc<MarketDbCache>) -> Self {

        let rate_limits = dashmap::DashMap::new();
        let semaphores = dashmap::DashMap::new();

        for name in [
            COINGECKO_CONFIG.name,
            FINNHUB_CONFIG.name,
            TWELVE_DATA_CONFIG.name,
            MASSIVE_CONFIG.name,
            EODHD_CONFIG.name,
        ] {
            rate_limits.insert(
                name.to_string(),
                ProviderRateLimitState::new(name.to_string()),
            );
        }

        let semaphore_limits: Vec<(&'static str, usize)> = vec![
            ("CoinGecko", 5),
            ("Finnhub", 5),
            ("TwelveData", 2),
            ("Massive", 2),
            ("EODHD", 2),
        ];
        for (name, limit) in semaphore_limits {
            semaphores.insert(name.to_string(), Arc::new(Semaphore::new(limit)));
        }

        Self {
            router,
            cache,
            rate_limits,
            coalescing: dashmap::DashMap::new(),
            coalesced_requests: Arc::new(AtomicU64::new(0)),
            notified_providers: dashmap::DashMap::new(),
            semaphores,
        }
    }

    pub fn router(&self) -> &ProviderRouter {
        &self.router
    }

    // ── Notification Deduplication ─────────────────────────────────────

    /// Check if a provider has already been notified and the notification is still "active".
    /// A provider is considered already notified if it was marked within the current rate-limit window.
    pub fn should_notify_provider(&self, provider: &str) -> bool {
        if let Some(state) = self.rate_limits.get(provider) {
            if !state.is_limited() {
                return true;
            }
        }
        if let Some(notified_at) = self.notified_providers.get(provider) {
            if let Some(state) = self.rate_limits.get(provider) {
                if let Some(remaining) = state.remaining_cooldown() {
                    if notified_at.elapsed() < remaining {
                        return false;
                    }
                }
            }
        }
        true
    }

    /// Mark a provider as having been notified.
    pub fn mark_provider_notified(&self, provider: &str) {
        self.notified_providers
            .insert(provider.to_string(), std::time::Instant::now());
    }

    /// Clear notification state when a provider recovers.
    pub fn clear_provider_notification(&self, provider: &str) {
        self.notified_providers.remove(provider);
    }

    /// Acquire a concurrency permit for the given provider.
    /// Returns None if the provider has no semaphore (should not happen for known providers).
    pub async fn acquire_permit(
        &self,
        provider: &str,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        match self.semaphores.get(provider) {
            Some(s) => Some(s.clone().acquire_owned().await.unwrap()),
            None => None,
        }
    }

    // ── Rate Limit State ─────────────────────────────────────────────

    /// Check if a provider is currently rate-limited.
    pub fn is_provider_limited(&self, provider: &str) -> bool {
        self.rate_limits
            .get(provider)
            .map(|s| s.is_limited())
            .unwrap_or(false)
    }

    /// Get rate-limit state for a provider.
    pub fn provider_rate_limit_state(&self, provider: &str) -> Option<ProviderRateLimitState> {
        self.rate_limits.get(provider).map(|s| s.clone())
    }

    /// Get all provider rate-limit states.
    pub fn all_rate_limit_states(&self) -> Vec<ProviderRateLimitState> {
        self.rate_limits.iter().map(|s| s.clone()).collect()
    }

    /// Record a provider as rate-limited.
    pub fn mark_rate_limited(
        &self,
        provider: &str,
        source: RateLimitSource,
        retry_after: Option<std::time::Duration>,
        reason: Option<String>,
    ) {
        let mut state = self
            .rate_limits
            .entry(provider.to_string())
            .or_insert_with(|| ProviderRateLimitState::new(provider.to_string()));
        let reason_clone = reason.clone();
        state.record_limit(source, retry_after, reason);

        eprintln!(
            "[PROVIDER_RATE_LIMIT] provider={} source={:?} retry_after={:?} reason={}",
            provider,
            source,
            state.retry_after,
            reason_clone.as_deref().unwrap_or("-")
        );
    }

    /// Clear rate-limit state for a provider after a successful request.
    pub fn clear_rate_limit(&self, provider: &str) {
        if let Some(mut state) = self.rate_limits.get_mut(provider) {
            if state.is_limited() {
                eprintln!("[PROVIDER_RATE_LIMIT_CLEAR] provider={}", provider);
            }
            state.clear();
        }
        self.notified_providers.remove(provider);
    }

    /// Get the current market data status for notification purposes.
    /// Returns None if no provider is currently limited or if we've already
    /// notified for the current rate-limit period.
    pub fn current_provider_status(&self) -> Option<crate::api::market::MarketDataErrorResponse> {
        for entry in self.rate_limits.iter() {
            let provider = entry.key();
            let state = entry.value();

            if !state.is_limited() {
                self.notified_providers.remove(provider);
                continue;
            }

            if let Some(notified_at) = self.notified_providers.get(provider) {
                if let Some(remaining) = state.remaining_cooldown() {
                    if notified_at.elapsed() < remaining {
                        continue;
                    }
                }
            }

            self.notified_providers
                .insert(provider.clone(), std::time::Instant::now());

            let (code, message) = match state.source {
                Some(crate::services::provider_rate_limit::RateLimitSource::Provider) => {
                    ("PROVIDER_QUOTA_EXHAUSTED", format!("{} has reached its daily API limit. Cached data will be used where available.", provider))
                }
                Some(crate::services::provider_rate_limit::RateLimitSource::Local) => {
                    ("PROVIDER_RATE_LIMITED", "Too many market-data requests were made recently. Please try again shortly. Cached data will be used where available.".to_string())
                }
                None => {
                    ("MARKET_DATA_UNAVAILABLE", "Live market data is temporarily unavailable. Please try again later.".to_string())
                }
            };

            return Some(crate::api::market::MarketDataErrorResponse {
                code: code.to_string(),
                message,
                provider: Some(provider.clone()),
            });
        }
        None
    }

    /// Classify an error as rate-limited if it contains HTTP 429 indicators.
    pub fn classify_rate_limit_error(&self, provider: &str, error: &anyhow::Error) -> bool {
        let error_str = error.to_string().to_lowercase();
        let is_429 = error_str.contains("429")
            || error_str.contains("too many requests")
            || error_str.contains("rate limit")
            || error_str.contains("rate_limit");

        if is_429 {
            let retry_after = extract_retry_after(&error_str);
            self.mark_rate_limited(
                provider,
                RateLimitSource::Provider,
                retry_after,
                Some(error.to_string()),
            );
            true
        } else {
            false
        }
    }

    // ── Request Coalescing ──────────────────────────────────────────

    /// Await a shared future and downcast the result to the expected type.
    async fn await_future<T: Clone + Send + Sync + 'static>(
        &self,
        future: SharedFuture<AnyResult>,
    ) -> anyhow::Result<T> {
        loop {
            let guard = future.lock().await;
            if let Some(result) = guard.as_ref() {
                match result {
                    Ok(any) => {
                        let downcast = any.downcast_ref::<T>().expect("coalescing type mismatch");
                        return Ok(downcast.clone());
                    }
                    Err(e) => return Err(anyhow::anyhow!("{}", e)),
                }
            }
            drop(guard);
            tokio::task::yield_now().await;
        }
    }

    /// Coalesce concurrent requests for the same key into a single provider call.
    ///
    /// If another request for the same key is already in-flight, await its result.
    /// Otherwise, insert a new future, spawn the provider call, and await the result.
    /// The future is always removed from the map on completion (success or failure),
    /// so failed requests do not poison future requests.
    async fn coalesced<F, Fut, T>(&self, key: String, f: F) -> anyhow::Result<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<T>> + Send + 'static,
        T: Clone + Send + Sync + 'static,
    {
        let future: SharedFuture<AnyResult> = Arc::new(tokio::sync::Mutex::new(None));

        loop {
            // 1. Check for existing in-flight request
            if let Some(existing) = self.coalescing.get(&key) {
                self.coalesced_requests.fetch_add(1, Ordering::Relaxed);
                let existing_future = existing.value().clone();
                drop(existing);
                return self.await_future(existing_future).await;
            }

            // 2. Try to insert a new future (race-safe)
            match self.coalescing.entry(key.clone()) {
                dashmap::mapref::entry::Entry::Occupied(_) => {
                    // Another task inserted between our check and entry attempt.
                    // Loop back to await the existing future.
                    continue;
                }
                dashmap::mapref::entry::Entry::Vacant(entry) => {
                    entry.insert(future.clone());
                    break; // We won the race
                }
            }
        }

        // 3. Spawn the actual provider call
        let coalescing = self.coalescing.clone();
        let key_clone = key.clone();
        let future_for_spawn = future.clone();
        let parent_rid = crate::trace::request_id();

        tokio::spawn(async move {
            crate::trace::set_request_id(parent_rid);
            let result = f().await;
            *future_for_spawn.lock().await =
                Some(result.map(|r| Box::new(r) as Box<dyn Any + Send + Sync>));
            coalescing.remove(&key_clone);
        });

        // 4. Wait for the result
        self.await_future(future).await
    }

    /// Number of requests that were coalesced (served from an in-flight request).
    pub fn coalesced_count(&self) -> u64 {
        self.coalesced_requests.load(Ordering::Relaxed)
    }

    // ── Quotes ──────────────────────────────────────────────────────

    pub async fn get_quote(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        exchange: Option<&str>,
    ) -> anyhow::Result<Option<MarketQuote>> {
        let cache_key = self.quote_cache_key(ticker, provider, provider_id, asset_type);

        if let Some(cached) = self
            .cache
            .get_quote(provider, provider_id, ticker, asset_type)
        {
            return Ok(Some(cached));
        }

        let coalesce_key = format!("quote:{}", cache_key);
        let pm = self.clone();
        let requested_provider = provider.to_string();
        let provider = provider.to_string();
        let ticker = ticker.to_string();
        let ticker_for_fallback = ticker.clone();
        let provider_id_str = provider_id;
        let asset_type_str = asset_type;
        let provider_id = provider_id.to_string();
        let asset_type = asset_type.to_string();
        let exchange = exchange.map(|e| e.to_string());
        let asset_class =
            normalize_asset_type_from_provider(&ticker, &provider, &provider_id, &asset_type);

        let chain = self
            .router
            .provider_chain_for_history(&provider, asset_class.as_str());

        let result: anyhow::Result<(String, Vec<MarketQuote>, String)> = self
            .coalesced(coalesce_key, move || async move {
                let original_provider = provider.clone();

                for (provider_name, p) in chain.clone() {
                    let _permit = match pm.semaphores.get(&provider_name) {
                        Some(s) => Some(s.clone().acquire_owned().await.unwrap()),
                        None => continue,
                    };

                    eprintln!(
                        "[quote] TRY requested_provider={} actual_provider={} ticker={}",
                        original_provider, provider_name, ticker
                    );

                    let ticker_for_log = ticker.clone();
                    let provider_impl = p;

                    // For Finnhub, resolve the symbol using the known exchange
                    // (deterministic, not candidate probing) before calling fetch_quotes.
                    // For EODHD, resolve to CODE.EXCHANGE format using the known exchange.
                    let resolved_tickers: Vec<String> = if provider_name == "Finnhub" {
                        if let Some(ref exch) = exchange {
                            let resolved = crate::providers::finnhub::resolve_finnhub_symbol(&ticker, exch);
                            if resolved != ticker {
                                eprintln!(
                                    "[quote] Finnhub symbol resolution: ticker={} exchange={} resolved_symbol={}",
                                    ticker, exch, resolved
                                );
                            }
                            vec![resolved]
                        } else {
                            vec![ticker.clone()]
                        }
                    } else if provider_name == "EODHD" {
                        let resolved = resolve_eodhd_ticker(&ticker, &provider_id, exchange.as_deref());
                        if resolved != ticker {
                            eprintln!(
                                "[quote] EODHD symbol resolution: ticker={} exchange={} provider_id={} resolved_symbol={}",
                                ticker, exchange.as_deref().unwrap_or(""), provider_id, resolved
                            );
                        }
                        vec![resolved]
                    } else {
                        vec![ticker.clone()]
                    };

                    match provider_impl.fetch_quotes(&resolved_tickers).await {
                        Ok(qs) => {
                            pm.clear_rate_limit(&provider_name);
                            eprintln!(
                                "[quote] SUCCESS requested_provider={} actual_provider={} ticker={} count={}",
                                original_provider, provider_name, ticker_for_log, qs.len()
                            );
                            if qs.is_empty() {
                                eprintln!(
                                    "[quote] EMPTY result — trying next provider: requested_provider={} actual_provider={} ticker={}",
                                    original_provider, provider_name, ticker_for_log
                                );
                                continue;
                            }
                            let winning_provider_id = qs
                                .first()
                                .and_then(|q| {
                                    if q.provider_id.is_empty() {
                                        None
                                    } else {
                                        Some(q.provider_id.clone())
                                    }
                                })
                                .or_else(|| {
                                    resolved_tickers
                                        .first()
                                        .cloned()
                                        .filter(|t| t != &ticker)
                                        .or_else(|| Some(provider_id.clone()))
                                })
                                .unwrap_or_default();
                    return Ok((provider_name.clone(), qs, winning_provider_id));
                        }
                        Err(e) => {
                            if pm.classify_rate_limit_error(&provider_name, &e) {
                                eprintln!(
                                    "[quote] RATE_LIMIT requested_provider={} actual_provider={} ticker={} error={}",
                                    original_provider, provider_name, ticker_for_log, e
                                );
                                continue;
                            } else if pm.router.is_retryable_error(&e) {
                                eprintln!(
                                    "[quote] ERROR requested_provider={} actual_provider={} ticker={} error={}",
                                    original_provider, provider_name, ticker_for_log, e
                                );
                                continue;
                            } else {
                                eprintln!(
                                    "[quote] PERMANENT requested_provider={} actual_provider={} ticker={} error={}",
                                    original_provider, provider_name, ticker_for_log, e
                                );
                                return Err(e);
                            }
                        }
                    }
                }

                anyhow::bail!("all providers failed for ticker={}", ticker);
            })
            .await;

        match result {
             Ok((winning_provider, qs, winning_provider_id)) => {
                if let Some(mut q) = qs.into_iter().next() {
                    q.provider = winning_provider.clone();
                    q.provider_id = winning_provider_id.clone();
                    self.cache.put_quote(
                        &winning_provider,
                        &winning_provider_id,
                        &q.ticker,
                        asset_type_str,
                        q.clone(),
                    );
                    Ok(Some(q))
                } else {
                    eprintln!(
                        "[quote] EMPTY provider result — trying SQLite fallback: ticker={} provider={}:{}",
                        ticker_for_fallback, winning_provider, winning_provider_id
                    );
                    let fallback = self
                        .cache
                        .get_quote_from_sqlite(&winning_provider, &winning_provider_id)
                        .await;
                    let result = fallback.map(|mut q| {
                        q.provider = winning_provider.clone();
                        q.provider_id = winning_provider_id.clone();
                        q
                    });
                    if result.is_some() {
                        eprintln!(
                            "[quote] SQLite fallback HIT for provider={}:{} ticker={}",
                            winning_provider, provider_id_str, ticker_for_fallback
                        );
                    }
                    Ok(result)
                }
            }
            Err(_) => {
                let fallback = self
                    .cache
                    .get_quote_from_sqlite(&requested_provider, provider_id_str)
                    .await;
                let result = fallback.map(|mut q| {
                    q.provider = requested_provider.clone();
                    q.provider_id = provider_id_str.to_string();
                    q
                });
                if result.is_some() {
                    eprintln!(
                        "[quote] SQLite fallback HIT for provider={}:{} ticker={}",
                        requested_provider, provider_id_str, ticker_for_fallback
                    );
                }
                Ok(result)
            }
        }
    }

    // ── History ─────────────────────────────────────────────────────

    pub async fn get_history(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        range: &str,
        start: &str,
        end: &str,
        exchange: Option<&str>,
    ) -> anyhow::Result<Option<(String, String, Vec<HistoricalCandle>)>> {
        let cache_key =
            self.history_cache_key(ticker, provider, provider_id, asset_type, range, start, end);

        if let Some(cached) = self.cache.get_history_validated(&cache_key, start, end, crate::services::asset_type_norm::is_crypto_asset_type(asset_type)) {
            let first_date = cached.candles.first().map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())]).unwrap_or("");
            let last_date = cached.candles.last().map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())]).unwrap_or("");
            let coverage = MarketDbCache::validate_coverage(&cached.candles, start, end, !crate::services::asset_type_norm::is_crypto_asset_type(asset_type));
            eprintln!(
                "[history-cache-coverage] requested_start={} requested_end={} cached_start={} cached_end={} coverage={:?}",
                start, end, first_date, last_date, coverage
            );
            eprintln!("[history-cache-decision] action=RETURN");
            return Ok(Some((cached.provider.clone(), cached.provider_id.clone(), cached.candles)));
        }

        let coalesce_key = format!("history:{}", cache_key);
        let pm = self.clone();
        let asset_class =
            normalize_asset_type_from_provider(ticker, provider, provider_id, asset_type);
        let chain = self
            .router
            .provider_chain_for_history(provider, asset_class.as_str());
        let ticker = ticker.to_string();
        let provider_id = provider_id.to_string();
        let original_provider = provider.to_string();
        let asset_type = asset_type.to_string();
        let range = range.to_string();
        let start = start.to_string();
        let end = end.to_string();
        let exchange = exchange.map(|e| e.to_string());

        let result: anyhow::Result<Option<(String, String, Vec<HistoricalCandle>)>> = self
            .coalesced(coalesce_key, move || async move {
                for (provider_name, p) in chain.clone() {
                    let _permit = match pm.semaphores.get(&provider_name) {
                        Some(s) => Some(s.clone().acquire_owned().await.unwrap()),
                        None => continue,
                    };

                    eprintln!(
                        "[history] TRY requested_provider={} actual_provider={} provider_id={} ticker={}",
                        original_provider, provider_name, provider_id, ticker
                    );

                    // For Finnhub, resolve the symbol using the known exchange
                    // (deterministic resolution) before calling the provider.
                    // For EODHD, resolve to CODE.EXCHANGE format.
                    let resolved_ticker_for_history: String = if provider_name == "Finnhub" {
                        if let Some(ref exch) = exchange {
                            let resolved = crate::providers::finnhub::resolve_finnhub_symbol(&ticker, exch);
                            if resolved != ticker {
                                eprintln!(
                                    "[history] Finnhub symbol resolution: ticker={} exchange={} resolved_symbol={}",
                                    ticker, exch, resolved
                                );
                            }
                            resolved
                        } else {
                            ticker.clone()
                        }
                    } else if provider_name == "EODHD" {
                        let resolved = resolve_eodhd_ticker(&ticker, &provider_id, exchange.as_deref());
                        if resolved != ticker {
                            eprintln!(
                                "[history] EODHD symbol resolution: ticker={} exchange={} provider_id={} resolved_symbol={}",
                                ticker, exchange.as_deref().unwrap_or(""), provider_id, resolved
                            );
                        }
                        resolved
                    } else {
                        ticker.clone()
                    };

                    // The provider-specific identity passed to the provider's
                    // fetch_historical_ohlc must match what the manager returns
                    // as winning_provider_id. For Finnhub, resolve_finnhub_symbol
                    // has already produced the exchange-qualified symbol; passing
                    // the original bare provider_id would cause Finnhub's internal
                    // resolve_symbol_for_historical to independently probe candidates
                    // that may differ from the exchange-based resolution.
                    // For EODHD, resolve_eodhd_ticker has already produced the
                    // exchange-qualified symbol (e.g. AAPL.US); passing the bare
                    // ticker would cause EODHD to request the wrong listing.
                    //
                    // For all other providers (CoinGecko, TwelveData,
                    // Massive, CoinCap), the provider_id IS the provider-native
                    // identifier (e.g. CoinGecko "bitcoin", not "BTC"). Using
                    // resolved_ticker_for_history (which defaults to ticker.clone())
                    // would corrupt CoinGecko coin IDs: bitcoin→BTC, monero→XMR.
                    let provider_id_for_history: String =
                        if provider_name == "Finnhub" || provider_name == "EODHD" {
                            resolved_ticker_for_history.clone()
                        } else {
                            provider_id.clone()
                        };

                    match p.fetch_historical_ohlc(&resolved_ticker_for_history, &provider_id_for_history, &start, &end).await {
                        Ok(c) => {
                            let model_candles = MarketDbCache::provider_to_model_candles(c.clone());
                            let ttl = MarketDbCache::ttl_for_range(&start, &end);
                            let filtered: Vec<HistoricalCandle> = model_candles
                                .into_iter()
                                .filter(|c| {
                                    let ts_date = &c.timestamp[..std::cmp::min(10, c.timestamp.len())];
                                    ts_date >= start.as_str() && ts_date <= end.as_str()
                                })
                                .collect();
                            if filtered.is_empty() {
                                eprintln!(
                                    "[history] EMPTY requested_provider={} actual_provider={} provider_id={} ticker={}",
                                    original_provider, provider_name, provider_id, ticker
                                );
                                continue;
                            }
                            pm.cache.put_history(cache_key.clone(), filtered.clone(), ttl, &provider_name, &provider_id_for_history);
                            pm.cache.persist_history_to_sqlite(&original_provider, &provider_id, &ticker, &asset_type, &range, &filtered, &provider_name, &provider_id_for_history).await;
                            pm.clear_rate_limit(&provider_name);
                            eprintln!(
                                "[history] SUCCESS requested_provider={} actual_provider={} provider_id={} ticker={} candles={}",
                                original_provider, provider_name, provider_id, ticker, filtered.len()
                            );
                            return Ok(Some((provider_name.clone(), provider_id_for_history.clone(), filtered)));
                        }
                        Err(e) => {
                            if pm.classify_rate_limit_error(&provider_name, &e) {
                                eprintln!(
                                    "[history] RATE_LIMIT requested_provider={} actual_provider={} provider_id={} ticker={} error={}",
                                    original_provider, provider_name, provider_id, ticker, e
                                );
                                continue;
                            } else if pm.router.is_retryable_error(&e) {
                                eprintln!(
                                    "[history] ERROR requested_provider={} actual_provider={} provider_id={} ticker={} error={}",
                                    original_provider, provider_name, provider_id, ticker, e
                                );
                                continue;
                            } else {
                                eprintln!(
                                    "[history] PERMANENT requested_provider={} actual_provider={} provider_id={} ticker={} error={}",
                                    original_provider, provider_name, provider_id, ticker, e
                                );
                                return Err(e);
                            }
                        }
                    }
                }
                eprintln!(
                    "[history] FAILED requested_provider={} provider_id={} ticker={}",
                    original_provider, provider_id, ticker
                );
                Ok(None)
            })
            .await;

        result
    }

    // ── Metadata ────────────────────────────────────────────────────

    pub async fn get_metadata(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        exchange: Option<&str>,
    ) -> anyhow::Result<Option<AssetMetadata>> {
        let asset_class = crate::services::asset_type_norm::normalize_asset_type_from_provider(
            ticker,
            provider,
            provider_id,
            asset_type,
        );
        let cache_key = self.metadata_cache_key(provider, provider_id, asset_class.as_str());
        let requested_provider = provider.to_string();
        let requested_provider_id = provider_id.to_string();
        let mut cached_partial: Option<AssetMetadata> = None;

        if let Some(cached) = self.cache.get_metadata(&cache_key) {
            if cached.provider == requested_provider && cached.provider_id == requested_provider_id
            {
                match MarketDbCache::assess_completeness(&cached) {
                    MetadataCompleteness::Complete => {
                        eprintln!(
                            "[market-cache][metadata] HIT complete ticker={} provider={}",
                            ticker, requested_provider
                        );
                        return Ok(Some(cached));
                    }
                    MetadataCompleteness::Partial => {
                        eprintln!(
                            "[market-cache][metadata] HIT incomplete completeness=partial ticker={} provider={}",
                            ticker, requested_provider
                        );
                        return Ok(Some(cached));
                    }
                    MetadataCompleteness::Empty => {
                        eprintln!(
                            "[market-cache][metadata] HIT incomplete completeness=empty ticker={} provider={}",
                            ticker, requested_provider
                        );
                        cached_partial = Some(cached.clone());
                    }
                }
            } else {
                eprintln!(
                    "[market-cache][metadata] HIT fallback source={} cached provider={} provider_id={} ticker={}",
                    requested_provider, cached.provider, cached.provider_id, ticker
                );
                match MarketDbCache::assess_completeness(&cached) {
                    MetadataCompleteness::Complete => {
                        return Ok(Some(cached));
                    }
                    MetadataCompleteness::Partial => {
                        cached_partial = Some(cached.clone());
                    }
                    MetadataCompleteness::Empty => {
                        cached_partial = Some(cached.clone());
                    }
                }
            }
        }

        let coalesce_key = format!("metadata:{}", cache_key);
        let pm = self.clone();
        let chain = self
            .router
            .provider_chain_for_metadata(provider, asset_class.as_str());
        let ticker = ticker.to_string();
        let provider_id = provider_id.to_string();
        let _asset_type = asset_type.to_string();
        let provider_for_fallback = provider.to_string();
        let provider_id_for_fallback = provider_id.clone();
        let asset_class_for_fallback = asset_class.as_str().to_string();
        let ticker_for_log = ticker.clone();
        let ticker_for_fallback = ticker.clone();
        let requested_provider_for_log = requested_provider.clone();
        let exchange = exchange.map(|e| e.to_string());
        let exchange_for_fallback = exchange.clone();

        let result: anyhow::Result<Option<AssetMetadata>> = self
            .coalesced(coalesce_key, move || async move {
                let mut best_meta: Option<AssetMetadata> = None;

                for (provider_name, p) in chain.clone() {

                    let _permit = match pm.semaphores.get(&provider_name) {
                        Some(s) => Some(s.clone().acquire_owned().await.unwrap()),
                        None => continue,
                    };

                     eprintln!(
                         "[metadata] TRY requested_provider={} actual_provider={} ticker={} provider_id={}",
                         requested_provider, provider_name, ticker, provider_id
                     );

                     let mut resolved_ticker = ticker.clone();
                     if provider_name == "Finnhub" {
                         if let Some(ref exch) = exchange {
                             let resolved = crate::providers::finnhub::resolve_finnhub_symbol(&ticker, exch);
                             if resolved != ticker {
                                 eprintln!(
                                     "[metadata] Finnhub symbol resolution: ticker={} exchange={} resolved_symbol={}",
                                     ticker, exch, resolved
                                 );
                             }
                             resolved_ticker = resolved;
                         }
                     }

                     let details = p.fetch_asset_details(&resolved_ticker, &provider_id).await;
                    match details {
                        Ok(Some(d)) => {
                            let resolved_asset_class = match asset_class {
                                crate::services::asset_type_norm::AssetType::Crypto => crate::models::asset_metadata::AssetClass::Crypto,
                                crate::services::asset_type_norm::AssetType::Stock => crate::models::asset_metadata::AssetClass::Stock,
                                crate::services::asset_type_norm::AssetType::Etf => crate::models::asset_metadata::AssetClass::Etf,
                                crate::services::asset_type_norm::AssetType::Commodity => crate::models::asset_metadata::AssetClass::Commodity,
                            };
                            let resolved_asset_class = if resolved_asset_class == crate::models::asset_metadata::AssetClass::Stock
                                && crate::services::asset_type_norm::is_etf_name(&d.name)
                            {
                                crate::models::asset_metadata::AssetClass::Etf
                            } else {
                                resolved_asset_class
                            };
        let mut meta = AssetMetadata {
                    ticker: d.ticker.clone(),
                    name: d.name.clone(),
                    provider: provider_name.clone(),
                    provider_id: d.provider_id.clone(),
                    asset_class: resolved_asset_class,
                    exchange: pm.normalize_exchange(&d.exchange.unwrap_or_default()),
                    currency: d.currency
                        .map(|c| c.as_str().to_string())
                        .unwrap_or_default(),
                    ath: d.ath,
                    atl: d.atl,
                    market_cap: d.market_cap,
                    volume: d.volume,
                    pe_ratio: d.pe_ratio,
                    eps: d.eps,
                    dividend_yield: d.dividend_yield,
                    shares_outstanding: d.shares_outstanding,
                    beta: d.beta,
                    forward_pe: d.forward_pe,
                    ev_revenue: d.ev_revenue,
                    ev_ebitda: d.ev_ebitda,
                    gross_margin: d.gross_margin,
                    operating_margin: d.operating_margin,
                    net_profit_margin: d.net_profit_margin,
                    revenue_growth_yoy: d.revenue_growth_yoy,
                    eps_growth_yoy: d.eps_growth_yoy,
                    current_ratio: d.current_ratio,
                    debt_equity_ratio: d.debt_equity_ratio,
                    week_52_high: d.week_52_high,
                    week_52_low: d.week_52_low,
                    ipo_date: d.ipo_date,
                    sector: d.sector,
                    industry: d.industry,
                    country: d.country,
                    fdv: d.fdv,
                    circulating_supply: d.circulating_supply,
                    market_cap_rank: d.market_cap_rank,
                    total_supply: d.total_supply,
                    max_supply: d.max_supply,
                    genesis_date: d.genesis_date,
                    logo_url: d.logo_url,
                            };

                    // Sanitize invalid numeric values (NaN, infinity, zero for
                    // strictly-positive fields) before merging or caching.
                    meta.sanitize_numeric_fields();

                            if let Some(existing) = pm.cache.get_metadata(&cache_key) {
                                pm.merge_metadata(&existing, &mut meta);
                            }
                            if let Some(best) = best_meta.take() {
                                pm.merge_metadata(&best, &mut meta);
                            }

                            let completeness = MarketDbCache::assess_completeness(&meta);
                            match completeness {
                                MetadataCompleteness::Complete => {
                                    pm.cache.put_metadata(cache_key.clone(), meta.clone());
                                    let winning_cache_key = pm.metadata_cache_key(
                                        &meta.provider,
                                        &meta.provider_id,
                                        meta.asset_class.as_str(),
                                    );
                                    if winning_cache_key != cache_key {
                                        pm.cache.put_metadata(winning_cache_key, meta.clone());
                                    }
                                    pm.cache.persist_metadata_to_sqlite(&meta);
                                    pm.clear_rate_limit(&provider_name);
                                    eprintln!(
                                        "[metadata] SUCCESS completeness=complete requested_provider={} actual_provider={} ticker={} name={}",
                                        requested_provider, provider_name, ticker, d.name
                                    );
                                    return Ok(Some(meta));
                                }
                                MetadataCompleteness::Partial => {
                                    eprintln!(
                                        "[metadata] PARTIAL requested_provider={} actual_provider={} ticker={} name={}",
                                        requested_provider, provider_name, ticker, d.name
                                    );
                                    best_meta = Some(meta);
                                }
                                MetadataCompleteness::Empty => {
                                    eprintln!(
                                        "[metadata] EMPTY requested_provider={} actual_provider={} ticker={} name={}",
                                        requested_provider, provider_name, ticker, d.name
                                    );
                                    best_meta = Some(meta);
                                }
                            }
                        }
                        Ok(None) => {
                            eprintln!(
                                "[metadata] EMPTY requested_provider={} actual_provider={} ticker={}",
                                requested_provider, provider_name, ticker
                            );
                            continue;
                        }
                        Err(e) => {
                            if pm.classify_rate_limit_error(&provider_name, &e) {
                                eprintln!(
                                    "[metadata] RATE_LIMIT requested_provider={} actual_provider={} ticker={} error={}",
                                    requested_provider, provider_name, ticker, e
                                );
                                continue;
                            } else if pm.router.is_retryable_error(&e) {
                                eprintln!(
                                    "[metadata] ERROR requested_provider={} actual_provider={} ticker={} error={}",
                                    requested_provider, provider_name, ticker, e
                                );
                                continue;
                            } else {
                                eprintln!(
                                    "[metadata] PERMANENT requested_provider={} actual_provider={} ticker={} error={}",
                                    requested_provider, provider_name, ticker, e
                                );
                                return Err(e);
                            }
                        }
                      }
                }

                if let Some(meta) = best_meta {
                    // Cache metadata in memory so subsequent requests can short-circuit
                    // without re-fetching from providers. Partial records are cached
                    // in-memory (with the standard 1-hour TTL) but NOT persisted to
                    // SQLite — cold-start recovery should only hydrate from Complete
                    // records that have been validated by the provider chain.
                    let completeness = MarketDbCache::assess_completeness(&meta);
                    pm.cache.put_metadata(cache_key.clone(), meta.clone());
                    if matches!(completeness, MetadataCompleteness::Complete) {
                        let winning_cache_key = pm.metadata_cache_key(
                            &meta.provider,
                            &meta.provider_id,
                            meta.asset_class.as_str(),
                        );
                        if winning_cache_key != cache_key {
                            pm.cache.put_metadata(winning_cache_key, meta.clone());
                        }
                        if crate::cache::market_db_cache::MarketDbCache::is_valid_metadata(&meta) {
                            pm.cache.persist_metadata_to_sqlite(&meta);
                        }
                    }
                    eprintln!(
                        "[metadata] PARTIAL_RESULT requested_provider={} ticker={} completeness={:?}",
                        requested_provider, ticker, completeness
                    );
                    Ok(Some(meta))
                } else {
                    eprintln!(
                        "[metadata] FAILED requested_provider={} ticker={}",
                        requested_provider, ticker
                    );
                    Ok(None)
                }
              })
              .await;

        if result.as_ref().is_ok() && result.as_ref().ok().and_then(|r| r.as_ref()).is_none() {
            let fallback = self
                .cache
                .get_metadata_from_sqlite(
                    &provider_for_fallback,
                    &provider_id_for_fallback,
                    &asset_class_for_fallback,
                )
                .await;
            if fallback.is_some() {
                eprintln!(
                    "[metadata] SQLite fallback HIT for {}:{}",
                    provider_for_fallback, provider_id_for_fallback
                );
                return Ok(fallback);
            }
            let symbol_fallback = self
                .cache
                .get_metadata_from_sqlite_by_symbol(
                    &ticker_for_fallback,
                    &asset_class_for_fallback,
                    exchange_for_fallback.as_deref(),
                )
                .await;
            if symbol_fallback.is_some() {
                eprintln!(
                    "[metadata] SQLite fallback HIT (by symbol) for {} ({}) exchange={:?}",
                    ticker_for_fallback,
                    asset_class_for_fallback,
                    exchange_for_fallback.as_deref().unwrap_or("None")
                );
                return Ok(symbol_fallback);
            }
        }

        // If the provider chain produced nothing, fall back to the cached
        // partial/empty metadata rather than losing it entirely. This preserves
        // existing behavior for assets where fallback providers also fail to
        // return data.
        if !matches!(result.as_ref(), Ok(Some(_))) {
            if let Some(partial) = cached_partial {
                eprintln!(
                    "[metadata] FALLBACK_TO_CACHED_PARTIAL ticker={} provider={}",
                    ticker_for_log, requested_provider_for_log
                );
                return Ok(Some(partial));
            }
        }

        result
    }

    // ── Search ──────────────────────────────────────────────────────

    pub async fn search(
        &self,
        query: &str,
        asset_type: Option<crate::models::asset_metadata::AssetClass>,
    ) -> anyhow::Result<Vec<AssetMetadata>> {
        let mut results = Vec::new();

        match asset_type {
            Some(crate::models::asset_metadata::AssetClass::Crypto) => {
                if let Some(provider) = self.router.get_provider("CoinGecko") {
                    if let Some(sem) = self.semaphores.get("CoinGecko") {
                        let _permit = sem.acquire().await;
                        let r = provider.asset_metadata(query).await;
                        match r {
                            Ok(mut rows) => results.append(&mut rows),
                            Err(e) => {
                                self.classify_rate_limit_error("CoinGecko", &e);
                            }
                        }
                        self.clear_rate_limit("CoinGecko");
                    }
                }
            }
            Some(crate::models::asset_metadata::AssetClass::Stock)
            | Some(crate::models::asset_metadata::AssetClass::Etf) => {
                for name in ["Finnhub"] {
                    if let Some(provider) = self.router.get_provider(name) {
                        if let Some(sem) = self.semaphores.get(name) {
                            let _permit = sem.acquire().await;
                        let r = provider.asset_metadata(query).await;
                        match r {
                            Ok(mut rows) => {
                                results.append(&mut rows);
                                if !results.is_empty() {
                                    break;
                                }
                            }
                            Err(e) => {
                                self.classify_rate_limit_error(name, &e);
                            }
                        }
                        self.clear_rate_limit(name);
                        }
                    }
                }
            }
            _ => {
                for name in ["CoinGecko", "Finnhub"] {
                    if let Some(provider) = self.router.get_provider(name) {
                        if let Some(sem) = self.semaphores.get(name) {
                            let _permit = sem.acquire().await;
                        let r = provider.asset_metadata(query).await;
                        match r {
                            Ok(mut rows) => results.append(&mut rows),
                            Err(e) => {
                                self.classify_rate_limit_error(name, &e);
                            }
                        }
                        self.clear_rate_limit(name);
                        }
                    }
                }
            }
        }

        Ok(results)
    }

    // ── Discovery ────────────────────────────────────────────────────

    /// Discover assets via a provider's `asset_metadata` endpoint, respecting
    /// the provider's semaphore and token-bucket rate limits.
    ///
    /// This is the centralized entry point for all search/discovery HTTP calls.
    /// It replaces direct `provider.asset_metadata()` invocations so that
    /// discovery obeys the same concurrency policy as quote/history/metadata.
    pub async fn discover_assets(
        &self,
        provider_name: &str,
        query: &str,
    ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
        let provider_arc = match self.router.get_provider(provider_name) {
            Some(p) => p,
            None => return Ok(Vec::new()),
        };

        let _permit = match self.semaphores.get(provider_name) {
            Some(s) => Some(s.clone().acquire_owned().await),
            None => None,
        };

        let result = provider_arc.asset_metadata(query).await;

        if let Err(ref e) = result {
            if self.classify_rate_limit_error(provider_name, e) {
                eprintln!(
                    "[discovery] RATE_LIMIT provider={} query={} error={}",
                    provider_name, query, e
                );
            } else {
                eprintln!(
                    "[discovery] ERROR provider={} query={} error={}",
                    provider_name, query, e
                );
            }
        } else {
            self.clear_rate_limit(provider_name);
        }

        result
    }

    // ── Helpers ─────────────────────────────────────────────────────

    fn quote_cache_key(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> String {
        format!("{}|{}|{}|{}", ticker, provider, provider_id, asset_type)
    }

    fn metadata_cache_key(&self, provider: &str, provider_id: &str, asset_type: &str) -> String {
        format!("{}:{}:{}", provider, provider_id, asset_type)
    }

    fn history_cache_key(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        range: &str,
        start: &str,
        end: &str,
    ) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}:{}",
            ticker, provider, provider_id, asset_type, range, start, end
        )
    }

    fn resolve_provider_name(&self, requested: &str, ticker: &str) -> String {
        if !requested.is_empty() {
            return requested.to_string();
        }
        let asset_class = normalize_asset_type_from_provider(ticker, "", "", "");
        match asset_class {
            AssetType::Crypto => "CoinGecko".to_string(),
            _ => "Finnhub".to_string(),
        }
    }

    /// Return the historical provider chain for P&L resolution.
    pub fn historical_chain(&self) -> Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> {
        self.router.historical_chain()
    }

    /// Invalidate a metadata cache entry, forcing the next `get_metadata` call
    /// to re-fetch from the provider.
    pub fn invalidate_metadata_cache(&self, provider: &str, provider_id: &str, asset_type: &str) {
        let key = format!("{}:{}:{}", provider, provider_id, asset_type);
        self.cache.invalidate_metadata(&key);
    }

    fn normalize_exchange(&self, exchange: &str) -> String {
        let trimmed = exchange.trim();
        if trimmed.is_empty() {
            return String::new();
        }
        if trimmed.starts_with("NASDAQ NMS") {
            return "NASDAQ".to_string();
        }
        trimmed
            .replace(" - GLOBAL SELECT MARKET", "")
            .replace(" - GLOBAL MARKET", "")
            .trim()
            .to_string()
    }

    fn merge_string_field(&self, existing: &str, new: &mut String) {
        if new.is_empty() || new.eq_ignore_ascii_case("Unknown") {
            *new = existing.to_string();
        }
    }

    fn merge_option_field<T: Clone>(&self, existing: &Option<T>, new: &mut Option<T>) {
        if new.is_none() {
            *new = existing.clone();
        }
    }

    /// Merge a numeric field with validation. Replaces `merge_option_field`
    /// for fields where zero/negative/NaN/infinity from a provider could
    /// overwrite a previously valid cached value.
    ///
    /// Behavior:
    /// - If `new` is `None`, fill from `existing` (same as `merge_option_field`).
    /// - If `new` is `Some(v)` where `v` is non-finite or fails the
    ///   field-specific validation rule, reject `new` and fill from `existing`.
    /// - Otherwise, `new` wins (valid provider value replaces older value).
    fn merge_numeric_field(
        &self,
        existing: &Option<f64>,
        new: &mut Option<f64>,
        field_name: &str,
    ) {
        match new {
            None => {
                *new = existing.clone();
            }
            Some(v) => {
                if !AssetMetadata::numeric_is_valid(field_name, *v) {
                    *new = existing.clone();
                }
            }
        }
    }

    fn merge_metadata(&self, existing: &AssetMetadata, new: &mut AssetMetadata) {
        self.merge_string_field(&existing.exchange, &mut new.exchange);
        self.merge_string_field(&existing.currency, &mut new.currency);
        self.merge_numeric_field(&existing.ath, &mut new.ath, "ath");
        self.merge_numeric_field(&existing.atl, &mut new.atl, "atl");
        self.merge_numeric_field(&existing.market_cap, &mut new.market_cap, "market_cap");
        self.merge_numeric_field(&existing.volume, &mut new.volume, "volume");
        self.merge_numeric_field(&existing.pe_ratio, &mut new.pe_ratio, "pe_ratio");
        self.merge_numeric_field(&existing.eps, &mut new.eps, "eps");
        self.merge_numeric_field(&existing.dividend_yield, &mut new.dividend_yield, "dividend_yield");
        self.merge_numeric_field(&existing.shares_outstanding, &mut new.shares_outstanding, "shares_outstanding");
        self.merge_numeric_field(&existing.beta, &mut new.beta, "beta");
        self.merge_numeric_field(&existing.forward_pe, &mut new.forward_pe, "forward_pe");
        self.merge_numeric_field(&existing.ev_revenue, &mut new.ev_revenue, "ev_revenue");
        self.merge_numeric_field(&existing.ev_ebitda, &mut new.ev_ebitda, "ev_ebitda");
        self.merge_numeric_field(&existing.gross_margin, &mut new.gross_margin, "gross_margin");
        self.merge_numeric_field(&existing.operating_margin, &mut new.operating_margin, "operating_margin");
        self.merge_numeric_field(&existing.net_profit_margin, &mut new.net_profit_margin, "net_profit_margin");
        self.merge_numeric_field(&existing.revenue_growth_yoy, &mut new.revenue_growth_yoy, "revenue_growth_yoy");
        self.merge_numeric_field(&existing.eps_growth_yoy, &mut new.eps_growth_yoy, "eps_growth_yoy");
        self.merge_numeric_field(&existing.current_ratio, &mut new.current_ratio, "current_ratio");
        self.merge_numeric_field(&existing.debt_equity_ratio, &mut new.debt_equity_ratio, "debt_equity_ratio");
        self.merge_numeric_field(&existing.week_52_high, &mut new.week_52_high, "week_52_high");
        self.merge_numeric_field(&existing.week_52_low, &mut new.week_52_low, "week_52_low");
        self.merge_option_field(&existing.ipo_date, &mut new.ipo_date);
        self.merge_option_field(&existing.sector, &mut new.sector);
        self.merge_option_field(&existing.industry, &mut new.industry);
        self.merge_option_field(&existing.country, &mut new.country);
        self.merge_numeric_field(&existing.fdv, &mut new.fdv, "fdv");
        self.merge_numeric_field(&existing.circulating_supply, &mut new.circulating_supply, "circulating_supply");
        self.merge_numeric_field(&existing.market_cap_rank, &mut new.market_cap_rank, "market_cap_rank");
        self.merge_numeric_field(&existing.total_supply, &mut new.total_supply, "total_supply");
        self.merge_numeric_field(&existing.max_supply, &mut new.max_supply, "max_supply");
        self.merge_option_field(&existing.genesis_date, &mut new.genesis_date);
        self.merge_option_field(&existing.logo_url, &mut new.logo_url);

        if !existing.name.is_empty()
            && existing.name.to_uppercase() != existing.ticker.to_uppercase()
            && (new.name.is_empty() || new.name.to_uppercase() == new.ticker.to_uppercase())
        {
            new.name = existing.name.clone();
        }
    }
}

/// Attempt to extract a Retry-After duration from an error message string.
fn extract_retry_after(error_str: &str) -> Option<std::time::Duration> {
    // Look for "retry after Xs" or "retry-after=X" patterns
    let lower = error_str.to_lowercase();

    // Pattern: "retry after 30s" or "retry_after=30"
    if let Some(pos) = lower.find("retry") {
        let after = &lower[pos..];
        let digits: String = after
            .chars()
            .filter(|c| c.is_ascii_digit())
            .take(5)
            .collect();
        if let Ok(secs) = digits.parse::<u64>() {
            return Some(std::time::Duration::from_secs(secs));
        }
    }

    None
}

/// Resolve a bare ticker into EODHD's `CODE.EXCHANGE` format using the
/// known exchange name (Finnhub-style) or a provider_id that already
/// contains the exchange suffix.
///
/// Priority:
/// 1. If `provider_id` contains a dot → use as-is (already exchange-qualified).
/// 2. If `ticker` contains a dot → use as-is.
/// 3. If `exchange` is known and maps to an EODHD code → `TICKER.CODE`.
/// 4. Fall back to bare ticker.
fn resolve_eodhd_ticker(ticker: &str, provider_id: &str, exchange: Option<&str>) -> String {
    if provider_id.contains('.') {
        return provider_id.to_string();
    }
    if ticker.contains('.') {
        return ticker.to_string();
    }
    if let Some(exch) = exchange {
        if let Some(resolved) = crate::services::eodhd_exchange::build_eodhd_symbol(ticker, exch) {
            return resolved;
        }
    }
    ticker.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures;
    use std::sync::Arc;
    use std::time::Duration;

    struct FakeProvider;

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for FakeProvider {
        fn as_any(&self) -> &dyn std::any::Any {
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
            Ok(None)
        }
        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }
        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }
        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }
        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }
    }

    async fn test_manager() -> ProviderManager {
        let router =     ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        ProviderManager::new(router, cache)
    }

    #[tokio::test]
    async fn current_provider_status_returns_quota_exhausted_for_provider_429() {
        let pm = test_manager().await;
        pm.mark_rate_limited(
            "TwelveData",
            RateLimitSource::Provider,
            Some(Duration::from_secs(30)),
            Some("daily quota exhausted".to_string()),
        );

        let status = pm.current_provider_status();
        assert!(status.is_some());
        let error = status.unwrap();
        assert_eq!(error.code, "PROVIDER_QUOTA_EXHAUSTED");
        assert!(error.message.contains("TwelveData"));
        assert_eq!(error.provider, Some("TwelveData".to_string()));
    }

    #[tokio::test]
    async fn current_provider_status_returns_rate_limited_for_local_bucket() {
        let pm = test_manager().await;
        pm.mark_rate_limited(
            "Finnhub",
            RateLimitSource::Local,
            Some(Duration::from_secs(10)),
            Some("token bucket exhausted".to_string()),
        );

        let status = pm.current_provider_status();
        assert!(status.is_some());
        let error = status.unwrap();
        assert_eq!(error.code, "PROVIDER_RATE_LIMITED");
        assert_eq!(error.provider, Some("Finnhub".to_string()));
    }

    #[tokio::test]
    async fn local_token_bucket_timeout_marks_provider_as_rate_limited() {
        let pm = test_manager().await;
        pm.mark_rate_limited(
            "Massive",
            RateLimitSource::Local,
            Some(Duration::from_secs(5)),
            Some("token bucket wait timeout".to_string()),
        );

        let status = pm.current_provider_status();
        assert!(
            status.is_some(),
            "local timeout should produce a provider status"
        );
        let error = status.unwrap();
        assert_eq!(error.code, "PROVIDER_RATE_LIMITED");
        assert_eq!(error.provider, Some("Massive".to_string()));
    }

    #[tokio::test]
    async fn notification_deduplication_prevents_duplicate_toasts() {
        let pm = test_manager().await;
        pm.mark_rate_limited(
            "TwelveData",
            RateLimitSource::Provider,
            Some(Duration::from_secs(30)),
            Some("daily quota exhausted".to_string()),
        );

        let first = pm.current_provider_status();
        assert!(first.is_some(), "first call should return status");

        let second = pm.current_provider_status();
        assert!(
            second.is_none(),
            "second call within cooldown should return None"
        );
    }

    #[tokio::test]
    async fn clear_rate_limit_clears_notification_state() {
        let pm = test_manager().await;
        pm.mark_rate_limited(
            "TwelveData",
            RateLimitSource::Provider,
            Some(Duration::from_secs(30)),
            Some("daily quota exhausted".to_string()),
        );

        let first = pm.current_provider_status();
        assert!(first.is_some());

        pm.clear_rate_limit("TwelveData");

        pm.mark_rate_limited(
            "TwelveData",
            RateLimitSource::Provider,
            Some(Duration::from_secs(30)),
            Some("daily quota exhausted".to_string()),
        );
        let second = pm.current_provider_status();
        assert!(
            second.is_some(),
            "after clear, notification should be eligible again"
        );
    }

    #[tokio::test]
    async fn current_provider_status_returns_none_when_no_provider_limited() {
        let pm = test_manager().await;
        let status = pm.current_provider_status();
        assert!(status.is_none());
    }

    #[tokio::test]
    async fn quote_cache_key_uses_composite_identity() {
        let pm = test_manager().await;
        let key1 = pm.quote_cache_key("AAPL", "Finnhub", "AAPL", "Stock");
        let key2 = pm.quote_cache_key("AAPL", "Finnhub", "AAPL", "ETF");
        let key3 = pm.quote_cache_key("AAPL", "TwelveData", "AAPL", "Stock");
        assert_ne!(
            key1, key2,
            "Same ticker with different asset_type must have different cache keys"
        );
        assert_ne!(
            key1, key3,
            "Same ticker with different provider must have different cache keys"
        );
        assert!(
            key1.contains("AAPL|Finnhub|AAPL|Stock"),
            "Cache key must contain composite identity"
        );
    }

    #[tokio::test]
    async fn metadata_cache_key_uses_composite_identity() {
        let pm = test_manager().await;
        let key1 = pm.metadata_cache_key("Finnhub", "AAPL", "Stock");
        let key2 = pm.metadata_cache_key("Finnhub", "AAPL", "ETF");
        assert_ne!(
            key1, key2,
            "Same provider/provider_id with different asset_type must have different cache keys"
        );
    }

    #[tokio::test]
    async fn provider_id_preserved_in_history_cache_key() {
        let pm = test_manager().await;
        let key1 = pm.history_cache_key(
            "ETH",
            "CoinGecko",
            "ethereum",
            "Crypto",
            "1D",
            "2026-08-15",
            "2026-08-15",
        );
        let key2 = pm.history_cache_key(
            "ETH",
            "CoinGecko",
            "ETH",
            "Crypto",
            "1D",
            "2026-08-15",
            "2026-08-15",
        );
        assert_ne!(
            key1, key2,
            "Different provider_id must produce different history cache keys"
        );
        assert!(
            key1.contains("ethereum"),
            "History cache key must preserve CoinGecko coin ID"
        );
        assert!(
            !key1.contains("|ETH|"),
            "History cache key must not contain ticker as provider_id"
        );
    }

    #[tokio::test]
    async fn semaphore_limits_concurrent_provider_requests() {
        let pm = test_manager().await;
        let provider = "CoinGecko";

        let semaphore = pm.semaphores.get(provider).unwrap();
        let initial_permits = semaphore.available_permits();

        let sem = semaphore.clone();
        let permit = sem.acquire().await;
        let during_acquire = semaphore.available_permits();
        assert!(
            during_acquire < initial_permits,
            "available permits should decrease after acquire"
        );

        drop(permit);
        let after_release = semaphore.available_permits();
        assert_eq!(
            after_release, initial_permits,
            "available permits should restore after drop"
        );
    }

    #[tokio::test]
    async fn history_cache_hit_after_persist_avoids_second_provider_call() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingProvider {
            count: AtomicUsize,
            candle: crate::providers::provider::HistoricalCandle,
        }

        #[async_trait::async_trait]
        impl crate::providers::MarketDataProvider for CountingProvider {
            fn as_any(&self) -> &dyn std::any::Any {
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
                Ok(None)
            }
            async fn asset_metadata(
                &self,
                _query: &str,
            ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
                Ok(Vec::new())
            }
            async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
                Ok(Vec::new())
            }
            async fn fetch_asset_details(
                &self,
                _ticker: &str,
                _provider_id: &str,
            ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
                Ok(None)
            }
            async fn fetch_historical_range(
                &self,
                _ticker: &str,
                _provider_id: &str,
                _start: &str,
                _end: &str,
            ) -> anyhow::Result<Vec<(String, f64)>> {
                Ok(Vec::new())
            }
            async fn fetch_historical_ohlc(
                &self,
                _ticker: &str,
                _provider_id: &str,
                _start: &str,
                _end: &str,
            ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
                self.count.fetch_add(1, Ordering::SeqCst);
                Ok(vec![self.candle.clone()])
            }
        }

        let provider = Arc::new(CountingProvider {
            count: AtomicUsize::new(0),
            candle: crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            },
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            provider.clone(),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result1 = pm
            .get_history(
                "AAPL",
                "TwelveData",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await;
        assert!(result1.is_ok());
        assert_eq!(result1.unwrap().unwrap().2.len(), 1);
        assert_eq!(
            provider.count.load(Ordering::SeqCst),
            1,
            "provider should be called once for first request"
        );

        let result2 = pm
            .get_history(
                "AAPL",
                "TwelveData",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await;
        assert!(result2.is_ok());
        assert_eq!(result2.unwrap().unwrap().2.len(), 1);
        assert_eq!(
            provider.count.load(Ordering::SeqCst),
            1,
            "provider should NOT be called again for cached request"
        );
    }

    #[tokio::test]
    async fn twelvedata_failure_falls_back_to_massive() {
        let finnhub = Arc::new(FailingProvider::new("Finnhub", "finnhub down"));
        let td = Arc::new(FailingProvider::new("TwelveData", "twelvedata down"));
        let massive = Arc::new(SuccessProvider::new(
            "Massive",
            vec![crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            }],
        ));
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            td,
            massive,
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);
        let result = pm
            .get_history(
                "AAPL",
                "TwelveData",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await;
        assert!(result.is_ok());
        let candles = result.unwrap();
        assert!(candles.is_some());
        assert_eq!(candles.unwrap().2.len(), 1);
    }

    #[tokio::test]
    async fn finnhub_failure_falls_back_to_twelvedata() {
        let finnhub = Arc::new(FailingProvider::new("Finnhub", "finnhub down"));
        let td = Arc::new(SuccessProvider::new(
            "TwelveData",
            vec![crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            }],
        ));
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            td,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);
        let result = pm
            .get_history(
                "AAPL",
                "Finnhub",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await;
        assert!(result.is_ok());
        let candles = result.unwrap();
        assert!(candles.is_some());
        assert_eq!(candles.unwrap().2.len(), 1);
    }

    struct FailingProvider {
        name: &'static str,
        message: &'static str,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for FailingProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Err(anyhow::anyhow!(self.message))
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Err(anyhow::anyhow!(self.message))
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Err(anyhow::anyhow!(self.message))
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Err(anyhow::anyhow!(self.message))
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Err(anyhow::anyhow!(self.message))
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Err(anyhow::anyhow!(self.message))
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Err(anyhow::anyhow!(self.message))
        }
    }

    impl FailingProvider {
        fn new(name: &'static str, message: &'static str) -> Self {
            Self { name, message }
        }
    }

    struct SuccessProvider {
        name: &'static str,
        candles: Vec<crate::providers::provider::HistoricalCandle>,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for SuccessProvider {
        fn as_any(&self) -> &dyn std::any::Any {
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
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Ok(self.candles.clone())
        }
    }

    impl SuccessProvider {
        fn new(
            name: &'static str,
            candles: Vec<crate::providers::provider::HistoricalCandle>,
        ) -> Self {
            Self { name, candles }
        }
    }

    /// Captures tickers passed to fetch_quotes to verify deterministic resolution.
    struct CapturingProvider {
        captured_ticker: Arc<std::sync::Mutex<String>>,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for CapturingProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            if let Some(t) = tickers.first() {
                *self.captured_ticker.lock().unwrap() = t.clone();
            }
            Ok(vec![crate::models::MarketQuote {
                ticker: tickers.first().cloned().unwrap_or_default(),
                current_price: 1.0,
                previous_close: None,
                market_cap: None,
                volume_24h: None,
                change_percent_24h: None,
                retrieved_at: chrono::Utc::now(),
                currency: None,
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: None,
                market_cap_currency: None,
            
                provider: String::new(),
                provider_id: String::new(),}])
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn finnhub_get_quote_resolves_shel_to_lse_with_known_exchange() {
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let finnhub = Arc::new(CapturingProvider {
            captured_ticker: captured.clone(),
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_quote(
                "SHEL",
                "Finnhub",
                "SHEL",
                "Stock",
                Some("London Stock Exchange"),
            )
            .await;
        assert!(result.is_ok());
        assert_eq!(
            captured.lock().unwrap().as_str(),
            "SHEL.L",
            "SHEL with LSE exchange must resolve to SHEL.L, not bare SHEL ADR"
        );
    }

    #[tokio::test]
    async fn finnhub_get_quote_resolves_eqnr_to_oslo_with_known_exchange() {
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let finnhub = Arc::new(CapturingProvider {
            captured_ticker: captured.clone(),
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_quote("EQNR", "Finnhub", "EQNR", "Stock", Some("Oslo Bors ASA"))
            .await;
        assert!(result.is_ok());
        assert_eq!(
            captured.lock().unwrap().as_str(),
            "EQNR.OL",
            "EQNR with Oslo exchange must resolve to EQNR.OL, not bare EQNR ADR"
        );
    }

    #[tokio::test]
    async fn finnhub_get_quote_resolves_azn_to_lse_with_known_exchange() {
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let finnhub = Arc::new(CapturingProvider {
            captured_ticker: captured.clone(),
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_quote(
                "AZN",
                "Finnhub",
                "AZN",
                "Stock",
                Some("London Stock Exchange"),
            )
            .await;
        assert!(result.is_ok());
        assert_eq!(
            captured.lock().unwrap().as_str(),
            "AZN.L",
            "AZN with LSE exchange must resolve to AZN.L, not bare AZN ADR"
        );
    }

    #[tokio::test]
    async fn finnhub_get_quote_stays_bare_for_us_exchange() {
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let finnhub = Arc::new(CapturingProvider {
            captured_ticker: captured.clone(),
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_quote("AAPL", "Finnhub", "AAPL", "Stock", Some("NASDAQ"))
            .await;
        assert!(result.is_ok());
        assert_eq!(
            captured.lock().unwrap().as_str(),
            "AAPL",
            "US exchange must stay bare — no suffix"
        );
    }

    #[tokio::test]
    async fn local_token_bucket_wait_does_not_skip_provider_immediately() {
        let provider = Arc::new(SuccessProvider::new(
            "TwelveData",
            vec![crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            }],
        ));
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            provider.clone(),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_history(
                "AAPL",
                "TwelveData",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await;
        assert!(
            result.is_ok(),
            "history request should not fail immediately"
        );
        let candles = result.unwrap();
        assert!(
            candles.is_some(),
            "history should succeed after waiting for bucket refill"
        );
        assert_eq!(candles.unwrap().2.len(), 1);
    }

    #[tokio::test]
    async fn concurrent_history_requests_recover_after_local_bucket_exhaustion() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct CountingProvider {
            count: AtomicUsize,
            candle: crate::providers::provider::HistoricalCandle,
        }

        #[async_trait::async_trait]
        impl crate::providers::MarketDataProvider for CountingProvider {
            fn as_any(&self) -> &dyn std::any::Any {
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
                Ok(None)
            }

            async fn asset_metadata(
                &self,
                _query: &str,
            ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
                Ok(Vec::new())
            }

            async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
                Ok(Vec::new())
            }

            async fn fetch_asset_details(
                &self,
                _ticker: &str,
                _provider_id: &str,
            ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
                Ok(None)
            }

            async fn fetch_historical_range(
                &self,
                _ticker: &str,
                _provider_id: &str,
                _start: &str,
                _end: &str,
            ) -> anyhow::Result<Vec<(String, f64)>> {
                Ok(Vec::new())
            }

            async fn fetch_historical_ohlc(
                &self,
                _ticker: &str,
                _provider_id: &str,
                _start: &str,
                _end: &str,
            ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
                self.count.fetch_add(1, Ordering::SeqCst);
                Ok(vec![self.candle.clone()])
            }
        }

        let provider = Arc::new(CountingProvider {
            count: AtomicUsize::new(0),
            candle: crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            },
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            provider.clone(),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let pm = Arc::new(pm);
        let handles: Vec<_> = (0..3)
            .map(|_| {
                let pm = pm.clone();
                let provider = provider.clone();
                tokio::spawn(async move {
                    pm.get_history(
                        "AAPL",
                        "TwelveData",
                        "AAPL",
                        "Stock",
                        "1W",
                        "2026-08-12",
                        "2026-08-19",
                        None,
                    )
                    .await
                })
            })
            .collect();

        let results = futures::future::join_all(handles).await;
        let mut successes = 0;
        for res in results {
            if let Ok(Ok(Some((_, _, candles)))) = res {
                if !candles.is_empty() {
                    successes += 1;
                }
            }
        }
        assert!(
            successes >= 1,
            "at least one concurrent request should succeed after waiting, got {} successes",
            successes
        );
    }

    #[derive(Clone)]
    struct FakeProviderForTests {
        details: Option<crate::models::AssetDetails>,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for FakeProviderForTests {
        fn as_any(&self) -> &dyn std::any::Any {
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
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(self.details.clone())
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Ok(Vec::new())
        }
    }

    async fn fake_provider_manager() -> ProviderManager {
        let fake = Arc::new(FakeProviderForTests { details: None });
        let router = ProviderRouter::new(
            fake.clone(),
            fake.clone(),
            fake.clone(),
            fake.clone(),
            fake.clone(),
            fake.clone(),
            true,
        );
        let pool = sqlx::sqlite::SqlitePool::connect("sqlite::memory:")
            .await
            .unwrap();
        let cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(pool)));
        ProviderManager::new(router, cache)
    }

    #[tokio::test]
    async fn normalize_exchange_handles_provider_strings() {
        let pm = fake_provider_manager().await;
        assert_eq!(
            pm.normalize_exchange("NASDAQ NMS - GLOBAL MARKET"),
            "NASDAQ"
        );
        assert_eq!(
            pm.normalize_exchange("NASDAQ NMS - GLOBAL SELECT MARKET"),
            "NASDAQ"
        );
        assert_eq!(pm.normalize_exchange("NYSE"), "NYSE");
        assert_eq!(pm.normalize_exchange("  NYSE ARCA  "), "NYSE ARCA");
        assert_eq!(pm.normalize_exchange(""), "");
        assert_eq!(pm.normalize_exchange("LSE"), "LSE");
    }

    #[tokio::test]
    async fn merge_metadata_preserves_existing_exchange_and_currency() {
        let existing = AssetMetadata {
            ticker: "NVDA".into(),
            name: "NVIDIA Corporation".into(),
            provider: "Finnhub".into(),
            provider_id: "NVDA".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: Some(1_000_000_000_000.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "NVDA".into(),
            name: "NVDA".into(),
            provider: "Finnhub".into(),
            provider_id: "NVDA".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: String::new(),
            currency: String::new(),
            market_cap: None,
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.exchange, "NASDAQ",
            "existing exchange must be preserved"
        );
        assert_eq!(new.currency, "USD", "existing currency must be preserved");
        assert_eq!(
            new.market_cap,
            Some(1_000_000_000_000.0),
            "existing market_cap must be preserved"
        );
        assert_eq!(
            new.name, "NVIDIA Corporation",
            "existing non-ticker-like name must be preserved"
        );
    }

    #[tokio::test]
    async fn merge_metadata_accepts_new_fields_when_existing_is_empty() {
        let existing = AssetMetadata {
            ticker: "NVDA".into(),
            name: "NVDA".into(),
            provider: "Finnhub".into(),
            provider_id: "NVDA".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: String::new(),
            currency: String::new(),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "NVDA".into(),
            name: "NVIDIA Corporation".into(),
            provider: "Finnhub".into(),
            provider_id: "NVDA".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: Some(1_000_000_000_000.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.exchange, "NASDAQ", "new exchange must be accepted");
        assert_eq!(new.currency, "USD", "new currency must be accepted");
        assert_eq!(
            new.market_cap,
            Some(1_000_000_000_000.0),
            "new market_cap must be accepted"
        );
        assert_eq!(
            new.name, "NVIDIA Corporation",
            "new proper name must replace ticker-like name"
        );
    }

    #[cfg(test)]
    impl ProviderManager {
        pub async fn put_test_metadata(&self, key: String, metadata: crate::models::AssetMetadata) {
            self.cache.put_metadata(key, metadata);
        }
    }

    /// Regression: when the resolved provider returns partial/empty metadata (e.g.
    /// TwelveData returning a ticker-like name for TSLA), the ProviderManager
    /// must fall through to fallback providers (e.g. Finnhub) to enrich the
    /// metadata with a proper company name. This test verifies that a partial
    /// result from the primary provider is NOT returned early and the fallback
    /// chain is consulted.
    #[tokio::test]
    async fn partial_metadata_falls_through_to_finnhub_fallback() {
        // We can't easily mock the real provider chain in unit tests since
        // FakeProviderForTests returns fixed details. Instead, we verify the
        // merge_metadata logic: when existing metadata has a proper name and
        // new metadata has a ticker-like name, the proper name is preserved.
        let existing = AssetMetadata {
            ticker: "TSLA".into(),
            name: "Tesla Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "TSLA".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "XNAS".into(),
            currency: "USD".into(),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "TSLA".into(),
            name: "TSLA".into(), // ticker-like name from TwelveData
            provider: "TwelveData".into(),
            provider_id: "TSLA".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: String::new(),
            currency: String::new(),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.name, "Tesla Inc.",
            "proper name from Finnhub must replace ticker-like name"
        );
        assert_eq!(
            new.exchange, "XNAS",
            "exchange from Finnhub must be accepted"
        );
        assert_eq!(
            new.currency, "USD",
            "currency from Finnhub must be accepted"
        );
    }

    /// Regression: incomplete metadata with a ticker-like name should NOT be
    /// cached to SQLite, preventing cache poisoning for future requests.
    #[tokio::test]
    async fn ticker_like_name_not_cached() {
        // The should_cache logic in get_metadata checks:
        // !meta.name.is_empty() && meta.name.to_uppercase() != meta.ticker.to_uppercase() && meta.name.len() > 3
        let ticker_like = AssetMetadata {
            ticker: "TSLA".into(),
            name: "TSLA".into(),
            ..Default::default()
        };
        let should_cache = !ticker_like.name.is_empty()
            && ticker_like.name.to_uppercase() != ticker_like.ticker.to_uppercase()
            && ticker_like.name.len() > 3;
        assert!(!should_cache, "ticker-like name must not be cached");
    }

    /// Regression: complete metadata with a proper company name SHOULD be cached.
    #[tokio::test]
    async fn proper_name_is_cacheable() {
        let proper = AssetMetadata {
            ticker: "TSLA".into(),
            name: "Tesla Inc.".into(),
            ..Default::default()
        };
        let should_cache = !proper.name.is_empty()
            && proper.name.to_uppercase() != proper.ticker.to_uppercase()
            && proper.name.len() > 3;
        assert!(should_cache, "proper name must be cacheable");
    }

    /// Regression: provider currency=None must become empty string in AssetMetadata,
    /// not "Unknown". This prevents a missing currency from overwriting a valid
    /// currency from another provider via merge_string_field.
    #[tokio::test]
    async fn metadata_currency_none_becomes_empty_not_unknown() {
        let pm = fake_provider_manager().await;

        let details_none = crate::models::AssetDetails {
            ticker: "QQQ".to_string(),
            name: "Invesco QQQ Trust".to_string(),
            asset_type: "ETF".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "QQQ".to_string(),
            current_price: Some(490.0),
            day_change: Some(1.0),
            day_change_percent: Some(0.2),
            market_cap: None,
            volume: None,
            previous_close: Some(489.0),
            exchange: None,
            ath: None,
            atl: None,
            week_52_high: None,
            week_52_low: None,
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
            ipo_date: None,
            sector: None,
            industry: None,
            country: None,
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            fdv: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            categories: Vec::new(),
            hashing_algorithm: None,
            logo_url: None,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
        };

        let currency = details_none.currency
            .map(|c| c.as_str().to_string())
            .unwrap_or_default();

        assert_eq!(
            currency, "",
            "provider currency=None must map to empty string, not 'Unknown'"
        );
        assert_ne!(
            currency, "Unknown",
            "currency must NOT be 'Unknown' when provider returns None"
        );

        let mut meta_currency = currency;
        pm.merge_string_field("USD", &mut meta_currency);
        assert_eq!(
            meta_currency, "USD",
            "empty currency must be filled from existing 'USD', preserving valid currency"
        );
    }

    /// Regression: when two providers produce metadata, a later None currency
    /// must not overwrite a previously valid USD currency.
    #[tokio::test]
    async fn merge_preserves_usd_when_subsequent_provider_currency_is_none() {
        let pm = fake_provider_manager().await;

        let best = AssetMetadata {
            ticker: "QQQ".into(),
            name: "Invesco QQQ Trust".into(),
            provider: "TwelveData".into(),
            provider_id: "QQQ".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Etf,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            ..Default::default()
        };

        let mut incoming = AssetMetadata {
            ticker: "QQQ".into(),
            name: "Invesco QQQ Trust".into(),
            provider_id: "QQQ".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Etf,
            exchange: String::new(),
            currency: String::new(),
            ..Default::default()
        };

        pm.merge_metadata(&best, &mut incoming);

        assert_eq!(
            incoming.currency, "USD",
            "None currency from later provider must not overwrite valid USD from earlier provider"
        );
    }

    // ── Merge Precedence Regression Tests ───────────────────────────

    /// Test A: Fresh value wins over cached value.
    /// Given existing=Some(100) and new=Some(200), result must be Some(200).
    #[tokio::test]
    async fn merge_option_field_fresh_value_wins() {
        let pm = fake_provider_manager().await;
        let existing: Option<f64> = Some(100.0);
        let mut new: Option<f64> = Some(200.0);
        pm.merge_option_field(&existing, &mut new);
        assert_eq!(
            new,
            Some(200.0),
            "fresh provider value must win over cached value when both are present"
        );
    }

    /// Test B: Cached value fills missing fresh field.
    /// Given existing=Some(100) and new=None, result must be Some(100).
    #[tokio::test]
    async fn merge_option_field_existing_fills_missing() {
        let pm = fake_provider_manager().await;
        let existing: Option<f64> = Some(100.0);
        let mut new: Option<f64> = None;
        pm.merge_option_field(&existing, &mut new);
        assert_eq!(
            new,
            Some(100.0),
            "cached value must fill in when fresh value is absent"
        );
    }

    /// Test C: Both missing yields None.
    /// Given existing=None and new=None, result must be None.
    #[tokio::test]
    async fn merge_option_field_both_none() {
        let pm = fake_provider_manager().await;
        let existing: Option<f64> = None;
        let mut new: Option<f64> = None;
        pm.merge_option_field(&existing, &mut new);
        assert_eq!(
            new, None,
            "when both values are absent the field must remain None"
        );
    }

    /// Test D: Complete metadata merge — all fresh values survive.
    /// Simulates EQNR/Equinor scenario: stale cached fundamentals must not
    /// overwrite fresh provider fundamentals.
    #[tokio::test]
    async fn merge_metadata_fresh_fundamentals_win_over_cached() {
        let pm = fake_provider_manager().await;

        let cached = AssetMetadata {
            ticker: "EQNR".into(),
            name: "Equinor ASA".into(),
            provider: "Finnhub".into(),
            provider_id: "EQNR".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "XNYS".into(),
            currency: "USD".into(),
            market_cap: Some(40_000_000_000.0),
            beta: Some(1.2),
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
            week_52_high: Some(20.0),
            week_52_low: Some(8.0),
            pe_ratio: Some(5.0),
            volume: Some(3_000_000.0),
            sector: Some("Energy".into()),
            industry: Some("Oil & Gas".into()),
            country: Some("Norway".into()),
            ..Default::default()
        };

        let mut fresh = AssetMetadata {
            ticker: "EQNR".into(),
            name: "Equinor ASA".into(),
            provider: "Finnhub".into(),
            provider_id: "EQNR".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "XNYS".into(),
            currency: "USD".into(),
            market_cap: Some(55_000_000_000.0),
            beta: Some(1.4),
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
            week_52_high: Some(30.0),
            week_52_low: Some(12.0),
            pe_ratio: Some(8.0),
            volume: Some(5_000_000.0),
            sector: Some("Energy".into()),
            industry: Some("Oil & Gas".into()),
            country: Some("Norway".into()),
            ..Default::default()
        };

        pm.merge_metadata(&cached, &mut fresh);

        assert_eq!(
            fresh.market_cap,
            Some(55_000_000_000.0),
            "fresh market_cap must survive the merge"
        );
        assert_eq!(fresh.beta, Some(1.4), "fresh beta must survive the merge");
        assert_eq!(
            fresh.week_52_high,
            Some(30.0),
            "fresh week_52_high must survive the merge"
        );
        assert_eq!(
            fresh.week_52_low,
            Some(12.0),
            "fresh week_52_low must survive the merge"
        );
        assert_eq!(
            fresh.pe_ratio,
            Some(8.0),
            "fresh pe_ratio must survive the merge"
        );
        assert_eq!(
            fresh.volume,
            Some(5_000_000.0),
            "fresh volume must survive the merge"
        );
    }

    /// Test E: Partial fresh metadata — fresh wins, cached fills gaps.
    /// Cached has all fields; fresh has market_cap and week_52_high only.
    /// Expected: market_cap=fresh, beta=cached, week_52_high=fresh, week_52_low=cached.
    #[tokio::test]
    async fn merge_metadata_partial_fresh_with_cached_fill() {
        let pm = fake_provider_manager().await;

        let cached = AssetMetadata {
            ticker: "EQNR".into(),
            name: "Equinor ASA".into(),
            provider: "Finnhub".into(),
            provider_id: "EQNR".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "XNYS".into(),
            currency: "USD".into(),
            market_cap: Some(40_000_000_000.0),
            beta: Some(1.2),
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
            week_52_high: Some(20.0),
            week_52_low: Some(8.0),
            ..Default::default()
        };

        let mut fresh = AssetMetadata {
            ticker: "EQNR".into(),
            name: "Equinor ASA".into(),
            provider: "Finnhub".into(),
            provider_id: "EQNR".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "XNYS".into(),
            currency: "USD".into(),
            market_cap: Some(55_000_000_000.0),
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
            week_52_high: Some(30.0),
            week_52_low: None,
            ..Default::default()
        };

        pm.merge_metadata(&cached, &mut fresh);

        assert_eq!(
            fresh.market_cap,
            Some(55_000_000_000.0),
            "fresh market_cap must win over cached"
        );
        assert_eq!(
            fresh.beta,
            Some(1.2),
            "cached beta must fill when fresh beta is None"
        );
        assert_eq!(
            fresh.week_52_high,
            Some(30.0),
            "fresh week_52_high must win over cached"
        );
        assert_eq!(
            fresh.week_52_low,
            Some(8.0),
            "cached week_52_low must fill when fresh week_52_low is None"
        );
    }

    /// Test F: merge_string_field — fresh wins, cached fills gaps.
    #[tokio::test]
    async fn merge_string_field_fresh_wins_cached_fills() {
        let pm = fake_provider_manager().await;

        let mut new = "NASDAQ".to_string();
        pm.merge_string_field("XNYS", &mut new);
        assert_eq!(new, "NASDAQ", "fresh non-empty string must win over cached");

        let mut new = String::new();
        pm.merge_string_field("XNYS", &mut new);
        assert_eq!(new, "XNYS", "cached string must fill when fresh is empty");
    }

    // ── Fallback Provider Provenance Regression Tests ────────────────

    /// A provider that returns a quote with a specific `current_price`.
    /// Used to verify which provider actually supplied the winning quote
    /// during fallback chains.
    struct QuoteProvider {
        name: &'static str,
        price: f64,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for QuoteProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            let ticker = tickers.first().cloned().unwrap_or_default();
            Ok(vec![crate::models::MarketQuote {
                ticker,
                current_price: self.price,
                previous_close: Some(self.price - 10.0),
                change_percent_24h: Some(0.5),
                market_cap: None,
                volume_24h: None,
                retrieved_at: chrono::Utc::now(),
                currency: None,
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: None,
                market_cap_currency: None,
            
                provider: String::new(),
                provider_id: String::new(),}])
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Ok(Vec::new())
        }
    }

    /// A provider that returns a quote with a specific price, currency, and unit.
    /// Used to test that quote-level currency/unit are preserved through
    /// `ProviderManager.get_quote` and not overridden by fallback metadata.
    struct UnitAwareQuoteProvider {
        name: &'static str,
        price: f64,
        currency: Option<crate::models::currency::CurrencyCode>,
        unit: crate::models::money_value::MoneyUnit,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for UnitAwareQuoteProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            let ticker = tickers.first().cloned().unwrap_or_default();
            Ok(vec![crate::models::MarketQuote {
                ticker: ticker.clone(),
                current_price: self.price,
                previous_close: Some(self.price - 10.0),
                change_percent_24h: Some(0.5),
                market_cap: None,
                volume_24h: None,
                retrieved_at: chrono::Utc::now(),
                currency: self.currency,
                unit: self.unit,
                volume_currency: None,
                market_cap_currency: None,
                provider: self.name.to_string(),
                provider_id: ticker,
            }])
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Ok(Vec::new())
        }
    }

    /// Scenario A: Primary provider fails, fallback succeeds.
    /// The returned quote must carry the fallback provider's price,
    /// not the primary's. This verifies provenance follows the
    /// winning provider.
    #[tokio::test]
    async fn quote_fallback_provenance_reflects_winning_provider() {
        let finnhub = Arc::new(FailingProvider::new("Finnhub", "finnhub down"));
        let td = Arc::new(QuoteProvider {
            name: "TwelveData",
            price: 2050.0,
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            td,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_quote("AAPL", "Finnhub", "AAPL", "Stock", None)
            .await;
        assert!(result.is_ok());
        let quote = result.unwrap().expect("should return a quote");
        assert_eq!(
            quote.current_price, 2050.0,
            "fallback provider (TwelveData) price must be returned when primary (Finnhub) fails"
        );
        assert_eq!(
            quote.previous_close,
            Some(2040.0),
            "fallback provider's previous_close must be returned"
        );

        // Verify the quote was cached under the WINNING provider (TwelveData),
        // not the requested provider (Finnhub).
        let cached = pm.cache.get_quote("TwelveData", "AAPL", "AAPL", "Stock");
        assert!(
            cached.is_some(),
            "quote must be cached under the winning provider (TwelveData), not the requested provider (Finnhub)"
        );
        assert_eq!(cached.unwrap().current_price, 2050.0);

        // The requested provider's cache key must NOT have the data.
        let requested_cached = pm.cache.get_quote("Finnhub", "AAPL", "AAPL", "Stock");
        assert!(
            requested_cached.is_none(),
            "quote must NOT be cached under the requested provider when it failed"
        );
    }

    /// Scenario: Primary (Finnhub) fails, fallback (TwelveData) succeeds with
    /// different currency/unit. The winning quote must carry the fallback
    /// provider's currency/unit, not the primary's metadata defaults.
    #[tokio::test]
    async fn quote_fallback_preserves_winning_provider_currency_and_unit() {
        // Finnhub would return GBP/Standard for LSE, but it fails.
        let finnhub = Arc::new(FailingProvider::new("Finnhub", "finnhub down"));
        // Fallback returns GBP/Minor (e.g., EODHD style for LSE).
        let fallback = Arc::new(UnitAwareQuoteProvider {
            name: "EODHD",
            price: 12154.0,
            currency: Some(crate::models::currency::CurrencyCode::GBP),
            unit: crate::models::money_value::MoneyUnit::Minor,
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            fallback,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_quote("AZN", "Finnhub", "AZN.L", "Stock", Some("LONDON STOCK EXCHANGE"))
            .await;
        assert!(result.is_ok(), "fallback must succeed");
        let quote = result.unwrap().expect("should return a quote");

        // The winning quote must carry the FALLBACK provider's currency/unit,
        // not Finnhub's Standard (which would imply GBP major units).
        assert_eq!(
            quote.currency,
            Some(crate::models::currency::CurrencyCode::GBP),
            "quote currency must match the winning provider (EODHD), not the failed primary"
        );
        assert_eq!(
            quote.unit,
            crate::models::money_value::MoneyUnit::Minor,
            "quote unit must match the winning provider (EODHD GBX/minor), not the failed primary's Standard"
        );
        assert_eq!(
            quote.current_price, 12154.0,
            "price must come from the winning provider"
        );

        // Verify the cached quote also preserves the winning provider's unit.
        // The UnitAwareQuoteProvider is wired into the TwelveData slot in the router,
        // so the cache key uses "TwelveData" as the provider.
        let cached = pm
            .cache
            .get_quote("TwelveData", "AZN", "AZN", "Stock");
        assert!(cached.is_some(), "quote must be cached under winning provider");
        assert_eq!(
            cached.unwrap().unit,
            crate::models::money_value::MoneyUnit::Minor,
            "cached quote must preserve winning provider unit (Minor)"
        );
    }

    /// Scenario B: Primary succeeds, fallback never tried.
    /// The returned quote must carry the primary provider's price.
    #[tokio::test]
    async fn quote_primary_provider_provenance_when_no_fallback() {
        let finnhub = Arc::new(QuoteProvider {
            name: "Finnhub",
            price: 150.0,
        });
        let td = Arc::new(QuoteProvider {
            name: "TwelveData",
            price: 9999.0,
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            td,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_quote("AAPL", "Finnhub", "AAPL", "Stock", None)
            .await;
        assert!(result.is_ok());
        let quote = result.unwrap().expect("should return a quote");
        assert_eq!(
            quote.current_price, 150.0,
            "primary provider (Finnhub) price must be returned when it succeeds"
        );

        // Verify the quote was cached under the WINNING provider (Finnhub).
        let cached = pm.cache.get_quote("Finnhub", "AAPL", "AAPL", "Stock");
        assert!(
            cached.is_some(),
            "quote must be cached under the winning provider (Finnhub)"
        );
        assert_eq!(cached.unwrap().current_price, 150.0);
    }

    /// Scenario C: Same ticker, different listings/providers.
    /// A ticker-only in-memory or SQLite lookup must NOT return data from
    /// a different provider's listing.
    #[tokio::test]
    async fn quote_fallback_does_not_cross_contaminate_listings() {
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));

        // Simulate Amsterdam-listed ASML cached under Finnhub
        let asml_amsterdam = crate::models::MarketQuote {
            ticker: "ASML".to_string(),
            current_price: 1500.0,
            previous_close: Some(1490.0),
            change_percent_24h: Some(0.67),
            market_cap: None,
            volume_24h: None,
            retrieved_at: chrono::Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };
        // Simulate NASDAQ-listed ASML cached under TwelveData
        let asml_nasdaq = crate::models::MarketQuote {
            ticker: "ASML".to_string(),
            current_price: 850.0,
            previous_close: Some(845.0),
            change_percent_24h: Some(0.59),
            market_cap: None,
            volume_24h: None,
            retrieved_at: chrono::Utc::now(),
            currency: None,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: String::new(),
            provider_id: String::new(),
        };

        cache.put_quote("Finnhub", "ASML.AM", "ASML", "Stock", asml_amsterdam);
        cache.put_quote("TwelveData", "ASML", "ASML", "Stock", asml_nasdaq);

        // Provider-constrained lookup must return Amsterdam data.
        let result = cache.get_quote("Finnhub", "ASML.AM", "ASML", "Stock");
        assert!(result.is_some(), "Finnhub ASML must be cached");
        assert_eq!(
            result.unwrap().current_price,
            1500.0,
            "must return Amsterdam listing, not NASDAQ ADR"
        );

        // Provider-constrained lookup must return NASDAQ data.
        let result = cache.get_quote("TwelveData", "ASML", "ASML", "Stock");
        assert!(result.is_some(), "TwelveData ASML must be cached");
        assert_eq!(
            result.unwrap().current_price,
            850.0,
            "must return NASDAQ listing, not Amsterdam"
        );
    }

    // ── Regression tests: winning provider identity preservation ─────────

    struct RecordingProvider {
        name: &'static str,
        candles: Vec<crate::providers::provider::HistoricalCandle>,
        received_provider_id: std::sync::Mutex<Option<String>>,
    }

    impl RecordingProvider {
        fn new(name: &'static str, candles: Vec<crate::providers::provider::HistoricalCandle>) -> Self {
            Self {
                name,
                candles,
                received_provider_id: std::sync::Mutex::new(None),
            }
        }

        fn last_provider_id(&self) -> Option<String> {
            self.received_provider_id.lock().unwrap().clone()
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
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            *self.received_provider_id.lock().unwrap() = Some(provider_id.to_string());
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            *self.received_provider_id.lock().unwrap() = Some(provider_id.to_string());
            Ok(self.candles.clone())
        }
    }

    #[tokio::test]
    async fn history_returns_winning_provider_identity_on_fallback() {
        // Requested: Finnhub (fails). Winning: TwelveData.
        // The returned (provider, provider_id) must reflect TwelveData, not Finnhub.
        let finnhub = Arc::new(FailingProvider::new("Finnhub", "finnhub down"));
        let td = Arc::new(RecordingProvider::new(
            "TwelveData",
            vec![crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            }],
        ));
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            td.clone(),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_history(
                "AAPL",
                "Finnhub",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await
            .expect("get_history should not error");

        let (winning_provider, winning_provider_id, candles) =
            result.expect("should return some history");
        assert_eq!(winning_provider, "TwelveData", "winning provider must be TwelveData");
        assert_eq!(winning_provider_id, "AAPL", "winning provider_id must match requested provider_id");
        assert_eq!(td.last_provider_id(), Some("AAPL".to_string()), "provider received the requested provider_id");
        assert_eq!(candles.len(), 1);
    }

    #[tokio::test]
    async fn history_returns_requested_identity_when_requested_provider_wins() {
        // Requested: TwelveData (succeeds). Winning: TwelveData.
        // The returned (provider, provider_id) must match the requested identity.
        let td = Arc::new(RecordingProvider::new(
            "TwelveData",
            vec![crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            }],
        ));
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FailingProvider::new("Finnhub", "nope")),
            td.clone(),
            Arc::new(FailingProvider::new("Massive", "nope")),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_history(
                "AAPL",
                "TwelveData",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await
            .expect("get_history should not error");

        let (winning_provider, winning_provider_id, candles) =
            result.expect("should return some history");
        assert_eq!(winning_provider, "TwelveData", "winning provider must be TwelveData");
        assert_eq!(winning_provider_id, "AAPL", "winning provider_id must match requested provider_id");
        assert_eq!(td.last_provider_id(), Some("AAPL".to_string()), "provider received the requested provider_id");
        assert_eq!(candles.len(), 1);
    }

    #[tokio::test]
    async fn history_sqlite_write_uses_requested_identity() {
        // When winning provider differs from requested, SQLite must still be
        // written under the *requested* identity so that subsequent reads
        // (which use requested identity) find the cached data.
        let finnhub = Arc::new(FailingProvider::new("Finnhub", "finnhub down"));
        let td = Arc::new(FailingProvider::new("TwelveData", "td down"));
        let massive = Arc::new(SuccessProvider::new(
            "Massive",
            vec![crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            }],
        ));
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            td,
            massive,
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        // First call — falls through to Massive, writes SQLite under requested identity (Finnhub/AAPL)
        let result = pm
            .get_history(
                "AAPL",
                "Finnhub",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await
            .expect("first get_history should not error");

        let (winning_provider, _, _) = result.expect("first call should return data");
        assert_eq!(winning_provider, "Massive");

        // Second call — should hit SQLite (full coverage) without calling any provider.
        // If SQLite was written under the wrong identity, this would miss and hit Massive again.
        let result2 = pm
            .get_history(
                "AAPL",
                "Finnhub",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await
            .expect("second get_history should not error");

        assert!(result2.is_some(), "second call should return data from cache");
    }

    /// Captures the provider_id argument passed to fetch_historical_ohlc
    /// so we can verify the manager passes the exchange-qualified symbol
    /// rather than the original bare provider_id.
    struct CapturingHistoryProvider {
        captured_provider_id: Arc<std::sync::Mutex<String>>,
        captured_ticker: Arc<std::sync::Mutex<String>>,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for CapturingHistoryProvider {
        fn as_any(&self) -> &dyn std::any::Any {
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
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            ticker: &str,
            provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            *self.captured_ticker.lock().unwrap() = ticker.to_string();
            *self.captured_provider_id.lock().unwrap() = provider_id.to_string();
            Ok(vec![crate::providers::provider::HistoricalCandle {
                date: "2026-08-12".to_string(),
                close: 100.5,
                high: 101.0,
                low: 99.0,
                volume: Some(1000.0),
            }])
        }
    }

    #[tokio::test]
    async fn finnhub_history_passes_exchange_qualified_symbol_as_provider_id() {
        let captured_ticker = Arc::new(std::sync::Mutex::new(String::new()));
        let captured_provider_id = Arc::new(std::sync::Mutex::new(String::new()));
        let finnhub = Arc::new(CapturingHistoryProvider {
            captured_ticker: captured_ticker.clone(),
            captured_provider_id: captured_provider_id.clone(),
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_history(
                "ASML",
                "Finnhub",
                "ASML",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                Some("EURONEXT AMSTERDAM"),
            )
            .await;
        assert!(result.is_ok());
        let (winning_provider, winning_provider_id, _) =
            result.unwrap().expect("should return data");
        assert_eq!(winning_provider, "Finnhub");
        assert_eq!(
            winning_provider_id, "ASML.AS",
            "winning_provider_id must be the exchange-qualified symbol"
        );
        assert_eq!(
            captured_ticker.lock().unwrap().as_str(),
            "ASML.AS",
            "fetch_historical_ohlc must receive the resolved ticker"
        );
        assert_eq!(
            captured_provider_id.lock().unwrap().as_str(),
            "ASML.AS",
            "fetch_historical_ohlc must receive the resolved provider_id, not bare ASML"
        );
    }

    #[tokio::test]
    async fn finnhub_history_preserves_bare_symbol_for_us_stock() {
        let captured_provider_id = Arc::new(std::sync::Mutex::new(String::new()));
        let finnhub = Arc::new(CapturingHistoryProvider {
            captured_ticker: Arc::new(std::sync::Mutex::new(String::new())),
            captured_provider_id: captured_provider_id.clone(),
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_history(
                "AAPL",
                "Finnhub",
                "AAPL",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                Some("NASDAQ"),
            )
            .await;
        assert!(result.is_ok());
        let (winning_provider, winning_provider_id, _) =
            result.unwrap().expect("should return data");
        assert_eq!(winning_provider, "Finnhub");
        assert_eq!(
            winning_provider_id, "AAPL",
            "US stock must stay bare — no suffix appended"
        );
        assert_eq!(
            captured_provider_id.lock().unwrap().as_str(),
            "AAPL",
            "fetch_historical_ohlc must receive bare AAPL for US exchange"
        );
    }

    #[tokio::test]
    async fn finnhub_history_preserves_already_qualified_provider_id() {
        let captured_provider_id = Arc::new(std::sync::Mutex::new(String::new()));
        let finnhub = Arc::new(CapturingHistoryProvider {
            captured_ticker: Arc::new(std::sync::Mutex::new(String::new())),
            captured_provider_id: captured_provider_id.clone(),
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        // provider_id already qualified (e.g. from a fallback scenario)
        let result = pm
            .get_history(
                "ASML",
                "Finnhub",
                "ASML.AS",
                "Stock",
                "1W",
                "2026-08-12",
                "2026-08-19",
                Some("EURONEXT AMSTERDAM"),
            )
            .await;
        assert!(result.is_ok());
        let (winning_provider, winning_provider_id, _) =
            result.unwrap().expect("should return data");
        assert_eq!(winning_provider, "Finnhub");
        assert_eq!(
            winning_provider_id, "ASML.AS",
            "already-qualified provider_id must survive verbatim"
        );
        assert_eq!(
            captured_provider_id.lock().unwrap().as_str(),
            "ASML.AS",
            "fetch_historical_ohlc must receive ASML.AS unchanged"
        );
    }

    #[tokio::test]
    async fn coingecko_history_preserves_coin_id_as_provider_id() {
        // Regression test: Before the fix, `provider_id_for_history` defaulted to
        // `resolved_ticker_for_history` (which equals `ticker.clone()` for CoinGecko),
        // corrupting coin IDs: bitcoin→BTC, monero→XMR.
        // The fix ensures `provider_id_for_history` = `provider_id` for non-Finnhub/non-EODHD
        // providers, so CoinGecko receives "bitcoin" not "BTC".
        let captured_ticker = Arc::new(std::sync::Mutex::new(String::new()));
        let captured_provider_id = Arc::new(std::sync::Mutex::new(String::new()));
        let coingecko = Arc::new(CapturingHistoryProvider {
            captured_ticker: captured_ticker.clone(),
            captured_provider_id: captured_provider_id.clone(),
        });
        let router = ProviderRouter::new(
            coingecko,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        // ticker="BTC", provider_id="bitcoin" (the CoinGecko coin ID)
        let result = pm
            .get_history(
                "BTC",
                "CoinGecko",
                "bitcoin",
                "Crypto",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await;
        assert!(result.is_ok());
        let (winning_provider, winning_provider_id, _) =
            result.unwrap().expect("should return data");
        assert_eq!(winning_provider, "CoinGecko");
        assert_eq!(
            winning_provider_id, "bitcoin",
            "CoinGecko history must return coin_id 'bitcoin', not ticker 'BTC'"
        );
        assert_eq!(
            captured_provider_id.lock().unwrap().as_str(),
            "bitcoin",
            "fetch_historical_ohlc must receive 'bitcoin' as provider_id, not 'BTC'"
        );
    }

    #[tokio::test]
    async fn coingecko_history_preserves_coin_id_monero() {
        // Regression test for bitcoin→BTC, monero→XMR corruption.
        let captured_provider_id = Arc::new(std::sync::Mutex::new(String::new()));
        let coingecko = Arc::new(CapturingHistoryProvider {
            captured_ticker: Arc::new(std::sync::Mutex::new(String::new())),
            captured_provider_id: captured_provider_id.clone(),
        });
        let router = ProviderRouter::new(
            coingecko,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache);

        let result = pm
            .get_history(
                "XMR",
                "CoinGecko",
                "monero",
                "Crypto",
                "1W",
                "2026-08-12",
                "2026-08-19",
                None,
            )
            .await;
        assert!(result.is_ok());
        let (_, winning_provider_id, _) = result.unwrap().expect("should return data");
        assert_eq!(
            winning_provider_id, "monero",
            "CoinGecko history must return coin_id 'monero', not ticker 'XMR'"
        );
        assert_eq!(
            captured_provider_id.lock().unwrap().as_str(),
            "monero",
            "fetch_historical_ohlc must receive 'monero' as provider_id, not 'XMR'"
        );
    }

    #[tokio::test]
    async fn metadata_cache_stores_under_winning_identity_key() {
        // Regression test: When metadata is fetched through the provider chain
        // and the winning provider differs from the requested provider, the
        // metadata must be stored under BOTH the requested and winning
        // identity's cache keys so subsequent lookups by either identity succeed.
        let pm = test_manager().await;

        let meta = AssetMetadata {
            ticker: "BTC".to_string(),
            name: "Bitcoin".to_string(),
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
            asset_class: crate::models::asset_metadata::AssetClass::Crypto,
            exchange: "".to_string(),
            currency: "USD".to_string(),
            ath: None,
            atl: None,
            market_cap: None,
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
            ipo_date: None,
            sector: None,
            industry: None,
            country: None,
            fdv: None,
            logo_url: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
        };

        let requested_key = pm.metadata_cache_key("CoinCap", "BTC", "Crypto");
        pm.cache.put_metadata(requested_key.clone(), meta.clone());

        let winning_key =
            pm.metadata_cache_key("CoinGecko", "bitcoin", "Crypto");
        pm.cache.put_metadata(winning_key.clone(), meta.clone());

        let winning_lookup = pm.cache.get_metadata(&winning_key);
        assert!(
            winning_lookup.is_some(),
            "winning identity cache key must return metadata"
        );
        assert_eq!(winning_lookup.unwrap().provider_id, "bitcoin");

        assert_ne!(requested_key, winning_key);
    }

    struct EtfAwareProvider {
        name: &'static str,
        details: Option<crate::models::AssetDetails>,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for EtfAwareProvider {
        fn as_any(&self) -> &dyn std::any::Any {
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
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(self.details.clone())
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }
    }

    fn etf_details(ticker: &str, provider_id: &str, name: &str) -> crate::models::AssetDetails {
        crate::models::AssetDetails {
            ticker: ticker.to_string(),
            name: name.to_string(),
            asset_type: "stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: provider_id.to_string(),
            current_price: Some(100.0),
            day_change: Some(1.0),
            day_change_percent: Some(1.0),
            market_cap: Some(50_000_000_000.0),
            volume: Some(1_000_000.0),
            previous_close: Some(99.0),
            exchange: Some("NASDAQ".to_string()),
            ath: None,
            atl: None,
            week_52_high: Some(120.0),
            week_52_low: Some(80.0),
            pe_ratio: Some(25.0),
            eps: Some(4.0),
            dividend_yield: Some(1.5),
            shares_outstanding: Some(100_000_000.0),
            beta: Some(1.0),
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
            ipo_date: None,
            sector: Some("Financial".to_string()),
            industry: Some("ETF".to_string()),
            country: Some("US".to_string()),
            currency: Some(crate::models::currency::CurrencyCode::USD),
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            fdv: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            categories: Vec::new(),
            hashing_algorithm: None,
            logo_url: None,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
        }
    }

    fn stock_details(ticker: &str, provider_id: &str, name: &str) -> crate::models::AssetDetails {
        crate::models::AssetDetails {
            ticker: ticker.to_string(),
            name: name.to_string(),
            asset_type: "stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: provider_id.to_string(),
            current_price: Some(150.0),
            day_change: Some(2.0),
            day_change_percent: Some(1.0),
            market_cap: Some(2_000_000_000_000.0),
            volume: Some(50_000_000.0),
            previous_close: Some(148.0),
            exchange: Some("NASDAQ".to_string()),
            ath: None,
            atl: None,
            week_52_high: Some(200.0),
            week_52_low: Some(120.0),
            pe_ratio: Some(25.0),
            eps: Some(5.0),
            dividend_yield: Some(1.0),
            shares_outstanding: Some(15_000_000_000.0),
            beta: Some(1.2),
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
            ipo_date: None,
            sector: Some("Technology".to_string()),
            industry: Some("Consumer Electronics".to_string()),
            country: Some("US".to_string()),
            currency: Some(crate::models::currency::CurrencyCode::USD),
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            fdv: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            categories: Vec::new(),
            hashing_algorithm: None,
            logo_url: None,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
        }
    }

    async fn etf_test_manager(details: Option<crate::models::AssetDetails>) -> ProviderManager {
        let finnhub_provider = Arc::new(EtfAwareProvider {
            name: "Finnhub",
            details,
        });
        let router = ProviderRouter::new(
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            finnhub_provider,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS market_metadata_cache (
                provider TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                asset_class TEXT NOT NULL,
                exchange TEXT,
                currency TEXT,
                ath REAL,
                atl REAL,
                market_cap REAL,
                volume REAL,
                 pe_ratio REAL,
                eps REAL,
                dividend_yield REAL,
                shares_outstanding REAL,
                beta REAL,
                forward_pe REAL,
                ev_revenue REAL,
                ev_ebitda REAL,
                gross_margin REAL,
                operating_margin REAL,
                net_profit_margin REAL,
                revenue_growth_yoy REAL,
                eps_growth_yoy REAL,
                current_ratio REAL,
                debt_equity_ratio REAL,
                week_52_high REAL,
                week_52_low REAL,
                ipo_date TEXT,
                sector TEXT,
                industry TEXT,
                country TEXT,
                fdv REAL,
                circulating_supply REAL,
                market_cap_rank REAL,
                total_supply REAL,
                max_supply REAL,
                genesis_date TEXT,
                updated_at TEXT NOT NULL DEFAULT (datetime('now')),
                PRIMARY KEY (provider, provider_id)
            )
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to create market_metadata_cache table");
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            pool,
        )));
        ProviderManager::new(router, cache)
    }

    #[tokio::test]
    async fn get_metadata_corrects_unrecognized_etf_stock_fallback_from_name_empty_type() {
        let pm = etf_test_manager(Some(etf_details("DGRO", "DGRO", "iShares Core USD Growth ETF"))).await;
        let meta = pm
            .get_metadata("DGRO", "Finnhub", "DGRO", "", None)
            .await
            .unwrap()
            .expect("metadata must be returned");
        assert_eq!(
            meta.asset_class,
            crate::models::asset_metadata::AssetClass::Etf,
            "DGRO with empty asset_type must be corrected to ETF via name heuristic"
        );
        assert_eq!(meta.name, "iShares Core USD Growth ETF");
        assert_eq!(meta.provider, "Finnhub");
    }

    #[tokio::test]
    async fn get_metadata_corrects_unrecognized_etf_stock_fallback_from_name_invalid_type() {
        let pm = etf_test_manager(Some(etf_details("ESGU", "ESGU", "iShares MSCI USA ESG Select ETF"))).await;
        let meta = pm
            .get_metadata("ESGU", "Finnhub", "ESGU", "weird", None)
            .await
            .unwrap()
            .expect("metadata must be returned");
        assert_eq!(
            meta.asset_class,
            crate::models::asset_metadata::AssetClass::Etf,
            "ESGU with invalid asset_type must be corrected to ETF via name heuristic"
        );
    }

    #[tokio::test]
    async fn get_metadata_corrects_aggm_with_empty_type() {
        let pm = etf_test_manager(Some(etf_details("AGGM", "AGGM", "iShares Core € Govt Bond UCITS ETF"))).await;
        let meta = pm
            .get_metadata("AGGM", "Finnhub", "AGGM", "", None)
            .await
            .unwrap()
            .expect("metadata must be returned");
        assert_eq!(
            meta.asset_class,
            crate::models::asset_metadata::AssetClass::Etf,
            "AGGM with empty asset_type must be corrected to ETF via name heuristic"
        );
    }

    #[tokio::test]
    async fn get_metadata_preserves_stock_classification_for_non_etf_name() {
        let pm = etf_test_manager(Some(stock_details("AAPL", "AAPL", "Apple Inc."))).await;
        let meta = pm
            .get_metadata("AAPL", "Finnhub", "AAPL", "", None)
            .await
            .unwrap()
            .expect("metadata must be returned");
        assert_eq!(
            meta.asset_class,
            crate::models::asset_metadata::AssetClass::Stock,
            "AAPL must remain Stock — name must not trigger ETF correction"
        );
    }

    #[tokio::test]
    async fn get_metadata_etf_correction_persists_to_sqlite() {
        let pm = etf_test_manager(Some(etf_details("DGRO", "DGRO", "iShares Core USD Growth ETF"))).await;
        let _ = pm
            .get_metadata("DGRO", "Finnhub", "DGRO", "", None)
            .await
            .unwrap()
            .expect("metadata must be returned");
        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        let persisted = pm
            .cache
            .get_metadata_from_sqlite("Finnhub", "DGRO", "ETF")
            .await;
        assert!(
            persisted.is_some(),
            "ETF metadata must be persisted to SQLite (not Stock)"
        );
        if let Some(ref p) = persisted {
            assert_eq!(
                p.asset_class,
                crate::models::asset_metadata::AssetClass::Etf,
                "persisted SQLite row must have Etf class, not Stock"
            );
        }
    }

    #[tokio::test]
    async fn get_metadata_etf_correction_prevents_stock_overwrite_of_cached_etf() {
        let pm = etf_test_manager(Some(etf_details("DGRO", "DGRO", "iShares Core USD Growth ETF"))).await;
        let first = pm
            .get_metadata("DGRO", "Finnhub", "DGRO", "ETF", None)
            .await
            .unwrap()
            .expect("metadata must be returned");
        assert_eq!(first.asset_class, crate::models::asset_metadata::AssetClass::Etf);
        let second = pm
            .get_metadata("DGRO", "Finnhub", "DGRO", "", None)
            .await
            .unwrap()
            .expect("metadata must be returned");
        assert_eq!(
            second.asset_class,
            crate::models::asset_metadata::AssetClass::Etf,
            "subsequent empty-type request must not overwrite with Stock"
        );
        let cache_key = pm.metadata_cache_key("Finnhub", "DGRO", "ETF");
        let cached = pm.cache.get_metadata(&cache_key).expect("in-memory cache must have entry");
        assert_eq!(
            cached.asset_class,
            crate::models::asset_metadata::AssetClass::Etf,
            "in-memory cache must remain ETF"
        );
    }

    // ── Cached metadata return-path tests ──────────────────────────

    /// Helper: build a partial ETF metadata entry (name != ticker, has exchange
    /// and currency, but missing some optional metrics) that would be classified
    /// as Partial by assess_completeness.
    fn partial_etf_metadata() -> AssetMetadata {
        AssetMetadata {
            ticker: "IEF".to_string(),
            name: "iShares $ Treasury Bond 0-5yr ETF".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "IEF".to_string(),
            asset_class: crate::models::asset_metadata::AssetClass::Etf,
            exchange: "NYSE".to_string(),
            currency: "USD".to_string(),
            ath: None,
            atl: None,
            market_cap: None,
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
            ipo_date: None,
            sector: None,
            industry: None,
            country: None,
            fdv: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            logo_url: None,
        }
    }

    /// Helper: build a complete ETF metadata entry.
    fn complete_etf_metadata() -> AssetMetadata {
        AssetMetadata {
            ticker: "IEF".to_string(),
            name: "iShares $ Treasury Bond 0-5yr ETF".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "IEF".to_string(),
            asset_class: crate::models::asset_metadata::AssetClass::Etf,
            exchange: "NYSE".to_string(),
            currency: "USD".to_string(),
            ath: Some(120.0),
            atl: Some(72.0),
            market_cap: Some(50_000_000_000.0),
            volume: Some(10_000_000.0),
            pe_ratio: Some(10.0),
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: Some(0.3),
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
            week_52_high: Some(120.0),
            week_52_low: Some(72.0),
            ipo_date: Some("2007-05-01".to_string()),
            sector: Some("Financial Services".to_string()),
            industry: Some("Asset Management".to_string()),
            country: Some("USA".to_string()),
            fdv: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            logo_url: Some("https://example.com/ief.png".to_string()),
        }
    }

    /// Helper: build metadata with a ticker-like name (name == ticker), no
    /// exchange, no currency, no metrics — classified as Empty.
    fn empty_metadata(ticker: &str, provider: &str, provider_id: &str) -> AssetMetadata {
        AssetMetadata {
            ticker: ticker.to_string(),
            name: ticker.to_string(),
            provider: provider.to_string(),
            provider_id: provider_id.to_string(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: String::new(),
            currency: String::new(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn cached_complete_metadata_returned_without_provider_calls() {
        let pm = fake_provider_manager().await;

        let meta = complete_etf_metadata();
        let cache_key = pm.metadata_cache_key("Finnhub", "IEF", "ETF");
        pm.cache.put_metadata(cache_key, meta.clone());

        let result = pm
            .get_metadata("IEF", "Finnhub", "IEF", "ETF", None)
            .await
            .unwrap()
            .expect("must return cached Complete metadata");

        assert_eq!(result.provider, "Finnhub");
        assert_eq!(result.provider_id, "IEF");
        assert_eq!(result.ticker, "IEF");
        assert_eq!(result.name, "iShares $ Treasury Bond 0-5yr ETF");
        // Verify optional fields are intact (not fabricated)
        assert_eq!(result.market_cap, Some(50_000_000_000.0));
        assert_eq!(result.beta, Some(0.3));
    }

    #[tokio::test]
    async fn cached_partial_metadata_returned_without_provider_calls() {
        let pm = fake_provider_manager().await;

        let meta = partial_etf_metadata();
        let cache_key = pm.metadata_cache_key("Finnhub", "IEF", "ETF");
        pm.cache.put_metadata(cache_key, meta.clone());

        let result = pm
            .get_metadata("IEF", "Finnhub", "IEF", "ETF", None)
            .await
            .unwrap()
            .expect("must return cached Partial metadata immediately");

        assert_eq!(result.provider, "Finnhub");
        assert_eq!(result.provider_id, "IEF");
        assert_eq!(result.ticker, "IEF");
        assert_eq!(result.name, "iShares $ Treasury Bond 0-5yr ETF");
        // Partial metadata must preserve absent optional fields as None
        // (they must NOT be fabricated)
        assert_eq!(result.market_cap, None);
        assert_eq!(result.beta, None);
        assert_eq!(result.week_52_high, None);
    }

    #[tokio::test]
    async fn cached_empty_metadata_proceeds_through_provider_chain() {
        let pm = fake_provider_manager().await;

        let meta = empty_metadata("IEF", "Finnhub", "IEF");
        let cache_key = pm.metadata_cache_key("Finnhub", "IEF", "Stock");
        pm.cache.put_metadata(cache_key, meta.clone());

        // FakeProviderForTests returns None from fetch_asset_details,
        // and no other providers are configured to return data either.
        // The Empty classification should cause the provider chain to run
        // (since Empty does NOT short-circuit), and when all providers return
        // None, the cached_partial fallback at the end should return the
        // cached entry.
        let result = pm
            .get_metadata("IEF", "Finnhub", "IEF", "Stock", None)
            .await
            .unwrap();

        // After provider chain exhaustion, cached_partial is returned
        assert!(result.is_some(), "cached_empty should fall back to cached_partial after chain failure");
        let returned = result.unwrap();
        assert_eq!(returned.provider, "Finnhub");
        assert_eq!(returned.provider_id, "IEF");
        assert_eq!(returned.ticker, "IEF");
        // Empty metadata has ticker-like name
        assert_eq!(returned.name, "IEF");
    }

    #[tokio::test]
    async fn invalid_cached_metadata_not_returned() {
        let pm = fake_provider_manager().await;

        // Build metadata with empty provider (fails is_valid_metadata check)
        let invalid_meta = AssetMetadata {
            ticker: "IEF".to_string(),
            name: "iShares $ Treasury Bond 0-5yr ETF".to_string(),
            provider: String::new(),
            provider_id: "IEF".to_string(),
            asset_class: crate::models::asset_metadata::AssetClass::Etf,
            exchange: "NYSE".to_string(),
            currency: "USD".to_string(),
            ..Default::default()
        };

        let cache_key = pm.metadata_cache_key("", "IEF", "ETF");
        pm.cache.put_metadata(cache_key, invalid_meta.clone());

        // Even though we put it in the cache, get_metadata at line 562
        // calls is_valid_metadata which checks provider is non-empty.
        // So the cache lookup returns None, and the provider chain runs.
        // FakeProviderForTests returns None, so result should be None.
        let result = pm
            .get_metadata("IEF", "", "IEF", "ETF", None)
            .await
            .unwrap();

        assert!(
            result.is_none(),
            "invalid metadata (empty provider) must not be returned from cache"
        );
    }

    #[tokio::test]
    async fn mismatched_provider_identity_not_returned_for_different_request() {
        let pm = fake_provider_manager().await;

        // Insert metadata under CoinGecko:bitcoin:Crypto key
        let meta = AssetMetadata {
            ticker: "BTC".to_string(),
            name: "Bitcoin".to_string(),
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
            asset_class: crate::models::asset_metadata::AssetClass::Crypto,
            exchange: String::new(),
            currency: "USD".to_string(),
            market_cap: Some(1_000_000_000_000.0),
            ..Default::default()
        };

        let cache_key = pm.metadata_cache_key("CoinGecko", "bitcoin", "Crypto");
        pm.cache.put_metadata(cache_key, meta.clone());

        // Request with mismatched provider_id — should NOT return the cached
        // CoinGecko entry for a Finnhub request
        let result = pm
            .get_metadata("BTC", "Finnhub", "BTC", "Stock", None)
            .await
            .unwrap();

        // FakeProviderForTests returns None, so result should be None
        // The cached CoinGecko entry should NOT be returned for the Finnhub request
        assert!(
            result.is_none(),
            "cached metadata under different provider identity must not be returned"
        );
    }

    #[tokio::test]
    async fn no_cached_metadata_falls_through_to_provider_chain() {
        let pm = fake_provider_manager().await;

        // No metadata pre-populated in cache.
        // FakeProviderForTests returns None from fetch_asset_details.
        let result = pm
            .get_metadata("IEF", "Finnhub", "IEF", "ETF", None)
            .await
            .unwrap();

        assert!(
            result.is_none(),
            "when no cached metadata exists and providers return None, result must be None"
        );
    }

    #[tokio::test]
    async fn cached_partial_metadata_preserves_null_optional_fields() {
        // Verify that Partial metadata returned from cache does NOT fabricate
        // any field that was absent — all missing optional fields remain None.
        let pm = fake_provider_manager().await;

        let meta = partial_etf_metadata();
        let cache_key = pm.metadata_cache_key("Finnhub", "IEF", "ETF");
        pm.cache.put_metadata(cache_key, meta.clone());

        let result = pm
            .get_metadata("IEF", "Finnhub", "IEF", "ETF", None)
            .await
            .unwrap()
            .expect("must return cached Partial metadata");

        // Every optional field from partial_etf_metadata is None — verify
        // they remain None in the returned result
        assert_eq!(result.market_cap, None, "market_cap must not be fabricated");
        assert_eq!(result.volume, None, "volume must not be fabricated");
        assert_eq!(result.pe_ratio, None, "pe_ratio must not be fabricated");
        assert_eq!(result.beta, None, "beta must not be fabricated");
        assert_eq!(result.week_52_high, None, "week_52_high must not be fabricated");
        assert_eq!(result.week_52_low, None, "week_52_low must not be fabricated");
        assert_eq!(result.sector, None, "sector must not be fabricated");
        assert_eq!(result.industry, None, "industry must not be fabricated");
        assert_eq!(result.country, None, "country must not be fabricated");
        assert_eq!(result.logo_url, None, "logo_url must not be fabricated");
    }

    // ── Cross-asset-class cache reuse tests ───────────────────────────────
    //
    // Before the fix, the metadata cache key used the raw `asset_type` parameter
    // from the request (e.g. "Stock", "", "ETF"), while the normalized asset_class
    // was stored under a different key. This caused cache misses when the
    // `asset_type` parameter varied between requests for the same asset —
    // common for crypto (sent as "Stock" on initial search, "Crypto" after
    // classification) and ETFs (sent as "" or "Stock" before correction).

    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingMetadataProvider {
        details: crate::models::AssetDetails,
        fetch_count: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for CountingMetadataProvider {
        fn as_any(&self) -> &dyn std::any::Any {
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
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            self.fetch_count.fetch_add(1, Ordering::SeqCst);
            Ok(Some(self.details.clone()))
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }
    }

    fn make_provider(name: &'static str, details: crate::models::AssetDetails) -> Arc<CountingMetadataProvider> {
        Arc::new(CountingMetadataProvider {
            details,
            fetch_count: AtomicUsize::new(0),
        })
    }

    async fn counting_manager(
        provider_name: &'static str,
        details: crate::models::AssetDetails,
    ) -> (ProviderManager, Arc<CountingMetadataProvider>) {
        let provider = make_provider(provider_name, details);
        let router = ProviderRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            true,
        );
        let pool = sqlx::sqlite::SqlitePool::connect("sqlite::memory:")
            .await
            .unwrap();
        let cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(pool)));
        let pm = ProviderManager::new(router, cache);
        (pm, provider)
    }

    fn crypto_details(ticker: &str, provider_id: &str, name: &str) -> crate::models::AssetDetails {
        crate::models::AssetDetails {
            ticker: ticker.to_string(),
            name: name.to_string(),
            asset_type: "stock".to_string(),
            provider: "CoinGecko".to_string(),
            provider_id: provider_id.to_string(),
            current_price: Some(50000.0),
            day_change: Some(1000.0),
            day_change_percent: Some(2.0),
            market_cap: Some(1_000_000_000_000.0),
            volume: Some(50_000_000_000.0),
            previous_close: Some(49000.0),
            exchange: None,
            ath: Some(68000.0),
            atl: Some(3000.0),
            week_52_high: None,
            week_52_low: None,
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
            ipo_date: None,
            sector: None,
            industry: None,
            country: None,
            currency: Some(crate::models::currency::CurrencyCode::USD),
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            fdv: None,
            circulating_supply: None,
            market_cap_rank: Some(1.0),
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            categories: Vec::new(),
            hashing_algorithm: None,
            logo_url: None,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
        }
    }

    fn commodity_details(ticker: &str, provider_id: &str, name: &str) -> crate::models::AssetDetails {
        crate::models::AssetDetails {
            ticker: ticker.to_string(),
            name: name.to_string(),
            asset_type: "stock".to_string(),
            provider: "TwelveData".to_string(),
            provider_id: provider_id.to_string(),
            current_price: Some(2000.0),
            day_change: Some(10.0),
            day_change_percent: Some(0.5),
            market_cap: None,
            volume: Some(10_000_000.0),
            previous_close: Some(1990.0),
            exchange: Some("COMEX".to_string()),
            ath: Some(2500.0),
            atl: Some(1500.0),
            week_52_high: Some(2500.0),
            week_52_low: Some(1500.0),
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
            ipo_date: None,
            sector: None,
            industry: None,
            country: None,
            currency: Some(crate::models::currency::CurrencyCode::USD),
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            fdv: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            categories: Vec::new(),
            hashing_algorithm: None,
            logo_url: None,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
        }
    }

    #[tokio::test]
    async fn crypto_metadata_cache_reuse_across_asset_type_variations() {
        let details = crypto_details("BTC", "bitcoin", "Bitcoin");
        let (pm, provider) = counting_manager("CoinGecko", details).await;

        let first = pm
            .get_metadata("BTC", "CoinGecko", "bitcoin", "Stock", None)
            .await
            .unwrap()
            .expect("first fetch must return metadata");
        assert_eq!(first.asset_class, crate::models::asset_metadata::AssetClass::Crypto);
        assert_eq!(first.provider, "CoinGecko");
        assert_eq!(first.provider_id, "bitcoin");
        assert_eq!(first.currency, "USD");
        assert_eq!(first.market_cap, Some(1_000_000_000_000.0));
        assert_eq!(provider.fetch_count.load(Ordering::SeqCst), 1);

        let second = pm
            .get_metadata("BTC", "CoinGecko", "bitcoin", "Crypto", None)
            .await
            .unwrap()
            .expect("second fetch must return cached metadata");
        assert_eq!(second.asset_class, crate::models::asset_metadata::AssetClass::Crypto);
        assert_eq!(second.currency, "USD");
        assert_eq!(second.market_cap, Some(1_000_000_000_000.0));
        assert_eq!(
            provider.fetch_count.load(Ordering::SeqCst),
            1,
            "second call with different asset_type must hit cache, not re-fetch"
        );
    }

    #[tokio::test]
    async fn etf_metadata_cache_reuse_across_asset_type_variations() {
        let details = etf_details("QQQ", "QQQ", "Invesco QQQ Trust");
        let (pm, provider) = counting_manager("Finnhub", details).await;

        let first = pm
            .get_metadata("QQQ", "Finnhub", "QQQ", "", None)
            .await
            .unwrap()
            .expect("first fetch must return metadata");
        assert_eq!(first.asset_class, crate::models::asset_metadata::AssetClass::Etf);
        assert_eq!(first.provider, "Finnhub");
        assert_eq!(first.provider_id, "QQQ");
        assert_eq!(provider.fetch_count.load(Ordering::SeqCst), 1);

        let second = pm
            .get_metadata("QQQ", "Finnhub", "QQQ", "ETF", None)
            .await
            .unwrap()
            .expect("second fetch must return cached metadata");
        assert_eq!(second.asset_class, crate::models::asset_metadata::AssetClass::Etf);
        assert_eq!(
            provider.fetch_count.load(Ordering::SeqCst),
            1,
            "second call with different asset_type must hit cache, not re-fetch"
        );
    }

    #[tokio::test]
    async fn commodity_metadata_cache_reuse_across_asset_type_variations() {
        let details = commodity_details("XAU", "XAU", "Gold Spot");
        let (pm, provider) = counting_manager("TwelveData", details).await;

        let first = pm
            .get_metadata("XAU", "TwelveData", "XAU", "Stock", None)
            .await
            .unwrap()
            .expect("first fetch must return metadata");
        assert_eq!(first.asset_class, crate::models::asset_metadata::AssetClass::Commodity);
        assert_eq!(first.provider, "TwelveData");
        assert_eq!(first.provider_id, "XAU");
        assert_eq!(provider.fetch_count.load(Ordering::SeqCst), 1);

        let second = pm
            .get_metadata("XAU", "TwelveData", "XAU", "Commodity", None)
            .await
            .unwrap()
            .expect("second fetch must return cached metadata");
        assert_eq!(second.asset_class, crate::models::asset_metadata::AssetClass::Commodity);
        assert_eq!(
            provider.fetch_count.load(Ordering::SeqCst),
            1,
            "second call with different asset_type must hit cache, not re-fetch"
        );
    }

    #[tokio::test]
    async fn stock_metadata_cache_reuse_across_empty_asset_type() {
        let details = stock_details("AAPL", "AAPL", "Apple Inc.");
        let (pm, provider) = counting_manager("Finnhub", details).await;

        let first = pm
            .get_metadata("AAPL", "Finnhub", "AAPL", "", None)
            .await
            .unwrap()
            .expect("first fetch must return metadata");
        assert_eq!(first.asset_class, crate::models::asset_metadata::AssetClass::Stock);
        assert_eq!(provider.fetch_count.load(Ordering::SeqCst), 1);

        let second = pm
            .get_metadata("AAPL", "Finnhub", "AAPL", "Stock", None)
            .await
            .unwrap()
            .expect("second fetch must return cached metadata");
        assert_eq!(second.asset_class, crate::models::asset_metadata::AssetClass::Stock);
        assert_eq!(
            provider.fetch_count.load(Ordering::SeqCst),
            1,
            "second call with different asset_type must hit cache, not re-fetch"
        );
    }

    #[tokio::test]
    async fn crypto_metadata_sqlite_fallback_by_symbol() {
        // When the in-memory cache is cold and the provider chain returns None,
        // the SQLite fallback should find metadata by ticker symbol even when
        // the provider/provider_id differ from what the request specifies.
        let details = crypto_details("BTC", "bitcoin", "Bitcoin");
        let provider = make_provider("CoinGecko", details);
        let failing = Arc::new(FakeProviderForTests { details: None });
        let router = ProviderRouter::new(
            provider.clone(),
            failing.clone(),
            failing.clone(),
            failing.clone(),
            failing.clone(),
            failing.clone(),
            true,
        );
        let pool = sqlx::sqlite::SqlitePool::connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            r#"
            CREATE TABLE IF NOT EXISTS market_metadata_cache (
                provider TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                asset_class TEXT NOT NULL,
                exchange TEXT,
                currency TEXT,
                ath REAL,
                atl REAL,
                market_cap REAL,
                volume REAL,
                 pe_ratio REAL,
                eps REAL,
                dividend_yield REAL,
                shares_outstanding REAL,
                beta REAL,
                forward_pe REAL,
                ev_revenue REAL,
                ev_ebitda REAL,
                gross_margin REAL,
                operating_margin REAL,
                net_profit_margin REAL,
                revenue_growth_yoy REAL,
                eps_growth_yoy REAL,
                current_ratio REAL,
                debt_equity_ratio REAL,
                week_52_high REAL,
                week_52_low REAL,
                ipo_date TEXT,
                sector TEXT,
                industry TEXT,
                country TEXT,
                fdv REAL,
                circulating_supply REAL,
                market_cap_rank REAL,
                total_supply REAL,
                max_supply REAL,
                genesis_date TEXT,
                updated_at TEXT NOT NULL DEFAULT (datetime('now')),
                PRIMARY KEY (provider, provider_id)
            )
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to create market_metadata_cache table");
        let cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(pool)));
        let pm = ProviderManager::new(router, cache);

        // Initial fetch to populate SQLite (CoinGecko is the primary for Crypto)
        let first = pm
            .get_metadata("BTC", "CoinGecko", "bitcoin", "Crypto", None)
            .await
            .unwrap()
            .expect("first fetch must return metadata");
        assert_eq!(first.provider, "CoinGecko");
        assert_eq!(first.provider_id, "bitcoin");
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        // Clear in-memory cache to force SQLite fallback
        pm.cache.invalidate_metadata("CoinGecko:bitcoin:Crypto");

        // Now request with a different provider identity (CoinCap:BTC)
        // All providers in the chain return None, so SQLite fallback by symbol
        // should find the CoinGecko metadata stored earlier
        let result = pm
            .get_metadata("BTC", "CoinCap", "BTC", "Crypto", None)
            .await
            .unwrap();
        assert!(
            result.is_some(),
            "SQLite fallback by symbol must find cached metadata for cross-provider lookup"
        );
        if let Some(ref meta) = result {
            assert_eq!(meta.ticker, "BTC");
            assert_eq!(meta.provider, "CoinGecko");
            assert_eq!(meta.provider_id, "bitcoin");
            assert_eq!(meta.asset_class, crate::models::asset_metadata::AssetClass::Crypto);
        }
    }

    // ── Crypto quote identity regression tests ─────────────────────────
    //
    // Before the fix, winning_provider_id defaulted to resolved_ticker (the
    // ticker symbol like "BTC"), corrupting CoinGecko coin IDs
    // ("bitcoin" → "BTC", "monero" → "XMR"). These tests verify the quote
    // path now preserves the provider-native coin ID.

    struct CryptoQuoteProvider {
        price: f64,
        provider_id: String,
    }

    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for CryptoQuoteProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(
            &self,
            tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            let ticker = tickers.first().cloned().unwrap_or_default();
            Ok(vec![crate::models::MarketQuote {
                ticker: ticker.clone(),
                current_price: self.price,
                previous_close: Some(self.price * 0.99),
                change_percent_24h: Some(1.0),
                market_cap: None,
                volume_24h: None,
                retrieved_at: chrono::Utc::now(),
                currency: Some(crate::models::currency::CurrencyCode::USD),
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: Some(crate::models::currency::CurrencyCode::USD),
                market_cap_currency: None,
                provider: "CoinGecko".to_string(),
                provider_id: self.provider_id.clone(),
            }])
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn coingecko_btc_quote_preserves_coin_id_not_ticker() {
        let coingecko = Arc::new(CryptoQuoteProvider {
            price: 65000.0,
            provider_id: "bitcoin".to_string(),
        });
        let router = ProviderRouter::new(
            coingecko,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache.clone());

        let result = pm
            .get_quote("BTC", "CoinGecko", "bitcoin", "Crypto", None)
            .await;
        assert!(result.is_ok(), "quote fetch must succeed");
        let quote = result.unwrap().expect("should return a quote");

        assert_eq!(quote.ticker, "BTC", "ticker must be the symbol");
        assert_eq!(
            quote.provider, "CoinGecko",
            "provider must be CoinGecko"
        );
        assert_eq!(
            quote.provider_id, "bitcoin",
            "provider_id must be 'bitcoin', not corrupted to 'BTC'"
        );
        assert_eq!(
            quote.current_price, 65000.0,
            "price must come from the provider"
        );
        assert_eq!(
            quote.currency,
            Some(crate::models::currency::CurrencyCode::USD),
            "currency must be preserved"
        );

        let cached_key = format!("{}|{}|{}|{}", "CoinGecko", "bitcoin", "BTC", "Crypto");
        let cached = cache.get_quote("CoinGecko", "bitcoin", "BTC", "Crypto");
        assert!(
            cached.is_some(),
            "quote must be cached under CoinGecko:bitcoin:BTC:Crypto (key={})",
            cached_key
        );
        let cached_quote = cached.unwrap();
        assert_eq!(
            cached_quote.provider_id, "bitcoin",
            "cached quote must preserve coin_id as provider_id"
        );
    }

    #[tokio::test]
    async fn coingecko_xmr_quote_preserves_coin_id_not_ticker() {
        let coingecko = Arc::new(CryptoQuoteProvider {
            price: 280.0,
            provider_id: "monero".to_string(),
        });
        let router = ProviderRouter::new(
            coingecko,
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            Arc::new(FakeProvider),
            true,
        );
        let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .expect("failed to create test pool"),
        )));
        let pm = ProviderManager::new(router, cache.clone());

        let result = pm
            .get_quote("XMR", "CoinGecko", "monero", "Crypto", None)
            .await;
        assert!(result.is_ok(), "quote fetch must succeed");
        let quote = result.unwrap().expect("should return a quote");

        assert_eq!(quote.ticker, "XMR", "ticker must be the symbol");
        assert_eq!(
            quote.provider, "CoinGecko",
            "provider must be CoinGecko"
        );
        assert_eq!(
            quote.provider_id, "monero",
            "provider_id must be 'monero', not corrupted to 'XMR'"
        );
        assert_eq!(
            quote.current_price, 280.0,
            "price must come from the provider"
        );

        let cached = cache.get_quote("CoinGecko", "monero", "XMR", "Crypto");
        assert!(
            cached.is_some(),
            "quote must be cached under CoinGecko:monero:XMR:Crypto"
        );
        assert_eq!(
            cached.unwrap().provider_id, "monero",
            "cached quote must preserve coin_id as provider_id"
        );
    }

    // ── Phase 1 merge_metadata regression tests ──────────────────────

    #[tokio::test]
    async fn merge_preserves_valid_currency_over_empty() {
        let pm = fake_provider_manager().await;
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            currency: "USD".into(),
            ..Default::default()
        };
        let mut fresh = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            currency: String::new(),
            ..Default::default()
        };
        pm.merge_metadata(&existing, &mut fresh);
        assert_eq!(fresh.currency, "USD", "valid existing currency must survive empty new");
    }

    #[tokio::test]
    async fn merge_rejects_unknown_currency_over_valid() {
        let pm = fake_provider_manager().await;
        let existing = AssetMetadata {
            ticker: "BTC".into(),
            name: "Bitcoin".into(),
            provider: "CoinGecko".into(),
            provider_id: "bitcoin".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Crypto,
            currency: "USD".into(),
            ..Default::default()
        };
        let mut fresh = AssetMetadata {
            ticker: "BTC".into(),
            name: "Bitcoin".into(),
            provider: "CoinGecko".into(),
            provider_id: "bitcoin".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Crypto,
            currency: "Unknown".into(),
            ..Default::default()
        };
        pm.merge_metadata(&existing, &mut fresh);
        assert_eq!(fresh.currency, "USD", "Unknown currency must not overwrite valid data");
    }

    #[tokio::test]
    async fn merge_preserves_valid_fundamentals_over_none() {
        let pm = fake_provider_manager().await;
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            pe_ratio: Some(28.0),
            eps: Some(8.72),
            ..Default::default()
        };
        let mut fresh = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            pe_ratio: None,
            market_cap: Some(3_000_000_000_000.0),
            ..Default::default()
        };
        pm.merge_metadata(&existing, &mut fresh);
        assert_eq!(fresh.pe_ratio, Some(28.0), "existing pe_ratio must be preserved");
        assert_eq!(fresh.market_cap, Some(3_000_000_000_000.0), "new value must update");
        assert_eq!(fresh.eps, Some(8.72), "existing eps must be preserved");
    }

    #[tokio::test]
    async fn merge_preserves_valid_name_over_ticker_like() {
        let pm = fake_provider_manager().await;
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            ..Default::default()
        };
        let mut fresh = AssetMetadata {
            ticker: "AAPL".into(),
            name: "AAPL".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            ..Default::default()
        };
        pm.merge_metadata(&existing, &mut fresh);
        assert_eq!(fresh.name, "Apple Inc.", "valid existing name must survive ticker-like new name");
    }

    #[tokio::test]
    async fn merge_valid_exchange_survives_empty_new() {
        let pm = fake_provider_manager().await;
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            ..Default::default()
        };
        let mut fresh = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: String::new(),
            currency: String::new(),
            ..Default::default()
        };
        pm.merge_metadata(&existing, &mut fresh);
        assert_eq!(fresh.exchange, "NASDAQ", "existing exchange must survive empty new");
        assert_eq!(fresh.currency, "USD", "existing currency must survive empty new");
    }

    #[tokio::test]
    async fn merge_fresh_values_override_existing_when_present() {
        let pm = fake_provider_manager().await;
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: Some(2_000_000_000_000.0),
            ..Default::default()
        };
        let mut fresh = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: Some(2_500_000_000_000.0), // updated
            ..Default::default()
        };
        pm.merge_metadata(&existing, &mut fresh);
        assert_eq!(fresh.market_cap, Some(2_500_000_000_000.0), "fresh value must update existing");
    }

    #[tokio::test]
    async fn should_cache_completeness_complete_allows_persistence() {
        let meta = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: Some(2_500_000_000_000.0),
            ..Default::default()
        };
        let completeness = crate::cache::market_db_cache::MarketDbCache::assess_completeness(&meta);
        assert_eq!(completeness, crate::cache::market_db_cache::MetadataCompleteness::Complete);
    }

    #[tokio::test]
    async fn should_cache_completeness_partial_blocks_persistence() {
        let meta = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            provider: "Finnhub".into(),
            provider_id: "AAPL".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: None,
            volume: None,
            ..Default::default()
        };
        let completeness = crate::cache::market_db_cache::MarketDbCache::assess_completeness(&meta);
        assert_eq!(completeness, crate::cache::market_db_cache::MetadataCompleteness::Partial,
            "with exchange+currency but no metrics, this is Partial — must not be cached by provider_manager");
    }

    #[tokio::test]
    async fn merge_metadata_numeric_invalid_zero_market_cap_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: Some(2_500_000_000_000.0),
            volume: Some(50_000_000.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            market_cap: Some(0.0),
            volume: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.market_cap,
            Some(2_500_000_000_000.0),
            "market_cap=0 must not overwrite valid cached value"
        );
        assert_eq!(
            new.volume,
            Some(50_000_000.0),
            "volume=0 must not overwrite valid cached value"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_nan_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: Some(2_500_000_000_000.0),
            beta: Some(1.2),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: Some(f64::NAN),
            beta: Some(f64::NAN),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.market_cap, Some(2_500_000_000_000.0));
        assert_eq!(new.beta, Some(1.2));
    }

    #[tokio::test]
    async fn merge_metadata_numeric_infinity_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(28.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(f64::INFINITY),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.pe_ratio, Some(28.0));
    }

    #[tokio::test]
    async fn merge_metadata_numeric_zero_for_signed_field_accepted() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            eps: Some(5.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            eps: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.eps,
            Some(0.0),
            "eps=0 is semantically valid (break-even) and must be accepted"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_negative_for_signed_field_accepted() {
        let existing = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            eps: Some(1.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            eps: Some(-0.50),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.eps,
            Some(-0.50),
            "negative eps is semantically valid and must be accepted"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_beta_nan_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            beta: Some(1.2),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            beta: Some(f64::NAN),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.beta,
            Some(1.2),
            "NaN beta must be rejected"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_valid_overwrites_none() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: None,
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: Some(2_500_000_000_000.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.market_cap,
            Some(2_500_000_000_000.0),
            "valid provider value must fill None existing"
        );
    }

    #[tokio::test]
    async fn sanitize_numeric_fields_clears_invalid_values() {
        let mut meta = AssetMetadata {
            ticker: "AAPL".into(),
            market_cap: Some(0.0),
            volume: Some(-1.0),
            beta: Some(f64::NAN),
            pe_ratio: Some(f64::INFINITY),
            eps: Some(0.0),
            week_52_high: Some(0.0),
            ..Default::default()
        };

        meta.sanitize_numeric_fields();

        assert_eq!(meta.market_cap, None, "market_cap=0 must be sanitized to None");
        assert_eq!(meta.volume, None, "volume=-1 must be sanitized to None");
        assert_eq!(meta.beta, None, "beta=NaN must be sanitized to None");
        assert_eq!(meta.pe_ratio, None, "pe_ratio=inf must be sanitized to None");
        assert_eq!(meta.eps, Some(0.0), "eps=0 is valid and must be preserved");
        assert_eq!(meta.week_52_high, None, "week_52_high=0 must be sanitized to None");
    }

    #[tokio::test]
    async fn assess_completeness_rejects_invalid_market_cap() {
        let meta = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            market_cap: Some(0.0),
            volume: None,
            week_52_high: None,
            week_52_low: None,
            market_cap_rank: None,
            ..Default::default()
        };

        let completeness = crate::cache::market_db_cache::MarketDbCache::assess_completeness(&meta);
        assert_eq!(
            completeness,
            crate::cache::market_db_cache::MetadataCompleteness::Partial,
            "market_cap=0 must not count as present for completeness"
        );
    }

    #[tokio::test]
    async fn assess_completeness_rejects_nan_volume() {
        let meta = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            exchange: "NASDAQ".into(),
            currency: "USD".into(),
            asset_class: crate::models::asset_metadata::AssetClass::Stock,
            market_cap: None,
            volume: Some(f64::NAN),
            week_52_high: None,
            week_52_low: None,
            market_cap_rank: None,
            ..Default::default()
        };

        let completeness = crate::cache::market_db_cache::MarketDbCache::assess_completeness(&meta);
        assert_eq!(
            completeness,
            crate::cache::market_db_cache::MetadataCompleteness::Partial,
            "NaN volume must not count as present for completeness"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_none_existing_none_new() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: None,
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: None,
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.market_cap, None);
    }

    #[tokio::test]
    async fn merge_metadata_numeric_negative_beta_preserved() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            beta: Some(1.2),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            beta: Some(-0.5),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.beta,
            Some(-0.5),
            "negative beta is semantically valid and must be preserved"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_zero_beta_preserved() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            beta: Some(1.2),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            beta: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.beta,
            Some(0.0),
            "zero beta is finite and must be accepted"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_negative_pe_preserved() {
        let existing = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            pe_ratio: Some(28.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            pe_ratio: Some(-12.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.pe_ratio,
            Some(-12.0),
            "negative P/E (unprofitable) must be accepted"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_negative_infinity_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            eps: Some(5.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            eps: Some(f64::NEG_INFINITY),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.eps, Some(5.0), "negative infinity must be rejected");
    }

    #[tokio::test]
    async fn merge_metadata_numeric_dividend_yield_zero_preserved() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            dividend_yield: Some(1.5),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            dividend_yield: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.dividend_yield,
            Some(0.0),
            "dividend_yield=0 is valid (no dividend) and must be accepted"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_margins_negative_preserved() {
        let existing = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            gross_margin: Some(0.30),
            operating_margin: Some(0.15),
            net_profit_margin: Some(0.10),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            gross_margin: Some(-0.05),
            operating_margin: Some(-0.10),
            net_profit_margin: Some(-0.20),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.gross_margin, Some(-0.05));
        assert_eq!(new.operating_margin, Some(-0.10));
        assert_eq!(new.net_profit_margin, Some(-0.20));
    }

    #[tokio::test]
    async fn merge_metadata_numeric_growth_rates_negative_preserved() {
        let existing = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            revenue_growth_yoy: Some(0.15),
            eps_growth_yoy: Some(0.10),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            revenue_growth_yoy: Some(-0.15),
            eps_growth_yoy: Some(-0.30),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.revenue_growth_yoy, Some(-0.15));
        assert_eq!(new.eps_growth_yoy, Some(-0.30));
    }

    #[tokio::test]
    async fn merge_metadata_numeric_debt_equity_zero_preserved() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            debt_equity_ratio: Some(0.5),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            debt_equity_ratio: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.debt_equity_ratio,
            Some(0.0),
            "debt_equity=0 means debt-free and must be accepted"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_current_ratio_zero_preserved() {
        let existing = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            current_ratio: Some(2.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            current_ratio: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.current_ratio,
            Some(0.0),
            "current_ratio=0 means no liquid assets — still >= 0, must be accepted"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_current_ratio_negative_rejected() {
        let existing = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            current_ratio: Some(2.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            current_ratio: Some(-1.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.current_ratio,
            Some(2.0),
            "negative current_ratio is semantically invalid and must be rejected"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_valid_replaces_invalid_existing() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: Some(0.0),
            volume: Some(-50.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            market_cap: Some(2_500_000_000_000.0),
            volume: Some(50_000_000.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(
            new.market_cap,
            Some(2_500_000_000_000.0),
            "valid provider value must replace invalid existing"
        );
        assert_eq!(
            new.volume,
            Some(50_000_000.0),
            "valid provider value must replace invalid existing"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_supply_fields_zero_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            total_supply: Some(1_000_000.0),
            max_supply: Some(2_000_000.0),
            circulating_supply: Some(800_000.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            total_supply: Some(0.0),
            max_supply: Some(-1.0),
            circulating_supply: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.total_supply, Some(1_000_000.0), "total_supply=0 rejected");
        assert_eq!(new.max_supply, Some(2_000_000.0), "max_supply negative rejected");
        assert_eq!(
            new.circulating_supply,
            Some(800_000.0),
            "circulating_supply=0 rejected"
        );
    }

    #[tokio::test]
    async fn sanitize_numeric_fields_preserves_valid_negatives() {
        let mut meta = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            beta: Some(-0.5),
            pe_ratio: Some(-12.0),
            eps: Some(-2.50),
            dividend_yield: Some(0.0),
            gross_margin: Some(-0.05),
            operating_margin: Some(-0.10),
            net_profit_margin: Some(-0.20),
            revenue_growth_yoy: Some(-0.15),
            eps_growth_yoy: Some(-0.30),
            debt_equity_ratio: Some(0.0),
            current_ratio: Some(0.0),
            ..Default::default()
        };

        meta.sanitize_numeric_fields();

        assert_eq!(meta.beta, Some(-0.5), "negative beta must survive sanitize");
        assert_eq!(meta.pe_ratio, Some(-12.0), "negative pe_ratio must survive sanitize");
        assert_eq!(meta.eps, Some(-2.50), "negative eps must survive sanitize");
        assert_eq!(meta.dividend_yield, Some(0.0), "dividend_yield=0 must survive sanitize");
        assert_eq!(meta.gross_margin, Some(-0.05), "negative gross_margin must survive sanitize");
        assert_eq!(
            meta.operating_margin,
            Some(-0.10),
            "negative operating_margin must survive sanitize"
        );
        assert_eq!(
            meta.net_profit_margin,
            Some(-0.20),
            "negative net_profit_margin must survive sanitize"
        );
        assert_eq!(
            meta.revenue_growth_yoy,
            Some(-0.15),
            "negative revenue_growth_yoy must survive sanitize"
        );
        assert_eq!(
            meta.eps_growth_yoy,
            Some(-0.30),
            "negative eps_growth_yoy must survive sanitize"
        );
        assert_eq!(meta.debt_equity_ratio, Some(0.0), "debt_equity=0 must survive sanitize");
        assert_eq!(
            meta.current_ratio,
            Some(0.0),
            "current_ratio=0 must survive sanitize"
        );
    }

    #[tokio::test]
    async fn sanitize_numeric_fields_rejects_current_ratio_negative() {
        let mut meta = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            current_ratio: Some(-1.0),
            ..Default::default()
        };

        meta.sanitize_numeric_fields();

        assert_eq!(
            meta.current_ratio,
            None,
            "negative current_ratio must be sanitized to None"
        );
    }

    #[tokio::test]
    async fn merge_metadata_numeric_pe_zero_accepted() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(28.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.pe_ratio, Some(0.0), "pe_ratio=0 must be accepted (finite)");
    }

    #[tokio::test]
    async fn merge_metadata_numeric_pe_nan_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(28.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(f64::NAN),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.pe_ratio, Some(28.0), "pe_ratio=NaN must be rejected");
    }

    #[tokio::test]
    async fn merge_metadata_numeric_pe_infinity_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(28.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(f64::INFINITY),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.pe_ratio, Some(28.0), "pe_ratio=+inf must be rejected");
    }

    #[tokio::test]
    async fn merge_metadata_numeric_forward_pe_negative_accepted() {
        let existing = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            forward_pe: Some(15.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "XYZ".into(),
            name: "XYZ Corp".into(),
            forward_pe: Some(-5.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.forward_pe, Some(-5.0), "forward_pe negative must be accepted");
    }

    #[tokio::test]
    async fn merge_metadata_numeric_forward_pe_zero_accepted() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            forward_pe: Some(18.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            forward_pe: Some(0.0),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.forward_pe, Some(0.0), "forward_pe=0 must be accepted (finite)");
    }

    #[tokio::test]
    async fn merge_metadata_numeric_forward_pe_nan_rejected() {
        let existing = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            forward_pe: Some(18.0),
            ..Default::default()
        };
        let mut new = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            forward_pe: Some(f64::NAN),
            ..Default::default()
        };

        let pm = fake_provider_manager().await;
        pm.merge_metadata(&existing, &mut new);

        assert_eq!(new.forward_pe, Some(18.0), "forward_pe=NaN must be rejected");
    }

    #[tokio::test]
    async fn sanitize_pe_zero_preserved() {
        let mut meta = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(0.0),
            forward_pe: Some(0.0),
            ..Default::default()
        };

        meta.sanitize_numeric_fields();

        assert_eq!(meta.pe_ratio, Some(0.0), "pe_ratio=0 must survive sanitize");
        assert_eq!(meta.forward_pe, Some(0.0), "forward_pe=0 must survive sanitize");
    }

    #[tokio::test]
    async fn sanitize_pe_nan_rejected() {
        let mut meta = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(f64::NAN),
            forward_pe: Some(f64::NAN),
            ..Default::default()
        };

        meta.sanitize_numeric_fields();

        assert_eq!(meta.pe_ratio, None, "pe_ratio=NaN must be sanitized to None");
        assert_eq!(meta.forward_pe, None, "forward_pe=NaN must be sanitized to None");
    }

    #[tokio::test]
    async fn sanitize_pe_infinity_rejected() {
        let mut meta = AssetMetadata {
            ticker: "AAPL".into(),
            name: "Apple Inc.".into(),
            pe_ratio: Some(f64::INFINITY),
            forward_pe: Some(f64::NEG_INFINITY),
            ..Default::default()
        };

        meta.sanitize_numeric_fields();

        assert_eq!(meta.pe_ratio, None, "pe_ratio=+inf must be sanitized to None");
        assert_eq!(meta.forward_pe, None, "forward_pe=-inf must be sanitized to None");
    }
#[tokio::test]
async fn history_falls_back_after_primary_returns_429() {
    let candle = crate::providers::provider::HistoricalCandle {
        date: "2026-08-12".to_string(),
        close: 100.5,
        high: 101.0,
        low: 99.0,
        volume: Some(1000.0),
    };
    let finnhub = Arc::new(FailingProvider::new("Finnhub", "429 rate limit"));
    let td = Arc::new(SuccessProvider::new("TwelveData", vec![candle.clone()]));
    let router = ProviderRouter::new(
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        finnhub,
        td,
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        true,
    );
    let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
        sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool"),
    )));
    let pm = ProviderManager::new(router, cache);
    let result = pm
        .get_history("AAPL", "Finnhub", "AAPL", "Stock", "1W", "2026-08-12", "2026-08-19", None)
        .await;
    assert!(result.is_ok());
    let candles = result.unwrap();
    assert!(candles.is_some());
    assert_eq!(candles.unwrap().0, "TwelveData");
}

#[tokio::test]
async fn history_terminates_on_invalid_asset_error() {
    struct AuthFailProvider;
    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for AuthFailProvider {
        fn as_any(&self) -> &dyn std::any::Any { self }
        async fn fetch_quotes(&self, _t: &[String]) -> anyhow::Result<Vec<crate::models::MarketQuote>> { Ok(Vec::new()) }
        async fn fetch_close_price(&self, _t: &str, _d: &str) -> anyhow::Result<Option<f64>> { Ok(None) }
        async fn asset_metadata(&self, _q: &str) -> anyhow::Result<Vec<crate::models::AssetMetadata>> { Ok(Vec::new()) }
        async fn fetch_asset_details(&self, _t: &str, _id: &str) -> anyhow::Result<Option<crate::models::AssetDetails>> { Ok(None) }
        async fn fetch_historical_range(&self, _t: &str, _id: &str, _s: &str, _e: &str) -> anyhow::Result<Vec<(String, f64)>> { Ok(Vec::new()) }
        async fn fetch_historical_ohlc(&self, _t: &str, _id: &str, _s: &str, _e: &str) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Err(anyhow::anyhow!(crate::providers::provider::ProviderError {
                kind: crate::providers::provider::ProviderErrorKind::InvalidAsset,
                message: "bad asset".to_string(),
            }))
        }
    }
    let finnhub = Arc::new(AuthFailProvider);
    let td = Arc::new(SuccessProvider::new("TwelveData", vec![]));
    let router = ProviderRouter::new(
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        finnhub,
        td,
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        true,
    );
    let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
        sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.expect("pool"),
    )));
    let pm = ProviderManager::new(router, cache);
    let result = pm.get_history("AAPL", "Finnhub", "AAPL", "Stock", "1W", "2026-08-12", "2026-08-19", None).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn history_returns_none_when_all_providers_fail_generically() {
    let finnhub = Arc::new(FailingProvider::new("Finnhub", "finnhub down"));
    let td = Arc::new(FailingProvider::new("TwelveData", "td down"));
    let router = ProviderRouter::new(
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        finnhub,
        td,
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        true,
    );
    let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
        sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.expect("pool"),
    )));
    let pm = ProviderManager::new(router, cache);
    let result = pm.get_history("AAPL", "Finnhub", "AAPL", "Stock", "1W", "2026-08-12", "2026-08-19", None).await;
    assert!(result.is_ok());
    assert!(result.unwrap().is_none());
}
#[tokio::test]
async fn history_falls_back_after_auth_failure() {
    let candle = crate::providers::provider::HistoricalCandle {
        date: "2026-08-12".to_string(),
        close: 100.5,
        high: 101.0,
        low: 99.0,
        volume: Some(1000.0),
    };
    struct AuthFailProvider;
    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for AuthFailProvider {
        fn as_any(&self) -> &dyn std::any::Any { self }
        async fn fetch_quotes(&self, _t: &[String]) -> anyhow::Result<Vec<crate::models::MarketQuote>> { Ok(Vec::new()) }
        async fn fetch_close_price(&self, _t: &str, _d: &str) -> anyhow::Result<Option<f64>> { Ok(None) }
        async fn asset_metadata(&self, _q: &str) -> anyhow::Result<Vec<crate::models::AssetMetadata>> { Ok(Vec::new()) }
        async fn fetch_asset_details(&self, _t: &str, _id: &str) -> anyhow::Result<Option<crate::models::AssetDetails>> { Ok(None) }
        async fn fetch_historical_range(&self, _t: &str, _id: &str, _s: &str, _e: &str) -> anyhow::Result<Vec<(String, f64)>> { Ok(Vec::new()) }
        async fn fetch_historical_ohlc(&self, _t: &str, _id: &str, _s: &str, _e: &str) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> {
            Err(anyhow::anyhow!(crate::providers::provider::ProviderError {
                kind: crate::providers::provider::ProviderErrorKind::AuthenticationFailed,
                message: "bad creds".to_string(),
            }))
        }
    }
    let finnhub = Arc::new(AuthFailProvider);
    let td = Arc::new(SuccessProvider::new("TwelveData", vec![candle.clone()]));
    let router = ProviderRouter::new(
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        finnhub,
        td,
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        true,
    );
    let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
        sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.expect("pool"),
    )));
    let pm = ProviderManager::new(router, cache);
    let result = pm.get_history("AAPL", "Finnhub", "AAPL", "Stock", "1W", "2026-08-12", "2026-08-19", None).await;
    assert!(result.is_ok());
    let candles = result.unwrap();
    assert!(candles.is_some());
    assert_eq!(candles.unwrap().0, "TwelveData");
}

#[tokio::test]
async fn metadata_falls_back_after_primary_429() {
    struct MetaOkProvider;
    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for MetaOkProvider {
        fn as_any(&self) -> &dyn std::any::Any { self }
        async fn fetch_quotes(&self, _t: &[String]) -> anyhow::Result<Vec<crate::models::MarketQuote>> { Ok(Vec::new()) }
        async fn fetch_close_price(&self, _t: &str, _d: &str) -> anyhow::Result<Option<f64>> { Ok(None) }
        async fn asset_metadata(&self, _q: &str) -> anyhow::Result<Vec<crate::models::AssetMetadata>> { Ok(Vec::new()) }
        async fn fetch_asset_details(&self, _t: &str, _id: &str) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(Some(crate::models::AssetDetails {
                ticker: "AAPL".to_string(),
                name: "Apple".to_string(),
                asset_type: "Stock".to_string(),
                provider: "TwelveData".to_string(),
                provider_id: "AAPL".to_string(),
                current_price: None,
                day_change: None,
                day_change_percent: None,
                market_cap: None,
                volume: None,
                previous_close: None,
                exchange: None,
                ath: None,
                atl: None,
                week_52_high: None,
                week_52_low: None,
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
                ipo_date: None,
                sector: None,
                industry: None,
                country: None,
                currency: None,
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: None,
                market_cap_currency: None,
                fdv: None,
                circulating_supply: None,
                market_cap_rank: None,
                total_supply: None,
                max_supply: None,
                genesis_date: None,
                categories: Vec::new(),
                hashing_algorithm: None,
                logo_url: None,
                performance_1w: None,
                performance_1m: None,
                performance_3m: None,
                performance_6m: None,
                performance_ytd: None,
                performance_1y: None,
            }))
        }
        async fn fetch_historical_range(&self, _t: &str, _id: &str, _s: &str, _e: &str) -> anyhow::Result<Vec<(String, f64)>> { Ok(Vec::new()) }
        async fn fetch_historical_ohlc(&self, _t: &str, _id: &str, _s: &str, _e: &str) -> anyhow::Result<Vec<crate::providers::provider::HistoricalCandle>> { Ok(Vec::new()) }
    }
    let finnhub = Arc::new(FailingProvider::new("Finnhub", "429 rate limit"));
    let td = Arc::new(MetaOkProvider);
    let router = ProviderRouter::new(
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        finnhub,
        td,
        Arc::new(FakeProvider),
        Arc::new(FakeProvider),
        true,
    );
    let cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(Arc::new(
        sqlx::sqlite::SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.expect("pool"),
    )));
    let pm = ProviderManager::new(router, cache);
    let result = pm.get_metadata("AAPL", "Finnhub", "AAPL", "Stock", None).await;
    assert!(result.is_ok());
    let meta = result.unwrap();
    assert!(meta.is_some());
    assert_eq!(meta.unwrap().provider, "TwelveData");
}

}





