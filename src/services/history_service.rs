use std::sync::Arc;

use crate::cache::market_db_cache::MarketDbCache;
use crate::cache::traits::MetadataCacheStore;
use crate::database::repositories::candle_repo::{CandleRepository, SqliteCandleRepository};
use crate::models::{
    asset_identity::AssetIdentity,
    asset_price_history::{HistoricalCandle, PriceHistory},
};
use crate::services::provider_manager::ProviderManager;

#[derive(Clone)]
pub struct HistoryService {
    cloud_cache: Arc<MarketDbCache>,
    candle_repo: Option<Arc<SqliteCandleRepository>>,
    provider_manager: Option<ProviderManager>,
}

impl HistoryService {
    pub fn new(
        cloud_cache: Arc<MarketDbCache>,
        candle_repo: Option<Arc<SqliteCandleRepository>>,
        provider_manager: Option<ProviderManager>,
    ) -> Self {
        Self {
            cloud_cache,
            candle_repo,
            provider_manager,
        }
    }

    pub async fn find_candles(
        &self,
        asset_id: i64,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Option<Vec<crate::database::repositories::candle_repo::Candle>>> {
        match &self.candle_repo {
            Some(repo) => repo.find_range(asset_id, start, end).await.map(Some),
            None => Ok(None),
        }
    }

    pub async fn upsert_candles(
        &self,
        candles: &[crate::database::repositories::candle_repo::Candle],
    ) -> anyhow::Result<()> {
        if let Some(repo) = &self.candle_repo {
            repo.upsert_batch(candles).await?;
        }
        Ok(())
    }

    /// Get historical candles for an asset identity over a date range.
    ///
    /// This is the single entry point for OHLC history. Callers should not
    /// know which cache or provider is used, or how candles are converted.
    pub async fn get_history(
        &self,
        identity: &AssetIdentity,
        range: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Option<PriceHistory>> {
        let rid = crate::trace::request_id();

        let (source_currency, source_unit) = <MarketDbCache as MetadataCacheStore>::get_metadata(
            &self.cloud_cache,
            &identity.symbol,
            &identity.provider,
            &identity.provider_id,
            &identity.asset_type,
        )
        .await
        .map(|meta| {
            let exchange = if meta.exchange.is_empty() {
                None
            } else {
                Some(meta.exchange)
            };
            let currency = exchange
                .as_ref()
                .and_then(|e| crate::services::exchange_norm::normalize_currency(e.as_str(), None));
            let unit = crate::services::exchange_norm::money_unit_for_provider_exchange(
                &identity.provider,
                exchange.as_deref().unwrap_or(""),
            );
            (currency, unit)
        })
        .unwrap_or((None, crate::models::money_value::MoneyUnit::Standard));

        eprintln!(
            "[RID={}] [history-read] HistoryService::get_history ENTER",
            rid
        );
        eprintln!(
            "[RID={}] [history-read] symbol={} provider={} provider_id={} asset_type={} range={} to {}",
            rid,
            identity.symbol,
            identity.provider,
            identity.provider_id,
            identity.asset_type,
            start,
            end
        );
        let t0 = std::time::Instant::now();

        let (effective_start, effective_end, log_prefix) = if range == "1D" {
            let now = chrono::Utc::now();
            let start_dt = now.date_naive().and_hms_opt(0, 0, 0).unwrap();
            let actual_start = start_dt.format("%Y-%m-%d").to_string();
            let actual_end = now.format("%Y-%m-%d").to_string();
            eprintln!(
                "[history] 1D adjusted start={} end={} provider={} ticker={}",
                actual_start, actual_end, identity.provider, identity.symbol
            );
            (actual_start, actual_end, "1D-adjusted")
        } else {
            (start.to_string(), end.to_string(), "normal")
        };

        // Stage 1 — In-memory cache lookup
        eprintln!(
            "[RID={}] [history-read] Stage 1 — CloudCache lookup ({})",
            rid, log_prefix
        );
        let cache_key = format!(
            "{}:{}:{}:{}:{}:{}:{}",
            identity.symbol,
            identity.provider,
            identity.provider_id,
            identity.asset_type,
            range,
            effective_start,
            effective_end
        );
        let provider_candles =
            self.cloud_cache
                .get_history_validated(&cache_key, &effective_start, &effective_end, crate::services::asset_type_norm::is_crypto_asset_type(&identity.asset_type));
        eprintln!(
            "[RID={}] [history-read] cloud_cache result={:?}",
            rid,
            provider_candles.as_ref().map(|v| v.candles.len())
        );

        if let Some(history_result) = provider_candles {
            let candles = &history_result.candles;
            eprintln!("[RID={}] [history-read] cache hit = true", rid);
            eprintln!(
                "[RID={}] [history-read] cached candles = {}",
                rid,
                candles.len()
            );
            let first_date = candles
                .first()
                .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                .unwrap_or("");
            let last_date = candles
                .last()
                .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                .unwrap_or("");
            let coverage =
                MarketDbCache::validate_coverage(candles, &effective_start, &effective_end, !crate::services::asset_type_norm::is_crypto_asset_type(&identity.asset_type));
            eprintln!(
                "[RID={}] [history-cache-coverage] source=cloud requested_start={} requested_end={} cached_start={} cached_end={} coverage={:?}",
                rid, effective_start, effective_end, first_date, last_date, coverage
            );
            match coverage {
                crate::cache::market_db_cache::HistoryCoverage::Full => {
                        let stale_daily_crypto = (range == "1D" || range == "1W")
                            && identity.asset_type == "Crypto"
                            && candles.iter().all(|c| !c.timestamp.contains('T'));
                        if stale_daily_crypto {
                            eprintln!(
                                "[RID={}] [history-cache-decision] action=REFRESH stale daily {} crypto",
                                rid, range
                            );
                        } else {
                        eprintln!("[RID={}] [history-cache-decision] action=RETURN", rid);
                        let result = Ok(Some(PriceHistory {
                            symbol: identity.symbol.clone(),
                            provider: history_result.provider.clone(),
                            provider_id: history_result.provider_id.clone(),
                            candles: history_result.candles,
                            currency: source_currency,
                            unit: source_unit,
                        }));
                        eprintln!("[RID={}] [history-read] Stage 6 — Final return", rid);
                        eprintln!("[RID={}] [history-read] returning history...", rid);
                        eprintln!(
                            "[RID={}] [EXIT] service=HistoryService::get_history elapsed_ms={}",
                            rid,
                            t0.elapsed().as_millis()
                        );
                        return result;
                    }
                }
                crate::cache::market_db_cache::HistoryCoverage::Partial => {
                    eprintln!(
                        "[RID={}] [history-cache-decision] action=FETCH_MISSING (partial coverage)",
                        rid
                    );
                }
                crate::cache::market_db_cache::HistoryCoverage::None => {
                    eprintln!(
                        "[RID={}] [history-cache-decision] action=FULL_REFRESH (no coverage)",
                        rid
                    );
                }
            }
        }

        eprintln!("[RID={}] [history-read] cache hit = false", rid);

        // Stage 2 — SQLite persistent cache lookup
        eprintln!(
            "[RID={}] [history-read] Stage 2 — SQLite lookup ({})",
            rid, log_prefix
        );
        let (sqlite_candles, sqlite_provenance) = match self
            .cloud_cache
            .get_history_from_sqlite_validated(
                &identity.provider,
                &identity.provider_id,
                &identity.symbol,
                &identity.asset_type,
                range,
                &effective_start,
                &effective_end,
            )
            .await
        {
            Ok(Some(history_candles)) => {
                let c = &history_candles.candles;
                let first_date = c
                    .first()
                    .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                    .unwrap_or("");
                let last_date = c
                    .last()
                    .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                    .unwrap_or("");
                let coverage =
                    MarketDbCache::validate_coverage(c, &effective_start, &effective_end, !crate::services::asset_type_norm::is_crypto_asset_type(&identity.asset_type));
                eprintln!(
                    "[RID={}] [history-cache-coverage] source=sqlite requested_start={} requested_end={} cached_start={} cached_end={} coverage={:?}",
                    rid, effective_start, effective_end, first_date, last_date, coverage
                );
                    match coverage {
                        crate::cache::market_db_cache::HistoryCoverage::Full => {
                            if (range == "1W" || range == "1D")
                                && identity.asset_type == "Crypto"
                                && c.iter().all(|c| !c.timestamp.contains('T'))
                            {
                                eprintln!(
                                    "[RID={}] [history-read] SQLite stale daily {} crypto, treating as miss",
                                    rid, range
                                );
                                (Vec::new(), (String::new(), String::new()))
                            } else {
                                (history_candles.candles, (history_candles.provider, history_candles.provider_id))
                            }
                        }
                    crate::cache::market_db_cache::HistoryCoverage::Partial
                    | crate::cache::market_db_cache::HistoryCoverage::None => {
                        eprintln!("[RID={}] [history-read] SQLite partial/miss", rid);
                        (Vec::new(), (String::new(), String::new()))
                    }
                }
            }
            Ok(None) => {
                eprintln!(
                    "[RID={}] [history-cache-coverage] source=sqlite requested_start={} requested_end={} coverage=NONE_OR_PARTIAL",
                    rid, effective_start, effective_end
                );
                eprintln!("[RID={}] [history-read] SQLite partial/miss", rid);
                (Vec::new(), (String::new(), String::new()))
            }
            Err(e) => {
                eprintln!("[RID={}] [history-read] SQLite lookup error: {}", rid, e);
                (Vec::new(), (String::new(), String::new()))
            }
        };
        eprintln!(
            "[RID={}] [history-read] SQLite returned={} candles",
            rid,
            sqlite_candles.len()
        );

        if !sqlite_candles.is_empty() {
            let ttl = MarketDbCache::ttl_for_range(&effective_start, &effective_end);
            let (cache_provider, cache_provider_id) = if sqlite_provenance.0.is_empty() {
                (identity.provider.clone(), identity.provider_id.clone())
            } else {
                sqlite_provenance.clone()
            };
            self.cloud_cache.put_history(
                format!(
                    "{}:{}:{}:{}:{}:{}:{}",
                    identity.symbol,
                    identity.provider,
                    identity.provider_id,
                    identity.asset_type,
                    range,
                    effective_start,
                    effective_end
                ),
                sqlite_candles.clone(),
                ttl,
                &cache_provider,
                &cache_provider_id,
            );
        }

        // Stage 3 — Determine if we need provider fetch (incremental)
        let need_provider_fetch = if sqlite_candles.is_empty() {
            true
        } else {
            let first_cached = sqlite_candles
                .first()
                .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                .unwrap_or("");
            let last_cached = sqlite_candles
                .last()
                .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                .unwrap_or("");
            first_cached > effective_start.as_str() || last_cached < effective_end.as_str()
        };

        if !need_provider_fetch {
            eprintln!(
                "[RID={}] [history-read] SQLite has complete coverage, returning cached data",
                rid
            );
            let (prov, prov_id) = if sqlite_provenance.0.is_empty() {
                (identity.provider.clone(), identity.provider_id.clone())
            } else {
                sqlite_provenance.clone()
            };
            let result = Ok(Some(PriceHistory {
                symbol: identity.symbol.clone(),
                provider: prov,
                provider_id: prov_id,
                candles: sqlite_candles,
                currency: source_currency,
                unit: source_unit,
            }));
            eprintln!(
                "[RID={}] [EXIT] service=HistoryService::get_history elapsed_ms={}",
                rid,
                t0.elapsed().as_millis()
            );
            return result;
        }

        // Stage 4 — Fetch missing portion from provider
        if let Some(pm) = &self.provider_manager {
            eprintln!(
                "[RID={}] [history-read] falling back to provider for missing range",
                rid
            );

            // Determine missing range(s)
            // If SQLite covers the full requested range, no fetch is needed.
            // If SQLite is missing data at the head, tail, or both, fetch the
            // FULL requested range from the provider and merge. This avoids
            // the previous bug where only the tail was fetched, causing
            // wider ranges (1W, 1M, etc.) to return the same cached tail
            // data as narrower ranges (1D).
            let (fetch_start, fetch_end) = if sqlite_candles.is_empty() {
                (effective_start.clone(), effective_end.clone())
            } else {
                let first_cached = sqlite_candles
                    .first()
                    .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                    .unwrap_or(&effective_start);
                let last_cached = sqlite_candles
                    .last()
                    .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                    .unwrap_or(&effective_end);

                if first_cached > effective_start.as_str() || last_cached < effective_end.as_str() {
                    eprintln!(
                        "[RID={}] [history-read] SQLite partial coverage ({} to {}), fetching full range {} to {}",
                        rid, first_cached, last_cached, effective_start, effective_end
                    );
                    (effective_start.clone(), effective_end.clone())
                } else {
                    eprintln!(
                        "[RID={}] [history-read] SQLite has complete coverage, no provider fetch needed",
                        rid
                    );
                    return Ok(Some(PriceHistory {
                        symbol: identity.symbol.clone(),
                        provider: if sqlite_provenance.0.is_empty() {
                            identity.provider.clone()
                        } else {
                            sqlite_provenance.0.clone()
                        },
                        provider_id: if sqlite_provenance.1.is_empty() {
                            identity.provider_id.clone()
                        } else {
                            sqlite_provenance.1.clone()
                        },
                        candles: sqlite_candles,
                        currency: source_currency,
                        unit: source_unit,
                    }));
                }
            };

            if fetch_start == effective_start
                && fetch_end == effective_end
                && !sqlite_candles.is_empty()
            {
                // SQLite partial coverage — fetch full range and merge
                eprintln!(
                    "[RID={}] [history-read] fetching full range {} to {} to cover missing head/tail",
                    rid, fetch_start, fetch_end
                );
            }

            match pm
                .get_history(
                    &identity.symbol,
                    &identity.provider,
                    &identity.provider_id,
                    &identity.asset_type,
                    range,
                    &fetch_start,
                    &fetch_end,
                    identity.exchange.as_deref(),
                )
                .await
            {
                 Ok(Some((winning_provider, winning_provider_id, provider_candles))) => {
                     eprintln!(
                         "[RID={}] [history-read] provider returned {} candles for missing range (winning_provider={})",
                         rid,
                         provider_candles.len(),
                         winning_provider
                     );

                    // Provider data takes precedence over SQLite for overlapping dates.
                    // Build a set of provider timestamps, then append SQLite candles
                    // that do NOT overlap with provider data.
                    let provider_dates: std::collections::HashSet<_> = provider_candles
                        .iter()
                        .map(|c| c.timestamp[..std::cmp::min(10, c.timestamp.len())].to_string())
                        .collect();

                    let mut merged = provider_candles;
                    merged.extend(sqlite_candles.into_iter().filter(|c| {
                        let date_key = &c.timestamp[..std::cmp::min(10, c.timestamp.len())];
                        !provider_dates.contains(date_key)
                    }));

                    merged.sort_by(|a, b| a.timestamp.cmp(&b.timestamp));
                    eprintln!(
                        "[RID={}] [history-read] merged total={} candles",
                        rid,
                        merged.len()
                    );

                    // Persist merged result to SQLite
                    self.cloud_cache
                        .persist_history_to_sqlite(
                            &identity.provider,
                            &identity.provider_id,
                            &identity.symbol,
                            &identity.asset_type,
                            range,
                            &merged,
                            &winning_provider,
                            &winning_provider_id,
                        )
                        .await;

                     let result = Ok(Some(PriceHistory {
                         symbol: identity.symbol.clone(),
                         provider: winning_provider,
                         provider_id: winning_provider_id,
                         candles: merged,
                         currency: source_currency,
                         unit: source_unit,
                     }));
                    eprintln!(
                        "[RID={}] [EXIT] service=HistoryService::get_history elapsed_ms={}",
                        rid,
                        t0.elapsed().as_millis()
                    );
                    return result;
                }
                Ok(None) => {
                    eprintln!(
                        "[RID={}] [history-read] provider returned no data for missing range",
                        rid
                    );
                }
                Err(e) => {
                    eprintln!(
                        "[RID={}] [history-read] provider error for missing range: {}",
                        rid, e
                    );
                }
            }
        }

        // Stage 5 — Return whatever we have ONLY if it fully covers the range
        // Partial data is NOT returned to the caller.
        if !sqlite_candles.is_empty() {
            let first_cached = sqlite_candles
                .first()
                .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                .unwrap_or("");
            let last_cached = sqlite_candles
                .last()
                .map(|c| &c.timestamp[..std::cmp::min(10, c.timestamp.len())])
                .unwrap_or("");
            if first_cached <= effective_start.as_str() && last_cached >= effective_end.as_str() {
                eprintln!(
                    "[RID={}] [history-read] returning SQLite data ({} candles)",
                    rid,
                    sqlite_candles.len()
                );
                let result = Ok(Some(PriceHistory {
                    symbol: identity.symbol.clone(),
                    provider: if sqlite_provenance.0.is_empty() {
                        identity.provider.clone()
                    } else {
                        sqlite_provenance.0.clone()
                    },
                    provider_id: if sqlite_provenance.1.is_empty() {
                        identity.provider_id.clone()
                    } else {
                        sqlite_provenance.1.clone()
                    },
                    candles: sqlite_candles,
                    currency: source_currency,
                    unit: source_unit,
                }));
                eprintln!(
                    "[RID={}] [EXIT] service=HistoryService::get_history elapsed_ms={}",
                    rid,
                    t0.elapsed().as_millis()
                );
                return result;
            }
        }

        eprintln!("[RID={}] [history-read] Stage 6 — Final return", rid);
        eprintln!("[RID={}] [history-read] returning history...", rid);
        eprintln!("[RID={}] [history-read] returned candles = 0", rid);
        eprintln!(
            "[RID={}] [EXIT] service=HistoryService::get_history elapsed_ms={}",
            rid,
            t0.elapsed().as_millis()
        );
        Ok(None)
    }
}
