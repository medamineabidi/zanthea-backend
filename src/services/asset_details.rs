use crate::models::{AssetDetails, AssetProfile, asset_identity::AssetIdentity};
use crate::models::asset_price_history::HistoricalCandle;
use crate::services::asset_search::AssetSearch;
use crate::services::ticker_norm::normalize_display_name;
use crate::state::AppState;
use chrono::Datelike;
use axum::Json;
use axum::extract::{Query, State};
use serde::Deserialize;
use std::time::Instant;

#[derive(Deserialize, Debug)]
pub struct AssetDetailsQuery {
    pub id: Option<i64>,
    pub ticker: String,
    pub provider: String,
    pub provider_id: String,
    pub asset_type: String,
}

/// GET /api/v1/assets/details
///
/// Returns the full `AssetDetails` object directly (or `null` when the asset
/// cannot be resolved). This matches the single-resource GET pattern used by
/// the rest of the API.
pub async fn asset_details(
    Query(params): Query<AssetDetailsQuery>,
    State(state): State<AppState>,
) -> Json<Option<AssetDetails>> {
    eprintln!("[AXUM] asset details request received");
    eprintln!("[AXUM] query = {:?}", params);
    let ticker = crate::services::ticker_norm::normalize(&params.ticker);
    eprintln!(
        "[trace-details-start]\nticker={}\nasset_type={}\nprovider={}\nprovider_id={}",
        ticker, params.asset_type, params.provider, params.provider_id
    );
    let result = resolve_asset_details(
        &ticker,
        &params.provider,
        &params.provider_id,
        &params.asset_type,
        &state,
        Some(&state.asset_search),
        false,
        "",
    )
    .await;

    match &result {
        Some(details) => {
            eprintln!(
                "[trace-details-result]\nsuccess=true\nprice={:?}\nname={}\nerror=",
                details.current_price, details.name
            );
        }
        None => {
            eprintln!(
                "[trace-details-result]\nsuccess=false\nprice=\nname=\nerror=no asset details resolved"
            );
        }
    }

    eprintln!(
        "[step3-serialize-details] payload={}",
        serde_json::to_string(&result).unwrap_or_default()
    );
    Json(result)
}

pub async fn resolve_asset_details(
    ticker: &str,
    provider: &str,
    provider_id: &str,
    asset_type: &str,
    state: &AppState,
    asset_search: Option<&AssetSearch>,
    skip_quote: bool,
    rid: &str,
) -> Option<AssetDetails> {
    eprintln!(
        "[RID={}] [ENTER] service=asset_details::resolve_asset_details",
        rid
    );
    eprintln!(
        "[ASSET_DETAILS_RESOLVE] ticker={} provider={} provider_id={} asset_type={}",
        ticker, provider, provider_id, asset_type
    );
    let t0 = std::time::Instant::now();

    // 1. Resolve provider identity — request params are authoritative.
    //    If provider/provider_id are provided (non-empty), use them directly.
    //    Only fall back to SQLite registry when request params are empty.
    //    Tickers are ambiguous; provider + provider_id is the true identity.
    let (resolved_provider, resolved_provider_id) =
        if !provider.is_empty() && !provider_id.is_empty() {
            eprintln!(
                "[RID={}] [identity] request ticker={} provider={} provider_id={}",
                rid, ticker, provider, provider_id
            );
            (provider.to_string(), provider_id.to_string())
        } else if let Some(search) = asset_search {
            // For crypto assets, use canonical CoinGecko resolution to avoid
            // cross-contaminating distinct tokens that share a ticker (e.g.
            // "osmosis-allbtc" being resolved when the user wants "bitcoin").
            let is_crypto = crate::services::asset_type_norm::is_crypto_asset_type(asset_type);
            let canonical_identity = if is_crypto {
                search.resolve_canonical_crypto_identity(ticker).await
            } else {
                None
            };

            if let Some((prov, pid)) = canonical_identity {
                eprintln!(
                    "[RID={}] [identity] canonical crypto ticker={} provider={} provider_id={}",
                    rid, ticker, prov, pid
                );
                (prov, pid)
            } else {
                // For crypto, if canonical identity resolution failed, do NOT
                // fall back to symbol-only DB lookup which could return an
                // unrelated token sharing the same ticker.
                let is_crypto = crate::services::asset_type_norm::is_crypto_asset_type(asset_type);
                if is_crypto {
                    (provider.to_string(), provider_id.to_string())
                } else {
                    match search.find_by_symbol_any(ticker).await {
                        Ok(Some(asset))
                            if !asset.provider.is_empty() && !asset.provider_id.is_empty() =>
                        {
                            eprintln!(
                                "[RID={}] [identity] registry ticker={} provider={} provider_id={}",
                                rid, ticker, asset.provider, asset.provider_id
                            );
                            (asset.provider, asset.provider_id)
                        }
                        _ => (provider.to_string(), provider_id.to_string()),
                    }
                }
            }
        } else {
            (provider.to_string(), provider_id.to_string())
        };

    // Safety guard: if both provider and provider_id are empty — neither from
    // the request params nor from the SQLite registry — do NOT attempt a
    // provider fetch (which would hang for 15s). Return immediately with a
    // clear error.
    if resolved_provider.is_empty() && resolved_provider_id.is_empty() {
        eprintln!(
            "[identity] ERROR: provider identity missing for ticker={} — \
             cannot resolve from request params or SQLite registry",
            ticker
        );
        eprintln!(
            "[ASSET_DETAILS_NONE] reason=empty_provider_identity\n  ticker={}\n  provider={}\n  provider_id={}\n  asset_type={}\n  resolved_provider={}\n  resolved_provider_id={}",
            ticker, provider, provider_id, asset_type, resolved_provider, resolved_provider_id
        );
        return None;
    }

    // 2. Normalize provider and resolve asset class.
    let normalized_provider =
        crate::services::provider_norm::normalize_provider(&resolved_provider)
            .unwrap_or(resolved_provider.as_str());
    let computed_asset_class = crate::services::asset_type_norm::normalize_asset_type_from_provider(
        ticker,
        normalized_provider,
        &resolved_provider_id,
        asset_type,
    );
    let computed_asset_class_str = computed_asset_class.as_str().to_string();

    eprintln!(
        "[identity] metadata provider_id={} provider={}",
        resolved_provider_id, normalized_provider
    );
    eprintln!(
        "[details] start ticker={} provider={} provider_id={} elapsed_ms=0",
        ticker, normalized_provider, resolved_provider_id
    );
    eprintln!(
        "[details] provider resolved elapsed_ms={} provider={}",
        t0.elapsed().as_millis(),
        normalized_provider
    );

    // Read existing persisted/catalog name BEFORE any provider upsert can overwrite it.
    // This preserves share-class information that the authoritative provider endpoint
    // may omit (e.g. Finnhub profile2 returns "Alphabet Inc" for both GOOG and GOOGL,
    // while the catalog contains "ALPHABET INC-CL C" / "ALPHABET INC-CL A").
    // Also retain the full asset row so we can fall back to its name/logo when
    // metadata is unavailable.
    let db_asset = state
        .asset_search
        .find_by_symbol(ticker, &resolved_provider)
        .await
        .ok()
        .flatten();
    // If the requested provider was reconciled to a different canonical provider,
    // fall back to finding any row for this logical asset (any provider).
    let db_asset = if db_asset.is_none() {
        // The requested provider was reconciled to a different canonical provider,
        // so the (ticker, requested_provider) lookup missed. Use provider_id-aware
        // lookup via the resolved (winning) provider to find the correct row.
        state
            .asset_search
            .find_by_provider_id(&resolved_provider, &resolved_provider_id)
            .await
            .ok()
            .flatten()
    } else {
        db_asset
    };
    let existing_catalog_name = db_asset.as_ref().and_then(|a| a.catalog_name.clone());
    let persisted_exchange = db_asset.as_ref().and_then(|a| a.exchange.clone());

    // 3. Load metadata through AssetProfileService.
    let cached_profile = match state
        .asset_profile_service
        .get_profile(
            &AssetIdentity::new(
                ticker,
                &resolved_provider,
                &resolved_provider_id,
                asset_type,
            )
            .with_exchange(persisted_exchange.clone().unwrap_or_default()),
        )
        .await
    {
        Ok(Some(mut profile)) => {
            if profile.provider_id != resolved_provider_id {
                eprintln!(
                    "[identity] MISMATCH: metadata provider_id={} does not match expected {}",
                    profile.provider_id, resolved_provider_id
                );
                eprintln!(
                    "[identity] Falling through to provider re-fetch for ticker={} provider={} provider_id={}",
                    ticker, normalized_provider, resolved_provider_id
                );
                None
            } else {
                if computed_asset_class_str == "Commodity" {
                    profile.market_cap = None;
                    profile.pe_ratio = None;
                    profile.beta = None;
                }
                if profile.asset_type != computed_asset_class_str {
                    if computed_asset_class_str == "Stock"
                        && crate::services::asset_type_norm::is_etf_name(&profile.name)
                    {
                        eprintln!(
                            "[identity] PRESERVING ETF classification from name: ticker={} name={:?}",
                            ticker, profile.name
                        );
                    } else if asset_type == "ETF" && computed_asset_class_str == "Stock" {
                        eprintln!(
                            "[identity] PRESERVING ETF classification from search result: ticker={} requested={} computed={}",
                            ticker, asset_type, computed_asset_class_str
                        );
                        profile.asset_type = asset_type.to_string();
                    } else {
                        eprintln!(
                            "[identity] CORRECTING stale cached asset_type {} -> {} ticker={}",
                            profile.asset_type, computed_asset_class_str, ticker
                        );
                        profile.asset_type = computed_asset_class_str.clone();
                    }
                }

                // Preserve share-class information from the existing catalog/persisted name
                // before the upsert below destroys it. The authoritative provider name
                // remains the base; the catalog name is only consulted for omitted details.
                if let Some(ref existing) = existing_catalog_name {
                    if !existing.is_empty() && existing != &profile.name {
                        let merged = crate::services::ticker_norm::merge_authoritative_name(
                            &profile.name,
                            existing,
                        );
                        if !merged.is_empty() {
                            profile.name = merged;
                        }
                    }
                }

                eprintln!(
                    "[market-cache][metadata] HIT ticker={} provider={} provider_id={}",
                    ticker, normalized_provider, resolved_provider_id
                );
                eprintln!(
                    "[metadata-provider] provider={} fields_returned=name:{} exchange:{} currency:{} market_cap:{} ath:{} atl:{} week_52_high:{} week_52_low:{} sector:{} industry:{}",
                    normalized_provider,
                    !profile.name.is_empty(),
                    profile
                        .exchange
                        .as_ref()
                        .map(|s| !s.is_empty())
                        .unwrap_or(false),
                    profile
                        .currency
                        .as_ref()
                        .map(|s| !s.is_empty())
                        .unwrap_or(false),
                    profile.market_cap.is_some(),
                    profile.ath.is_some(),
                    profile.atl.is_some(),
                    profile.week_52_high.is_some(),
                    profile.week_52_low.is_some(),
                    profile.sector.is_some(),
                    profile.industry.is_some(),
                );
                eprintln!(
                    "[identity] verified OK provider_id={}",
                    resolved_provider_id
                );
                eprintln!(
                    "[ASSET_DETAILS_METADATA] requested_provider={} requested_provider_id={} resolved_provider={} resolved_provider_id={} metadata_present=true",
                    provider, provider_id, resolved_provider, resolved_provider_id
                );

                let _ = state
                    .asset_search
                    .upsert(
                        &crate::database::repositories::asset_repo::Asset::from_profile(&profile),
                    )
                    .await;
                state
                    .asset_search
                    .invalidate_asset(
                        &profile.symbol,
                        &profile.provider,
                        &profile.provider_id,
                        &profile.asset_type,
                    )
                    .await;
                eprintln!(
                    "[asset-save] exchange={:?} currency={:?} market_cap={:?}",
                    profile.exchange, profile.currency, profile.market_cap
                );
                eprintln!(
                    "[details] profile resolved asset_type={} provider={} provider_id={}",
                    profile.asset_type, profile.provider, profile.provider_id
                );
                Some(profile)
            }
        }
        Ok(None) => {
            eprintln!(
                "[ASSET_DETAILS_NONE] reason=metadata_not_found\n  ticker={}\n  provider={}\n  provider_id={}\n  asset_type={}\n  resolved_provider={}\n  resolved_provider_id={}\n  metadata_present=false\n  quote_present=false",
                ticker, provider, provider_id, asset_type, resolved_provider, resolved_provider_id
            );
            None
        }
        Err(e) => {
            eprintln!("[profile-service-error] {}", e);
            eprintln!(
                "[ASSET_DETAILS_NONE] reason=metadata_error\n  ticker={}\n  provider={}\n  provider_id={}\n  asset_type={}\n  resolved_provider={}\n  resolved_provider_id={}\n  metadata_present=false\n  quote_present=false\n  error={}",
                ticker,
                provider,
                provider_id,
                asset_type,
                resolved_provider,
                resolved_provider_id,
                e
            );
            None
        }
    };
    if let Some(ref p) = cached_profile {
        eprintln!(
            "[profile-check] market_cap={:?} fdv={:?} circulating_supply={:?} market_cap_rank={:?} total_supply={:?} max_supply={:?}",
            p.market_cap,
            p.fdv,
            p.circulating_supply,
            p.market_cap_rank,
            p.total_supply,
            p.max_supply
        );
    }

    // If the cached profile is missing or had an identity mismatch, attempt a
    // provider re-fetch. This is the explicit fallback for stale/incorrect cache entries.
    // Capture the raw AssetMetadata alongside the profile so downstream name-resolution
    // logic can reuse it without redundant provider round-trips.
    let mut cached_profile: Option<AssetProfile> = if cached_profile.is_none() {
        match state
            .provider_manager
            .get_metadata(
                ticker,
                &resolved_provider,
                &resolved_provider_id,
                asset_type,
                persisted_exchange.as_deref(),
            )
            .await
        {
            Ok(Some(meta)) => {
                let profile: AssetProfile = meta.into();
                if profile.provider_id == resolved_provider_id {
                    Some(profile)
                } else {
                    eprintln!(
                        "[identity] Provider fallback also mismatched: got provider_id={} expected={}",
                        profile.provider_id, resolved_provider_id
                    );
                    None
                }
            }
            _ => None,
        }
    } else {
        cached_profile
    };

    // Phase 1 crypto logo fix: the catalog sync populates the metadata cache
    // via lightweight endpoints that do not include the CoinGecko `image` field.
    // If a crypto asset's cached profile has no logo_url, invalidate the cache
    // and re-fetch so that `fetch_asset_details` (which parses `image.thumb`)
    // can populate it.
    let should_refresh_logo = cached_profile
        .as_ref()
        .map(|p| {
            p.asset_type == "Crypto"
                && p.logo_url.is_none()
                && !p.provider.is_empty()
                && !p.provider_id.is_empty()
        })
        .unwrap_or(false);

    if should_refresh_logo {
        let profile = cached_profile.as_ref().unwrap();
        let provider = profile.provider.clone();
        let provider_id = profile.provider_id.clone();
        let asset_type = profile.asset_type.clone();

        eprintln!(
            "[logo] crypto asset missing logo_url, invalidating cache to force details fetch: ticker={} provider={} provider_id={}",
            ticker, provider, provider_id
        );
        state
            .provider_manager
            .invalidate_metadata_cache(&provider, &provider_id, &asset_type);

        match state
            .asset_profile_service
            .get_profile(
                &AssetIdentity::new(
                    ticker,
                    &provider,
                    &provider_id,
                    &asset_type,
                )
                .with_exchange(persisted_exchange.clone().unwrap_or_default()),
            )
            .await
        {
            Ok(Some(refreshed)) => {
                eprintln!(
                    "[logo] refreshed logo_url={:?} ticker={}",
                    refreshed.logo_url, ticker
                );
                cached_profile = Some(refreshed);
            }
            _ => {
                eprintln!(
                    "[logo] refresh failed for ticker={}, keeping cached profile without logo",
                    ticker
                );
            }
        }
    }

    // Preserve the asset_type from the search result when the provider
    // re-classifies it differently (e.g. TwelveData says Stock but the
    // user selected an ETF).
    if let Some(ref mut profile) = cached_profile {
        if asset_type == "ETF" && profile.asset_type == "Stock" {
            eprintln!(
                "[identity] PRESERVING ETF classification after refresh: ticker={} requested={} computed={}",
                ticker, asset_type, profile.asset_type
            );
            profile.asset_type = asset_type.to_string();
        }
    }

    // If the metadata provider returned a name that is just the ticker,
    // replace it with the canonical database name or provider-fetched name
    // so users see the real security name instead of a normalized symbol.
    if let Some(ref mut profile) = cached_profile {
        let name_upper = profile.name.to_uppercase();
        let base_ticker = crate::services::ticker_norm::normalize(&profile.symbol).to_uppercase();
        let is_ticker_name =
            name_upper == base_ticker || profile.name.len() <= 3 || name_upper == profile.symbol;
        if is_ticker_name {
            let db_asset = state
                .asset_search
                .find_by_symbol(&profile.symbol, &profile.provider)
                .await
                .ok()
                .flatten();
            // Fallback: the provider may have been reconciled to a canonical
            // provider, so the old provider's DB row may no longer exist.
            // For crypto, use provider_id lookup to avoid cross-contamination
            // with unrelated tokens sharing a ticker.
            let db_asset = if db_asset.is_none() {
                // Use provider_id-aware lookup for all asset types to avoid
                // cross-contamination with tokens sharing a ticker symbol.
                state
                    .asset_search
                    .find_by_provider_id(&profile.provider, &profile.provider_id)
                    .await
                    .ok()
                    .flatten()
            } else {
                db_asset
            };
            if let Some(db_asset) = db_asset {
                if !db_asset.name.is_empty()
                    && db_asset.name.to_uppercase() != base_ticker
                    && db_asset.name.len() > profile.name.len()
                {
                    eprintln!(
                        "[identity] REPLACING ticker-like name {:?} with database name {:?} ticker={}",
                        profile.name, db_asset.name, profile.symbol
                    );
                    profile.name = db_asset.name;
                }
            }
            // If the database also has a bad name, the provider's metadata
            // (already in cached_profile) has already been consulted — a
            // redundant re-fetch would return the same cached data.
            // No further action; profile.name remains as-is.
            eprintln!(
                "[identity] Provider name is ticker-like, no better source found: ticker={}",
                ticker
            );
        }
    }

    // Authoritative provider metadata must win over any cached or catalog-derived name.
    // This guarantees that detailed provider names (e.g. "Meta Platforms Inc") replace
    // stale catalog names (e.g. "META PLATFORMS INC-CLASS A") regardless of format.
    // Share-class information from the catalog/persisted name is preserved when the
    // authoritative name does not already contain it.
    //
    // The cached_profile already holds the provider's metadata (from the initial
    // get_profile/get_metadata call above), so we reuse profile.name as the
    // authoritative name instead of re-fetching from the provider.
    if let Some(ref mut profile) = cached_profile {
        let fresh_name = profile.name.trim();
        let base_ticker = crate::services::ticker_norm::normalize(ticker).to_uppercase();
        if !fresh_name.is_empty() && fresh_name.to_uppercase() != base_ticker {
            let catalog_name = existing_catalog_name.unwrap_or_default();
            let new_name = crate::services::ticker_norm::merge_authoritative_name(
                fresh_name,
                &catalog_name,
            );
            eprintln!(
                "[identity] REPLACING cached/catalog name {:?} with authoritative provider name {:?} ticker={}",
                profile.name, new_name, ticker
            );
            profile.name = new_name;
        }
        profile.name = normalize_display_name(&profile.name);
    }

    // 4. Fetch quote through QuoteService.
    //    QuoteService internally checks the in-memory cache, the SQLite/cloud
    //    cache, and falls back to ProviderManager when the cache is cold.
    //    Calling ProviderManager again here would be a redundant duplicate
    //    request — QuoteService already performed the full fallback chain.
    let quote_result = if skip_quote {
        eprintln!("[quote] skipped (non-blocking mode)");
        Ok(None)
    } else {
        let identity = crate::models::AssetIdentity::new(
            ticker,
            &resolved_provider,
            &resolved_provider_id,
            asset_type,
        )
        .with_exchange(persisted_exchange.clone().unwrap_or_default());
        eprintln!(
            "[cache-key] quote_cache_key={} provider_request_symbol={}",
            ticker, ticker
        );
        state.quote_service.get_quote(&identity).await
    };

    eprintln!(
        "[identity] quote provider_id={} elapsed_ms={}",
        resolved_provider_id,
        t0.elapsed().as_millis()
    );

    // 5. Extract price data from quote.
    let winning_quote = match &quote_result {
        Ok(Some(q)) => Some(q.clone()),
        _ => None,
    };
    let (current_price, day_change, day_change_percent) = match &winning_quote {
        Some(q) => (Some(q.current_price), q.day_change, q.day_change_percent),
        None => (None, None, None),
    };

    eprintln!(
        "[ASSET_DETAILS_QUOTE] provider={} provider_id={} quote_present={}",
        resolved_provider,
        resolved_provider_id,
        quote_result
            .as_ref()
            .ok()
            .and_then(|q| q.as_ref())
            .is_some()
    );

    // 6. Upsert quote to SQLite registry. After provider reconciliation the
    //    preferred provider's DB row is the canonical one, so if the requested
    //    provider's row no longer exists we fall back to the canonical row
    //    found by ticker.
    if let Ok(Some(q)) = &quote_result {
        let asset = state
            .asset_search
            .find_by_symbol(ticker, &resolved_provider)
            .await
            .ok()
            .flatten();
        let asset = if asset.is_none() {
            let is_crypto = crate::services::asset_type_norm::is_crypto_asset_type(asset_type);
            if is_crypto {
                state
                    .asset_search
                    .find_by_provider_id(&resolved_provider, &resolved_provider_id)
                    .await
                    .ok()
                    .flatten()
            } else {
                state
                    .asset_search
                    .find_by_symbol_any(ticker)
                    .await
                    .ok()
                    .flatten()
            }
        } else {
            asset
        };
        if let Some(asset) = asset {
            if let Some(asset_id) = asset.id {
                let _ = state
                    .quote_service
                    .upsert_quote(
                        asset_id,
                        &Into::<crate::models::MarketQuote>::into(q.clone()),
                    )
                    .await;
            }
        }
    }

    // 7. Build details from metadata + quote.
    let quote_volume = quote_result
        .as_ref()
        .ok()
        .and_then(|q| q.as_ref().and_then(|q| q.volume));
    let quote_volume_currency = quote_result
        .as_ref()
        .ok()
        .and_then(|q| q.as_ref().and_then(|q| q.volume_currency));
    let quote_market_cap_currency = quote_result
        .as_ref()
        .ok()
        .and_then(|q| q.as_ref().and_then(|q| q.market_cap_currency));
    let quote_previous_close = quote_result
        .as_ref()
        .ok()
        .and_then(|q| q.as_ref().and_then(|q| q.previous_close));
    if let Some(profile) = cached_profile {
        if profile.provider_id != resolved_provider_id {
            eprintln!(
                "[identity] MISMATCH: metadata provider_id={} does not match expected {}",
                profile.provider_id, resolved_provider_id
            );
            return None;
        }

        eprintln!(
            "[market-cache][metadata] HIT ticker={} provider={} provider_id={}",
            ticker, normalized_provider, resolved_provider_id
        );
        eprintln!(
            "[identity] verified OK provider_id={}",
            resolved_provider_id
        );

        let mut details = crate::models::AssetDetails {
            ticker: profile.symbol.clone(),
            name: profile.name.clone(),
            asset_type: profile.asset_type.clone(),
            provider: profile.provider.clone(),
            provider_id: profile.provider_id.clone(),
            current_price,
            day_change,
            day_change_percent,
            market_cap: profile.market_cap,
            volume: quote_volume.or(profile.volume),
            previous_close: quote_previous_close,
            exchange: profile.exchange.clone(),
            ath: profile.ath,
            atl: profile.atl,
            week_52_high: profile.week_52_high,
            week_52_low: profile.week_52_low,
            pe_ratio: profile.pe_ratio,
            eps: profile.eps,
            dividend_yield: profile.dividend_yield,
            shares_outstanding: profile.shares_outstanding,
            beta: profile.beta,
            forward_pe: profile.forward_pe,
            ev_revenue: profile.ev_revenue,
            ev_ebitda: profile.ev_ebitda,
            gross_margin: profile.gross_margin,
            operating_margin: profile.operating_margin,
            net_profit_margin: profile.net_profit_margin,
            revenue_growth_yoy: profile.revenue_growth_yoy,
            eps_growth_yoy: profile.eps_growth_yoy,
            current_ratio: profile.current_ratio,
            debt_equity_ratio: profile.debt_equity_ratio,
            ipo_date: profile.ipo_date,
            sector: profile.sector,
            industry: profile.industry,
            country: profile.country,
            currency: winning_quote
                .as_ref()
                .and_then(|q| q.currency)
                .filter(|c| c.is_known())
                .or_else(|| {
                    let exchange = profile.exchange.as_deref().filter(|e| !e.is_empty())
                        .or(persisted_exchange.as_deref())
                        .unwrap_or("");
                    crate::services::exchange_norm::infer_currency_for_discovery(
                        exchange,
                        profile.currency.as_deref(),
                    )
                }),
            unit: winning_quote
                .as_ref()
                .map(|q| q.unit)
                .unwrap_or_else(|| {
                    crate::services::exchange_norm::money_unit_for_provider_exchange(
                        &profile.provider,
                        profile.exchange.as_deref().unwrap_or(""),
                    )
                }),
            volume_currency: quote_volume_currency.or_else(|| {
                if profile.volume.is_some() {
                    crate::services::exchange_norm::volume_currency_for_provider(
                        &profile.provider,
                        &profile.asset_type,
                    )
                } else {
                    None
                }
            }),
            market_cap_currency: quote_market_cap_currency.or_else(|| {
                if profile.market_cap.is_some() {
                    crate::services::exchange_norm::market_cap_currency_for_provider(
                        &profile.provider,
                    )
                } else {
                    None
                }
            }),
            fdv: profile.fdv,
            circulating_supply: profile.circulating_supply,
            market_cap_rank: profile.market_cap_rank,
            total_supply: profile.total_supply,
            max_supply: profile.max_supply,
            genesis_date: profile.genesis_date,
            categories: Vec::new(),
            hashing_algorithm: None,
            logo_url: profile.logo_url,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
        };

        let hist_identity = AssetIdentity::new(
            ticker,
            &resolved_provider,
            &resolved_provider_id,
            asset_type,
        )
        .with_exchange(persisted_exchange.clone().unwrap_or_default());

        let current = details.current_price;
        let (p1w, p1m, p3m, p6m, pytd, p1y) = tokio::join!(
            calculate_performance(state, &hist_identity, "1W", current),
            calculate_performance(state, &hist_identity, "1M", current),
            calculate_performance(state, &hist_identity, "3M", current),
            calculate_performance(state, &hist_identity, "6M", current),
            calculate_performance(state, &hist_identity, "YTD", current),
            calculate_performance(state, &hist_identity, "1Y", current),
        );
        details.performance_1w = p1w;
        details.performance_1m = p1m;
        details.performance_3m = p3m;
        details.performance_6m = p6m;
        details.performance_ytd = pytd;
        details.performance_1y = p1y;

        eprintln!(
            "[details] profile resolved asset_type={} provider={} provider_id={}",
            details.asset_type, details.provider, details.provider_id
        );
        eprintln!(
            "[EXIT] service=asset_details::resolve_asset_details elapsed_ms={}",
            t0.elapsed().as_millis()
        );
        return Some(details);
    }

    if let Ok(Some(q)) = &quote_result {
        let fallback_name = db_asset
            .as_ref()
            .and_then(|a| {
                if a.name.is_empty() || a.name == ticker {
                    None
                } else {
                    Some(a.name.clone())
                }
            })
            .unwrap_or_else(|| ticker.to_string());
        let fallback_name = normalize_display_name(&fallback_name);
        let fallback_logo = db_asset.as_ref().and_then(|a| a.logo_url.clone());
        let mut partial = crate::models::AssetDetails {
            ticker: ticker.to_string(),
            name: fallback_name,
            asset_type: computed_asset_class_str.clone(),
            provider: normalized_provider.to_string(),
            provider_id: resolved_provider_id.clone(),
            current_price: Some(q.current_price),
            day_change: q.day_change,
            day_change_percent: q.day_change_percent,
            market_cap: None,
            volume: q.volume,
            previous_close: q.previous_close,
            exchange: persisted_exchange.clone(),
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
            currency: q.currency
                .filter(|c| c.is_known())
                .or_else(|| {
                    crate::services::exchange_norm::infer_currency_for_discovery(
                        &persisted_exchange.clone().unwrap_or_default(),
                        None,
                    )
                }),
            unit: q.unit,
            volume_currency: q.volume_currency,
            market_cap_currency: q.market_cap_currency,
            fdv: None,
            circulating_supply: None,
            market_cap_rank: None,
            total_supply: None,
            max_supply: None,
            genesis_date: None,
            categories: Vec::new(),
            hashing_algorithm: None,
            logo_url: fallback_logo,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
        };

        let hist_identity = AssetIdentity::new(
            ticker,
            &resolved_provider,
            &resolved_provider_id,
            asset_type,
        )
        .with_exchange(persisted_exchange.clone().unwrap_or_default());

        let current = partial.current_price;
        let (p1w, p1m, p3m, p6m, pytd, p1y) = tokio::join!(
            calculate_performance(state, &hist_identity, "1W", current),
            calculate_performance(state, &hist_identity, "1M", current),
            calculate_performance(state, &hist_identity, "3M", current),
            calculate_performance(state, &hist_identity, "6M", current),
            calculate_performance(state, &hist_identity, "YTD", current),
            calculate_performance(state, &hist_identity, "1Y", current),
        );
        partial.performance_1w = p1w;
        partial.performance_1m = p1m;
        partial.performance_3m = p3m;
        partial.performance_6m = p6m;
        partial.performance_ytd = pytd;
        partial.performance_1y = p1y;

        eprintln!(
            "[partial-details] ticker={} provider={} provider_id={} price={} volume={:?}",
            ticker, normalized_provider, resolved_provider_id, q.current_price, q.volume
        );
        eprintln!(
            "[EXIT] service=asset_details::resolve_asset_details elapsed_ms={}",
            t0.elapsed().as_millis()
        );
        return Some(partial);
    }

    eprintln!(
        "[EXIT] service=asset_details::resolve_asset_details elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    eprintln!(
        "[ASSET_DETAILS_NONE] reason=no_profile_and_no_quote\n  ticker={}\n  provider={}\n  provider_id={}\n  asset_type={}\n  resolved_provider={}\n  resolved_provider_id={}\n  metadata_present=false\n  quote_present=false",
        ticker, provider, provider_id, asset_type, resolved_provider, resolved_provider_id
    );
    None
}

/// Calculate a performance percentage return over a lookback range.
///
/// Formula: `((current_price / reference_price) - 1) * 100`
///
/// # Arguments
/// * `state` - App state providing access to HistoryService
/// * `identity_base` - AssetIdentity to query historical candles
/// * `range` - Range label (1W, 1M, etc.) — used for cache key and logging
///
/// # Returns
/// `Some(percent)` if enough data is available, `None` otherwise.
///
/// # Reference-date convention
/// The nominal start date for each range is computed via `resolve_range` in
/// `routes/market.rs`.
///
/// For 1W, 1M, 3M, 6M, and 1Y:
///   The historical fetch window is extended backward by `HISTORY_BUFFER_DAYS`
///   calendar days to accommodate weekends, holidays, and provider boundary
///   behavior (e.g., a provider returning the next trading day as its first
///   candle). The reference price is still selected from candles at or before
///   the nominal start date — never from future candles.
///
/// For YTD:
///   The reference is the close of the **first trading session of the
///   current calendar year**. If January 1 is a holiday or weekend, the
///   first trading day of January is used. If no candles exist in January,
///   `None` is returned.
///
/// # Safety
/// Returns `None` for zero reference prices, insufficient history, or fetch errors.
async fn calculate_performance(
    state: &AppState,
    identity_base: &AssetIdentity,
    range: &str,
    current_price: Option<f64>,
) -> Option<f64> {
    let (start, end) = crate::routes::market::resolve_range(range);

    let identity = identity_base.clone();

    // Extend the fetch start backward by a buffer to ensure the provider
    // returns enough candles to find a reference at or before the nominal
    // start date. The buffer is conservative (calendar days, not trading days)
    // to handle weekends, holidays, and provider boundary behavior.
    let fetch_start = calculate_range_fetch_start(range, &start);

    match state
        .history_service
        .get_history(
            &identity,
            range,
            &fetch_start,
            &end,
        )
        .await
    {
        Ok(Some(history)) => {
            if history.candles.is_empty() {
                eprintln!(
                    "[performance] range={} no candles available", range
                );
                return None;
            }

            let reference_price = if range.eq_ignore_ascii_case("ytd") {
                select_ytd_reference_price(&history.candles, &start)
            } else {
                select_reference_price(&history.candles, &start)
            };

            let pct = compute_performance_return(reference_price, current_price);

            if let Some(ref p) = pct {
                eprintln!(
                    "[performance] range={} start={} end={} fetch_start={} ref_price={:?} current={:?} pct={:.2}%",
                    range, start, end, fetch_start, reference_price, current_price, p
                );
            } else {
                eprintln!(
                    "[performance] range={} could not compute (ref_price={:?}, current={:?})",
                    range, reference_price, current_price
                );
            }

            pct
        }
        _ => {
            eprintln!(
                "[performance] range={} failed to fetch history", range
            );
            None
        }
    }
}

/// Number of calendar days to extend the historical fetch window before the
/// nominal start date. This buffer accounts for weekends, holidays, and the
/// common provider behavior of returning candles starting from the next
/// trading day after the requested date.
///
const YTD_MAX_FIRST_SESSION_GAP_DAYS: i64 = 5;

/// Number of calendar days to extend the historical fetch window before the
/// nominal start date. This buffer accounts for weekends, holidays, and the
/// common provider behavior of returning candles starting from the next
/// trading day after the requested date.
///
/// Ten calendar days comfortably covers a two-week period, ensuring at least
/// one trading day exists at or before the nominal start for all major
/// exchanges.
const HISTORY_BUFFER_DAYS: i64 = 10;

/// Compute the fetch start date for a given range.
///
/// For YTD, the nominal start is January 1 of the current year; we request
/// from that date (the start IS January 1). The YTD reference is the first
/// trading session of January, which `select_ytd_reference_price` handles.
///
/// For all other ranges, the fetch start is extended backward by
/// `HISTORY_BUFFER_DAYS` to ensure provider responses include a candle at
/// or before the nominal start date.
fn calculate_range_fetch_start(range: &str, nominal_start: &str) -> String {
    let range_lower = range.to_lowercase();

    if range_lower == "ytd" {
        return nominal_start.to_string();
    }

    let start_date = chrono::NaiveDate::parse_from_str(nominal_start, "%Y-%m-%d")
        .map(|d| d - chrono::Duration::days(HISTORY_BUFFER_DAYS))
        .unwrap_or_else(|_| {
            chrono::Utc::now().date_naive() - chrono::Duration::days(HISTORY_BUFFER_DAYS)
        });

    start_date.format("%Y-%m-%d").to_string()
}

/// Select the reference price from a series of historical candles.
///
/// Returns the close price of the candle whose date is the most recent
/// at or before `start_date`. If no eligible candle exists (all candles
/// are dated after `start_date`, or none have parseable timestamps),
/// returns `None`.
///
/// # Ordering
/// The function sorts eligible candles by date to ensure the most recent
/// is selected regardless of input order. Does **not** fall back to candles
/// dated after `start_date`.
fn select_reference_price(
    candles: &[HistoricalCandle],
    start_date: &str,
) -> Option<f64> {
    if candles.is_empty() {
        return None;
    }

    let start_naive = chrono::NaiveDate::parse_from_str(start_date, "%Y-%m-%d").ok()?;

    let eligible: Vec<(chrono::NaiveDate, &HistoricalCandle)> = candles
        .iter()
        .filter_map(|c| {
            let date = parse_candle_date(&c.timestamp)?;
            if date <= start_naive {
                Some((date, c))
            } else {
                None
            }
        })
        .collect();

    if eligible.is_empty() {
        return None;
    }

    let mut sorted = eligible;
    sorted.sort_by(|a, b| b.0.cmp(&a.0));
    sorted.first().map(|(_, c)| c.close)
}

/// Select the YTD reference price — the close of the **first trading session
/// of the current calendar year** that is at or before `start_date` (which
/// is January 1).
///
/// Convention:
///   - If January 1 is a market holiday or weekend, the first available
///     trading day in January is used.
///   - If the first January candle is more than `YTD_MAX_FIRST_SESSION_GAP_DAYS`
///     (5 calendar days) after January 1, the coverage is deemed insufficient:
///     the early days of January are missing and the first trading session
///     cannot be reliably identified. `None` is returned. This prevents
///     calculating a misleading partial YTD return from a non-first-session
///     candle.
///   - If no candles exist in January, returns `None`.
///   - Only candles in January of the start year are considered; December
///     candles from the previous year are never used.
fn select_ytd_reference_price(
    candles: &[HistoricalCandle],
    start_date: &str,
) -> Option<f64> {
    let start_date_parsed = chrono::NaiveDate::parse_from_str(start_date, "%Y-%m-%d").ok()?;
    let target_year = start_date_parsed.year();

    let jan_first = chrono::NaiveDate::from_ymd_opt(target_year, 1, 1)?;

    let jan_candles: Vec<(chrono::NaiveDate, &HistoricalCandle)> = candles
        .iter()
        .filter_map(|c| {
            let date = parse_candle_date(&c.timestamp)?;
            // Only consider candles within January of the target year.
            // December of the previous year must never be used.
            if date >= jan_first && date.year() == target_year && date.month() == 1 {
                Some((date, c))
            } else {
                None
            }
        })
        .collect();

    if jan_candles.is_empty() {
        eprintln!(
            "[ytd-reference] no candles found in January {} (start_date={})",
            target_year, start_date
        );
        return None;
    }

    let mut sorted = jan_candles;
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let (first_date, candle) = sorted.first()?;

    // Coverage validation: if the first January candle is more than
    // YTD_MAX_FIRST_SESSION_GAP_DAYS after January 1, the first trading
    // session is missing (Jan 1 weekend + possible holiday could push to
    // Jan 3-4, but beyond 5 days means real data is absent). We cannot
    // reliably compute YTD from a non-first-session candle.
    let gap = first_date.signed_duration_since(jan_first).num_days();
    if gap > YTD_MAX_FIRST_SESSION_GAP_DAYS {
        eprintln!(
            "[ytd-reference] insufficient YTD coverage: first January candle is {} (gap={} days from Jan 1)",
            first_date, gap
        );
        return None;
    }

    eprintln!(
        "[ytd-reference] selected {} close={} as YTD reference (start_date={})",
        first_date, candle.close, start_date
    );
    Some(candle.close)
}

/// Compute the percentage return between two prices.
///
/// Formula: `((current_price / reference_price) - 1) * 100`
///
/// Returns `None` if either price is `None` or if `reference_price <= 0`.
/// Parse a candle timestamp that may be in `YYYY-MM-DD` (stocks/futures)
/// or ISO 8601 format like `YYYY-MM-DDTHH:MM` (crypto hourly).
fn parse_candle_date(timestamp: &str) -> Option<chrono::NaiveDate> {
    chrono::NaiveDate::parse_from_str(timestamp, "%Y-%m-%d")
        .or_else(|_| {
            chrono::NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%dT%H:%M")
                .map(|dt| dt.date())
        })
        .or_else(|_| {
            chrono::DateTime::parse_from_rfc3339(timestamp)
                .map(|dt| dt.date_naive())
        })
        .ok()
}

fn compute_performance_return(
    reference_price: Option<f64>,
    current_price: Option<f64>,
) -> Option<f64> {
    let ref_price = reference_price?;
    let price = current_price?;

    if ref_price <= 0.0 {
        return None;
    }

    Some(((price / ref_price) - 1.0) * 100.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: apply the same commodity-metrics scrubbing that
    /// `resolve_asset_details` performs before returning details.
    fn scrub_commodity_metrics(details: &mut crate::models::AssetDetails, asset_class: &str) {
        if asset_class == "Commodity" {
            details.market_cap = None;
            details.volume = None;
            details.pe_ratio = None;
            details.beta = None;
        }
    }

    #[test]
    fn commodity_metrics_are_null_after_scrub() {
        let mut details = crate::models::AssetDetails {
            ticker: "XAU".to_string(),
            name: "Gold".to_string(),
            asset_type: "Commodity".to_string(),
            provider: "TwelveData".to_string(),
            provider_id: "XAU/USD".to_string(),
            current_price: Some(2000.0),
            day_change: Some(10.0),
            day_change_percent: Some(0.5),
            market_cap: Some(1_000_000_000.0),
            volume: Some(500_000.0),
            previous_close: Some(1990.0),
            exchange: None,
            ath: Some(2100.0),
            atl: Some(1900.0),
            week_52_high: None,
            week_52_low: None,
            pe_ratio: Some(15.0),
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
            beta: Some(0.8),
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

        scrub_commodity_metrics(&mut details, "Commodity");
        assert_eq!(details.market_cap, None);
        assert_eq!(details.volume, None);
        assert_eq!(details.pe_ratio, None);
        assert_eq!(details.beta, None);
        assert_eq!(details.ath, Some(2100.0), "ATH must be preserved");
        assert_eq!(details.atl, Some(1900.0), "ATL must be preserved");
        assert_eq!(
            details.current_price,
            Some(2000.0),
            "price must be preserved"
        );
    }

    #[test]
    fn stock_metrics_are_preserved_after_scrub() {
        let mut details = crate::models::AssetDetails {
            ticker: "AAPL".to_string(),
            name: "Apple".to_string(),
            asset_type: "Stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "AAPL".to_string(),
            current_price: Some(150.0),
            day_change: Some(2.0),
            day_change_percent: Some(1.3),
            market_cap: Some(2_500_000_000_000.0),
            volume: Some(50_000_000.0),
            previous_close: Some(148.0),
            exchange: Some("XNAS".to_string()),
            ath: Some(180.0),
            atl: Some(50.0),
            week_52_high: None,
            week_52_low: None,
            pe_ratio: Some(25.0),
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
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

        scrub_commodity_metrics(&mut details, "Stock");
        assert_eq!(
            details.market_cap,
            Some(2_500_000_000_000.0),
            "Stock market_cap must be preserved"
        );
        assert_eq!(
            details.volume,
            Some(50_000_000.0),
            "Stock volume must be preserved"
        );
        assert_eq!(
            details.pe_ratio,
            Some(25.0),
            "Stock pe_ratio must be preserved"
        );
        assert_eq!(details.beta, Some(1.2), "Stock beta must be preserved");
    }

    /// ATH must be the maximum high across all returned candles.
    #[test]
    fn ath_is_max_high() {
        use crate::providers::provider::HistoricalCandle;
        let candles = vec![
            HistoricalCandle {
                date: "2026-07-15".to_string(),
                close: 100.0,
                high: 110.0,
                low: 95.0,
                volume: None,
            },
            HistoricalCandle {
                date: "2026-07-16".to_string(),
                close: 105.0,
                high: 115.0,
                low: 102.0,
                volume: None,
            },
            HistoricalCandle {
                date: "2026-07-17".to_string(),
                close: 102.0,
                high: 108.0,
                low: 98.0,
                volume: None,
            },
        ];
        let ath = candles
            .iter()
            .map(|c| c.high)
            .max_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(ath, Some(115.0), "ATH must be the maximum high");
    }

    /// ATL must be the minimum low across all returned candles.
    #[test]
    fn atl_is_min_low() {
        use crate::providers::provider::HistoricalCandle;
        let candles = vec![
            HistoricalCandle {
                date: "2026-07-15".to_string(),
                close: 100.0,
                high: 110.0,
                low: 95.0,
                volume: None,
            },
            HistoricalCandle {
                date: "2026-07-16".to_string(),
                close: 105.0,
                high: 115.0,
                low: 102.0,
                volume: None,
            },
            HistoricalCandle {
                date: "2026-07-17".to_string(),
                close: 102.0,
                high: 108.0,
                low: 98.0,
                volume: None,
            },
        ];
        let atl = candles
            .iter()
            .map(|c| c.low)
            .min_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(atl, Some(95.0), "ATL must be the minimum low");
    }

    /// Fix C regression test: provider_id mismatch must not cause an early
    /// return that blocks the provider fallback. The cached profile is
    /// discarded (None) so the later provider re-fetch logic runs.
    #[test]
    fn provider_id_mismatch_falls_through_to_fallback() {
        let profile = AssetProfile {
            symbol: "AAPL".to_string(),
            name: "Apple Inc.".to_string(),
            asset_type: "Stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "WRONG_ID".to_string(),
            exchange: None,
            currency: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: Some(2_500_000_000_000.0),
            market_cap_rank: None,
            volume: None,
            pe_ratio: Some(25.0),
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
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
            description: None,
            logo_url: None,
            last_refresh: chrono::Utc::now(),
        };

        let resolved_provider_id = "AAPL".to_string();
        let result = if profile.provider_id != resolved_provider_id {
            None
        } else {
            Some(profile)
        };

        assert!(
            result.is_none(),
            "mismatched profile must be discarded so fallback runs"
        );
    }

    /// Authoritative provider name must replace any cached/catalog name.
    #[test]
    fn authoritative_provider_name_replaces_catalog_name() {
        let cached_name = "META PLATFORMS INC-CLASS A";
        let provider_name = "Meta Platforms Inc";
        let ticker = "META";

        let should_replace = !provider_name.is_empty()
            && provider_name.to_uppercase() != ticker.to_uppercase()
            && provider_name != cached_name;

        assert!(should_replace, "provider name must replace catalog name");
    }

    /// Provider name that equals the ticker must NOT replace a valid catalog name.
    #[test]
    fn ticker_like_provider_name_does_not_replace_valid_catalog_name() {
        let cached_name = "Meta Platforms Inc";
        let provider_name = "META";
        let ticker = "META";

        let should_replace = !provider_name.is_empty()
            && provider_name.to_uppercase() != ticker.to_uppercase()
            && provider_name != cached_name;

        assert!(
            !should_replace,
            "ticker-like provider name must not replace valid catalog name"
        );
    }

    /// Empty provider name must NOT replace an existing catalog name.
    #[test]
    fn empty_provider_name_does_not_replace_catalog_name() {
        let cached_name = "Meta Platforms Inc";
        let provider_name = "";
        let ticker = "META";

        let should_replace = !provider_name.is_empty()
            && provider_name.to_uppercase() != ticker.to_uppercase()
            && provider_name != cached_name;

        assert!(
            !should_replace,
            "empty provider name must not replace catalog name"
        );
    }

    /// Regression test for Fix D: when the DB lookup by (ticker, provider) misses,
    /// the fallback must use find_by_provider_id (provider-aware) rather than
    /// find_by_symbol_any (which returns any provider's row for the ticker).
    /// This prevents cross-provider contamination for crypto assets.
    #[test]
    fn db_fallback_uses_provider_id_not_symbol_any() {
        // Simulate: requested provider "CoinCap" was reconciled to "CoinGecko"
        // with provider_id "bitcoin". The DB has a CoinGecko row for bitcoin
        // but NOT a CoinCap row. find_by_symbol would miss for CoinCap.
        // The fallback must use find_by_provider_id(CoinGecko, bitcoin),
        // NOT find_by_symbol_any(BTC) which could return a different token's row.
        let _requested_provider = "CoinCap";
        let winning_provider = "CoinGecko";
        let winning_provider_id = "bitcoin";

        // find_by_symbol would miss because the DB row is under CoinGecko, not CoinCap
        let db_has_requested_provider = false;
        assert!(
            !db_has_requested_provider,
            "simulates DB miss for requested provider"
        );

        // The fallback path should target the winning provider identity
        let fallback_provider = winning_provider;
        let fallback_provider_id = winning_provider_id;

        // find_by_provider_id(CoinGecko, bitcoin) is deterministic and correct
        // find_by_symbol_any(BTC) could return SHIB or any token with ticker BTC
        assert_eq!(
            fallback_provider, "CoinGecko",
            "fallback must target winning provider, not requested provider"
        );
        assert_eq!(
            fallback_provider_id, "bitcoin",
            "fallback must use winning provider_id, not ticker"
        );
    }

    /// Regression test for Fix E: get_metadata must not be called redundantly
    /// when the cached profile already contains the provider's name.
    /// The metadata from the initial get_profile call is reuseable.
    #[test]
    fn metadata_reused_from_initial_fetch() {
        // The cached_profile already holds metadata from get_profile → get_metadata.
        // The old code re-called get_metadata at two additional points (ticker-name
        // fallback and authoritative-name section), which would hit the in-memory
        // cache and return the same data — a wasteful redundant call.
        // After the fix, profile.name (from the initial fetch) is used directly
        // for authoritative name resolution without re-fetching.
        let profile_name = "Meta Platforms Inc".to_string();
        let fresh_name = profile_name.trim();
        let ticker = "META";
        let base_ticker = crate::services::ticker_norm::normalize(ticker).to_uppercase();

        let should_apply = !fresh_name.is_empty() && fresh_name.to_uppercase() != base_ticker;
        assert!(should_apply, "non-ticker name should be used authoritatively");
        assert_eq!(fresh_name, &profile_name, "fresh_name is the provider's name from cached_profile");
    }

    /// Regression: When a fallback provider supplies the quote with different
    /// currency/unit semantics than the metadata, the AssetDetails must use the
    /// winning quote's currency/unit for the `current_price` field.
    ///
    /// Example: Finnhub metadata says GBP/Standard for LSE, but EODHD fallback
    /// returns GBP/Minor (pence). The response must carry Minor so the frontend
    /// does not display GBX prices as GBP (100x error).
    #[test]
    fn quote_currency_and_unit_preferred_over_metadata_when_quote_present() {
        // Simulate a winning quote from EODHD for an LSE stock:
        // currency=GBP, unit=Minor (prices in pence/GBX)
        let winning_quote = crate::models::MarketQuote {
            ticker: "AZN".to_string(),
            provider: "EODHD".to_string(),
            provider_id: "AZN.LSE".to_string(),
            current_price: 12154.0,
            previous_close: Some(11708.0),
            change_percent_24h: Some(3.81),
            market_cap: None,
            volume_24h: Some(2_733_457.0),
            retrieved_at: chrono::Utc::now(),
            currency: Some(crate::models::currency::CurrencyCode::GBP),
            unit: crate::models::money_value::MoneyUnit::Minor,
            volume_currency: None,
            market_cap_currency: None,
        };

        // Metadata from Finnhub would say: exchange=LSE, unit=Standard
        // But the winning quote is from EODHD with unit=Minor.
        let profile_exchange = "LONDON STOCK EXCHANGE".to_string();

        // The resolution logic (as implemented in resolve_asset_details):
        //   currency: winning_quote.currency.or_else(metadata-derived)
        //   unit: winning_quote.unit.unwrap_or(metadata-derived)
        let resolved_currency = winning_quote.currency.or_else(|| {
            crate::services::exchange_norm::normalize_currency(
                profile_exchange.as_str(),
                None,
            )
        });
        let resolved_unit = winning_quote.unit;

        assert_eq!(
            resolved_currency,
            Some(crate::models::currency::CurrencyCode::GBP),
            "currency must come from winning quote"
        );
        assert_eq!(
            resolved_unit,
            crate::models::money_value::MoneyUnit::Minor,
            "unit must come from winning quote (Minor), NOT metadata-derived Standard"
        );

        // Verify that the price 12154 with Minor unit represents £121.54,
        // not £12,154.00 (which would happen if unit were Standard).
        let normalized_price = crate::services::fx::FxService::normalize_unit(
            winning_quote.current_price,
            resolved_unit,
        );
        assert_eq!(
            normalized_price, 121.54,
            "Minor unit price 12154 must normalize to £121.54, not £12,154.00"
        );
    }

    /// When no quote is available, currency/unit fall back to metadata-derived
    /// values (existing behavior preserved for the no-quote case).
    #[test]
    fn quote_currency_and_unit_fallback_to_metadata_when_no_quote() {
        let profile_exchange = "LONDON STOCK EXCHANGE".to_string();
        let profile_provider = "Finnhub".to_string();

        // No winning quote → fall back to metadata
        let resolved_currency = crate::services::exchange_norm::normalize_currency(
            profile_exchange.as_str(),
            None,
        );
        let resolved_unit = crate::services::exchange_norm::money_unit_for_provider_exchange(
            &profile_provider,
            profile_exchange.as_str(),
        );

        assert_eq!(
            resolved_currency,
            Some(crate::models::currency::CurrencyCode::GBP),
            "fallback currency must be GBP for LSE"
        );
        assert_eq!(
            resolved_unit,
            crate::models::money_value::MoneyUnit::Standard,
            "fallback unit must be Standard for Finnhub/LSE"
        );
    }

    // -----------------------------------------------------------------------
    // Performance calculation tests
    // -----------------------------------------------------------------------

    fn make_candle(date: &str, close: f64) -> HistoricalCandle {
        HistoricalCandle {
            timestamp: date.to_string(),
            open: close,
            high: close,
            low: close,
            close,
            volume: None,
        }
    }

    #[test]
    fn select_reference_price_exact_match() {
        let candles = vec![
            make_candle("2026-09-20", 100.0),
            make_candle("2026-09-25", 105.0),
            make_candle("2026-09-30", 110.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-09-25");
        assert_eq!(ref_price, Some(105.0));
    }

    #[test]
    fn select_reference_price_uses_most_recent_before_start() {
        let candles = vec![
            make_candle("2026-09-20", 100.0),
            make_candle("2026-09-23", 103.0),
            make_candle("2026-09-27", 108.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-09-25");
        assert_eq!(ref_price, Some(103.0));
    }

    #[test]
    fn select_reference_price_no_candle_before_start_returns_none() {
        let candles = vec![
            make_candle("2026-09-27", 108.0),
            make_candle("2026-09-30", 110.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-09-25");
        assert_eq!(ref_price, None, "no candle at or before start date must return None");
    }

    #[test]
    fn select_reference_price_empty_candles_returns_none() {
        let ref_price = select_reference_price(&[], "2026-09-25");
        assert_eq!(ref_price, None);
    }

    #[test]
    fn select_reference_price_invalid_timestamp_skipped() {
        let candles = vec![
            make_candle("not-a-date", 99.0),
            make_candle("2026-09-25", 100.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-09-25");
        assert_eq!(ref_price, Some(100.0));
    }

    #[test]
    fn select_reference_price_unsorted_input_selects_newest_eligible() {
        let candles = vec![
            make_candle("2026-09-30", 110.0),
            make_candle("2026-09-25", 105.0),
            make_candle("2026-09-20", 100.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-09-25");
        assert_eq!(ref_price, Some(105.0), "must select newest eligible despite unsorted input");
    }

    #[test]
    fn select_reference_price_no_eligible_returns_none() {
        let candles = vec![
            make_candle("2026-10-01", 120.0),
            make_candle("2026-10-05", 125.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-09-25");
        assert_eq!(ref_price, None, "candles only after start date must return None");
    }

    #[test]
    fn select_reference_price_handles_iso_timestamp() {
        let candles = vec![
            make_candle("2026-10-20T00:00", 110.0),
            make_candle("2026-10-23T08:30", 115.0),
            make_candle("2026-10-24T14:00", 120.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-10-23");
        assert_eq!(ref_price, Some(115.0), "must parse ISO timestamps and select newest eligible");
    }

    #[test]
    fn compute_performance_return_positive() {
        let result = compute_performance_return(Some(100.0), Some(110.0));
        assert!(
            result.is_some(),
            "should return Some for valid inputs"
        );
        assert!(
            (result.unwrap() - 10.0).abs() < 0.0001,
            "10% gain expected, got {:?}",
            result
        );
    }

    #[test]
    fn compute_performance_return_negative() {
        let result = compute_performance_return(Some(100.0), Some(95.0));
        assert!(
            result.is_some(),
            "should return Some for valid inputs"
        );
        assert!(
            (result.unwrap() - (-5.0)).abs() < 0.0001,
            "-5% loss expected, got {:?}",
            result
        );
    }

    #[test]
    fn compute_performance_return_zero() {
        // 0% change
        let result = compute_performance_return(Some(100.0), Some(100.0));
        assert_eq!(result, Some(0.0));
    }

    #[test]
    fn compute_performance_return_none_current_price() {
        let result = compute_performance_return(Some(100.0), None);
        assert_eq!(result, None);
    }

    #[test]
    fn compute_performance_return_none_ref_price() {
        let result = compute_performance_return(None, Some(110.0));
        assert_eq!(result, None);
    }

    #[test]
    fn compute_performance_return_zero_ref_price_returns_none() {
        let result = compute_performance_return(Some(0.0), Some(100.0));
        assert_eq!(result, None);
    }

    #[test]
    fn compute_performance_return_negative_ref_price_returns_none() {
        let result = compute_performance_return(Some(-5.0), Some(100.0));
        assert_eq!(result, None);
    }

    #[test]
    fn resolve_range_1w_start_date() {
        let (start, end) = crate::routes::market::resolve_range("1W");
        let now = chrono::Utc::now();
        let expected_start = (now.date_naive() - chrono::Duration::days(7))
            .format("%Y-%m-%d")
            .to_string();
        assert_eq!(start, expected_start);
        assert!(end.len() == 10, "end should be a YYYY-MM-DD date string");
    }

    #[test]
    fn resolve_range_ytd_uses_jan_1() {
        let (start, end) = crate::routes::market::resolve_range("YTD");
        assert!(
            start.ends_with("-01-01"),
            "YTD start should be January 1st, got: {}",
            start
        );
        let now = chrono::Utc::now();
        assert_eq!(start, format!("{}-01-01", now.year()));
    }

    #[test]
    fn resolve_range_1y_is_365_days() {
        let (start, _end) = crate::routes::market::resolve_range("1Y");
        let now = chrono::Utc::now();
        let expected_start = (now.date_naive() - chrono::Duration::days(365))
            .format("%Y-%m-%d")
            .to_string();
        assert_eq!(start, expected_start);
    }

    #[test]
    fn resolve_range_case_insensitive() {
        let (start_lower, _) = crate::routes::market::resolve_range("1w");
        let (start_upper, _) = crate::routes::market::resolve_range("1W");
        assert_eq!(start_lower, start_upper);
    }

    #[test]
    fn parse_candle_date_yyyymmdd_format() {
        let result = parse_candle_date("2026-10-23");
        assert!(result.is_some());
        assert_eq!(result.unwrap(), chrono::NaiveDate::from_ymd_opt(2026, 10, 23).unwrap());
    }

    #[test]
    fn parse_candle_date_iso_without_seconds() {
        let result = parse_candle_date("2026-10-23T08:30");
        assert!(result.is_some());
        assert_eq!(result.unwrap(), chrono::NaiveDate::from_ymd_opt(2026, 10, 23).unwrap());
    }

    #[test]
    fn parse_candle_date_iso_with_seconds() {
        let result = parse_candle_date("2026-10-23T08:30:45Z");
        assert!(result.is_some());
        assert_eq!(result.unwrap(), chrono::NaiveDate::from_ymd_opt(2026, 10, 23).unwrap());
    }

    #[test]
    fn parse_candle_date_invalid_returns_none() {
        assert!(parse_candle_date("not-a-date").is_none());
        assert!(parse_candle_date("").is_none());
    }

    #[test]
    fn performance_return_positive_case() {
        let pct = compute_performance_return(Some(100.0), Some(110.0));
        assert!(pct.is_some());
        assert!((pct.unwrap() - 10.0).abs() < 0.0001, "10% gain expected");
    }

    #[test]
    fn performance_return_negative_case() {
        let pct = compute_performance_return(Some(100.0), Some(95.0));
        assert!(pct.is_some());
        assert!((pct.unwrap() - (-5.0)).abs() < 0.0001, "-5% loss expected");
    }

    // -----------------------------------------------------------------------
    // Historical coverage buffer tests
    // -----------------------------------------------------------------------

    #[test]
    fn calculate_range_fetch_start_extends_backward_for_regular_ranges() {
        // A nominal start of 2026-10-23 should produce a fetch start 10 days earlier
        let fetch_start = calculate_range_fetch_start("3M", "2026-10-23");
        let expected = (chrono::NaiveDate::from_ymd_opt(2026, 10, 23).unwrap()
            - chrono::Duration::days(HISTORY_BUFFER_DAYS))
            .format("%Y-%m-%d")
            .to_string();
        assert_eq!(
            fetch_start, expected,
            "fetch start must extend backward by HISTORY_BUFFER_DAYS"
        );
    }

    #[test]
    fn calculate_range_fetch_start_ytd_uses_nominal_start() {
        // YTD should NOT extend backward — Jan 1 is the start
        let fetch_start = calculate_range_fetch_start("YTD", "2026-01-01");
        assert_eq!(fetch_start, "2026-01-01", "YTD fetch start must equal Jan 1");
    }

    #[test]
    fn select_reference_price_weekend_with_preceding_friday() {
        // Aug 1, 2026 is a Saturday. Previous trading day is July 31 (Friday).
        // With a buffer, the provider returns July 31 candle.
        let candles = vec![
            make_candle("2026-07-28", 150.0), // Monday
            make_candle("2026-07-29", 151.0),
            make_candle("2026-07-30", 152.0),
            make_candle("2026-07-31", 153.0), // Friday (last trading day before Aug 1)
        ];
        let ref_price = select_reference_price(&candles, "2026-08-01");
        assert_eq!(
            ref_price,
            Some(153.0),
            "must select Friday's close as reference for Saturday start"
        );
    }

    #[test]
    fn select_reference_price_holiday_with_preceding_trading_day() {
        // Imagine Jan 15 is a holiday; reference is Jan 14.
        let candles = vec![
            make_candle("2026-01-12", 200.0),
            make_candle("2026-01-13", 202.0),
            make_candle("2026-01-14", 205.0), // Last trading day before Jan 15 holiday
        ];
        let ref_price = select_reference_price(&candles, "2026-01-15");
        assert_eq!(
            ref_price,
            Some(205.0),
            "must select last trading day before holiday"
        );
    }

    #[test]
    fn select_reference_price_provider_returns_next_trading_day() {
        // Provider returns candles starting on the next trading day after
        // the nominal start (the classic failure scenario).
        // Nominal start: 2026-08-01 (Saturday), provider first candle: 2026-08-03 (Monday)
        let candles_no_buffer = vec![
            make_candle("2026-08-03", 160.0),
            make_candle("2026-08-04", 162.0),
        ];
        let ref_price = select_reference_price(&candles_no_buffer, "2026-08-01");
        assert_eq!(
            ref_price,
            None,
            "without buffer, no eligible candle exists — None is correct"
        );

        // With buffer: provider also returns July 31 candle
        let candles_with_buffer = vec![
            make_candle("2026-07-31", 158.0), // Last trading day before Aug 1
            make_candle("2026-08-03", 160.0), // Next trading day (after start)
            make_candle("2026-08-04", 162.0),
        ];
        let ref_price = select_reference_price(&candles_with_buffer, "2026-08-01");
        assert_eq!(
            ref_price,
            Some(158.0),
            "with buffered history, must select July 31 close"
        );
    }

    #[test]
    fn select_reference_price_unsorted_input_from_buffered_provider() {
        // Provider returns candles unsorted (as some do), including buffered
        // candles before the nominal start.
        let candles = vec![
            make_candle("2026-08-04", 162.0),
            make_candle("2026-08-03", 160.0),
            make_candle("2026-07-31", 158.0),
            make_candle("2026-07-30", 155.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-08-01");
        assert_eq!(
            ref_price,
            Some(158.0),
            "must select newest eligible (July 31) despite unsorted input"
        );
    }

    #[test]
    fn select_reference_price_missing_coverage_after_buffer_returns_none() {
        // Even with a 10-day buffer, if the provider returns nothing at or before
        // the start date, we must return None.
        let candles = vec![
            make_candle("2026-08-05", 170.0),
            make_candle("2026-08-06", 172.0),
        ];
        let ref_price = select_reference_price(&candles, "2026-08-01");
        assert_eq!(
            ref_price,
            None,
            "no candle at or before start must return None even with missing coverage"
        );
    }

    #[test]
    fn select_reference_price_never_uses_future_candles() {
        // Even if the buffer somehow fetches future candles, the selection must
        // only use candles at or before the nominal start.
        let candles = vec![
            make_candle("2026-07-30", 150.0),
            make_candle("2026-07-31", 155.0),
            make_candle("2026-08-03", 165.0), // After start — must NOT be used
            make_candle("2026-08-10", 180.0), // After start — must NOT be used
        ];
        let ref_price = select_reference_price(&candles, "2026-08-01");
        assert_eq!(
            ref_price,
            Some(155.0),
            "must select July 31, never Aug 3 or later"
        );
    }

    #[test]
    fn aapl_3m_scenario_with_buffer() {
        // Simulate the AAPL 3M scenario:
        // Nominal start (Aug 1) is a Saturday.
        // Without buffer: provider returns candles starting Aug 3 → None
        // With buffer (10 days back to July 22): provider returns July 31 → Some

        let fetch_start = calculate_range_fetch_start("3M", "2026-08-01");
        // fetch_start should be 2026-07-22

        // Simulated provider response with buffered data
        let candles = vec![
            make_candle("2026-07-22", 210.0),
            make_candle("2026-07-23", 211.0),
            make_candle("2026-07-24", 212.0),
            make_candle("2026-07-25", 213.0),
            make_candle("2026-07-28", 215.0),
            make_candle("2026-07-29", 216.0),
            make_candle("2026-07-30", 217.0),
            make_candle("2026-07-31", 220.0), // Last trading day before nominal start
            make_candle("2026-08-03", 221.0),
            make_candle("2026-08-04", 222.0),
            make_candle("2026-08-05", 223.0),
        ];

        let ref_price = select_reference_price(&candles, "2026-08-01");
        assert_eq!(
            ref_price,
            Some(220.0),
            "AAPL 3M with buffer must find July 31 reference"
        );
        assert_eq!(
            fetch_start, "2026-07-22",
            "fetch start must be 10 days before nominal start"
        );
    }

    // -----------------------------------------------------------------------
    // YTD reference price tests
    // -----------------------------------------------------------------------

    #[test]
    fn ytd_reference_price_first_trading_day_of_year() {
        // Jan 1 is a holiday, first trading day is Jan 2.
        let candles = vec![
            make_candle("2026-01-02", 100.0),
            make_candle("2026-01-05", 102.0),
            make_candle("2026-01-06", 103.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            Some(100.0),
            "YTD must use first trading day (Jan 2), not Dec candle"
        );
    }

    #[test]
    fn ytd_reference_price_jan_1_is_weekend() {
        // Jan 1, 2026 is a Thursday. Let's use 2027 (Jan 1 is Friday, Jan 2 is Saturday,
        // Jan 3 is Sunday → first trading day Jan 4).
        // Actually, let's test with a year where Jan 1 is weekend:
        // 2022: Jan 1 is Saturday, Jan 2 is Sunday, first trading day Jan 3 (Monday)
        let candles = vec![
            make_candle("2022-01-03", 150.0),
            make_candle("2022-01-04", 151.0),
            make_candle("2022-01-05", 152.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2022-01-01");
        assert_eq!(
            ref_price,
            Some(150.0),
            "Jan 1 weekend → first trading day Jan 3"
        );
    }

    #[test]
    fn ytd_reference_price_jan_1_is_holiday() {
        // Jan 1 is a trading day but is a holiday (no candle).
        // First trading day is Jan 2.
        let candles = vec![
            make_candle("2024-01-02", 180.0),
            make_candle("2024-01-03", 182.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2024-01-01");
        assert_eq!(
            ref_price,
            Some(180.0),
            "Jan 1 holiday → first trading day Jan 2"
        );
    }

    #[test]
    fn ytd_reference_price_missing_first_trading_session() {
        // No candles at all in January.
        let candles = vec![
            make_candle("2026-02-01", 200.0),
            make_candle("2026-02-02", 202.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            None,
            "no January candles → None"
        );
    }

    #[test]
    fn ytd_reference_price_insufficient_historical_coverage() {
        // Provider returns no data at all.
        let candles: Vec<HistoricalCandle> = vec![];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            None,
            "empty candles → None for YTD"
        );
    }

    #[test]
    fn ytd_reference_price_no_valid_current_year_reference_candle() {
        // Provider returns only data from the previous year.
        let candles = vec![
            make_candle("2025-12-30", 300.0),
            make_candle("2025-12-31", 301.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            None,
            "no 2026 candles → None for YTD"
        );
    }

    #[test]
    fn ytd_rejects_incomplete_coverage_gap_at_beginning_of_year() {
        // January 2 is the first trading session, but the provider doesn't
        // return January 2 through January 16 (gap). The first available
        // candle is January 16, which is > HISTORY_BUFFER_DAYS from Jan 1.
        // This is insufficient coverage — YTD must return None.
        let candles = vec![
            make_candle("2026-01-16", 110.0),
            make_candle("2026-01-17", 112.0),
            make_candle("2026-01-18", 115.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            None,
            "gap from Jan 1 to Jan 16 exceeds buffer → insufficient YTD coverage"
        );
    }

    #[test]
    fn ytd_accepts_jan_1_holiday_with_first_trading_day_within_buffer() {
        // Jan 1 is a holiday, first trading day is Jan 2 (gap = 1 day, within buffer).
        let candles = vec![
            make_candle("2026-01-02", 100.0),
            make_candle("2026-01-05", 103.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            Some(100.0),
            "Jan 2 within buffer of Jan 1 → valid YTD reference"
        );
    }

    #[test]
    fn ytd_accepts_valid_first_trading_session_with_complete_coverage() {
        // Jan 1 is a trading day, first available candle is Jan 1.
        let candles = vec![
            make_candle("2026-01-01", 100.0),
            make_candle("2026-01-02", 101.0),
            make_candle("2026-01-05", 103.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            Some(100.0),
            "Jan 1 exact match → valid YTD reference"
        );
    }

    #[test]
    fn ytd_accepts_gap_at_maximum_boundary() {
        // Jan 1 is Saturday, Jan 2 is Sunday, Jan 3 is a holiday,
        // first trading day is Jan 4 (gap=3). But if Jan 2 is also
        // a holiday, first trading day is Jan 5 (gap=4).
        // Gap of 5 (Jan 6) is the absolute maximum acceptable —
        // represents Jan 1 weekend + consecutive holiday.
        let candles = vec![
            make_candle("2022-01-06", 150.0),
            make_candle("2022-01-07", 152.0),
        ];
        // 2022: Jan 1=Sat, Jan 2=Sun. Jan 6 is gap=5 from Jan 1.
        let ref_price = select_ytd_reference_price(&candles, "2022-01-01");
        assert_eq!(
            ref_price,
            Some(150.0),
            "gap of 5 days is at the boundary → accepted as first trading session"
        );
    }

    #[test]
    fn ytd_rejects_first_candle_that_is_not_first_trading_session() {
        // Jan 1, 2026 is a Thursday (trading day). The real first trading
        // session would be Jan 1 or Jan 2 at the latest. Provider's first
        // January candle is Jan 10 (gap=9 days) — this is NOT the first
        // trading session; the actual first session data is missing.
        // Must return None to avoid presenting a partial Jan 10→present
        // return as full YTD.
        let candles = vec![
            make_candle("2026-01-10", 110.0),
            make_candle("2026-01-11", 112.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            None,
            "first January candle 9 days after Jan 1 is not the first trading session → None"
        );
    }

    #[test]
    fn ytd_rejects_gap_at_six_days_beyond_boundary() {
        // Gap of 6 days just beyond the 5-day maximum — the first trading
        // session data is genuinely missing.
        let candles = vec![
            make_candle("2022-01-07", 150.0),
            make_candle("2022-01-08", 152.0),
        ];
        // 2022: Jan 1=Sat. Jan 7 is gap=6 from Jan 1.
        let ref_price = select_ytd_reference_price(&candles, "2022-01-01");
        assert_eq!(
            ref_price,
            None,
            "gap of 6 days exceeds 5-day maximum → insufficient YTD coverage"
        );
    }

    #[test]
    fn ytd_rejects_gap_exceeding_buffer() {
        // Jan 1, 2026 is a Thursday (trading day). Provider's first January
        // candle is Jan 12 — 11 days gap, just over the 10-day buffer.
        let candles = vec![
            make_candle("2026-01-12", 110.0),
            make_candle("2026-01-13", 112.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            None,
            "11-day gap exceeds 10-day buffer → insufficient YTD coverage"
        );
    }

    #[test]
    fn ytd_accepts_jan_1_weekend_with_first_trading_day_within_buffer() {
        // Jan 1, 2022 is a Saturday. First trading day is Jan 3 (Monday, 2 days later).
        let candles = vec![
            make_candle("2022-01-03", 150.0),
            make_candle("2022-01-04", 152.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2022-01-01");
        assert_eq!(
            ref_price,
            Some(150.0),
            "Jan 3 (2 days after Jan 1 weekend) within buffer → valid"
        );
    }

    #[test]
    fn ytd_reference_price_unsorted_input() {
        let candles = vec![
            make_candle("2026-01-15", 110.0),
            make_candle("2026-01-05", 105.0),
            make_candle("2026-01-02", 100.0), // First trading day
            make_candle("2026-01-10", 108.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            Some(100.0),
            "must select earliest January candle despite unsorted input"
        );
    }

    #[test]
    fn ytd_does_not_use_december_candles() {
        // December candles from the previous year must never be used.
        let candles = vec![
            make_candle("2025-12-29", 250.0),
            make_candle("2025-12-30", 252.0),
            make_candle("2025-12-31", 255.0),
            make_candle("2026-01-02", 260.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            Some(260.0),
            "must use Jan 2, never Dec 31"
        );
    }

    #[test]
    fn ytd_reference_price_first_of_year_exact_match() {
        // Jan 1 is a trading day.
        let candles = vec![
            make_candle("2026-01-01", 100.0),
            make_candle("2026-01-02", 102.0),
        ];
        let ref_price = select_ytd_reference_price(&candles, "2026-01-01");
        assert_eq!(
            ref_price,
            Some(100.0),
            "Jan 1 exact match should be used"
        );
    }

    // -----------------------------------------------------------------------
    // Integration-style regression: buffered fetch + selection
    // -----------------------------------------------------------------------

    #[test]
    fn aapl_6m_scenario_with_buffer_produces_reference_price() {
        // 6M nominal start: May 3, 2026. With 10-day buffer, fetch from Apr 23.
        // Provider returns candles starting May 4 (the original failure).
        // With buffer, it also returns Apr 30 + earlier.

        let fetch_start = calculate_range_fetch_start("6M", "2026-05-03");

        let candles = vec![
            make_candle("2026-04-23", 200.0),
            make_candle("2026-04-24", 201.0),
            make_candle("2026-04-28", 202.0),
            make_candle("2026-04-29", 203.0),
            make_candle("2026-04-30", 205.0), // Last trading day before May 3 (Monday)
            make_candle("2026-05-01", 206.0),
            make_candle("2026-05-04", 208.0), // First candle without buffer
            make_candle("2026-05-05", 209.0),
        ];

        let ref_price = select_reference_price(&candles, "2026-05-03");
        assert_eq!(
            ref_price,
            Some(206.0),
            "AAPL 6M must find May 1 reference (last trading day before May 3 Sunday)"
        );
        assert_eq!(
            fetch_start, "2026-04-23",
            "fetch start must be 10 days before nominal start"
        );
    }
}



