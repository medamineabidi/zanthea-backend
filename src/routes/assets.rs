use axum::extract::{Json, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use chrono::Duration;
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;
use tokio::time::timeout;

use crate::api::asset::{
    AssetCatalogResponse, AssetDetailsResponse, AssetLogoResponse, AssetLookupResponse,
    AssetSearchResponse, AssetSearchResult,
};
use crate::api::error::{AppErrorResponse, map_anyhow_error};
use crate::api::market::MarketDataErrorResponse;
use crate::database::repositories::asset_repo::{Asset, AssetRepository};
use crate::services::asset_details;
use crate::state::AppState;

async fn enrich_with_ids(state: &AppState, assets: &mut [AssetSearchResult]) {
    for result in assets.iter_mut() {
        let is_crypto = crate::services::asset_type_norm::is_crypto_asset_type(&result.asset_type);
        if is_crypto {
            let primary = state
                .asset_search
                .find_by_provider_id(&result.provider, &result.provider_id)
                .await;
            if let Ok(Some(db_asset)) = primary {
                if result.id.is_none() {
                    result.id = db_asset.id;
                }
                if result.logo_url.is_none() {
                    result.logo_url = db_asset.logo_url.clone();
                }
                apply_catalog_name(result, &db_asset);
            } else {
                let canonical_id = state
                    .asset_search
                    .resolve_canonical_crypto_id(&result.symbol)
                    .await;
                let fallback = if let Some(cg_id) = canonical_id {
                    state
                        .asset_search
                        .find_by_provider_id("CoinGecko", &cg_id)
                        .await
                } else {
                    state
                        .asset_search
                        .find_by_symbol(&result.symbol, &result.provider)
                        .await
                };
                if let Ok(Some(db_asset)) = fallback {
                    if result.id.is_none() {
                        result.id = db_asset.id;
                    }
                    if result.logo_url.is_none() {
                        result.logo_url = db_asset.logo_url.clone();
                    }
                    apply_catalog_name(result, &db_asset);
                }
            }
            continue;
        }
        if let Ok(Some(db_asset)) = state
            .asset_search
            .find_by_symbol(&result.symbol, &result.provider)
            .await
        {
            if result.id.is_none() {
                result.id = db_asset.id;
            }
            if result.logo_url.is_none() {
                result.logo_url = db_asset.logo_url.clone();
            }
            apply_catalog_name(result, &db_asset);
        } else if let Ok(Some(db_asset_any)) =
            state.asset_search.find_by_symbol_any(&result.symbol).await
        {
            if result.id.is_none() {
                result.id = db_asset_any.id;
            }
            if result.logo_url.is_none() {
                result.logo_url = db_asset_any.logo_url.clone();
            }
            apply_catalog_name(result, &db_asset_any);
        }
    }
}

fn apply_catalog_name(
    result: &mut AssetSearchResult,
    db_asset: &crate::database::repositories::asset_repo::Asset,
) {
    if let Some(ref catalog_name) = db_asset.catalog_name {
        if !catalog_name.is_empty() && catalog_name != &result.name {
            let merged =
                crate::services::ticker_norm::merge_authoritative_name(&result.name, catalog_name);
            if !merged.is_empty() {
                result.name = merged;
            }
        }
    }
}

#[derive(Deserialize)]
pub struct SearchQuery {
    pub q: String,
    pub asset_type: Option<String>,
}

#[derive(Deserialize)]
pub struct DetailsQuery {
    pub id: Option<i64>,
    pub provider: String,
    pub provider_id: String,
    pub asset_type: String,
    pub range: Option<String>,
    pub asset_name: Option<String>,
    pub exchange: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ResolveRequest {
    pub ticker: String,
    pub provider: String,
    pub provider_id: String,
    pub asset_type: String,
    pub asset_name: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResolveResponse {
    pub assetId: i64,
}

pub async fn resolve_asset(
    State(state): State<AppState>,
    Json(params): Json<ResolveRequest>,
) -> Result<Json<ResolveResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=resolve_asset", rid);
    let ticker = crate::services::ticker_norm::normalize(&params.ticker);
    let provider = params.provider.clone();
    let provider_id = params.provider_id.clone();
    eprintln!(
        "[RID={}] [RESOLVE] ticker={} provider={} provider_id={} asset_type={} asset_name={:?}",
        rid, ticker, provider, provider_id, params.asset_type, params.asset_name
    );

    let resolved_name = params.asset_name.clone().unwrap_or_else(|| ticker.clone());

    let asset_input = Asset {
        id: None,
        symbol: ticker.clone(),
        name: resolved_name,
        asset_type: params.asset_type.clone(),
        currency: None,
        exchange: None,
        provider_id: provider_id.clone(),
        provider: provider.clone(),
        market_cap_rank: None,
        logo_url: None,
        catalog_name: None,
        updated_at: chrono::Utc::now().to_rfc3339(),
    };

    eprintln!(
        "[RID={}] [RESOLVE] reconciling logical asset identity...",
        rid
    );
    let asset = state
        .asset_search
        .reconcile_asset_identity(&asset_input)
        .await
        .map_err(|e| {
            eprintln!("[RID={}] [RESOLVE] reconcile failed: {}", rid, e);
            let (status, response) = map_anyhow_error(e);
            (status, Json(response))
        })?;

    let id = asset.id.unwrap_or(0);
    eprintln!(
        "[RID={}] [RESOLVE] reconciled id={} provider={} provider_id={}",
        rid, id, asset.provider, asset.provider_id
    );

    Ok(Json(ResolveResponse { assetId: id }))
}

pub async fn asset_search(
    Query(params): Query<SearchQuery>,
    State(state): State<AppState>,
) -> Json<AssetSearchResponse> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=assets_search", rid);
    let t0 = std::time::Instant::now();

    let asset_type = params
        .asset_type
        .and_then(|t| match t.to_lowercase().as_str() {
            "crypto" => Some(crate::models::asset_metadata::AssetClass::Crypto),
            "stock" => Some(crate::models::asset_metadata::AssetClass::Stock),
            "etf" => Some(crate::models::asset_metadata::AssetClass::Etf),
            "commodity" => Some(crate::models::asset_metadata::AssetClass::Commodity),
            "forex" => Some(crate::models::asset_metadata::AssetClass::Forex),
            "index" => Some(crate::models::asset_metadata::AssetClass::Index),
            _ => None,
        });

    eprintln!("[ENTER] service=AssetSearch::search");
    let assets = state.asset_search.search(&params.q, asset_type).await;
    eprintln!(
        "[EXIT] service=AssetSearch::search elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    let mut results: Vec<AssetSearchResult> = assets.into_iter().map(Into::into).collect();
    enrich_with_ids(&state, &mut results).await;

    let logo_resolver = state.asset_profile_service.logo_resolver().clone();
    let asset_search = state.asset_search.clone();

    // Synchronously resolve logos for the top results that are missing them.
    // This uses the existing LogoResolver (Logo.dev) for Stock/ETF/Commodity.
    // Crypto logos are already enriched via enrich_top_crypto_logo in search_inner.
    // All calls are concurrent with a overall timeout to bound latency.
    let top_enrichment_count = std::cmp::min(15, results.len());
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        async {
            let mut tasks: Vec<(usize, tokio::task::JoinHandle<Option<String>>)> = Vec::new();
            for (idx, result) in results.iter().enumerate() {
                if idx >= top_enrichment_count {
                    break;
                }
                if result.logo_url.is_some() {
                    continue;
                }
                let symbol = result.symbol.clone();
                let asset_type = result.asset_type.clone();
                let resolver = logo_resolver.clone();
                let task = tokio::spawn(async move {
                    resolver.resolve(&symbol, &asset_type).await
                });
                tasks.push((idx, task));
            }

            for (idx, task) in tasks {
                match task.await {
                    Ok(url) => {
                        if let Some(ref url) = url {
                            results[idx].logo_url = Some(url.clone());
                            // Persist to DB for future searches
                            let symbol = results[idx].symbol.clone();
                            let provider = results[idx].provider.clone();
                            let provider_id = results[idx].provider_id.clone();
                            let asset_type = results[idx].asset_type.clone();
                            asset_search
                                .update_asset_logo(&symbol, &provider, &provider_id, url)
                                .await;
                            asset_search
                                .invalidate_asset(&symbol, &provider, &provider_id, &asset_type)
                                .await;
                        }
                    }
                    Err(_) => {}
                }
            }
        },
    )
    .await;

    // Background persistence: update DB for any remaining candidates that didn't
    // get enriched synchronously (bounded to avoid blocking the response).
    let remaining_candidates = results
        .iter()
        .filter(|r| r.logo_url.is_none())
        .skip(15)
        .take(10)
        .cloned()
        .collect::<Vec<_>>();

    if !remaining_candidates.is_empty() {
        let asset_search_clone = asset_search.clone();
        let logo_resolver_clone = logo_resolver.clone();
        let child_rid = rid.clone();
        tokio::spawn(async move {
            crate::trace::set_request_id(child_rid);
            for candidate in remaining_candidates {
                if let Some(url) = logo_resolver_clone
                    .resolve(&candidate.symbol, &candidate.asset_type)
                    .await
                {
                    asset_search_clone
                        .update_asset_logo(
                            &candidate.symbol,
                            &candidate.provider,
                            &candidate.provider_id,
                            &url,
                        )
                        .await;
                    asset_search_clone
                        .invalidate_asset(
                            &candidate.symbol,
                            &candidate.provider,
                            &candidate.provider_id,
                            &candidate.asset_type,
                        )
                        .await;
                }
            }
        });
    }

    let count = results.len();

    eprintln!(
        "[EXIT] route=assets_search elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    Json(AssetSearchResponse {
        query: params.q,
        count,
        assets: results,
    })
}

pub async fn asset_catalog(State(state): State<AppState>) -> Json<AssetCatalogResponse> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=assets_catalog", rid);
    let t0 = Instant::now();

    eprintln!("[ENTER] service=AssetSearch::catalog");
    let assets = state.asset_search.catalog().await;
    eprintln!(
        "[EXIT] service=AssetSearch::catalog elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    eprintln!(
        "[EXIT] route=assets_catalog elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    Json(AssetCatalogResponse {
        version: 2,
        count: assets.len(),
        assets: assets.into_iter().map(Into::into).collect(),
    })
}

pub async fn asset_logos(State(state): State<AppState>) -> Json<Vec<AssetLogoResponse>> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=assets_logos", rid);
    let t0 = Instant::now();

    let db = state.db.lock().await;
    let repo = crate::database::repositories::SqliteAssetRepository::new(Arc::new(db.pool.clone()));
    drop(db);
    let assets = repo.list().await.unwrap_or_default();
    let logos: Vec<AssetLogoResponse> = assets
        .into_iter()
        .map(|a| AssetLogoResponse {
            symbol: a.symbol,
            logo_url: a.logo_url,
        })
        .collect();

    eprintln!(
        "[RID={}] [EXIT] route=assets_logos count={} elapsed_ms={}",
        rid,
        logos.len(),
        t0.elapsed().as_millis()
    );
    Json(logos)
}

pub async fn asset_lookup(
    Path(symbol): Path<String>,
    State(state): State<AppState>,
) -> Result<Json<AssetLookupResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=assets_lookup", rid);
    let ticker = crate::services::ticker_norm::normalize(&symbol);
    let asset = if let Some(canonical_pid) = state
        .asset_search
        .resolve_canonical_crypto_id(&ticker)
        .await
    {
        let found = state
            .asset_search
            .find_by_provider_id("CoinGecko", &canonical_pid)
            .await
            .ok()
            .flatten();
        if found.is_some() {
            found
        } else {
            state
                .asset_search
                .find_by_symbol_any(&ticker)
                .await
                .ok()
                .flatten()
        }
    } else {
        state
            .asset_search
            .find_by_symbol_any(&ticker)
            .await
            .map_err(|e| {
                eprintln!("[RID={}] [route] asset_lookup error: {}", rid, e);
                let (status, response) = map_anyhow_error(e);
                (status, Json(response))
            })?
    };

    match asset {
        Some(a) => Ok(Json(a.into())),
        None => Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("asset not found")),
        )),
    }
}

pub async fn asset_details(
    Path(symbol): Path<String>,
    Query(params): Query<DetailsQuery>,
    State(state): State<AppState>,
) -> Result<Response, (StatusCode, Json<MarketDataErrorResponse>)> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=assets_details", rid);
    eprintln!(
        "[ASSET_DETAILS_ROUTE] symbol={} provider={} provider_id={} asset_type={}",
        symbol, params.provider, params.provider_id, params.asset_type
    );
    let t0 = Instant::now();
    let ticker = crate::services::ticker_norm::normalize(&symbol);

    eprintln!(
        "[RID={}] [asset-details-request]\nticker={}\nid={:?}\nprovider={}\nprovider_id={}\nasset_type={}\nrange={:?}",
        rid,
        ticker,
        params.id,
        params.provider,
        params.provider_id,
        params.asset_type,
        params.range
    );

    // Safety: if provider and provider_id are both empty, restore them from
    // the SQLite registry. Try find_by_id first (if id was provided), then
    // fall back to find_by_symbol_any. If identity cannot be resolved, return
    // a 400 with a clear error instead of hanging for 15 seconds on a provider
    // fetch with an empty provider name.
    let (resolved_provider, resolved_provider_id) = if params.provider.is_empty()
        && params.provider_id.is_empty()
    {
        let restored = if let Some(id) = params.id {
            state.asset_search.find_by_id(id).await.ok().flatten()
        } else {
            None
        };

        let restored = if restored.is_some() {
            restored
        } else {
            state
                .asset_search
                .find_by_symbol_any(&ticker)
                .await
                .ok()
                .flatten()
        };

        match restored {
            Some(asset) if !asset.provider.is_empty() && !asset.provider_id.is_empty() => {
                eprintln!(
                    "[details] identity restored from SQLite ticker={} provider={} provider_id={}",
                    ticker, asset.provider, asset.provider_id
                );
                (asset.provider, asset.provider_id)
            }
            _ => {
                eprintln!(
                    "[RID={}] [details] ERROR: Asset provider identity missing for ticker={} id={:?}",
                    rid, ticker, params.id
                );
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(MarketDataErrorResponse {
                        code: "INVALID_REQUEST".to_string(),
                        message: "Asset provider identity missing".to_string(),
                        provider: None,
                    }),
                ));
            }
        }
    } else {
        (params.provider.clone(), params.provider_id.clone())
    };

    let request_name = params.asset_name.as_ref().map(|s| s.as_str()).unwrap_or("");
    eprintln!(
        "[asset-name] request_name={:?} resolved_provider={} resolved_provider_id={}",
        request_name, resolved_provider, resolved_provider_id
    );
    if !request_name.is_empty() && !resolved_provider.is_empty() && !resolved_provider_id.is_empty()
    {
        let search_asset = crate::database::repositories::asset_repo::Asset {
            id: params.id,
            symbol: ticker.clone(),
            name: request_name.to_string(),
            asset_type: params.asset_type.clone(),
            currency: None,
            exchange: None,
            provider_id: resolved_provider_id.clone(),
            provider: resolved_provider.clone(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        let _ = state
            .asset_search
            .reconcile_asset_identity(&search_asset)
            .await;
    }

    let result = asset_details::resolve_asset_details(
        &ticker,
        &resolved_provider,
        &resolved_provider_id,
        &params.asset_type,
        &state,
        Some(&state.asset_search),
        false,
        &rid,
    )
    .await;

    match result {
        Some(mut details) => {
            if !request_name.is_empty()
                && request_name.to_uppercase() != details.name.to_uppercase()
            {
                eprintln!(
                    "[name-override] replacing provider name={:?} with search result name={:?}",
                    details.name, request_name
                );
                details.name = request_name.to_string();
            }
            let provider = details.provider.clone();

            let db_asset = state
                .asset_search
                .find_by_symbol(&ticker, &resolved_provider)
                .await
                .ok()
                .flatten();

            let asset_id = if let Some(ref asset) = db_asset {
                asset.id
            } else {
                eprintln!("[details] asset not found in DB, creating from details");
                let new_asset = Asset {
                    id: None,
                    symbol: details.ticker.clone(),
                    name: details.name.clone(),
                    asset_type: details.asset_type.clone(),
                    currency: None,
                    exchange: None,
                    provider_id: details.provider_id.clone(),
                    provider: details.provider.clone(),
                    market_cap_rank: None,
                    logo_url: details.logo_url.clone(),
                    catalog_name: None,
                    updated_at: chrono::Utc::now().to_rfc3339(),
                };
                let reconciled = state
                    .asset_search
                    .reconcile_asset_identity(&new_asset)
                    .await;
                let mut id = reconciled.ok().and_then(|a| a.id);
                if id.is_none() {
                    id = state
                        .asset_search
                        .find_by_symbol(&ticker, &resolved_provider)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|a| a.id);
                }
                if id.is_none() {
                    id = state
                        .asset_search
                        .find_by_symbol_any(&ticker)
                        .await
                        .ok()
                        .flatten()
                        .and_then(|a| a.id);
                }
                id
            };

            eprintln!(
                "[details] final asset id={:?} asset_type={} symbol={}",
                asset_id, details.asset_type, details.ticker
            );
            eprintln!("[details] requesting history");

            let range = params.range.as_deref().unwrap_or("1M");
            eprintln!("[resolve-range] input={}", range);
            let (start, end) = crate::routes::market::resolve_range(range);
            eprintln!("[resolve-range] resolved start={} end={}", start, end);
            eprintln!(
                "[details] symbol={} provider={} provider_id={} range={}",
                ticker, resolved_provider, resolved_provider_id, range
            );

            let identity = crate::models::AssetIdentity::new(
                ticker.clone(),
                resolved_provider.clone(),
                resolved_provider_id.clone(),
                &params.asset_type,
            )
            .with_exchange(
                db_asset
                    .as_ref()
                    .and_then(|a| a.exchange.clone())
                    .unwrap_or_else(|| params.exchange.clone().unwrap_or_default()),
            );

            let now = chrono::Utc::now();
            let start = start;
            let end = end;

            eprintln!(
                "[history-query] BEFORE SQL range={} start={} end={} ticker={} provider={} provider_id={}",
                range, start, end, identity.symbol, identity.provider, identity.provider_id
            );

            let candles = match state
                .history_service
                .get_history(&identity, range, &start, &end)
                .await
            {
                Ok(Some(history)) => {
                    eprintln!("[details] history returned");
                    eprintln!("[details] candles={}", history.candles.len());
                    if let Some(first) = history.candles.first() {
                        eprintln!("[history] first_date={}", first.timestamp);
                    }
                    if let Some(last) = history.candles.last() {
                        eprintln!("[history] last_date={}", last.timestamp);
                    }
                    history
                        .candles
                        .into_iter()
                        .map(|c| crate::api::asset::CandleResponse {
                            asset_id: asset_id,
                            date: c.timestamp,
                            open: c.open,
                            high: c.high,
                            low: c.low,
                            close: c.close,
                            volume: c.volume,
                        })
                        .collect()
                }
                _ => {
                    eprintln!("[details] history returned");
                    eprintln!("[details] candles=0");
                    Vec::new()
                }
            };
            eprintln!(
                "[DETAILS SERVICE] candles={} first={:?} last={:?}",
                candles.len(),
                candles.first().map(|c| &c.date),
                candles.last().map(|c| &c.date),
            );
            eprintln!("[history-check] after map candles.len()={}", candles.len());
            eprintln!(
                "[ASSET_DETAILS_HISTORY] provider={} provider_id={} candles_count={}",
                identity.provider,
                identity.provider_id,
                candles.len()
            );

            eprintln!(
                "[details-response] candles_count={} elapsed_ms={}",
                candles.len(),
                t0.elapsed().as_millis()
            );

            eprintln!(
                "[pre-response] market_cap={:?} fdv={:?} circulating_supply={:?} market_cap_rank={:?} total_supply={:?} max_supply={:?} candles.len()={}",
                details.market_cap,
                details.fdv,
                details.circulating_supply,
                details.market_cap_rank,
                details.total_supply,
                details.max_supply,
                candles.len()
            );

            let (current_price, day_change, day_change_percent) =
                if let Some(price) = details.current_price {
                    (Some(price), details.day_change, details.day_change_percent)
                } else if candles.len() >= 2 {
                    let last = &candles[candles.len() - 1];
                    let prev = &candles[candles.len() - 2];
                    let price = last.close;
                    let change_percent = ((last.close - prev.close) / prev.close) * 100.0;
                    eprintln!(
                        "[quote] derived from candles price={} change_percent={}",
                        price, change_percent
                    );
                    (Some(price), None, Some(change_percent))
                } else if let Some(last) = candles.last() {
                    eprintln!(
                        "[quote] derived price from single candle price={}",
                        last.close
                    );
                    (Some(last.close), None, None)
                } else {
                    (None, None, None)
                };
            eprintln!(
                "[quote] after fallback current_price={:?} day_change={:?} day_change_percent={:?}",
                current_price, day_change, day_change_percent
            );

            eprintln!(
                "[details-assembly] history_loaded={} quote_loaded={} profile_loaded={}",
                !candles.is_empty(),
                current_price.is_some(),
                !details.name.is_empty()
            );
            eprintln!(
                "[LOCAL DETAILS] symbol={} provider={} provider_id={} asset_type={} fdv={:?} circulating_supply={:?} market_cap_rank={:?} total_supply={:?} max_supply={:?} genesis_date={:?}",
                ticker, details.provider, details.provider_id, details.asset_type,
                details.fdv,
                details.circulating_supply,
                details.market_cap_rank,
                details.total_supply,
                details.max_supply,
                details.genesis_date
            );

            let response = AssetDetailsResponse {
                asset: crate::api::asset::AssetResponse {
                    id: asset_id,
                    symbol: details.ticker,
                    name: details.name,
                    asset_type: details.asset_type,
                    exchange: db_asset.as_ref().and_then(|a| a.exchange.clone()),
                    currency: details.currency.as_ref().map(|c| c.as_str().to_string()),
                    provider: details.provider,
                    provider_id: details.provider_id,
                    logo_url: details.logo_url.clone(),
                },
                quote: Some(crate::api::asset::QuoteResponse {
                    asset_id,
                    price: current_price,
                    change_percent: day_change_percent,
                    market_cap: details.market_cap,
                    volume: details.volume,
                    timestamp: None,
                    currency: details.currency,
                    unit: details.unit,
                    volume_currency: details.volume_currency,
                    market_cap_currency: details.market_cap_currency,
                }),
                candles,
                ath: details.ath,
                atl: details.atl,
                week_52_high: details.week_52_high,
                week_52_low: details.week_52_low,
                pe_ratio: details.pe_ratio,
                beta: details.beta,
                forward_pe: details.forward_pe,
                ev_revenue: details.ev_revenue,
                ev_ebitda: details.ev_ebitda,
                gross_margin: details.gross_margin,
                operating_margin: details.operating_margin,
                net_profit_margin: details.net_profit_margin,
                revenue_growth_yoy: details.revenue_growth_yoy,
                eps_growth_yoy: details.eps_growth_yoy,
                current_ratio: details.current_ratio,
                debt_equity_ratio: details.debt_equity_ratio,
                ipo_date: details.ipo_date,
                sector: details.sector,
                industry: details.industry,
                country: details.country,
                fdv: details.fdv,
                circulating_supply: details.circulating_supply,
                market_cap_rank: details.market_cap_rank,
                total_supply: details.total_supply,
                max_supply: details.max_supply,
                genesis_date: details.genesis_date,
                previous_close: details.previous_close,
                eps: details.eps,
                dividend_yield: details.dividend_yield,
                shares_outstanding: details.shares_outstanding,
                performance_1w: details.performance_1w,
                performance_1m: details.performance_1m,
                performance_3m: details.performance_3m,
                performance_6m: details.performance_6m,
                performance_ytd: details.performance_ytd,
                performance_1y: details.performance_1y,
                currency: details.currency,
                unit: details.unit,
            };
            eprintln!(
                "[response-assembly] quote.price={:?} quote.change_percent={:?} quote.volume={:?}",
                response.quote.as_ref().and_then(|q| q.price),
                response.quote.as_ref().and_then(|q| q.change_percent),
                response.quote.as_ref().and_then(|q| q.volume)
            );

            eprintln!(
                "[details] done elapsed_ms={} provider={}",
                t0.elapsed().as_millis(),
                provider
            );

            eprintln!(
                "[EXIT] route=assets_details elapsed_ms={}",
                t0.elapsed().as_millis()
            );
            eprintln!(
                "[serialize] market_cap={:?} fdv={:?} circulating_supply={:?} candles.len()={}",
                response.quote.as_ref().and_then(|q| q.market_cap),
                details.fdv,
                details.circulating_supply,
                response.candles.len()
            );
            Ok(axum::response::Response::builder()
                .status(StatusCode::OK)
                .header("X-Request-ID", &rid)
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::to_string(&Some(response)).unwrap(),
                ))
                .unwrap())
        }
        None => {
            eprintln!(
                "[ASSET_DETAILS_ROUTE_NULL] symbol={} provider={} provider_id={} asset_type={}",
                ticker, resolved_provider, resolved_provider_id, params.asset_type
            );
            eprintln!(
                "[EXIT] route=assets_details elapsed_ms={}",
                t0.elapsed().as_millis()
            );
            if let Some(error) = state.provider_manager.current_provider_status() {
                return Err((StatusCode::SERVICE_UNAVAILABLE, Json(error)));
            }
            Ok(axum::response::Response::builder()
                .status(StatusCode::OK)
                .header("X-Request-ID", &rid)
                .header("Content-Type", "application/json")
                .body(axum::body::Body::from(
                    serde_json::to_string(&None::<AssetDetailsResponse>).unwrap(),
                ))
                .unwrap())
        }
    }
}
