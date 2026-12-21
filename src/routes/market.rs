use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use chrono::Datelike;
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json;

use crate::api::market::{
    CandleResponse, MarketAssetResponse, MarketDataErrorResponse, MarketDetailsResponse,
    MarketHistoryResponse, MarketQuoteResponse, MarketSearchResponse,
};
use crate::models::AssetProfile;
use crate::models::asset_metadata::AssetClass;
use crate::services::provider_rate_limit::RateLimitSource;
use crate::state::AppState;

#[derive(Deserialize)]
pub struct MarketSearchQuery {
    pub q: String,
    pub asset_type: Option<String>,
}

#[derive(Deserialize)]
pub struct MarketQuoteQuery {
    pub symbol: String,
    pub provider_id: Option<String>,
    pub provider: Option<String>,
    pub asset_type: Option<String>,
    pub exchange: Option<String>,
}

#[derive(Deserialize)]
pub struct MarketHistoryQuery {
    pub symbol: String,
    pub range: Option<String>,
    pub provider_id: Option<String>,
    pub provider: Option<String>,
    pub asset_type: Option<String>,
    pub exchange: Option<String>,
}

#[derive(Deserialize)]
pub struct MarketDetailsQuery {
    pub symbol: String,
    pub provider_id: Option<String>,
    pub provider: Option<String>,
    pub asset_type: Option<String>,
    pub range: Option<String>,
    pub exchange: Option<String>,
}

fn parse_asset_class(raw: &str) -> Option<AssetClass> {
    match raw.to_lowercase().as_str() {
        "crypto" => Some(AssetClass::Crypto),
        "stock" => Some(AssetClass::Stock),
        "etf" => Some(AssetClass::Etf),
        "commodity" => Some(AssetClass::Commodity),
        "forex" => Some(AssetClass::Forex),
        "index" => Some(AssetClass::Index),
        _ => None,
    }
}

pub fn resolve_range(range: &str) -> (String, String) {
    let now = chrono::Utc::now();
    let today = now.format("%Y-%m-%d").to_string();
    let range_lower = range.to_lowercase();

    if range_lower == "1d" {
        let start = now.date_naive().format("%Y-%m-%d").to_string();
        return (start, today);
    }

    let days = match range_lower.as_str() {
        "1w" => 7,
        "1m" => 30,
        "3m" => 90,
        "6m" => 180,
        "1y" => 365,
        "2y" => 730,
        "5y" => 1825,
        "max" => 3650,
        "ytd" => {
            let start = format!("{}-01-01", now.year());
            return (start, today);
        }
        _ => 30,
    };

    let start = (now.date_naive() - chrono::Duration::days(days))
        .format("%Y-%m-%d")
        .to_string();
    (start, today)
}

fn candles_from_historical(
    candles: Vec<crate::providers::provider::HistoricalCandle>,
) -> Vec<CandleResponse> {
    candles
        .into_iter()
        .map(|c| CandleResponse {
            date: c.date,
            open: c.close,
            high: c.high,
            low: c.low,
            close: c.close,
            volume: None,
        })
        .collect()
}

pub async fn market_search(
    Query(params): Query<MarketSearchQuery>,
    State(state): State<AppState>,
) -> Json<MarketSearchResponse> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=market_search", rid);
    let t0 = std::time::Instant::now();

    let asset_type = params.asset_type.as_deref().and_then(parse_asset_class);
    let cache_key = format!("{}:{:?}", params.q, asset_type);

    eprintln!("[ENTER] service=AssetSearch::search");
    let assets = state.asset_search.search(&params.q, asset_type).await;
    eprintln!(
        "[EXIT] service=AssetSearch::search elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    let mut results: Vec<MarketAssetResponse> =
        assets.into_iter().map(MarketAssetResponse::from).collect();
    enrich_market_results(&state, &mut results).await;
    let count = results.len();
    eprintln!(
        "[EXIT] route=market_search elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    Json(MarketSearchResponse {
        query: params.q,
        count,
        assets: results,
    })
}

async fn enrich_market_results(state: &AppState, assets: &mut [MarketAssetResponse]) {
    for result in assets.iter_mut() {
        if result.id.is_none() {
            if let Ok(Some(db_asset)) = state
                .asset_search
                .find_by_symbol(&result.symbol, &result.provider)
                .await
            {
                result.id = db_asset.id;
            } else {
                let is_crypto =
                    crate::services::asset_type_norm::is_crypto_asset_type(&result.asset_type);
                if is_crypto {
                    if let Ok(Some(db_asset)) = state
                        .asset_search
                        .find_by_provider_id(&result.provider, &result.provider_id)
                        .await
                    {
                        result.id = db_asset.id;
                    }
                } else if let Ok(Some(db_asset)) =
                    state.asset_search.find_by_symbol_any(&result.symbol).await
                {
                    result.id = db_asset.id;
                }
            }
        }
    }
}

pub async fn market_quote(
    Query(params): Query<MarketQuoteQuery>,
    State(state): State<AppState>,
) -> Result<Json<Option<MarketQuoteResponse>>, StatusCode> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=market_quote", rid);
    let t0 = std::time::Instant::now();

    let ticker = crate::services::ticker_norm::normalize(&params.symbol);
    if let Some(ref pid) = params.provider_id {
        eprintln!(
            "[market-quote] symbol={} provider_id={}",
            params.symbol, pid
        );
    }

    eprintln!("[ENTER] service=QuoteService::get_quote");
    let asset_type = params.asset_type.unwrap_or_else(|| "Stock".to_string());
    let mut identity = crate::models::AssetIdentity::new(
        ticker,
        params.provider.unwrap_or_default(),
        params.provider_id.unwrap_or_default(),
        asset_type,
    );
    if let Some(ref exch) = params.exchange {
        identity = identity.with_exchange(exch.clone());
    }
    let result = state.quote_service.get_quote(&identity).await;
    eprintln!(
        "[EXIT] service=QuoteService::get_quote elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    let response = match result {
        Ok(Some(q)) => Ok(Json(Some(
            Into::<crate::models::MarketQuote>::into(q).into(),
        ))),
        Ok(None) => Ok(Json(None)),
        Err(_) => Ok(Json(None)),
    };

    eprintln!(
        "[EXIT] route=market_quote elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    response
}

pub async fn market_history(
    Query(params): Query<MarketHistoryQuery>,
    State(state): State<AppState>,
) -> Result<Json<Option<MarketHistoryResponse>>, (StatusCode, Json<MarketDataErrorResponse>)> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=market_history", rid);
    let t0 = std::time::Instant::now();

    let ticker = crate::services::ticker_norm::normalize(&params.symbol);
    let range = params.range.as_deref().unwrap_or("1M");
    let (start, end) = resolve_range(range);

    eprintln!("[ENTER] service=AssetSearch::search");
    let assets = state.asset_search.search(&params.symbol, None).await;
    eprintln!(
        "[EXIT] service=AssetSearch::search elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    let asset = match (&params.provider, &params.provider_id) {
        (Some(provider), Some(provider_id)) => assets
            .into_iter()
            .find(|a| a.provider == *provider && a.provider_id == *provider_id)
            .unwrap_or_else(|| AssetProfile {
                symbol: ticker.clone(),
                name: ticker.clone(),
                asset_type: params.asset_type.unwrap_or_else(|| "Stock".to_string()),
                exchange: None,
                currency: None,
                provider: provider.clone(),
                provider_id: provider_id.clone(),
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
            }),
        _ => assets.into_iter().next().unwrap_or_else(|| AssetProfile {
            symbol: ticker.clone(),
            name: ticker.clone(),
            asset_type: params.asset_type.unwrap_or_else(|| "Stock".to_string()),
            exchange: None,
            currency: None,
            provider: String::new(),
            provider_id: String::new(),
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
        }),
    };

    eprintln!("[ENTER] service=HistoryService::get_history");
    let history = state
        .history_service
        .get_history(
            &{
                let mut hist_identity = crate::models::AssetIdentity::new(
                    ticker,
                    asset.provider.clone(),
                    asset.provider_id.clone(),
                    asset.asset_type.clone(),
                );
                if let Some(ref exch) = params.exchange {
                    if !exch.is_empty() {
                        hist_identity = hist_identity.with_exchange(exch.clone());
                    }
                }
                hist_identity
            },
            range,
            &start,
            &end,
        )
        .await;
    eprintln!(
        "[EXIT] service=HistoryService::get_history elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    match history {
        Ok(Some(h)) => {
            let candles = h
                .candles
                .into_iter()
                .map(|c| CandleResponse {
                    date: c.timestamp,
                    open: c.open,
                    high: c.high,
                    low: c.low,
                    close: c.close,
                    volume: c.volume,
                })
                .collect();
            eprintln!(
                "[EXIT] route=market_history elapsed_ms={}",
                t0.elapsed().as_millis()
            );
            Ok(Json(Some(MarketHistoryResponse {
                symbol: params.symbol,
                candles,
                currency: h.currency,
                unit: h.unit,
            })))
        }
        Ok(None) | Err(_) => {
            eprintln!(
                "[EXIT] route=market_history elapsed_ms={}",
                t0.elapsed().as_millis()
            );
            if let Some(error) = state.provider_manager.current_provider_status() {
                return Err((StatusCode::SERVICE_UNAVAILABLE, Json(error)));
            }
            Ok(Json(None))
        }
    }
}

pub async fn market_details(
    Query(params): Query<MarketDetailsQuery>,
    State(state): State<AppState>,
) -> Result<Json<Option<MarketDetailsResponse>>, (StatusCode, Json<MarketDataErrorResponse>)> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=market_details", rid);
    eprintln!("[MARKET_DETAILS_V2] market_details endpoint reached");
    let t0 = std::time::Instant::now();

    let ticker = crate::services::ticker_norm::normalize(&params.symbol);
    let provider = params.provider.clone().unwrap_or_default();
    let provider_id = params.provider_id.clone().unwrap_or_default();
    let asset_type = params.asset_type.unwrap_or_else(|| "Stock".to_string());

    eprintln!(
        "[MARKET_DETAILS_V2] symbol={} provider={} provider_id={} asset_type={}",
        ticker, provider, provider_id, asset_type
    );

    let asset_metadata = match state
        .provider_manager
        .get_metadata(&ticker, &provider, &provider_id, &asset_type, params.exchange.as_deref())
        .await
    {
        Ok(Some(meta)) => meta,
        Ok(None) => {
            eprintln!("[MARKET_DETAILS_V2] profile_not_found");
            eprintln!(
                "[market-details] asset_not_found elapsed_ms={}",
                t0.elapsed().as_millis()
            );
            eprintln!(
                "[EXIT] route=market_details elapsed_ms={}",
                t0.elapsed().as_millis()
            );
            return Ok(Json(None));
        }
        Err(e) => {
            eprintln!("[MARKET_DETAILS_V2] profile_error={}", e);
            eprintln!(
                "[market-details] profile_service error: {} elapsed_ms={}",
                e,
                t0.elapsed().as_millis()
            );
            eprintln!(
                "[EXIT] route=market_details elapsed_ms={}",
                t0.elapsed().as_millis()
            );
            if let Some(error) = state.provider_manager.current_provider_status() {
                return Err((StatusCode::SERVICE_UNAVAILABLE, Json(error)));
            }
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(MarketDataErrorResponse {
                    code: "INTERNAL_ERROR".to_string(),
                    message: "An unexpected error occurred while fetching market data.".to_string(),
                    provider: None,
                }),
            ));
        }
    };

    let asset_response = MarketAssetResponse::from(asset_metadata.clone());

    let quote_key = match (&params.provider, &params.provider_id) {
        (Some(_), Some(provider_id)) => format!("{}|{}", ticker, provider_id),
        _ => ticker.clone(),
    };
    eprintln!(
        "[cache-key] quote_cache_key={} provider_request_symbol={}",
        quote_key, ticker
    );

    eprintln!("[ENTER] service=QuoteService::get_quote");
    let mut quote_identity = crate::models::AssetIdentity::new(
        ticker.clone(),
        params.provider.clone().unwrap_or_default(),
        params.provider_id.clone().unwrap_or_default(),
        asset_metadata.asset_class.as_str().to_string(),
    );
    if asset_metadata.exchange.is_empty() {
        if let Some(ref exch) = params.exchange {
            quote_identity = quote_identity.with_exchange(exch.clone());
        }
    } else {
        quote_identity = quote_identity.with_exchange(asset_metadata.exchange.clone());
    }
    let quote_result = state.quote_service.get_quote(&quote_identity).await;
    eprintln!(
        "[EXIT] service=QuoteService::get_quote elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    let quote_response = match quote_result {
        Ok(Some(q)) => Some(Into::<crate::models::MarketQuote>::into(q).into()),
        Ok(None) => None,
        Err(_) => None,
    };

    let range = params.range.as_deref().unwrap_or("1M");
    let (start, end) = resolve_range(range);
    let ttl = crate::cache::market_db_cache::MarketDbCache::ttl_for_range(&start, &end);
    let mut candles = Vec::new();

    eprintln!("[ENTER] service=HistoryService::get_history");
    let history = state
        .history_service
        .get_history(
            &{
                let mut hist_identity = crate::models::AssetIdentity::new(
                    ticker.clone(),
                    asset_metadata.provider.clone(),
                    asset_metadata.provider_id.clone(),
                    asset_metadata.asset_class.as_str().to_string(),
                );
                if asset_metadata.exchange.is_empty() {
                    if let Some(ref exch) = params.exchange {
                        hist_identity = hist_identity.with_exchange(exch.clone());
                    }
                } else {
                    hist_identity = hist_identity.with_exchange(asset_metadata.exchange.clone());
                }
                hist_identity
            },
            range,
            &start,
            &end,
        )
        .await;
    eprintln!(
        "[EXIT] service=HistoryService::get_history elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    if let Ok(Some(h)) = history {
        candles = h
            .candles
            .into_iter()
            .map(|c| CandleResponse {
                date: c.timestamp,
                open: c.open,
                high: c.high,
                low: c.low,
                close: c.close,
                volume: c.volume,
            })
            .collect();
    }

    eprintln!(
        "[MARKET-DETAILS-METADATA-SOURCE] fdv={:?} circulating_supply={:?} market_cap_rank={:?} total_supply={:?} max_supply={:?} genesis_date={:?}",
        asset_metadata.fdv,
        asset_metadata.circulating_supply,
        asset_metadata.market_cap_rank,
        asset_metadata.total_supply,
        asset_metadata.max_supply,
        asset_metadata.genesis_date
    );
    eprintln!(
        "[market-details] history elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    eprintln!(
        "[market-details] serialization elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    eprintln!(
        "[market-details] total elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    eprintln!(
        "[MARKET-DETAILS-BEFORE-RESPONSE] fdv={:?} circulating_supply={:?} market_cap_rank={:?} total_supply={:?} max_supply={:?} genesis_date={:?}",
        asset_metadata.fdv,
        asset_metadata.circulating_supply,
        asset_metadata.market_cap_rank,
        asset_metadata.total_supply,
        asset_metadata.max_supply,
        asset_metadata.genesis_date
    );
    eprintln!(
        "[EXIT] route=market_details elapsed_ms={}",
        t0.elapsed().as_millis()
    );

    let response = MarketDetailsResponse {
        asset: asset_response,
        quote: quote_response,
        candles,
        fdv: asset_metadata.fdv,
        circulating_supply: asset_metadata.circulating_supply,
        market_cap_rank: asset_metadata.market_cap_rank,
        total_supply: asset_metadata.total_supply,
        max_supply: asset_metadata.max_supply,
        genesis_date: asset_metadata.genesis_date,
        debug_version: Some("market_details_v2".to_string()),
    };
    eprintln!(
        "[MARKET-DETAILS-SERIALIZED] {}",
        serde_json::to_string(&response).unwrap_or_default()
    );
    Ok(Json(Some(response)))
}

#[derive(serde::Serialize)]
pub struct CacheStatsResponse {
    pub cache: crate::cache::MarketDbCacheStats,
    pub coalesced_requests: u64,
}

pub async fn market_cache_stats(State(state): State<AppState>) -> Json<CacheStatsResponse> {
    Json(CacheStatsResponse {
        cache: state.market_cache.stats(),
        coalesced_requests: state.provider_manager.coalesced_count(),
    })
}

#[derive(serde::Serialize)]
pub struct ProviderStatusResponse {
    pub providers: Vec<ProviderStatusItem>,
}

#[derive(serde::Serialize)]
pub struct ProviderStatusItem {
    pub provider: String,
    pub status: &'static str,
    pub source: Option<&'static str>,
    pub retry_after_seconds: Option<u64>,
}

pub async fn provider_status(State(state): State<AppState>) -> Json<ProviderStatusResponse> {
    let states = state.provider_manager.all_rate_limit_states();
    let providers = states
        .into_iter()
        .map(|s| {
            let (status, source, retry_after_seconds) = if s.is_limited() {
                let source_str = match s.source {
                    Some(RateLimitSource::Local) => "local",
                    Some(RateLimitSource::Provider) => "provider",
                    None => "unknown",
                };
                let retry = s.retry_after.map(|d| d.as_secs());
                ("rate_limited", Some(source_str), retry)
            } else {
                ("available", None, None)
            };
            ProviderStatusItem {
                provider: s.provider,
                status,
                source,
                retry_after_seconds,
            }
        })
        .collect();
    Json(ProviderStatusResponse { providers })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_range_1d_returns_single_day() {
        let (start, end) = resolve_range("1D");
        let start_date = chrono::NaiveDate::parse_from_str(&start, "%Y-%m-%d").unwrap();
        let end_date = chrono::NaiveDate::parse_from_str(&end, "%Y-%m-%d").unwrap();
        assert_eq!(
            start_date, end_date,
            "1D must start and end on the same day"
        );
        assert_eq!(start, end, "1D logical range is a single day");
    }

    #[test]
    fn resolve_range_1w_returns_seven_days() {
        let (start, end) = resolve_range("1W");
        let start_date = chrono::NaiveDate::parse_from_str(&start, "%Y-%m-%d").unwrap();
        let end_date = chrono::NaiveDate::parse_from_str(&end, "%Y-%m-%d").unwrap();
        let days = (end_date - start_date).num_days();
        assert_eq!(
            days, 7,
            "1W must span exactly 7 days, got {} days from {} to {}",
            days, start, end
        );
    }

    #[test]
    fn resolve_range_1m_returns_thirty_days() {
        let (start, end) = resolve_range("1M");
        let start_date = chrono::NaiveDate::parse_from_str(&start, "%Y-%m-%d").unwrap();
        let end_date = chrono::NaiveDate::parse_from_str(&end, "%Y-%m-%d").unwrap();
        let days = (end_date - start_date).num_days();
        assert_eq!(
            days, 30,
            "1M must span exactly 30 days, got {} days from {} to {}",
            days, start, end
        );
    }

    #[test]
    fn resolve_range_1y_returns_365_days() {
        let (start, end) = resolve_range("1Y");
        let start_date = chrono::NaiveDate::parse_from_str(&start, "%Y-%m-%d").unwrap();
        let end_date = chrono::NaiveDate::parse_from_str(&end, "%Y-%m-%d").unwrap();
        let days = (end_date - start_date).num_days();
        assert_eq!(
            days, 365,
            "1Y must span exactly 365 days, got {} days from {} to {}",
            days, start, end
        );
    }

    #[test]
    fn resolve_range_case_insensitive() {
        let (start_lower, end_lower) = resolve_range("1d");
        let (start_upper, end_upper) = resolve_range("1D");
        assert_eq!(
            start_lower, start_upper,
            "case should not affect start date"
        );
        assert_eq!(end_lower, end_upper, "case should not affect end date");
    }

    #[test]
    fn resolve_range_other_ranges_unchanged() {
        let (start_1w, end_1w) = resolve_range("1W");
        let (start_1m, end_1m) = resolve_range("1M");
        let (start_3m, end_3m) = resolve_range("3M");
        let (start_6m, end_6m) = resolve_range("6M");
        let (start_ytd, end_ytd) = resolve_range("YTD");
        let (start_1y, end_1y) = resolve_range("1Y");

        let now = chrono::Utc::now();
        let today = now.format("%Y-%m-%d").to_string();

        assert_eq!(end_1w, today);
        assert_eq!(end_1m, today);
        assert_eq!(end_3m, today);
        assert_eq!(end_6m, today);
        assert_eq!(end_ytd, today);
        assert_eq!(end_1y, today);

        assert!(start_1m < start_1w, "1M must start earlier than 1W");
        assert!(start_3m < start_1m, "3M must start earlier than 1M");
        assert!(start_6m < start_3m, "6M must start earlier than 3M");
        assert!(start_1y < start_6m, "1Y must start earlier than 6M");
    }
}
