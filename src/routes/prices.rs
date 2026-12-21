use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use rand::Rng;
use serde::Deserialize;
use serde::Serialize;
use std::time::Duration;

use crate::api::error::{AppErrorResponse, map_anyhow_error};
use crate::models::MarketQuote;
use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;
use crate::state::AppState;

#[derive(Deserialize)]
pub struct PricesQuery {
    tickers: String,
}

#[derive(Deserialize)]
pub struct HistoryQuery {
    ticker: String,
    date: String,
}

#[derive(Serialize)]
pub struct HistoricalCloseResponse {
    pub ticker: String,
    pub date: String,
    pub close_price: Option<f64>,
    pub currency: Option<CurrencyCode>,
    pub unit: MoneyUnit,
}

pub async fn prices(
    Query(params): Query<PricesQuery>,
    State(state): State<AppState>,
) -> Result<Json<Vec<MarketQuote>>, axum::http::StatusCode> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!("[RID={}] [ENTER] route=prices", rid);
    let t0 = std::time::Instant::now();

    let tickers: Vec<String> = params
        .tickers
        .split(',')
        .map(|s| crate::services::ticker_norm::normalize(s))
        .filter(|s| !s.is_empty())
        .collect();

    let mut all_quotes = Vec::new();

    for ticker in tickers {
        let asset = state
            .asset_search
            .find_by_symbol_any(&ticker)
            .await
            .unwrap_or(None);
        let (provider, provider_id, asset_type) = match &asset {
            Some(a) => (
                a.provider.clone(),
                a.provider_id.clone(),
                crate::services::asset_type_norm::normalize_asset_type(&ticker, &a.asset_type)
                    .as_str()
                    .to_string(),
            ),
            None => (
                String::new(),
                String::new(),
                crate::services::asset_type_norm::normalize_asset_type(&ticker, "").as_str().to_string(),
            ),
        };
        let identity = crate::models::AssetIdentity::new(
            ticker.clone(),
            &provider,
            &provider_id,
            &asset_type,
        );
        eprintln!("[ENTER] service=QuoteService::get_quote");
        match state.quote_service.get_quote(&identity).await {
            Ok(Some(q)) => all_quotes.push(q.into()),
            Ok(None) => {
                eprintln!(
                    "[route] prices no quote for ticker={} provider={} provider_id={}",
                    ticker, provider, provider_id
                );
            }
            Err(e) => {
                eprintln!(
                    "[route] prices error for ticker={} provider={} provider_id={} error={}",
                    ticker, provider, provider_id, e
                );
            }
        }
        eprintln!(
            "[EXIT] service=QuoteService::get_quote elapsed_ms={}",
            t0.elapsed().as_millis()
        );
    }

    eprintln!(
        "[EXIT] route=prices elapsed_ms={}",
        t0.elapsed().as_millis()
    );
    Ok(Json(all_quotes))
}

pub async fn prices_history(
    Query(params): Query<HistoryQuery>,
    State(state): State<AppState>,
) -> Json<HistoricalCloseResponse> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!(
        "[RID={}] [diag][route] prices_history CALLED ticker={:?} date={:?}",
        rid, params.ticker, params.date
    );

    let resolution = state
        .market_service
        .historical
        .resolve_many(&[(
            crate::services::ticker_norm::normalize(&params.ticker),
            params.date.clone(),
        )])
        .await;

    let close_price = match resolution.into_result() {
        Ok(prices) => {
            let price = prices.into_iter().next().map(|(_, p)| p);
            eprintln!(
                "[RID={}] [diag][route] prices_history SUCCESS ticker={:?} date={:?} close_price={:?}",
                rid, params.ticker, params.date, price
            );
            price
        }
        Err(e) => {
            eprintln!(
                "[RID={}] [diag][route] prices_history FAILED ticker={:?} date={:?} error={}",
                rid, params.ticker, params.date, e
            );
            None
        }
    };

    let ticker_norm = crate::services::ticker_norm::normalize(&params.ticker);
    let asset = state
        .asset_search
        .find_by_symbol_any(&ticker_norm)
        .await
        .unwrap_or(None);
    let (provider, provider_id, asset_type) = match &asset {
        Some(a) => (
            a.provider.clone(),
            a.provider_id.clone(),
            crate::services::asset_type_norm::normalize_asset_type(&ticker_norm, &a.asset_type)
                .as_str()
                .to_string(),
        ),
        None => (
            String::new(),
            String::new(),
            crate::services::asset_type_norm::normalize_asset_type(&ticker_norm, "")
                .as_str()
                .to_string(),
        ),
    };
    let identity = crate::models::AssetIdentity::new(
        &ticker_norm,
        &provider,
        &provider_id,
        &asset_type,
    );
    let (currency, unit) = match state.asset_profile_service.get_or_refresh(&identity).await {
        Ok(Some(profile)) => {
            let currency = crate::services::exchange_norm::normalize_currency(
                profile.exchange.as_deref().unwrap_or(""),
                profile.currency.as_deref(),
            );
            let unit = crate::services::exchange_norm::money_unit_for_provider_exchange(
                &profile.provider,
                profile.exchange.as_deref().unwrap_or(""),
            );
            (currency, unit)
        }
        _ => (None, MoneyUnit::Standard),
    };

    Json(HistoricalCloseResponse {
        ticker: params.ticker,
        date: params.date,
        close_price,
        currency,
        unit,
    })
}

#[derive(Deserialize)]
pub struct RefreshRequest {
    pub tickers: Vec<String>,
}

#[derive(Serialize)]
pub struct RefreshResponse {
    pub today_date: String,
    pub yesterday_date: String,
    pub assets: usize,
}

#[derive(Serialize)]
pub struct RefreshStatusResponse {
    pub today_date: String,
    pub yesterday_date: String,
    pub last_refresh: Option<String>,
    pub is_current: bool,
    pub can_refresh: bool,
    pub cooldown_remaining_secs: u64,
    pub is_empty: bool,
    pub cooldown_seconds: u64,
}

#[derive(Serialize)]
pub struct ManualRefreshResponse {
    pub refreshed: bool,
    pub cooldown: bool,
    pub cooldown_remaining_secs: u64,
    pub today_date: String,
    pub yesterday_date: String,
    pub last_refresh: Option<String>,
    pub is_current: bool,
    pub can_refresh: bool,
    pub is_empty: bool,
}

/// Read-only status: snapshot freshness, last-updated timestamp, and the
/// remaining cooldown for manual refresh. The frontend polls this to render
/// the "last updated" label, refresh status, and cooldown countdown without
/// triggering any network fetches.
pub async fn refresh_status(State(state): State<AppState>) -> Json<RefreshStatusResponse> {
    let status = state.market_service.refresh_status().await;
    Json(RefreshStatusResponse {
        today_date: status.today_date,
        yesterday_date: status.yesterday_date,
        last_refresh: status.last_refresh,
        is_current: status.is_current,
        can_refresh: status.can_refresh,
        cooldown_remaining_secs: status.cooldown_remaining_secs,
        is_empty: status.is_empty,
        cooldown_seconds: crate::services::price_snapshot::REFRESH_COOLDOWN_SECS,
    })
}

/// Manual refresh with the server-side cooldown enforced. The backend is the
/// authority: if the cooldown has not elapsed, `cooldown` is true and no
/// network call is made. Otherwise the full A/B/C refresh runs and
/// `last_refresh` is stamped.
pub async fn manual_refresh(
    State(state): State<AppState>,
    Json(body): Json<RefreshRequest>,
) -> Result<Json<ManualRefreshResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let tickers: Vec<String> = body
        .tickers
        .into_iter()
        .filter(|t| !t.trim().is_empty())
        .collect();

    match state.market_service.manual_refresh(&tickers).await {
        Ok(result) => Ok(Json(ManualRefreshResponse {
            refreshed: result.refreshed,
            cooldown: result.cooldown,
            cooldown_remaining_secs: result.cooldown_remaining_secs,
            today_date: result.status.today_date,
            yesterday_date: result.status.yesterday_date,
            last_refresh: result.status.last_refresh,
            is_current: result.status.is_current,
            can_refresh: result.status.can_refresh,
            is_empty: result.status.is_empty,
        })),
        Err(e) => {
            eprintln!("[route] manual refresh failed: {:#}", e);
            let (status, response) = map_anyhow_error(e);
            Err((status, Json(response)))
        }
    }
}

/// Lightweight background refresh: update only today's current prices, with no
/// historical API calls. Returns whether the update happened (false when a
/// full structural refresh is required first, e.g. a new UTC day).
pub async fn refresh_current(
    State(state): State<AppState>,
    Json(body): Json<RefreshRequest>,
) -> Result<Json<RefreshCurrentResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let tickers: Vec<String> = body
        .tickers
        .into_iter()
        .map(|t| crate::services::ticker_norm::normalize(&t))
        .filter(|t| !t.is_empty())
        .collect();

    match state.market_service.refresh_current_prices(&tickers).await {
        Ok(updated) => Ok(Json(RefreshCurrentResponse { updated })),
        Err(e) => {
            eprintln!("[route] current-price refresh failed: {:#}", e);
            let (status, response) = map_anyhow_error(e);
            Err((status, Json(response)))
        }
    }
}

#[derive(Serialize)]
pub struct RefreshCurrentResponse {
    pub updated: bool,
}

/// Full structural refresh for the given portfolio tickers. Implements the
/// startup A/B/C cases (first launch, next-day rollover, skipped days). The
/// client calls this on launch and whenever the portfolio changes. The manual
/// cooldown is NOT enforced here so automatic startup refresh is never blocked.
pub async fn refresh(
    State(state): State<AppState>,
    Json(body): Json<RefreshRequest>,
) -> Result<Json<RefreshResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let tickers: Vec<String> = body
        .tickers
        .into_iter()
        .map(|t| crate::services::ticker_norm::normalize(&t))
        .filter(|t| !t.is_empty())
        .collect();

    match state.market_service.refresh_prices(&tickers).await {
        Ok(()) => {
            let snap = state.market_service.snapshot.snapshot().await;
            Ok(Json(RefreshResponse {
                today_date: snap.today_date,
                yesterday_date: snap.yesterday_date,
                assets: snap.assets.len(),
            }))
        }
        Err(e) => {
            eprintln!("[route] snapshot refresh failed: {:#}", e);
            let (status, response) = map_anyhow_error(e);
            Err((status, Json(response)))
        }
    }
}
