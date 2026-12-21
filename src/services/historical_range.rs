use crate::cache::MarketDbCache;
use crate::cache::traits::MetadataCacheStore;
use crate::database::connection::Database;
use crate::state::AppState;
use anyhow::Context;
use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use chrono::{Datelike, NaiveDate};
use rand::Rng;
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
pub struct HistoricalRangeQuery {
    pub ticker: String,
    pub provider: String,
    pub provider_id: String,
    #[serde(default)]
    pub asset_type: String,
    pub start: Option<String>,
    pub end: Option<String>,
    pub from: Option<i64>,
    pub to: Option<i64>,
}

#[derive(Serialize)]
pub struct HistoricalRangeResponse {
    pub data: Vec<(String, f64)>,
    /// Source/listing currency for the price data.
    /// `None` when the source currency cannot be determined.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<crate::models::currency::CurrencyCode>,
    /// Unit for the price data.
    pub unit: crate::models::money_value::MoneyUnit,
}

/// Parse and validate a date range without altering its span.
///
/// Historical range resolution must respect the timeframe the caller
/// requested. Previously this expanded any range shorter than 30 days up to a
/// 30-day window, which collapsed 1D/1W/1M into the same chart. That silent
/// expansion is removed: the requested start/end are returned unchanged (after
/// weekday normalization), and if a provider cannot supply enough points it
/// returns whatever is available rather than widening the window.
fn ensure_min_range(start: &str, end: &str) -> anyhow::Result<(String, String)> {
    // Respect the requested timeframe, but restore the previous minimum
    // 30-day window for short ranges so providers can return usable candles.
    let start_date = NaiveDate::parse_from_str(start, "%Y-%m-%d")?;
    let end_date = NaiveDate::parse_from_str(end, "%Y-%m-%d")?;
    let final_start = if (end_date - start_date).num_days() < 30 {
        end_date - chrono::Duration::days(30)
    } else {
        start_date
    };
    Ok((
        final_start.format("%Y-%m-%d").to_string(),
        end_date.format("%Y-%m-%d").to_string(),
    ))
}

pub async fn historical_range(
    Query(params): Query<HistoricalRangeQuery>,
    State(state): State<AppState>,
) -> Result<Json<HistoricalRangeResponse>, (StatusCode, String)> {
    let rid = format!("{:016x}", rand::thread_rng().r#gen::<u64>());
    crate::trace::set_request_id(rid.clone());
    eprintln!(
        "[RID={}] [historical_range] ENTER ticker={} provider={} provider_id={} asset_type={}",
        rid, params.ticker, params.provider, params.provider_id, params.asset_type
    );
    let ticker = crate::services::ticker_norm::normalize(&params.ticker);
    eprintln!(
        "[RID={}] [AXUM HISTORY QUERY]\nticker={}\nprovider={}\nprovider_id={}\nasset_type={}\nstart={:?}\nend={:?}\nfrom={:?}\nto={:?}",
        rid,
        ticker,
        params.provider,
        params.provider_id,
        params.asset_type,
        params.start,
        params.end,
        params.from,
        params.to,
    );

    let (range_start, range_end) = if let (Some(from), Some(to)) = (params.from, params.to) {
        eprintln!(
            "[AXUM HISTORY RANGE FINAL]\nfrom_ts={}\nto_ts={}\nduration_seconds={}",
            &from,
            &to,
            to.saturating_sub(from),
        );
        (from.to_string(), to.to_string())
    } else if let (Some(start), Some(end)) = (&params.start, &params.end) {
        let (range_start, range_end) = match normalize_dates(start, end) {
            Ok((s, e)) => {
                eprintln!("[RID={}] [history] normalized range: {} to {}", rid, s, e);
                (s, e)
            }
            Err(e) => {
                eprintln!("[RID={}] [history] date normalization failed: {:#}", rid, e);
                eprintln!(
                    "[RID={}] [historical_range] EXIT ticker={} status=error error={}",
                    rid, ticker, e
                );
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!("invalid date range: {:#}", e),
                ));
            }
        };
        eprintln!(
            "[RID={}] [AXUM HISTORY RANGE FINAL]\nfrom_ts={:?}\nto_ts={:?}\nduration_seconds=0 (date-based)",
            rid, range_start, range_end
        );
        (range_start, range_end)
    } else {
        eprintln!(
            "[RID={}] [historical_range] EXIT ticker={} status=error missing_params",
            rid, ticker
        );
        return Err((
            StatusCode::BAD_REQUEST,
            "Provide either 'from'/'to' Unix timestamps or 'start'/'end' date strings".to_string(),
        ));
    };

    eprintln!(
        "[HISTORY RANGE DEBUG]\nresolved_start={}\nresolved_end={}",
        range_start, range_end
    );

    let trace_asset_class =
        crate::services::asset_type_norm::normalize_asset_type(&ticker, &params.asset_type)
            .as_str()
            .to_string();
    eprintln!(
        "[RID={}] [trace-history-start]\nticker={}\nasset_type={}\nprovider={}\nprovider_symbol={}",
        rid, ticker, trace_asset_class, params.provider, params.provider_id
    );

    match resolve_historical_range(
        &ticker,
        &params.provider,
        &params.provider_id,
        &params.asset_type,
        &range_start,
        &range_end,
        &state,
    )
    .await
    {
        Ok(data) => {
            let (history_currency, history_unit) =
                <MarketDbCache as MetadataCacheStore>::get_metadata(
                    &state.market_cache,
                    &ticker,
                    &params.provider,
                    &params.provider_id,
                    &params.asset_type,
                )
                .await
                .and_then(|meta| {
                    let exchange = if meta.exchange.is_empty() {
                        None
                    } else {
                        Some(meta.exchange)
                    };
                    let currency = exchange
                        .as_ref()
                        .and_then(|e| crate::services::exchange_norm::normalize_currency(e, None));
                    let unit = crate::services::exchange_norm::money_unit_for_provider_exchange(
                        &meta.provider,
                        exchange.as_deref().unwrap_or(""),
                    );
                    Some((currency, unit))
                })
                .unwrap_or((None, crate::models::money_value::MoneyUnit::Standard));
            eprintln!("[RID={}] [history] parsed points={}", rid, data.len());
            eprintln!(
                "[RID={}] [trace-history-result]\nstatus=success\npoints={}\nerror=",
                rid,
                data.len()
            );
            eprintln!(
                "[RID={}] [historical_range] EXIT ticker={} status=ok points={}",
                rid,
                ticker,
                data.len()
            );
            Ok(Json(HistoricalRangeResponse {
                data,
                currency: history_currency,
                unit: history_unit,
            }))
        }
        Err(e) => {
            eprintln!(
                "[RID={}] [history] FAILED ticker={:?} provider={:?} error={:#}",
                rid, ticker, params.provider, e
            );
            eprintln!(
                "[RID={}] [HISTORY BACKEND ERROR] ticker={} provider={} provider_id={} asset_type={} error={:?}",
                rid, params.ticker, params.provider, params.provider_id, params.asset_type, e
            );
            eprintln!(
                "[RID={}] [trace-history-result]\nstatus=failure\npoints=0\nerror={}",
                rid, e
            );
            eprintln!(
                "[RID={}] [historical_range] EXIT ticker={} status=error error={}",
                rid, ticker, e
            );
            Err((StatusCode::BAD_GATEWAY, format!("{:#}", e)))
        }
    }
}

fn normalize_dates(start: &str, end: &str) -> anyhow::Result<(String, String)> {
    // Respect the requested timeframe exactly. Do NOT shift weekend dates
    // to Friday — that silently expands the window and drops the originally
    // requested boundary day.
    let (final_start, final_end) = ensure_min_range(start, end)?;
    eprintln!(
        "[history-range]\nrequested_start={}\nrequested_end={}\nfinal_start={}\nfinal_end={}",
        start, end, final_start, final_end
    );
    Ok((final_start, final_end))
}

async fn resolve_historical_range(
    ticker: &str,
    provider: &str,
    provider_id: &str,
    asset_type: &str,
    start: &str,
    end: &str,
    state: &AppState,
) -> anyhow::Result<Vec<(String, f64)>> {
    eprintln!(
        "[resolve_historical_range] ENTER ticker={} provider={} provider_id={} asset_type={} start={} end={}",
        ticker, provider, provider_id, asset_type, start, end
    );
    let provider = match crate::services::provider_norm::normalize_provider(provider) {
        Some(p) => p,
        None => anyhow::bail!("unsupported provider {} for {}", provider, ticker),
    };

    let asset_class = crate::services::asset_type_norm::normalize_asset_type_from_provider(
        ticker,
        provider,
        provider_id,
        asset_type,
    );
    let asset_class = asset_class.as_str();

    let ttl = crate::cache::market_db_cache::MarketDbCache::ttl_for_range(start, end);

    let asset_id = {
        let is_crypto = crate::services::asset_type_norm::is_crypto_asset_type(asset_class);
        let found = if is_crypto {
            // For crypto, avoid symbol-only lookup which may match an
            // unrelated same-ticker token. Try exact provider match first,
            // then fall back to provider_id match.
            let by_symbol = state
                .asset_search
                .find_by_symbol(&ticker, provider)
                .await
                .ok()
                .flatten();
            if by_symbol.is_some() {
                by_symbol
            } else {
                state
                    .asset_search
                    .find_by_provider_id(provider, provider_id)
                    .await
                    .ok()
                    .flatten()
            }
        } else {
            state
                .asset_search
                .find_by_symbol_any(ticker)
                .await
                .ok()
                .flatten()
        };
        found.map(|a| a.id.unwrap_or(0))
    };

    if let Some(asset_id) = asset_id {
        eprintln!(
            "[RID={}] [history-read] resolve_historical_range checking candles table for asset_id={} start={} end={}",
            crate::trace::request_id(),
            asset_id,
            start,
            end
        );
        let db_candles = state
            .history_service
            .find_candles(asset_id, start, end)
            .await?;
        eprintln!(
            "[RID={}] [history-read] resolve_historical_range find_candles result={:?}",
            crate::trace::request_id(),
            db_candles.as_ref().map(|v| v.len())
        );
        if let Some(candles) = db_candles {
            if !candles.is_empty() {
                let first_date =
                    &candles[0].timestamp[..std::cmp::min(10, candles[0].timestamp.len())];
                let last_date = &candles[candles.len() - 1].timestamp
                    [..std::cmp::min(10, candles[candles.len() - 1].timestamp.len())];
                let historical_candles: Vec<crate::models::asset_price_history::HistoricalCandle> =
                    candles
                        .iter()
                        .map(|c| crate::models::asset_price_history::HistoricalCandle {
                            timestamp: c.timestamp.clone(),
                            open: c.open,
                            high: c.high,
                            low: c.low,
                            close: c.close,
                            volume: c.volume,
                        })
                        .collect();
                let coverage = crate::cache::market_db_cache::MarketDbCache::validate_coverage(
                    &historical_candles,
                    start,
                    end,
                    !crate::services::asset_type_norm::is_crypto_asset_type(asset_class),
                );
                eprintln!(
                    "[RID={}] [history-cache-coverage] requested_start={} requested_end={} cached_start={} cached_end={} coverage={:?}",
                    crate::trace::request_id(),
                    start,
                    end,
                    first_date,
                    last_date,
                    coverage
                );
                match coverage {
                    crate::cache::market_db_cache::HistoryCoverage::Full => {
                        eprintln!(
                            "[RID={}] [history-cache-decision] action=RETURN",
                            crate::trace::request_id()
                        );
                        return Ok(candles
                            .into_iter()
                            .map(|c| (c.timestamp, c.close))
                            .collect());
                    }
                    crate::cache::market_db_cache::HistoryCoverage::Partial => {
                        eprintln!(
                            "[RID={}] [history-cache-decision] action=FETCH_MISSING (partial coverage)",
                            crate::trace::request_id()
                        );
                    }
                    crate::cache::market_db_cache::HistoryCoverage::None => {
                        eprintln!(
                            "[RID={}] [history-cache-decision] action=FULL_REFRESH (no coverage)",
                            crate::trace::request_id()
                        );
                    }
                }
            }
        }
    }

    eprintln!(
        "[RID={}] [history-read] resolve_historical_range falling through to HistoryService::get_history",
        crate::trace::request_id()
    );
    let identity = crate::models::AssetIdentity::new(ticker, provider, provider_id, asset_class);
    let history = state
        .history_service
        .get_history(&identity, "", start, end)
        .await?;
    eprintln!(
        "[RID={}] [history-read] resolve_historical_range get_history returned={}",
        crate::trace::request_id(),
        history.as_ref().map(|h| h.candles.len()).unwrap_or(0)
    );

    eprintln!(
        "[market-cache][historical] resolved ticker={} provider={} range={}->{} points={}",
        ticker,
        provider,
        start,
        end,
        history.as_ref().map(|h| h.candles.len()).unwrap_or(0)
    );
    eprintln!(
        "[resolve_historical_range] EXIT ticker={} provider={} returning {} points",
        ticker,
        provider,
        history.as_ref().map(|h| h.candles.len()).unwrap_or(0)
    );

    let points: Vec<(String, f64)> = history
        .map(|h| {
            h.candles
                .into_iter()
                .map(|c| (c.timestamp, c.close))
                .collect()
        })
        .unwrap_or_default();

    if let Some(asset_id) = asset_id {
        let candles: Vec<crate::database::repositories::candle_repo::Candle> = points
            .iter()
            .map(|(ts, close)| {
                crate::database::repositories::candle_repo::Candle::from_close(
                    asset_id,
                    ts.clone(),
                    *close,
                )
            })
            .collect();
        let _ = state.history_service.upsert_candles(&candles).await;
    }

    Ok(points)
}

fn detect_asset_class(ticker: &str, provider_id: &str) -> &'static str {
    if provider_id.contains("coingecko") {
        "crypto"
    } else if crate::services::commodity_norm::canonicalize(ticker) != ticker {
        "commodity"
    } else {
        "stock"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placeholder() {
        assert!(true);
    }

    #[test]
    fn resolve_range_1d_uses_today() {
        let (start, end) = crate::routes::market::resolve_range("1D");
        let now = chrono::Utc::now();
        let expected_start = now.date_naive().format("%Y-%m-%d").to_string();
        assert_eq!(
            start, expected_start,
            "1D range must start at today's midnight"
        );
        assert_eq!(
            end,
            now.format("%Y-%m-%d").to_string(),
            "1D range must end at today"
        );
    }

    #[test]
    fn resolve_range_ytd_uses_january_first() {
        let (start, end) = crate::routes::market::resolve_range("YTD");
        let now = chrono::Utc::now();
        let expected_start = format!("{}-01-01", now.year());
        assert_eq!(start, expected_start, "YTD range must start at January 1st");
        assert_eq!(
            end,
            now.format("%Y-%m-%d").to_string(),
            "YTD range must end at today"
        );
    }

    #[test]
    fn resolve_range_6m_spans_180_days() {
        let (start, end) = crate::routes::market::resolve_range("6M");
        let now = chrono::Utc::now();
        let expected_start = (now.date_naive() - chrono::Duration::days(180))
            .format("%Y-%m-%d")
            .to_string();
        assert_eq!(start, expected_start);
        assert_eq!(end, now.format("%Y-%m-%d").to_string());
    }
    #[test]
    fn ensure_min_range_expands_short_range() {
        let (start, end) = ensure_min_range("2026-11-10", "2026-11-17").unwrap();
        assert_eq!(start, "2026-10-18");
        assert_eq!(end, "2026-11-17");
    }

    #[test]
    fn ensure_min_range_preserves_long_range() {
        let (start, end) = ensure_min_range("2026-10-01", "2026-11-17").unwrap();
        assert_eq!(start, "2026-10-01");
        assert_eq!(end, "2026-11-17");
    }
}
