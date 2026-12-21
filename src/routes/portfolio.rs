use axum::extract::{Json, Path, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;
use serde::Serialize;

use crate::api::dashboard::DashboardResponse;
use crate::api::error::{AppErrorResponse, map_anyhow_error};
use crate::api::portfolio::{PortfolioResponse, PositionResponse, RefreshPortfolioResponse};
use crate::api::portfolio_history::{CashFlow, HistoryQuery, PortfolioHistoryResponse};
use crate::routes::require_unlocked;
use crate::services::portfolio_snapshot_service::{PortfolioSnapshotService, SnapshotService};
use crate::state::AppState;

#[derive(Deserialize)]
pub struct CreatePortfolioRequest {
    pub name: String,
    pub base_currency: String,
    pub opening_balance: f64,
}

#[derive(Deserialize)]
pub struct UpdatePortfolioRequest {
    pub name: String,
    pub base_currency: String,
    pub opening_balance: f64,
}

pub async fn list_portfolios(
    State(state): State<AppState>,
) -> Result<Json<Vec<PortfolioResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let portfolios = state
        .portfolio_service
        .list_portfolios()
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] list_portfolios error: {:?}", response);
            (status, Json(response))
        })?;
    Ok(Json(portfolios.into_iter().map(Into::into).collect()))
}

pub async fn get_portfolio(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<PortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let portfolio = state
        .portfolio_service
        .get_portfolio(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_portfolio error: {:?}", response);
            (status, Json(response))
        })?;

    match portfolio {
        Some(p) => Ok(Json(p.into())),
        None => Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("portfolio not found")),
        )),
    }
}

pub async fn get_positions(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<Vec<PositionResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let positions = state
        .portfolio_service
        .get_positions(id, None)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_positions error: {:?}", response);
            (status, Json(response))
        })?;
    Ok(Json(positions.into_iter().map(Into::into).collect()))
}

pub async fn get_dashboard(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<DashboardResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let dashboard = state
        .portfolio_service
        .get_dashboard(id, &state.market_service, false)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_dashboard error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(dashboard))
}

pub async fn get_pnl(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<crate::api::portfolio::PortfolioPnlResponse>, (StatusCode, Json<AppErrorResponse>)>
{
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let positions = state
        .portfolio_service
        .get_positions(id, None)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_pnl error: {:?}", response);
            (status, Json(response))
        })?;

    let total_value = positions.iter().filter_map(|p| p.market_value).sum::<f64>();
    let total_cost_basis = positions.iter().filter_map(|p| p.cost_basis).sum::<f64>();
    let total_unrealized_pnl = total_value - total_cost_basis;
    let total_realized_pnl = state
        .portfolio_service
        .get_realized_pnl(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_pnl realized error: {:?}", response);
            (status, Json(response))
        })?;
    let total_pnl = total_realized_pnl + total_unrealized_pnl;
    let cash_balance = state
        .portfolio_service
        .compute_cash_balance(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_pnl cash error: {:?}", response);
            (status, Json(response))
        })?;

    let yesterday_date = state.market_service.snapshot.yesterday_date().await;
    let yesterday_date_opt = if yesterday_date.is_empty() {
        None
    } else {
        Some(yesterday_date.as_str())
    };
    let pnl_result = state
        .portfolio_service
        .compute_daily_pnl(&positions, yesterday_date_opt)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_pnl computation error: {:?}", response);
            (status, Json(response))
        })?;

    let (daily_change, daily_change_percent) = match pnl_result {
        Some(pnl) => (Some(pnl.daily_pnl), Some(pnl.daily_pnl_percent)),
        None => (None, None),
    };

    Ok(Json(crate::api::portfolio::PortfolioPnlResponse {
        daily_change,
        daily_change_percent,
        total_pnl: Some(total_pnl),
        cash_balance: Some(cash_balance),
        portfolio_value: Some(total_value),
    }))
}

pub async fn refresh_snapshot(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let positions = state
        .portfolio_service
        .get_positions(id, None)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!(
                "[route] refresh_snapshot get_positions error: {:?}",
                response
            );
            (status, Json(response))
        })?;

    let tickers: Vec<String> = positions.iter().map(|p| p.symbol.clone()).collect();

    state
        .market_service
        .refresh_prices(&tickers)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] refresh_snapshot error: {:?}", response);
            (status, Json(response))
        })?;

    let _ = state
        .portfolio_snapshot_service
        .create_or_update_snapshot(id)
        .await;

    Ok(Json(serde_json::json!({ "status": "ok" })))
}

pub async fn refresh_portfolio(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<RefreshPortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;

    let result = state
        .portfolio_service
        .refresh_portfolio(id, &state.market_service)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] refresh_portfolio error: {:?}", response);
            (status, Json(response))
        })?;

    state
        .portfolio_snapshot_service
        .ensure_today_snapshot(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            (status, Json(response))
        })?;

    Ok(Json(result))
}

pub async fn get_portfolio_history(
    Path(id): Path<i64>,
    Query(params): Query<HistoryQuery>,
    State(state): State<AppState>,
) -> Result<Json<PortfolioHistoryResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let portfolio = state
        .portfolio_service
        .get_portfolio(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!(
                "[route] get_portfolio_history portfolio error: {:?}",
                response
            );
            (status, Json(response))
        })?;

    if portfolio.is_none() {
        return Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("portfolio not found")),
        ));
    }

    let today = chrono::Utc::now()
        .date_naive()
        .format("%Y-%m-%d")
        .to_string();
    let start = params.start.unwrap_or_else(|| "1970-01-01".to_string());
    let end = params.end.unwrap_or_else(|| today);

    let points = state
        .portfolio_snapshot_service
        .get_history(id, &start, &end)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_portfolio_history error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(PortfolioHistoryResponse {
        portfolio_id: id,
        points,
    }))
}

#[derive(Debug, Clone, Serialize)]
pub struct PortfolioReturnResponse {
    pub portfolio_id: i64,
    pub return_pct: Option<f64>,
    pub cash_flow_completeness: String,
    pub external_cash_flow_complete_from: Option<String>,
    pub external_cash_flow_complete_through: Option<String>,
    pub period_start: String,
    pub period_end: String,
    pub start_value: f64,
    pub end_value: f64,
    pub total_deposits: f64,
    pub total_withdrawals: f64,
    pub lifetime_pnl: f64,
}

pub async fn get_portfolio_return(
    Path(id): Path<i64>,
    Query(params): Query<HistoryQuery>,
    State(state): State<AppState>,
) -> Result<Json<PortfolioReturnResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let portfolio = state
        .portfolio_service
        .get_portfolio(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!(
                "[route] get_portfolio_return portfolio error: {:?}",
                response
            );
            (status, Json(response))
        })?;

    if portfolio.is_none() {
        return Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("portfolio not found")),
        ));
    }

    let today = chrono::Utc::now()
        .date_naive()
        .format("%Y-%m-%d")
        .to_string();
    let start = params.start.unwrap_or_else(|| "1970-01-01".to_string());
    let end = params.end.unwrap_or_else(|| today);

    let points = state
        .portfolio_snapshot_service
        .get_history(id, &start, &end)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_portfolio_return error: {:?}", response);
            (status, Json(response))
        })?;

    let cash_flows = state
        .portfolio_snapshot_service
        .get_external_cash_flows(id, &start, &end)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_portfolio_return cash flows error: {:?}", response);
            (status, Json(response))
        })?;

    let cash_flow_completeness = portfolio
        .as_ref()
        .map(|p| p.external_cash_flow_status.clone())
        .unwrap_or_else(|| "unknown".to_string());
    let complete_from = portfolio
        .as_ref()
        .and_then(|p| p.external_cash_flow_complete_from.clone());
    let complete_through = portfolio
        .as_ref()
        .and_then(|p| p.external_cash_flow_complete_through.clone());

    let start_value = points.first().map(|p| p.total_portfolio_value);
    let end_value = points.last().map(|p| p.total_portfolio_value);
    let period_start = points.first().map(|p| p.date.clone()).unwrap_or_default();
    let period_end = points.last().map(|p| p.date.clone()).unwrap_or_default();

    let history_complete = if cash_flow_completeness == "complete" {
        let from_ok = complete_from
            .as_deref()
            .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok());
        let through_ok = complete_through
            .as_deref()
            .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok());
        let period_start_ok = chrono::NaiveDate::parse_from_str(&period_start, "%Y-%m-%d").ok();
        let period_end_ok = chrono::NaiveDate::parse_from_str(&period_end, "%Y-%m-%d").ok();
        match (from_ok, through_ok, period_start_ok, period_end_ok) {
            (Some(from), Some(through), Some(ps), Some(pe)) => from <= ps && through >= pe,
            _ => false,
        }
    } else {
        false
    };

    let md_cash_flows: Vec<CashFlow> = cash_flows
        .iter()
        .filter(|cf| cf.date != period_start)
        .cloned()
        .collect();

    let return_pct = if history_complete {
        match (start_value, end_value) {
            (Some(bmv), Some(emv)) => PortfolioSnapshotService::compute_modified_dietz_with_cash_flows(
                bmv,
                emv,
                &period_start,
                &period_end,
                &md_cash_flows,
            ),
            _ => None,
        }
    } else {
        None
    };

    let total_deposits: f64 = cash_flows.iter().filter(|cf| cf.amount > 0.0).map(|cf| cf.amount).sum();
    let total_withdrawals: f64 = cash_flows.iter().filter(|cf| cf.amount < 0.0).map(|cf| -cf.amount).sum();

    let lifetime_pnl = state
        .portfolio_service
        .get_lifetime_pnl(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_portfolio_return lifetime pnl error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(PortfolioReturnResponse {
        portfolio_id: id,
        return_pct,
        cash_flow_completeness,
        external_cash_flow_complete_from: complete_from,
        external_cash_flow_complete_through: complete_through,
        period_start,
        period_end,
        start_value: start_value.unwrap_or(0.0),
        end_value: end_value.unwrap_or(0.0),
        total_deposits,
        total_withdrawals,
        lifetime_pnl,
    }))
}
pub async fn create_portfolio(
    State(state): State<AppState>,
    Json(body): Json<CreatePortfolioRequest>,
) -> Result<Json<PortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    if body.name.trim().is_empty() || body.base_currency.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation(
                "name and base_currency are required",
            )),
        ));
    }

    let portfolio = state
        .portfolio_service
        .create_portfolio(body.name, body.base_currency, body.opening_balance)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] create_portfolio error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(portfolio.into()))
}

pub async fn update_portfolio(
    Path(id): Path<i64>,
    State(state): State<AppState>,
    Json(body): Json<UpdatePortfolioRequest>,
) -> Result<Json<PortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    if body.name.trim().is_empty() || body.base_currency.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation(
                "name and base_currency are required",
            )),
        ));
    }

    let portfolio = state
        .portfolio_service
        .update_portfolio(id, body.name, body.base_currency, body.opening_balance)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] update_portfolio error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(portfolio.into()))
}

pub async fn delete_portfolio(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<StatusCode, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    state
        .portfolio_service
        .delete_portfolio(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] delete_portfolio error: {:?}", response);
            (status, Json(response))
        })?;
    Ok(StatusCode::NO_CONTENT)
}
#[derive(Debug, serde::Deserialize)]
pub struct UpdateCashFlowCompletenessRequest {
    pub status: String,
    pub complete_from: Option<String>,
    pub complete_through: Option<String>,
}

pub fn normalize_cash_flow_completeness_request(
    body: &UpdateCashFlowCompletenessRequest,
) -> Result<(String, Option<String>, Option<String>), &'static str> {
    let status = match body.status.as_str() {
        "unknown" | "incomplete" | "complete" => body.status.clone(),
        _ => return Err("status must be unknown, incomplete, or complete"),
    };

    if status == "complete" {
        match (body.complete_from.clone(), body.complete_through.clone()) {
            (Some(from), Some(through)) => {
                let from_date = chrono::NaiveDate::parse_from_str(&from, "%Y-%m-%d").ok();
                let through_date = chrono::NaiveDate::parse_from_str(&through, "%Y-%m-%d").ok();
                match (from_date, through_date) {
                    (Some(f), Some(t)) if f <= t => Ok((status, Some(from), Some(through))),
                    _ => Err("complete status requires valid complete_from and complete_through dates"),
                }
            }
            _ => Err("complete status requires valid complete_from and complete_through dates"),
        }
    } else {
        Ok((status, None, None))
    }
}

pub async fn update_cash_flow_completeness(
    Path(id): Path<i64>,
    State(state): State<AppState>,
    Json(body): Json<UpdateCashFlowCompletenessRequest>,
) -> Result<Json<PortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    update_cash_flow_completeness_with_state(&state, id, body).await
}

pub async fn update_cash_flow_completeness_with_state(
    state: &AppState,
    id: i64,
    body: UpdateCashFlowCompletenessRequest,
) -> Result<Json<PortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    update_cash_flow_completeness_with_vault(&state.vault_state, &state.portfolio_service, id, body).await
}

pub async fn update_cash_flow_completeness_with_vault(
    vault_state: &crate::state::vault_state::VaultState,
    portfolio_service: &crate::services::portfolio_service::PortfolioService,
    id: i64,
    body: UpdateCashFlowCompletenessRequest,
) -> Result<Json<PortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    if !vault_state.is_unlocked() {
        return Err((
            StatusCode::LOCKED,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        ));
    }

    update_cash_flow_completeness_core(portfolio_service, id, body).await
}

pub async fn update_cash_flow_completeness_core(
    portfolio_service: &crate::services::portfolio_service::PortfolioService,
    id: i64,
    body: UpdateCashFlowCompletenessRequest,
) -> Result<Json<PortfolioResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let (status, complete_from, complete_through) =
        match normalize_cash_flow_completeness_request(&body) {
            Ok(v) => v,
            Err(msg) => {
                return Err((
                    StatusCode::BAD_REQUEST,
                    Json(AppErrorResponse::validation(msg)),
                ))
            }
        };

    let portfolio = portfolio_service
        .set_external_cash_flow_completeness(id, &status, complete_from, complete_through)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] update_cash_flow_completeness error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(portfolio.into()))
}

#[cfg(test)]
mod completeness_http_tests {
    use super::*;
    use crate::database::connection::Database;
    use crate::database::migrations::run_migrations;
    use crate::services::portfolio_service::PortfolioService;
    use crate::database::repositories::portfolio_repo::SqlitePortfolioRepository;
    use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
    use crate::database::repositories::asset_repo::SqliteAssetRepository;
    use crate::database::repositories::quote_repo::SqliteQuoteRepository;
    use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
    use crate::state::AppState;
    use crate::state::vault_state::VaultState;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sqlx::sqlite::SqlitePool;
    use std::sync::Arc;
    use tower::ServiceExt;

    async fn setup(api_token: &str, unlocked: bool) -> (AppState, i64) {
        unsafe { std::env::set_var("ZANTHEA_API_TOKEN", api_token); }
        unsafe { std::env::set_var("ZANTHEA_ALLOW_UNAUTHENTICATED_DEV", "1"); }
        let _ = crate::STARTUP_BEGIN.set(std::time::Instant::now());
        let config = crate::config::MarketConfig {
            finnhub_api_key: String::new(),
            twelve_data_api_key: String::new(),
            massive_api_key: String::new(),
            coingecko_api_key: None,
            coincap_api_key: None,
            eodhd_api_key: None,
            logo_dev_api_key: None,
            database_url: "sqlite::memory:".to_string(),
        };
        let mut state = crate::build_state(&config).await;
        state.api_token = api_token.to_string();
        if unlocked {
            state.vault_state.unlock().await;
        }
        // create portfolio
        let service = state.portfolio_service.clone();
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        service
            .set_external_cash_flow_completeness(id, "complete", Some("2024-01-01".to_string()), Some("2024-12-31".to_string()))
            .await
            .unwrap();
        // need pool handle; build_state doesn't expose. Use in-memory? We can't easily get pool.

        (state, id)
    }

    async fn send(state: &AppState, id: i64, token: Option<&str>, body: &str) -> (StatusCode, String) {
        let app = crate::routes::router(state).with_state(state.clone());
        let mut app = Box::leak(Box::new(app));
        let mut req = Request::builder()
            .method("PUT")
            .uri(format!("/api/v1/portfolios/{}/cash-flow-completeness", id))
            .header("host", "127.0.0.1:3000")
            .header("content-type", "application/json");
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {}", t));
        }
        let req = req.body(Body::from(body.to_string())).unwrap();
        use tower::Service;
        let resp = app.call(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).to_string())
    }

    #[tokio::test]
    async fn http_valid_complete_updates() {
        let (state, id) = setup("", true).await;
        let service = state.portfolio_service.clone();
        let (status, body) = send(&state, id, None, r#"{"status":"complete","complete_from":"2024-02-02","complete_through":"2024-12-31"}"#).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("\"external_cash_flow_status\":\"complete\""));
        assert!(body.contains("\"external_cash_flow_complete_from\":\"2024-02-02\""));
        assert!(body.contains("\"external_cash_flow_complete_through\":\"2024-12-31\""));
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        assert_eq!(reloaded.external_cash_flow_complete_from.as_deref(), Some("2024-02-02"));
        assert_eq!(reloaded.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));

    }

    #[tokio::test]
    async fn http_valid_incomplete_clears() {
        let (state, id) = setup("", true).await;
        let service = state.portfolio_service.clone();
        let (status, body) = send(&state, id, None, r#"{"status":"incomplete","complete_from":null,"complete_through":null}"#).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("\"external_cash_flow_status\":\"incomplete\""));
        assert!(body.contains("\"external_cash_flow_complete_from\":null"));
        assert!(body.contains("\"external_cash_flow_complete_through\":null"));

    }

    #[tokio::test]
    async fn http_valid_unknown_clears() {
        let (state, id) = setup("", true).await;
        let service = state.portfolio_service.clone();
        let (status, body) = send(&state, id, None, r#"{"status":"unknown","complete_from":null,"complete_through":null}"#).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("\"external_cash_flow_status\":\"unknown\""));

    }

    #[tokio::test]
    async fn http_malformed_date_rejected_and_unchanged() {
        let (state, id) = setup("", true).await;
        let service = state.portfolio_service.clone();
        let (status, _) = send(&state, id, None, r#"{"status":"complete","complete_from":"01-01-2024","complete_through":"2024-12-31"}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        assert_eq!(reloaded.external_cash_flow_complete_from.as_deref(), Some("2024-01-01"));
        assert_eq!(reloaded.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));

    }

    #[tokio::test]
    async fn http_impossible_date_rejected_and_unchanged() {
        let (state, id) = setup("", true).await;
        let service = state.portfolio_service.clone();
        let (status, _) = send(&state, id, None, r#"{"status":"complete","complete_from":"2024-02-30","complete_through":"2024-12-31"}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");

    }

    #[tokio::test]
    async fn http_missing_and_reversed_rejected_and_unchanged() {
        let (state, id) = setup("", true).await;
        let service = state.portfolio_service.clone();
        let (s1, _) = send(&state, id, None, r#"{"status":"complete","complete_from":null,"complete_through":"2024-12-31"}"#).await;
        assert_eq!(s1, StatusCode::BAD_REQUEST);
        let (s2, _) = send(&state, id, None, r#"{"status":"complete","complete_from":"2024-01-01","complete_through":null}"#).await;
        assert_eq!(s2, StatusCode::BAD_REQUEST);
        let (s3, _) = send(&state, id, None, r#"{"status":"complete","complete_from":"2024-12-31","complete_through":"2024-01-01"}"#).await;
        assert_eq!(s3, StatusCode::BAD_REQUEST);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        assert_eq!(reloaded.external_cash_flow_complete_from.as_deref(), Some("2024-01-01"));
        assert_eq!(reloaded.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));

    }

    #[tokio::test]
    async fn http_unauthenticated_rejected() {
        let (state, id) = setup("secret-token", true).await;
        let service = state.portfolio_service.clone();
        let (status, _) = send(&state, id, None, r#"{"status":"unknown","complete_from":null,"complete_through":null}"#).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);

    }

    #[tokio::test]
    async fn http_authenticated_locked_vault_rejected() {
        let (state, id) = setup("secret-token", false).await;
        let service = state.portfolio_service.clone();
        let (status, _) = send(&state, id, Some("secret-token"), r#"{"status":"unknown","complete_from":null,"complete_through":null}"#).await;
        assert_eq!(status, StatusCode::LOCKED);

    }

    #[tokio::test]
    async fn http_authenticated_unlocked_vault_succeeds() {
        let (state, id) = setup("secret-token", true).await;
        let service = state.portfolio_service.clone();
        let (status, body) = send(&state, id, Some("secret-token"), r#"{"status":"unknown","complete_from":null,"complete_through":null}"#).await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("\"external_cash_flow_status\":\"unknown\""));

    }

}

#[cfg(test)]
mod completeness_route_tests {
    use super::*;
    use crate::database::migrations::run_migrations;
    use crate::services::portfolio_service::PortfolioService;
    use crate::database::repositories::portfolio_repo::SqlitePortfolioRepository;
    use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
    use crate::database::repositories::asset_repo::SqliteAssetRepository;
    use crate::database::repositories::quote_repo::SqliteQuoteRepository;
    use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
    use sqlx::sqlite::SqlitePool;
    use std::sync::Arc;

    async fn setup() -> (Arc<SqlitePool>, PortfolioService) {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        run_migrations(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let service = PortfolioService::new(
            pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(pool.clone())),
            Arc::new(SqliteAssetRepository::new(pool.clone())),
            Arc::new(SqliteQuoteRepository::new(pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            None,
        );
        (pool, service)
    }

    fn body(status: &str, from: Option<&str>, through: Option<&str>) -> UpdateCashFlowCompletenessRequest {
        UpdateCashFlowCompletenessRequest {
            status: status.to_string(),
            complete_from: from.map(str::to_string),
            complete_through: through.map(str::to_string),
        }
    }

    #[tokio::test]
    async fn valid_complete_persists_and_returns_boundaries() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        let resp = update_cash_flow_completeness_core(
            &service,
            id,
            body("complete", Some("2024-01-01"), Some("2024-12-31")),
        )
        .await
        .unwrap();
        assert_eq!(resp.0.external_cash_flow_status, "complete");
        assert_eq!(resp.0.external_cash_flow_complete_from.as_deref(), Some("2024-01-01"));
        assert_eq!(resp.0.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        assert_eq!(reloaded.external_cash_flow_complete_from.as_deref(), Some("2024-01-01"));
        assert_eq!(reloaded.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));
        pool.close().await;
    }

    #[tokio::test]
    async fn valid_incomplete_clears_boundaries() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        service
            .set_external_cash_flow_completeness(id, "complete", Some("2024-01-01".to_string()), Some("2024-12-31".to_string()))
            .await
            .unwrap();
        let resp = update_cash_flow_completeness_core(&service, id, body("incomplete", None, None)).await.unwrap();
        assert_eq!(resp.0.external_cash_flow_status, "incomplete");
        assert!(resp.0.external_cash_flow_complete_from.is_none());
        assert!(resp.0.external_cash_flow_complete_through.is_none());
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "incomplete");
        assert!(reloaded.external_cash_flow_complete_from.is_none());
        assert!(reloaded.external_cash_flow_complete_through.is_none());
        pool.close().await;
    }

    #[tokio::test]
    async fn valid_unknown_clears_boundaries() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        service
            .set_external_cash_flow_completeness(id, "complete", Some("2024-01-01".to_string()), Some("2024-12-31".to_string()))
            .await
            .unwrap();
        let resp = update_cash_flow_completeness_core(&service, id, body("unknown", None, None)).await.unwrap();
        assert_eq!(resp.0.external_cash_flow_status, "unknown");
        assert!(resp.0.external_cash_flow_complete_from.is_none());
        assert!(resp.0.external_cash_flow_complete_through.is_none());
        pool.close().await;
    }

    #[tokio::test]
    async fn malformed_date_rejected_and_unchanged() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        service
            .set_external_cash_flow_completeness(id, "complete", Some("2024-01-01".to_string()), Some("2024-12-31".to_string()))
            .await
            .unwrap();
        let err = update_cash_flow_completeness_core(&service, id, body("complete", Some("01-01-2024"), Some("2024-12-31"))).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        assert_eq!(reloaded.external_cash_flow_complete_from.as_deref(), Some("2024-01-01"));
        assert_eq!(reloaded.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));
        pool.close().await;
    }

    #[tokio::test]
    async fn impossible_date_rejected_and_unchanged() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        service
            .set_external_cash_flow_completeness(id, "complete", Some("2024-01-01".to_string()), Some("2024-12-31".to_string()))
            .await
            .unwrap();
        let err = update_cash_flow_completeness_core(&service, id, body("complete", Some("2024-02-30"), Some("2024-12-31"))).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        pool.close().await;
    }

    #[tokio::test]
    async fn missing_boundaries_rejected_and_unchanged() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        service
            .set_external_cash_flow_completeness(id, "complete", Some("2024-01-01".to_string()), Some("2024-12-31".to_string()))
            .await
            .unwrap();
        let err = update_cash_flow_completeness_core(&service, id, body("complete", None, Some("2024-12-31"))).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        let err2 = update_cash_flow_completeness_core(&service, id, body("complete", Some("2024-01-01"), None)).await.unwrap_err();
        assert_eq!(err2.0, StatusCode::BAD_REQUEST);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        pool.close().await;
    }

    #[tokio::test]
    async fn reversed_range_rejected_and_unchanged() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        service
            .set_external_cash_flow_completeness(id, "complete", Some("2024-01-01".to_string()), Some("2024-12-31".to_string()))
            .await
            .unwrap();
        let err = update_cash_flow_completeness_core(&service, id, body("complete", Some("2024-12-31"), Some("2024-01-01"))).await.unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        pool.close().await;
    }

    #[tokio::test]
    async fn locked_vault_rejected() {
        let (pool, service) = setup().await;
        let portfolio = service.create_portfolio("P".to_string(), "USD".to_string(), 0.0).await.unwrap();
        let id = portfolio.id.unwrap();
        let vault_state = crate::state::vault_state::VaultState::new();
        let err = update_cash_flow_completeness_with_vault(
            &vault_state,
            &service,
            id,
            body("complete", Some("2024-01-01"), Some("2024-12-31")),
        )
        .await
        .unwrap_err();
        assert_eq!(err.0, StatusCode::LOCKED);
        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "unknown");
        pool.close().await;
    }
    use super::*;

    fn req(status: &str, from: Option<&str>, through: Option<&str>) -> UpdateCashFlowCompletenessRequest {
        UpdateCashFlowCompletenessRequest {
            status: status.to_string(),
            complete_from: from.map(str::to_string),
            complete_through: through.map(str::to_string),
        }
    }

    #[test]
    fn valid_boundaries_accepted() {
        let r = normalize_cash_flow_completeness_request(&req("complete", Some("2024-01-01"), Some("2024-12-31")));
        assert_eq!(r.unwrap(), ("complete".to_string(), Some("2024-01-01".to_string()), Some("2024-12-31".to_string())));
    }

    #[test]
    fn invalid_format_rejected() {
        assert!(normalize_cash_flow_completeness_request(&req("complete", Some("01-01-2024"), Some("2024-12-31"))).is_err());
    }

    #[test]
    fn impossible_date_rejected() {
        assert!(normalize_cash_flow_completeness_request(&req("complete", Some("2024-02-30"), Some("2024-12-31"))).is_err());
    }

    #[test]
    fn missing_start_rejected() {
        assert!(normalize_cash_flow_completeness_request(&req("complete", None, Some("2024-12-31"))).is_err());
    }

    #[test]
    fn missing_end_rejected() {
        assert!(normalize_cash_flow_completeness_request(&req("complete", Some("2024-01-01"), None)).is_err());
    }

    #[test]
    fn reversed_boundaries_rejected() {
        assert!(normalize_cash_flow_completeness_request(&req("complete", Some("2024-12-31"), Some("2024-01-01"))).is_err());
    }

    #[test]
    fn unknown_clears_boundaries() {
        let r = normalize_cash_flow_completeness_request(&req("unknown", Some("2024-01-01"), Some("2024-12-31"))).unwrap();
        assert_eq!(r, ("unknown".to_string(), None, None));
    }

    #[test]
    fn incomplete_clears_boundaries() {
        let r = normalize_cash_flow_completeness_request(&req("incomplete", Some("2024-01-01"), Some("2024-12-31"))).unwrap();
        assert_eq!(r, ("incomplete".to_string(), None, None));
    }

    #[test]
    fn invalid_status_rejected() {
        assert!(normalize_cash_flow_completeness_request(&req("done", Some("2024-01-01"), Some("2024-12-31"))).is_err());
    }

    #[test]
    fn equal_boundaries_accepted() {
        let r = normalize_cash_flow_completeness_request(&req("complete", Some("2024-01-01"), Some("2024-01-01"))).unwrap();
        assert_eq!(r.1, Some("2024-01-01".to_string()));
        assert_eq!(r.2, Some("2024-01-01".to_string()));
    }
}











