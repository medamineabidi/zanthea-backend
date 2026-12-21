use axum::body::Body;
use axum::extract::{Json, Path, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::IntoResponse;
use serde::Deserialize;

use crate::api::error::{AppErrorResponse, map_anyhow_error};
use crate::api::transaction::{TransactionResponse, TransactionTypeDto};
use crate::routes::require_unlocked;
use crate::services::activity_service::ActivityServiceTrait;
use crate::services::csv_transaction_service::{ImportError, ImportResult};
use crate::state::AppState;

#[derive(Debug, Clone, Deserialize)]
pub struct CreateTransactionRequest {
    pub portfolio_id: i64,
    pub asset_id: Option<i64>,
    pub symbol: Option<String>,
    #[serde(alias = "asset")]
    pub ticker: Option<String>,
    pub provider: Option<String>,
    pub provider_id: Option<String>,
    pub transaction_type: TransactionTypeDto,
    pub shares: f64,
    pub price: f64,
    pub fees: f64,
    pub exchange_rate: f64,
    pub notes: Option<String>,
    pub executed_at: String,
    pub idempotency_key: Option<String>,
}
#[derive(Debug, Clone, Deserialize)]
pub struct UpdateTransactionRequest {
    pub portfolio_id: i64,
    pub asset_id: Option<i64>,
    pub symbol: Option<String>,
    #[serde(alias = "asset")]
    pub ticker: Option<String>,
    pub provider: Option<String>,
    pub provider_id: Option<String>,
    pub transaction_type: TransactionTypeDto,
    pub shares: f64,
    pub price: f64,
    pub fees: f64,
    pub exchange_rate: f64,
    pub notes: Option<String>,
    pub executed_at: String,
}

pub async fn list_transactions(
    State(state): State<AppState>,
) -> Result<Json<Vec<TransactionResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let transactions = state
        .transaction_service
        .list_transactions()
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] list_transactions error: {:?}", response);
            (status, Json(response))
        })?;

    let enriched = state
        .transaction_service
        .enrich_transactions(transactions)
        .await
        .map_err(|e| {
            eprintln!("[route] list_transactions enrich error: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(
                    "An unexpected error occurred while enriching transactions.",
                )),
            )
        })?;

    Ok(Json(enriched))
}

pub async fn get_transaction(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<TransactionResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let transaction = state
        .transaction_service
        .get_transaction(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_transaction error: {:?}", response);
            (status, Json(response))
        })?;

    match transaction {
        Some(t) => {
            let enriched = state
                .transaction_service
                .enrich_transaction(t)
                .await
                .map_err(|e| {
                    eprintln!("[route] get_transaction enrich error: {}", e);
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(AppErrorResponse::internal(
                            "An unexpected error occurred while enriching the transaction.",
                        )),
                    )
                })?;
            Ok(Json(enriched))
        }
        None => Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("transaction not found")),
        )),
    }
}

pub async fn export_portfolio_transactions(
    Path(portfolio_id): Path<i64>,
    State(state): State<AppState>,
) -> Result<axum::response::Response, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;

    let csv_text = state
        .csv_transaction_service
        .export_transactions_csv(portfolio_id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] export_portfolio_transactions error: {:?}", response);
            (status, Json(response))
        })?;

    let _ = state.activity_service.record_activity(
        "transaction_export",
        "transactions",
        Some(&portfolio_id.to_string()),
        None,
    ).await;

    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("text/csv; charset=utf-8"),
    );
    let filename = format!("transactions_portfolio_{}.csv", portfolio_id);
    headers.insert(
        HeaderName::from_static("content-disposition"),
        HeaderValue::from_str(&format!("attachment; filename=\"{}\"", filename))
            .map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(AppErrorResponse::internal("Failed to construct filename")),
                )
            })?,
    );

    Ok((headers, csv_text).into_response())
}

#[derive(Debug, Deserialize)]
pub struct ImportTransactionsRequest {
    pub csv: String,
    pub import_id: Option<String>,
}

#[derive(Debug, serde::Serialize)]
pub struct ImportErrorResponse {
    pub row: u32,
    pub field: String,
    pub message: String,
}

#[derive(Debug, serde::Serialize)]
pub struct ImportTransactionsResponse {
    pub imported: u32,
    pub failed: u32,
    pub errors: Vec<ImportErrorResponse>,
}

impl From<ImportError> for ImportErrorResponse {
    fn from(e: ImportError) -> Self {
        Self {
            row: e.row,
            field: e.field,
            message: e.message,
        }
    }
}

impl From<ImportResult> for ImportTransactionsResponse {
    fn from(r: ImportResult) -> Self {
        Self {
            imported: r.imported,
            failed: r.failed,
            errors: r.errors.into_iter().map(Into::into).collect(),
        }
    }
}

pub async fn import_transactions(
    State(state): State<AppState>,
    request: Request<Body>,
) -> Result<Json<ImportTransactionsResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;

    let (parts, body) = request.into_parts();
    let content_type = parts
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    let body_bytes = axum::body::to_bytes(body, 10 * 1024 * 1024)
        .await
        .map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(AppErrorResponse::validation(format!("failed to read request body: {}", e))),
            )
        })?;

    let (csv_text, import_id) = if content_type.contains("application/json") {
        let req: ImportTransactionsRequest = serde_json::from_slice(&body_bytes).map_err(|e| {
            (
                StatusCode::BAD_REQUEST,
                Json(AppErrorResponse::validation(format!("invalid JSON body: {}", e))),
            )
        })?;
        (req.csv, req.import_id)
    } else {
        (
            String::from_utf8(body_bytes.to_vec()).map_err(|e| {
                (
                    StatusCode::BAD_REQUEST,
                    Json(AppErrorResponse::validation(format!("invalid UTF-8 in CSV body: {}", e))),
                )
            })?,
            None,
        )
    };

    let portfolio = state
        .portfolio_service
        .ensure_canonical_portfolio()
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] import_transactions ensure_canonical error: {:?}", response);
            (status, Json(response))
        })?;

    let portfolio_id = portfolio.id.unwrap_or(0);

    let result = state
        .csv_transaction_service
        .import_transactions_csv(portfolio_id, &csv_text, import_id.as_deref())
        .await
        .map_err(|e| {
            let err_str = e.to_string();
            if err_str.contains("malformed CSV header") {
                (
                    StatusCode::BAD_REQUEST,
                    Json(AppErrorResponse::validation(err_str)),
                )
            } else {
                let (status, response) = map_anyhow_error(e);
                eprintln!("[route] import_transactions error: {:?}", response);
                (status, Json(response))
            }
        })?;

    let _ = state.activity_service.record_activity(
        "transaction_import",
        "transactions",
        Some(&portfolio_id.to_string()),
        None,
    ).await;

    Ok(Json(result.into()))
}

pub async fn create_transaction(
    State(state): State<AppState>,
    Json(body): Json<CreateTransactionRequest>,
) -> Result<Json<TransactionResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    eprintln!(
        "[TX-DEBUG] create_transaction REQUEST portfolio_id={} asset_id={:?} symbol={:?} ticker={:?} type={:?} shares={} price={} fees={} exchange_rate={} notes={:?} executed_at={}",
        body.portfolio_id,
        body.asset_id,
        body.symbol,
        body.ticker,
        body.transaction_type,
        body.shares,
        body.price,
        body.fees,
        body.exchange_rate,
        body.notes,
        body.executed_at
    );
    if body.shares < 0.0 || body.price < 0.0 {
        eprintln!(
            "[TX-DEBUG] create_transaction REJECTED shares={} price={}",
            body.shares, body.price
        );
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation(
                "shares and price must be non-negative",
            )),
        ));
    }

    let is_cash_transaction = matches!(
        body.transaction_type,
        TransactionTypeDto::Deposit | TransactionTypeDto::Withdrawal
    );
    let asset_id = if is_cash_transaction {
        None
    } else {
        Some(
            resolve_asset_id(
                &state,
                body.asset_id,
                body.symbol,
                body.ticker,
                body.provider,
                body.provider_id,
            )
            .await?,
        )
    };

    let transaction = state
        .transaction_service
        .create_transaction_with_idempotency(
            body.portfolio_id,
            asset_id,
            body.transaction_type.into(),
            body.shares,
            body.price,
            body.fees,
            body.exchange_rate,
            body.notes,
            body.executed_at,
            body.idempotency_key,
        )
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!(
                "[TX-DEBUG] create_transaction SERVICE ERROR: {:?}",
                response
            );
            (status, Json(response))
        })?;

    eprintln!(
        "[TX-DEBUG] create_transaction SUCCESS id={}",
        transaction.id.unwrap_or(0)
    );
    let enriched = state
        .transaction_service
        .enrich_transaction(transaction)
        .await
        .map_err(|e| {
            eprintln!("[TX-DEBUG] create_transaction enrich error: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(
                    "An unexpected error occurred while enriching the transaction.",
                )),
            )
        })?;

    Ok(Json(enriched))
}

pub async fn update_transaction(
    Path(id): Path<i64>,
    State(state): State<AppState>,
    Json(body): Json<UpdateTransactionRequest>,
) -> Result<Json<TransactionResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    if body.shares < 0.0 || body.price < 0.0 {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation(
                "shares and price must be non-negative",
            )),
        ));
    }

    let is_cash_transaction = matches!(
        body.transaction_type,
        TransactionTypeDto::Deposit | TransactionTypeDto::Withdrawal
    );
    let asset_id = if is_cash_transaction {
        None
    } else {
        Some(
            resolve_asset_id(
                &state,
                body.asset_id,
                body.symbol,
                body.ticker,
                body.provider,
                body.provider_id,
            )
            .await?,
        )
    };

    let transaction = state
        .transaction_service
        .update_transaction(
            id,
            body.portfolio_id,
            asset_id,
            body.transaction_type.into(),
            body.shares,
            body.price,
            body.fees,
            body.exchange_rate,
            body.notes,
            body.executed_at,
        )
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] update_transaction error: {:?}", response);
            (status, Json(response))
        })?;

    let enriched = state
        .transaction_service
        .enrich_transaction(transaction)
        .await
        .map_err(|e| {
            eprintln!("[route] update_transaction enrich error: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(
                    "An unexpected error occurred while enriching the transaction.",
                )),
            )
        })?;

    Ok(Json(enriched))
}

async fn resolve_asset_id(
    state: &AppState,
    asset_id: Option<i64>,
    symbol: Option<String>,
    ticker: Option<String>,
    provider: Option<String>,
    provider_id: Option<String>,
) -> Result<i64, (StatusCode, Json<AppErrorResponse>)> {
    if let Some(id) = asset_id {
        if id > 0 {
            return Ok(id);
        }
    }

    let search_ticker = ticker.or(symbol);

    if let Some(sym) = search_ticker {
        let ticker = crate::services::ticker_norm::normalize(&sym);

        let prov = provider.as_deref();
        let pid = provider_id.as_deref();

        if let (Some(p), Some(pid_val)) = (prov, pid) {
            if let Ok(Some(asset)) = state.asset_search.find_by_symbol(&ticker, p).await {
                if let Some(id) = asset.id {
                    return Ok(id);
                }
            }
            // Fallback: try provider_id lookup (safe for both crypto and
            // non-crypto, and avoids cross-contamination for crypto tickers
            // that are shared by multiple distinct tokens).
            if let Ok(Some(asset)) = state.asset_search.find_by_provider_id(p, pid_val).await {
                if let Some(id) = asset.id {
                    return Ok(id);
                }
            }
            // Last resort: symbol-only lookup (non-crypto only to avoid
            // matching an unrelated same-ticker crypto token).
            if let Ok(Some(asset)) = state.asset_search.find_by_symbol_any(&ticker).await {
                if let Some(id) = asset.id {
                    return Ok(id);
                }
            }
        }

        eprintln!(
            "[route] resolve_asset_id: cannot resolve asset from symbol={} without exact provider/provider_id",
            ticker
        );
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation(format!(
                "cannot resolve asset from symbol={} without exact provider/provider_id",
                ticker
            ))),
        ));
    }

    Err((
        StatusCode::BAD_REQUEST,
        Json(AppErrorResponse::validation(
            "asset_id or symbol/ticker/provider/provider_id is required",
        )),
    ))
}

pub async fn delete_transaction(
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
    let transaction = state
        .transaction_service
        .get_transaction(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] delete_transaction lookup error: {:?}", response);
            (status, Json(response))
        })?;

    let portfolio_id = transaction.as_ref().map(|t| t.portfolio_id);

    state
        .transaction_service
        .delete_transaction(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] delete_transaction error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(StatusCode::NO_CONTENT)
}

pub async fn list_portfolio_transactions(
    Path(portfolio_id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<Vec<TransactionResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    if !state.vault_state.is_unlocked() {
        return Err((
            StatusCode::LOCKED,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        ));
    }
    let transactions = state
        .transaction_service
        .list_portfolio_transactions(portfolio_id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] list_portfolio_transactions error: {:?}", response);
            (status, Json(response))
        })?;

    let enriched = state
        .transaction_service
        .enrich_transactions(transactions)
        .await
        .map_err(|e| {
            eprintln!("[route] list_portfolio_transactions enrich error: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(
                    "An unexpected error occurred while enriching portfolio transactions.",
                )),
            )
        })?;

    Ok(Json(enriched))
}

pub async fn list_asset_transactions(
    Path(asset_id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<Vec<TransactionResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    if !state.vault_state.is_unlocked() {
        return Err((
            StatusCode::LOCKED,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        ));
    }
    let transactions = state
        .transaction_service
        .list_asset_transactions(asset_id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] list_asset_transactions error: {:?}", response);
            (status, Json(response))
        })?;

    let enriched = state
        .transaction_service
        .enrich_transactions(transactions)
        .await
        .map_err(|e| {
            eprintln!("[route] list_asset_transactions enrich error: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(
                    "An unexpected error occurred while enriching asset transactions.",
                )),
            )
        })?;

    Ok(Json(enriched))
}

