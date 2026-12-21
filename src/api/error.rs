use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct AppErrorResponse {
    pub code: String,
    pub message: String,
}

impl AppErrorResponse {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    pub fn validation(message: impl Into<String>) -> Self {
        Self::new("VALIDATION_ERROR", message)
    }

    pub fn insufficient_cash(requested: f64, available: f64) -> Self {
        Self::new(
            "INSUFFICIENT_CASH",
            format!(
                "Insufficient cash. Requested ${:.2}, but only ${:.2} available.",
                requested, available
            ),
        )
    }

    pub fn insufficient_shares(requested: f64, available: f64) -> Self {
        Self::new(
            "INSUFFICIENT_SHARES",
            format!(
                "Insufficient shares. Requested {:.6}, but only {:.6} available.",
                requested, available
            ),
        )
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new("INTERNAL_ERROR", message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new("NOT_FOUND", message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new("CONFLICT", message)
    }

    pub fn inconsistent_state(message: impl Into<String>) -> Self {
        Self::new("PORTFOLIO_STATE_INCONSISTENT", message)
    }
}

pub fn map_anyhow_error(e: anyhow::Error) -> (axum::http::StatusCode, AppErrorResponse) {
    if let Some(lot_err) = e.downcast_ref::<crate::services::lot_accounting::LotAccountingError>() {
        match lot_err {
            crate::services::lot_accounting::LotAccountingError::InsufficientShares {
                requested,
                available,
            } => {
                return (
                    axum::http::StatusCode::CONFLICT,
                    AppErrorResponse::insufficient_shares(*requested, *available),
                );
            }
            crate::services::lot_accounting::LotAccountingError::InsufficientCash {
                requested,
                available,
            } => {
                return (
                    axum::http::StatusCode::CONFLICT,
                    AppErrorResponse::insufficient_cash(*requested, *available),
                );
            }
            crate::services::lot_accounting::LotAccountingError::InvalidExchangeRate { got } => {
                return (
                    axum::http::StatusCode::CONFLICT,
                    AppErrorResponse::conflict(format!(
                        "Invalid exchange rate: {}. Only USD (1.0) is supported.",
                        got
                    )),
                );
            }
        }
    }

    let err_str = e.to_string();
    if err_str.contains("portfolio not found") || err_str.contains("portfolio not found") {
        return (
            axum::http::StatusCode::NOT_FOUND,
            AppErrorResponse::not_found("portfolio not found"),
        );
    }
    if err_str.contains("asset not found") {
        return (
            axum::http::StatusCode::NOT_FOUND,
            AppErrorResponse::not_found("asset not found"),
        );
    }
    if err_str.contains("transaction not found") {
        return (
            axum::http::StatusCode::NOT_FOUND,
            AppErrorResponse::not_found("transaction not found"),
        );
    }
    if err_str.contains("shares must be")
        || err_str.contains("price must be")
        || err_str.contains("exchange_rate must be")
        || err_str.contains("amount must be")
    {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            AppErrorResponse::validation(err_str),
        );
    }
    if err_str.contains("insufficient cash") || err_str.contains("insufficient shares") {
        return (
            axum::http::StatusCode::CONFLICT,
            AppErrorResponse::conflict(err_str),
        );
    }
    if err_str.contains("portfolio state is inconsistent") {
        return (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            AppErrorResponse::inconsistent_state(err_str),
        );
    }

    if err_str.contains("idempotency key") {
        return (
            axum::http::StatusCode::CONFLICT,
            AppErrorResponse::conflict(err_str),
        );
    }
    (
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        AppErrorResponse::internal("An unexpected error occurred."),
    )
}
