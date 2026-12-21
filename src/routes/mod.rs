use axum::Router;
use axum::http::Request;
use axum::body::Body;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::routing::{delete, get, post, put};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub mod activity;
pub mod assets;
pub mod avatar;
pub mod backup;
pub mod config;
pub mod health;
pub mod logo_proxy;
pub mod market;
pub mod portfolio;
pub mod prices;
pub mod profile;
pub mod provider_status;
pub mod transaction;
pub mod vault;
pub mod watchlist;

use crate::services::historical_range;
use crate::state::AppState;

pub async fn require_unlocked(state: &AppState) -> Result<(), axum::http::StatusCode> {
    if state.vault_state.is_unlocked() {
        Ok(())
    } else {
        Err(axum::http::StatusCode::LOCKED)
    }
}

pub trait RestartGate: Clone + Send + Sync + 'static {
    fn is_restart_required(&self) -> bool;
}

impl RestartGate for AppState {
    fn is_restart_required(&self) -> bool {
        self.is_restart_required()
    }
}

pub fn restart_boundary_blocks(path: &str, state: &impl RestartGate) -> bool {
    path != "/api/v1/health" && state.is_restart_required()
}

async fn enforce_restart_boundary<S>(
    State(state): State<S>,
    request: axum::http::Request<axum::body::Body>,
    next: axum::middleware::Next,
) -> axum::response::Response
where
    S: RestartGate,
{
    if request.uri().path() == "/api/v1/health" {
        return next.run(request).await;
    }
    if state.is_restart_required() {
        return (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            axum::Json(serde_json::json!({
                "code": "RESTART_REQUIRED",
                "message": "Backend restart is required after restore."
            })),
        )
            .into_response();
    }
    next.run(request).await
}

fn host_allowed(host: &str, port: &str) -> bool {
    let host = host.trim();
    matches!(
        host,
        h if h == format!("127.0.0.1:{}", port).as_str()
            || h == format!("localhost:{}", port).as_str()
            || h == "127.0.0.1"
            || h == "localhost"
            || h == format!("[::1]:{}", port).as_str()
            || h == "[::1]"
    )
}

fn requires_vault_unlocked(method: &axum::http::Method, path: &str) -> bool {
    if path == "/api/v1/health" {
        return false;
    }
    if path.starts_with("/api/v1/vault/") {
        return false;
    }
    if method == axum::http::Method::GET && (path == "/api/v1/profile" || path == "/api/v1/profile/avatar") {
        return false;
    }
    if path.starts_with("/api/v1/assets") {
        return false;
    }
    if path.starts_with("/api/v1/market") {
        return false;
    }
    if path.starts_with("/api/v1/prices") {
        return false;
    }
    if path.starts_with("/api/v1/providers") {
        return false;
    }
    if path.starts_with("/api/v1/logos") {
        return false;
    }
    if path == "/api/v1/backup/info" {
        return false;
    }
    if path == "/api/v1/backup/restore" {
        return false;
    }
    true
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub async fn auth_and_vault_middleware(
    State(state): State<AppState>,
    request: Request<Body>,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let port = std::env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let path = request.uri().path().to_string();
    let method = request.method().clone();

    if let Some(host) = request.headers().get(axum::http::header::HOST) {
        let host_str = host.to_str().unwrap_or("");
        if !host_allowed(host_str, &port) {
            return axum::http::StatusCode::BAD_REQUEST.into_response();
        }
    } else {
        return axum::http::StatusCode::BAD_REQUEST.into_response();
    }

    if request.method() == axum::http::Method::OPTIONS {
        return next.run(request).await;
    }

    let auth_present = request.headers().get(axum::http::header::AUTHORIZATION).is_some();

    if path != "/api/v1/health" && !state.api_token.is_empty() {
        let auth_header = request
            .headers()
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|h| h.to_str().ok())
            .unwrap_or("");
        let provided = auth_header
            .strip_prefix("Bearer ")
            .map(str::trim)
            .unwrap_or("");
        if !constant_time_eq(provided.as_bytes(), state.api_token.as_bytes()) {
            return axum::http::StatusCode::UNAUTHORIZED.into_response();
        }
    }

    let needs_unlock = if path.starts_with("/api/v1/config/providers") {
        let db = state.db.lock().await;
        let initialized = db.has_vault().await.unwrap_or(false);
        drop(db);
        initialized && !state.vault_state.is_unlocked()
    } else {
        requires_vault_unlocked(request.method(), &path)
    };
    if needs_unlock
        && (state.vault_state.is_locking() || !state.vault_state.is_unlocked())
    {
        return axum::http::StatusCode::LOCKED.into_response();
    }

    let _guard = if needs_unlock {
        if state.vault_state.is_locking() || !state.vault_state.is_unlocked() {
            return axum::http::StatusCode::LOCKED.into_response();
        }
        match state.vault_state.try_active_guard() {
            Some(guard) => Some(guard),
            None => return axum::http::StatusCode::LOCKED.into_response(),
        }
    } else {
        None
    };

    if needs_unlock
        && (state.vault_state.is_locking() || !state.vault_state.is_unlocked())
    {
        return axum::http::StatusCode::LOCKED.into_response();
    }

    let response = next.run(request).await;

    if needs_unlock
        && (state.vault_state.is_locking() || !state.vault_state.is_unlocked())
    {
        return axum::http::StatusCode::LOCKED.into_response();
    }

    response
}

pub fn router(state: &AppState) -> Router<AppState> {
    let _rr = std::time::Instant::now();
    Router::new()
        .route("/api/v1/health", get(health::health))
        .route("/api/v1/config/providers", get(config::get_provider_config).post(config::set_provider_config))
        .route("/api/v1/prices", get(prices::prices))
        .route("/api/v1/prices/history", get(prices::prices_history))
        .route("/api/v1/assets/search", get(assets::asset_search))
        .route("/api/v1/assets/catalog", get(assets::asset_catalog))
        .route("/api/v1/assets/logos", get(assets::asset_logos))
        .route("/api/v1/assets/{symbol}", get(assets::asset_lookup))
        .route(
            "/api/v1/assets/{symbol}/details",
            get(assets::asset_details),
        )
        .route("/api/v1/assets/resolve", post(assets::resolve_asset))
        .route(
            "/api/v1/assets/history",
            get(historical_range::historical_range),
        )
        .route("/api/v1/market/search", get(market::market_search))
        .route("/api/v1/market/quote", get(market::market_quote))
        .route("/api/v1/market/history", get(market::market_history))
        .route("/api/v1/market/details", get(market::market_details))
        .route(
            "/api/v1/market/cache/stats",
            get(market::market_cache_stats),
        )
        .route(
            "/api/v1/providers/status",
            get(provider_status::provider_status),
        )
        .route("/api/v1/vault/status", get(vault::vault_status))
        .route("/api/v1/vault/create", post(vault::create_vault))
        .route(
            "/api/v1/vault/create/status",
            get(vault::vault_creation_status),
        )
        .route("/api/v1/vault/unlock", post(vault::unlock_vault))
        .route("/api/v1/vault/verify-password", post(vault::verify_password))
        .route("/api/v1/vault/lock", post(vault::lock_vault))
        .route("/api/v1/vault/change-password", post(vault::change_password))
        .route("/api/v1/profile", get(profile::get_profile))
        .route("/api/v1/profile", post(profile::create_profile))
        .route("/api/v1/profile", put(profile::update_profile))
        .route("/api/v1/profile/avatar", post(avatar::upload_avatar))
        .route("/api/v1/profile/avatar", get(avatar::get_avatar))
        .route("/api/v1/profile/avatar", delete(avatar::remove_avatar))
        .route("/api/v1/prices/refresh", post(prices::refresh))
        .route("/api/v1/prices/refresh/status", get(prices::refresh_status))
        .route(
            "/api/v1/prices/refresh/manual",
            post(prices::manual_refresh),
        )
        .route(
            "/api/v1/prices/refresh/current",
            post(prices::refresh_current),
        )
        .route("/api/v1/portfolios", get(portfolio::list_portfolios))
        .route("/api/v1/portfolios", post(portfolio::create_portfolio))
        .route("/api/v1/portfolios/{id}", get(portfolio::get_portfolio))
        .route("/api/v1/portfolios/{id}", put(portfolio::update_portfolio))
        .route(
            "/api/v1/portfolios/{id}",
            delete(portfolio::delete_portfolio),
        )
        .route(
            "/api/v1/portfolios/{id}/positions",
            get(portfolio::get_positions),
        )
        .route(
            "/api/v1/portfolios/{id}/dashboard",
            get(portfolio::get_dashboard),
        )
        .route("/api/v1/portfolios/{id}/pnl", get(portfolio::get_pnl))
        .route(
            "/api/v1/portfolios/{id}/snapshot",
            post(portfolio::refresh_snapshot),
        )
        .route(
            "/api/v1/portfolios/{id}/refresh",
            post(portfolio::refresh_portfolio),
        )
        .route(
            "/api/v1/portfolios/{id}/history",
            get(portfolio::get_portfolio_history),
        )
        .route(
            "/api/v1/portfolios/{id}/history/return",
            get(portfolio::get_portfolio_return),
        )
        .route(
            "/api/v1/portfolios/{id}/cash-flow-completeness",
            put(portfolio::update_cash_flow_completeness),
        )
        .route("/api/v1/transactions", get(transaction::list_transactions))
        .route(
            "/api/v1/transactions",
            post(transaction::create_transaction),
        )
        .route(
            "/api/v1/transactions/import",
            post(transaction::import_transactions),
        )
        .route(
            "/api/v1/transactions/{id}",
            get(transaction::get_transaction),
        )
        .route(
            "/api/v1/transactions/{id}",
            put(transaction::update_transaction),
        )
        .route(
            "/api/v1/transactions/{id}",
            delete(transaction::delete_transaction),
        )
        .route(
            "/api/v1/portfolios/{id}/transactions",
            get(transaction::list_portfolio_transactions),
        )
        .route(
            "/api/v1/portfolios/{id}/transactions/export",
            get(transaction::export_portfolio_transactions),
        )
        .route("/api/v1/assets/{id}/transactions", get(transaction::list_asset_transactions))
        .route(
            "/api/v1/logos/{*rest}",
            get(logo_proxy::logo_proxy),
        )
        .route("/api/v1/watchlists", get(watchlist::list_watchlists))
        .route("/api/v1/watchlists", post(watchlist::create_watchlist))
        .route("/api/v1/watchlists/{id}", get(watchlist::get_watchlist))
        .route(
            "/api/v1/watchlists/{id}",
            delete(watchlist::delete_watchlist),
        )
        .route("/api/v1/watchlists/{id}/items", get(watchlist::get_items))
        .route(
            "/api/v1/watchlists/{id}/items/{asset_id}",
            post(watchlist::add_asset),
        )
        .route(
            "/api/v1/watchlists/{id}/items/{asset_id}",
            delete(watchlist::remove_asset),
        )
        .route(
            "/api/v1/activity/recent",
            get(activity::get_recent_activity),
        )
        .route("/api/v1/activity/record", post(activity::record_activity))
        .route("/api/v1/backup/create", post(backup::create_backup))
        .route("/api/v1/backup/cleanup", post(backup::cleanup_backup_temp))
        .route("/api/v1/backup/info", get(backup::get_backup_info))
        .route("/api/v1/backup/restore", post(backup::restore_backup))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            enforce_restart_boundary::<AppState>,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            auth_and_vault_middleware,
        ))
}

#[cfg(test)]
mod restart_middleware_tests {
    use super::*;
use axum::Router;
use axum::http::Request;
    use axum::http::StatusCode;
    use axum::routing::get;
    use tower::ServiceExt;

    #[derive(Clone)]
    struct TestRestartState {
        flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl RestartGate for TestRestartState {
        fn is_restart_required(&self) -> bool {
            self.flag.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn test_router(flag: bool) -> axum::Router {
        let state = TestRestartState {
            flag: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(flag)),
        };
        axum::Router::new()
            .route("/api/v1/health", get(|| async { "ok" }))
            .route("/api/v1/foo", get(|| async { "foo" }))
            .layer(axum::middleware::from_fn_with_state(
                state,
                enforce_restart_boundary::<TestRestartState>,
            ))
    }

    #[tokio::test]
    async fn restart_boundary_blocks_ordinary_http_requests() {
        let app = test_router(true);
        let response = app
            .oneshot(Request::builder().uri("/api/v1/foo").body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("RESTART_REQUIRED"));
    }

    #[tokio::test]
    async fn restart_boundary_allows_health_http_requests() {
        let app = test_router(true);
        let response = app
            .oneshot(Request::builder().uri("/api/v1/health").body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert_eq!(String::from_utf8_lossy(&body), "ok");
    }

    #[tokio::test]
    async fn restart_boundary_allows_normal_http_requests() {
        let app = test_router(false);
        let response = app
            .oneshot(Request::builder().uri("/api/v1/foo").body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
    }
}

#[cfg(test)]
mod auth_boundary_tests {
    use super::*;

    #[test]
    fn host_allowed_accepts_loopback() {
        assert!(host_allowed("127.0.0.1:3000", "3000"));
        assert!(host_allowed("localhost:3000", "3000"));
        assert!(host_allowed("127.0.0.1", "3000"));
    }

    #[test]
    fn host_allowed_rejects_foreign_host() {
        assert!(!host_allowed("evil.example:3000", "3000"));
        assert!(!host_allowed("127.0.0.1:3001", "3000"));
        assert!(!host_allowed("", "3000"));
    }

    #[test]
    fn constant_time_eq_works() {
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"other!"));
        assert!(!constant_time_eq(b"abc", b"abcd"));
    }

    #[test]
    fn vault_classification_requires_unlock_for_sensitive_routes() {
        assert!(requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/portfolios"));
        assert!(requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/transactions"));
        assert!(!requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/profile"));
        assert!(!requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/profile/avatar"));
        assert!(!requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/health"));
        assert!(!requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/vault/status"));
        assert!(!requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/assets/search"));
        assert!(!requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/market/quote"));
        assert!(!requires_vault_unlocked(&axum::http::Method::GET, "/api/v1/backup/info"));
        assert!(requires_vault_unlocked(&axum::http::Method::POST, "/api/v1/backup/create"));
    }
}


