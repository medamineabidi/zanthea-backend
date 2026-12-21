use axum::{Json, extract::State, http::StatusCode, http::header, response::IntoResponse};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::config::{load_provider_config, save_provider_config, ProviderConfig};
use crate::state::AppState;

#[derive(Serialize)]
pub struct ProviderStatus {
    pub configured: bool,
    pub source: String,
    pub mandatory: bool,
    pub value: Option<String>,
    pub saved_value: Option<String>,
    pub env_override: bool,
    pub env_var: Option<String>,
}

#[derive(Serialize)]
pub struct ProviderConfigResponse {
    pub providers: HashMap<String, ProviderStatus>,
}

#[derive(Deserialize)]
pub struct ProviderConfigUpdate {
    pub providers: HashMap<String, Option<String>>,
}

fn is_env_set(name: &str) -> bool {
    std::env::var(name).map(|v| !v.trim().is_empty()).unwrap_or(false)
}

fn mandatory(key: &str) -> bool {
    matches!(key, "coingecko" | "finnhub" | "twelve_data")
}

pub async fn get_provider_config(
    State(_state): State<AppState>,
) -> impl IntoResponse {
    let cfg = load_provider_config();
    let mut out = HashMap::new();
    for key in ["coingecko", "finnhub", "twelve_data", "massive", "eodhd", "logo_dev"] {
        let config_value = cfg.providers.get(key).cloned().flatten().filter(|v| !v.trim().is_empty());
        let effective = config_value.clone();
        let configured = effective.is_some();
        let source = if config_value.is_some() { "config" } else { "none" };
        let value = effective.clone();
        out.insert(key.to_string(), ProviderStatus {
            configured,
            source: source.to_string(),
            mandatory: mandatory(key),
            value,
            saved_value: config_value.clone(),
            env_override: false,
            env_var: None,
        });
    }
    let mut response = Json(ProviderConfigResponse { providers: out }).into_response();
    response.headers_mut().insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
    response
}

pub async fn set_provider_config(
    State(_state): State<AppState>,
    Json(update): Json<ProviderConfigUpdate>,
) -> StatusCode {
    let mut cfg = load_provider_config();
    for (k, v) in update.providers {
        cfg.providers.insert(k, v);
    }
    match save_provider_config(&cfg) {
        Ok(_) => StatusCode::NO_CONTENT,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
