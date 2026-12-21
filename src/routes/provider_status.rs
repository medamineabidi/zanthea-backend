use crate::services::provider_rate_limit::RateLimitSource;
use crate::state::AppState;
use axum::Json;
use axum::extract::State;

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
