use axum::extract::{Json, Query, State};
use axum::http::StatusCode;
use serde::Deserialize;

use crate::api::error::{AppErrorResponse, map_anyhow_error};
use crate::models::ActivityEvent;
use crate::routes::require_unlocked;
use crate::services::activity_service::ActivityServiceTrait;
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct RecentActivityQuery {
    pub limit: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RecordActivityRequest {
    pub event_type: String,
    pub entity_type: String,
    pub entity_id: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ActivityEventResponse {
    pub id: i64,
    pub event_type: String,
    pub entity_type: String,
    pub entity_id: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub created_at: String,
}

impl From<ActivityEvent> for ActivityEventResponse {
    fn from(e: ActivityEvent) -> Self {
        Self {
            id: e.id,
            event_type: e.event_type,
            entity_type: e.entity_type,
            entity_id: e.entity_id,
            metadata: e.metadata,
            created_at: e.created_at,
        }
    }
}

pub async fn get_recent_activity(
    State(state): State<AppState>,
    Query(query): Query<RecentActivityQuery>,
) -> Result<Json<Vec<ActivityEventResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let limit = query.limit.max(1).min(100);
    let events = state
        .activity_service
        .get_recent_activity(limit)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_recent_activity error: {:?}", response);
            (status, Json(response))
        })?;
    Ok(Json(events.into_iter().map(Into::into).collect()))
}

pub async fn record_activity(
    State(state): State<AppState>,
    Json(req): Json<RecordActivityRequest>,
) -> Result<Json<ActivityEventResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let event = state
        .activity_service
        .record_activity(
            &req.event_type,
            &req.entity_type,
            req.entity_id.as_deref(),
            req.metadata.as_ref(),
        )
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] record_activity error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(event.into()))
}
