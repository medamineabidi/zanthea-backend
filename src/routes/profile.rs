use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use crate::api::error::{AppErrorResponse, map_anyhow_error};
use crate::services::profile_service::{Profile, ProfileService};
use crate::routes::require_unlocked;
use crate::state::AppState;

#[derive(Serialize)]
pub struct ProfileResponse {
    pub username: String,
    pub avatar: Option<String>,
    pub created_at: String,
}

impl ProfileResponse {
    pub fn from_profile(profile: &Profile) -> Self {
        Self {
            username: profile.username.clone(),
            avatar: profile.avatar.clone(),
            created_at: profile.created_at.clone(),
        }
    }
}

pub async fn get_profile(
    State(state): State<AppState>,
) -> Result<Json<ProfileResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let service = ProfileService::new();
    match service.get().await {
        Ok(profile) => Ok(Json(ProfileResponse::from_profile(&profile))),
        Err(_) => Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("profile not found")),
        )),
    }
}

#[derive(Deserialize)]
pub struct CreateProfileRequest {
    pub username: String,
}

pub async fn create_profile(
    State(state): State<AppState>,
    Json(body): Json<CreateProfileRequest>,
) -> Result<(StatusCode, Json<ProfileResponse>), (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (status, Json(AppErrorResponse::internal("vault must be unlocked")))
    })?;
    let service = ProfileService::new();
    if service.get_profile_path().exists() {
        return Err((
            StatusCode::CONFLICT,
            Json(AppErrorResponse::conflict("profile already exists")),
        ));
    }

    let username = body.username.trim();
    if username.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("username is required")),
        ));
    }

    match service.create(username).await {
        Ok(profile) => Ok((
            StatusCode::CREATED,
            Json(ProfileResponse::from_profile(&profile)),
        )),
        Err(e) => {
            let (status, response) = map_anyhow_error(e);
            Err((status, Json(response)))
        }
    }
}

#[derive(Deserialize)]
pub struct UpdateProfileRequest {
    pub username: String,
}

pub async fn update_profile(
    State(state): State<AppState>,
    Json(body): Json<UpdateProfileRequest>,
) -> Result<Json<ProfileResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (status, Json(AppErrorResponse::internal("vault must be unlocked")))
    })?;
    let service = ProfileService::new();
    let username = body.username.trim();
    if username.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("username is required")),
        ));
    }

    match service.update_username(username).await {
        Ok(profile) => Ok(Json(ProfileResponse::from_profile(&profile))),
        Err(_) => Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("profile not found")),
        )),
    }
}
