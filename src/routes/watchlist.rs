use axum::extract::{Json, Path, State};
use axum::http::StatusCode;
use serde::Deserialize;

use crate::api::error::{AppErrorResponse, map_anyhow_error};
use crate::api::watchlist::{WatchlistItemResponse, WatchlistResponse};
use crate::routes::require_unlocked;
use crate::services::ticker_norm::normalize_display_name;
use crate::services::watchlist_service::WatchlistServiceTrait;
use crate::state::AppState;

#[derive(Deserialize)]
pub struct CreateWatchlistRequest {
    pub name: String,
}

pub async fn list_watchlists(
    State(state): State<AppState>,
) -> Result<Json<Vec<WatchlistResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let watchlists = state
        .watchlist_service
        .list_watchlists()
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] list_watchlists error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(watchlists.into_iter().map(Into::into).collect()))
}

pub async fn create_watchlist(
    State(state): State<AppState>,
    Json(body): Json<CreateWatchlistRequest>,
) -> Result<Json<WatchlistResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    if body.name.trim().is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("name is required")),
        ));
    }

    let watchlist = state
        .watchlist_service
        .create_watchlist(body.name)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] create_watchlist error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(Json(watchlist.into()))
}

pub async fn get_watchlist(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<WatchlistResponse>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let watchlist = state
        .watchlist_service
        .get_watchlist(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] get_watchlist error: {:?}", response);
            (status, Json(response))
        })?;

    match watchlist {
        Some(w) => Ok(Json(w.into())),
        None => Err((
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("watchlist not found")),
        )),
    }
}

pub async fn delete_watchlist(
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
        .watchlist_service
        .delete_watchlist(id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] delete_watchlist error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(StatusCode::NO_CONTENT)
}

pub async fn get_items(
    Path(id): Path<i64>,
    State(state): State<AppState>,
) -> Result<Json<Vec<WatchlistItemResponse>>, (StatusCode, Json<AppErrorResponse>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(AppErrorResponse::new(
                "VAULT_LOCKED",
                "Vault is locked. Please unlock to continue.",
            )),
        )
    })?;
    let items = state.watchlist_service.get_items(id).await.map_err(|e| {
        let (status, response) = map_anyhow_error(e);
        eprintln!("[route] get_items error: {:?}", response);
        (status, Json(response))
    })?;

    let mut responses = Vec::with_capacity(items.len());
    for item in items {
        let asset = state
            .asset_search
            .find_by_id(item.asset_id)
            .await
            .map_err(|e| {
                let (status, response) = map_anyhow_error(e);
                eprintln!("[route] get_items asset lookup error: {:?}", response);
                (status, Json(response))
            })?;

        if let Some(asset) = asset {
            responses.push(WatchlistItemResponse::from((item, asset)));
        }
    }

    Ok(Json(responses))
}

pub async fn add_asset(
    Path((watchlist_id, asset_id)): Path<(i64, i64)>,
    State(state): State<AppState>,
) -> Result<Json<WatchlistItemResponse>, (StatusCode, Json<AppErrorResponse>)> {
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
        "[WATCHLIST ADD INPUT] watchlist_id={} asset_id={}",
        watchlist_id, asset_id
    );
    let item = state
        .watchlist_service
        .add_asset(watchlist_id, asset_id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] add_asset error: {:?}", response);
            (status, Json(response))
        })?;

    let asset = state.asset_search.find_by_id(asset_id).await.map_err(|e| {
        let (status, response) = map_anyhow_error(e);
        eprintln!("[route] add_asset asset lookup error: {:?}", response);
        (status, Json(response))
    })?;

    let asset = asset.ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(AppErrorResponse::not_found("asset not found")),
        )
    })?;

    Ok(Json(WatchlistItemResponse::from((item, asset))))
}

pub async fn remove_asset(
    Path((watchlist_id, asset_id)): Path<(i64, i64)>,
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
        .watchlist_service
        .remove_asset(watchlist_id, asset_id)
        .await
        .map_err(|e| {
            let (status, response) = map_anyhow_error(e);
            eprintln!("[route] remove_asset error: {:?}", response);
            (status, Json(response))
        })?;

    Ok(StatusCode::NO_CONTENT)
}
