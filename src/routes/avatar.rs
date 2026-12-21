use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::http::{StatusCode, header};
use bytes::Bytes;
use futures_util::stream::Stream;
use multer::Multipart;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};

use crate::services::profile_service::ProfileService;
use crate::routes::require_unlocked;
use crate::state::AppState;

const MAX_FILE_SIZE_BYTES: usize = 5 * 1024 * 1024; // 5 MB

type BoxBodyStream = Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>;

struct SingleChunkStream {
    chunk: Option<Bytes>,
}

impl SingleChunkStream {
    fn new(chunk: Bytes) -> Self {
        Self { chunk: Some(chunk) }
    }
}

impl Stream for SingleChunkStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        if let Some(chunk) = self.chunk.take() {
            Poll::Ready(Some(Ok(chunk)))
        } else {
            Poll::Ready(None)
        }
    }
}

fn single_chunk_stream(data: Bytes) -> BoxBodyStream {
    Box::pin(SingleChunkStream::new(data))
}

pub async fn upload_avatar(
    State(state): State<AppState>,
    request: axum::extract::Request<Body>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(serde_json::json!({"error": "vault_locked"})),
        )
    })?;
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    if !content_type.starts_with("multipart/form-data") {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "content_type_mismatch",
                "message": "expected multipart/form-data"
            })),
        ));
    }

    let boundary = extract_boundary(&content_type).ok_or_else(|| {
        eprintln!("[avatar] missing boundary in content type");
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "missing_boundary"})),
        )
    })?;

    let body_bytes = axum::body::to_bytes(request.into_body(), MAX_FILE_SIZE_BYTES + 1024)
        .await
        .map_err(|e| {
            eprintln!("[avatar] body read error: {}", e);
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": "body_read_failed"})),
            )
        })?;

    if body_bytes.len() > MAX_FILE_SIZE_BYTES {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(serde_json::json!({
                "error": "file_too_large",
                "message": "avatar must be under 5MB"
            })),
        ));
    }

    let stream = single_chunk_stream(body_bytes);
    let mut multipart = Multipart::new(stream, boundary);

    let mut avatar_data: Option<Vec<u8>> = None;
    let mut avatar_content_type: Option<String> = None;

    while let Some(field) = multipart.next_field().await.map_err(|e| {
        eprintln!("[avatar] multipart field error: {}", e);
        (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "multipart_parse_failed"})),
        )
    })? {
        let name = field.name().unwrap_or("").to_string();
        let ct = field.content_type().map(|ct| ct.to_string());

        if name == "file" || name == "avatar" {
            let mut data = Vec::new();
            let mut remaining = MAX_FILE_SIZE_BYTES;

            let mut field = field;
            while let Some(chunk) = field.chunk().await.map_err(|e| {
                eprintln!("[avatar] chunk read error: {}", e);
                (
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({"error": "file_read_failed"})),
                )
            })? {
                if chunk.len() > remaining {
                    return Err((
                        StatusCode::PAYLOAD_TOO_LARGE,
                        Json(serde_json::json!({
                            "error": "file_too_large",
                            "message": "avatar must be under 5MB"
                        })),
                    ));
                }
                remaining -= chunk.len();
                data.extend_from_slice(&chunk);
            }

            avatar_data = Some(data);
            avatar_content_type = ct;
        }
    }

    let avatar_data = match avatar_data {
        Some(data) => data,
        None => {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "error": "no_file_provided",
                    "message": "expected a file field named 'file' or 'avatar'"
                })),
            ));
        }
    };

    if avatar_data.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "empty_file",
                "message": "file must not be empty"
            })),
        ));
    }

    let ct = avatar_content_type.as_deref().unwrap_or("");
    let format_ok = matches!(ct, "image/png" | "image/jpeg" | "image/jpg" | "image/webp");

    if !format_ok {
        eprintln!("[avatar] rejected content type: {}", ct);
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Json(serde_json::json!({
                "error": "unsupported_format",
                "message": "accepted formats: PNG, JPG, WEBP"
            })),
        ));
    }

    let avatar_service = state.avatar_service.clone();

    match avatar_service.save_avatar(&avatar_data).await {
        Ok(avatar_path) => {
            let profile_service = ProfileService::new();
            match profile_service.update_avatar(&avatar_path).await {
                Ok(_) => Ok((
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "avatar": avatar_path,
                        "success": true
                    })),
                )),
                Err(e) => Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(serde_json::json!({"error": format!("profile update failed: {e}")})),
                )),
            }
        }
        Err(e) => {
            eprintln!("[avatar] upload failed: {}", e);
            Err((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error": format!("{e}")})),
            ))
        }
    }
}

pub async fn get_avatar(
    State(state): State<AppState>,
) -> Result<axum::response::Response, (StatusCode, Json<serde_json::Value>)> {
    let avatar_path = state.avatar_service.get_avatar_path().to_path_buf();

    if !avatar_path.exists() {
        return Err((
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "avatar_not_found"})),
        ));
    }

    let data = tokio::fs::read(&avatar_path).await.map_err(|e| {
        eprintln!("[avatar] read failed: {}", e);
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": "avatar_read_failed"})),
        )
    })?;

    Ok(axum::response::Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "image/webp")
        .header(header::CACHE_CONTROL, "public, max-age=86400")
        .body(Body::from(data))
        .unwrap())
}

pub async fn remove_avatar(
    State(state): State<AppState>,
) -> Result<StatusCode, (StatusCode, Json<serde_json::Value>)> {
    require_unlocked(&state).await.map_err(|status| {
        (
            status,
            Json(serde_json::json!({"error": "vault_locked"})),
        )
    })?;
    let avatar_service = state.avatar_service.clone();
    let profile_service = ProfileService::new();

    avatar_service.remove_avatar().await.map_err(|e| {
        eprintln!("[avatar] remove failed: {}", e);
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": format!("avatar removal failed: {e}")})),
        )
    })?;

    let _ = profile_service.remove_avatar().await;

    Ok(StatusCode::NO_CONTENT)
}

fn extract_boundary(content_type: &str) -> Option<String> {
    let parts: Vec<&str> = content_type.split(';').collect();
    for part in parts {
        let part = part.trim();
        if let Some(boundary) = part.strip_prefix("boundary=") {
            let boundary = boundary.trim_matches('"');
            return Some(boundary.to_string());
        }
    }
    None
}
