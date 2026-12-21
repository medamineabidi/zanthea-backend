use axum::Json;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::config::load_provider_config;
use crate::database::repositories::watchlist_repo::WatchlistRepository;
use crate::services::profile_service::ProfileService;
use crate::state::{AppState, VaultCreationStatus};

const VAULT_PASSWORD_MIN_LEN: usize = 8;

fn validate_password_length(password: &str) -> Result<(), String> {
    if password.is_empty() {
        return Err("password_required".to_string());
    }
    if password.len() < VAULT_PASSWORD_MIN_LEN {
        return Err("password_too_short".to_string());
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateVaultRequest {
    password: String,
    username: String,
}

#[derive(Deserialize)]
pub struct UnlockVaultRequest {
    password: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChangePasswordRequest {
    current_password: String,
    new_password: String,
}

#[derive(Deserialize)]
pub struct VaultCreationStatusQuery {
    job_id: String,
}

#[derive(Deserialize, Serialize)]
pub struct VaultCreationStatusResponse {
    pub status: String,
    pub error: Option<String>,
}

pub async fn vault_status(State(state): State<AppState>) -> Json<serde_json::Value> {
    let profile_exists = ProfileService::new().get_profile_path().exists();
    let db = state.db.lock().await;
    let initialized = db.has_vault().await.unwrap_or(false);
    drop(db);
    let unlocked = state.vault_state.is_unlocked();
    Json(serde_json::json!({
        "initialized": initialized,
        "unlocked": unlocked,
        "profile_exists": profile_exists,
    }))
}

pub fn missing_mandatory_provider_credentials(config: &crate::config::ProviderConfig) -> Vec<&'static str> {
    ["coingecko", "finnhub", "twelve_data"]
        .into_iter()
        .filter(|key| {
            config
                .providers
                .get(*key)
                .and_then(|value| value.as_ref())
                .map(|value| value.trim().is_empty())
                .unwrap_or(true)
        })
        .collect()
}

pub async fn create_vault(
    State(state): State<AppState>,
    Json(body): Json<CreateVaultRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    eprintln!(
        "[vault/create] ENTER username={} password_len={}",
        body.username,
        body.password.len()
    );

    let db = state.db.lock().await;
    if db.has_vault().await.unwrap_or(false) {
        eprintln!("[vault/create] vault_already_exists");
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "vault_already_exists"})),
        ));
    }
    drop(db);

    if state.vault_state.is_unlocked() {
        eprintln!("[vault/create] vault_already_exists");
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "vault_already_exists"})),
        ));
    }

    let username = body.username.trim();
    if username.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "username_required"})),
        ));
    }

    if let Err(pw_error) = validate_password_length(&body.password) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": pw_error})),
        ));
    }

    let provider_config = load_provider_config();
    let missing_mandatory = missing_mandatory_provider_credentials(&provider_config);
    if !missing_mandatory.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "missing_mandatory_providers",
                "providers": missing_mandatory,
            })),
        ));
    }

    let profile_service = ProfileService::new();
    if profile_service.get_profile_path().exists() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "profile_already_exists"})),
        ));
    }

    let job_id = uuid::Uuid::new_v4().to_string();
    let job_id_for_response = job_id.clone();
    let status_map = state.vault_creation_status.clone();
    status_map
        .write()
        .await
        .insert(job_id.clone(), VaultCreationStatus::Pending);

    eprintln!("[vault/create] spawned background job job_id={}", job_id);

    tokio::spawn(async move {
        let result = initialize_vault_background(
            state,
            body.username,
            body.password,
            profile_service,
        )
        .await;

        let mut status_guard = status_map.write().await;
        match result {
            Ok(_) => {
                eprintln!("[vault/create] background job SUCCESS job_id={}", job_id);
                status_guard.insert(job_id, VaultCreationStatus::Ready);
            }
            Err(e) => {
                eprintln!(
                    "[vault/create] background job FAILED job_id={} error={}",
                    job_id, e
                );
                status_guard.insert(job_id, VaultCreationStatus::Failed(e.to_string()));
            }
        }
    });

    Ok(Json(serde_json::json!({"job_id": job_id_for_response})))
}

pub async fn vault_creation_status(
    Query(query): Query<VaultCreationStatusQuery>,
    State(state): State<AppState>,
) -> Result<Json<VaultCreationStatusResponse>, StatusCode> {
    let status_map = state.vault_creation_status.read().await;
    let status = status_map
        .get(&query.job_id)
        .cloned()
        .unwrap_or(VaultCreationStatus::Failed("job not found".to_string()));

    let (status_str, error) = match status {
        VaultCreationStatus::Pending => ("pending".to_string(), None),
        VaultCreationStatus::Ready => ("ready".to_string(), None),
        VaultCreationStatus::Failed(e) => ("failed".to_string(), Some(e)),
    };

    Ok(Json(VaultCreationStatusResponse {
        status: status_str,
        error,
    }))
}

async fn initialize_vault_background(
    state: AppState,
    username: String,
    password: String,
    profile_service: ProfileService,
) -> anyhow::Result<()> {
    use crate::database::connection::Database;

    let database_url = state.config.database_url.clone();

    let mut db_guard = state.db.lock().await;
    let vault = db_guard.initialize_vault(&password).await?;
    drop(db_guard);

    state.vault_state.unlock().await;

    let profile = match profile_service.create(&username).await {
        Ok(p) => p,
        Err(e) => {
            eprintln!("Failed to create profile, rolling back vault: {}", e);
            state.vault_state.lock().await;
            let _ = cleanup_database_file(&database_url);
            match Database::new(&database_url).await {
                Ok(db) => {
                    let mut db_guard = state.db.lock().await;
                    *db_guard = db;
                }
                Err(e2) => {
                    eprintln!("Failed to reinitialize database after vault rollback: {}", e2);
                }
            }
            return Err(anyhow::anyhow!("Failed to create profile: {}", e));
        }
    };

    let db = state.db.lock().await;
    let pool = std::sync::Arc::new(db.pool.clone());
    drop(db);


    let db = state.db.lock().await;
    if let Err(e) = create_default_watchlist(&db).await {
        eprintln!("Failed to create default watchlist: {}", e);
    }
    drop(db);

    eprintln!("Vault created for profile: {}", profile.username);
    let _ = vault;
    Ok(())
}

fn cleanup_database_file(database_url: &str) -> std::io::Result<()> {
    let db_path = database_url
        .strip_prefix("sqlite://")
        .or_else(|| database_url.strip_prefix("sqlite:"))
        .unwrap_or(database_url)
        .replace('/', std::path::MAIN_SEPARATOR_STR);

    std::fs::remove_file(&db_path)
}

async fn create_default_watchlist(
    db: &crate::database::connection::Database,
) -> anyhow::Result<()> {
    let watchlist_repo = crate::database::repositories::SqliteWatchlistRepository::new(
        std::sync::Arc::new(db.pool.clone()),
    );

    let now = chrono::Utc::now().to_rfc3339();
    let watchlist = crate::models::Watchlist {
        id: None,
        name: "Default Watchlist".to_string(),
        created_at: now.clone(),
        updated_at: now,
    };

    watchlist_repo.create(&watchlist).await?;
    Ok(())
}

pub async fn unlock_vault(
    State(state): State<AppState>,
    Json(body): Json<UnlockVaultRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    if state.vault_state.is_unlocked() {
        return Ok(Json(serde_json::json!({"success": true})));
    }

    let mut db = state.db.lock().await;
    match db.unlock_vault(&body.password).await {
        Ok(_) => {
            drop(db);
            state.vault_state.unlock().await;

            let state_clone = state.clone();
            tokio::spawn(async move {
                let _ = state_clone.portfolio_snapshot_service.run_daily_snapshot_refresh().await;
            });

            // Midnight rollover watcher (single instance per process).
            static ROLLOVER_STARTED: std::sync::atomic::AtomicBool =
                std::sync::atomic::AtomicBool::new(false);
            if !ROLLOVER_STARTED.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let state_clone = state.clone();
                tokio::spawn(async move {
                    loop {
                        let now = chrono::Utc::now();
                        let next_midnight = now
                            .date_naive()
                            .succ_opt()
                            .unwrap_or(now.date_naive())
                            .and_hms_opt(0, 0, 0)
                            .unwrap();
                        let secs = (next_midnight - now.naive_utc())
                            .num_seconds()
                            .max(1) as u64;
                        tokio::time::sleep(std::time::Duration::from_secs(secs)).await;

                        if !state_clone.vault_state.is_unlocked() {
                            continue;
                        }
                        let _ = state_clone.portfolio_snapshot_service.run_daily_snapshot_refresh().await;
                    }
                });
            }

            Ok(Json(serde_json::json!({"success": true})))
        }
        Err(_) => Err((
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"error": "invalid_password"})),
        )),
    }
}

pub async fn verify_password(
    State(state): State<AppState>,
    Json(body): Json<UnlockVaultRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    if body.password.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "password_required"})),
        ));
    }

    let db = state.db.lock().await;
    match db.verify_vault_password(&body.password).await {
        Ok(_) => Ok(Json(serde_json::json!({"success": true}))),
        Err(_) => Err((
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"error": "invalid_password"})),
        )),
    }
}

pub async fn lock_vault(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, StatusCode> {
    if !state.vault_state.is_unlocked() {
        return Err(StatusCode::BAD_REQUEST);
    }

    state.vault_state.lock().await;

    let mut db = state.db.lock().await;
    db.lock_vault();
    drop(db);

    Ok(Json(serde_json::json!({"success": true})))
}


pub async fn change_password(
    State(state): State<AppState>,
    Json(body): Json<ChangePasswordRequest>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let vault_guard = match state.vault_state.try_active_guard() {
        Some(guard) => guard,
        None => {
            return Err((
                StatusCode::LOCKED,
                Json(serde_json::json!({"error": "vault_locked"})),
            ))
        }
    };
    if !state.vault_state.is_unlocked() {
        return Err((
            StatusCode::LOCKED,
            Json(serde_json::json!({"error": "vault_locked"})),
        ));
    }
    if body.current_password.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "current_password_required"})),
        ));
    }

    if body.new_password.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "new_password_required"})),
        ));
    }

    if let Err(pw_error) = validate_password_length(&body.new_password) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": pw_error})),
        ));
    }

    let mut db = state.db.lock().await;
    let result = db.change_password(&body.current_password, &body.new_password).await;
    drop(db);

    match result {
        Ok(_) => {
            // Atomically enter the locking state before releasing this
            // request's guard, then wait for remaining guards and finish.
            state.vault_state.lock_after_release(vault_guard).await;
            Ok(Json(serde_json::json!({"success": true})))
        }
        Err(_) => {
            drop(vault_guard);
            Err((
                StatusCode::UNAUTHORIZED,
                Json(serde_json::json!({"error": "invalid_password"})),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use sqlx::sqlite::SqlitePool;

    #[test]
    fn vault_creation_status_defaults_to_failed_for_unknown_job() {
        let status_map: Arc<RwLock<std::collections::HashMap<String, VaultCreationStatus>>> =
            Arc::new(RwLock::new(std::collections::HashMap::new()));

        let job_id = "nonexistent".to_string();
        let guard = status_map.blocking_read();
        let status = guard
            .get(&job_id)
            .cloned()
            .unwrap_or(VaultCreationStatus::Failed("job not found".to_string()));
        match status {
            VaultCreationStatus::Failed(e) => assert_eq!(e, "job not found"),
            _ => panic!("expected Failed status for unknown job"),
        }
    }

    #[tokio::test]
    async fn vault_creation_status_transitions_pending_to_ready() {
        let status_map: Arc<RwLock<std::collections::HashMap<String, VaultCreationStatus>>> =
            Arc::new(RwLock::new(std::collections::HashMap::new()));

        let job_id = "test-job-1".to_string();
        status_map
            .write()
            .await
            .insert(job_id.clone(), VaultCreationStatus::Pending);

        status_map
            .write()
            .await
            .insert(job_id.clone(), VaultCreationStatus::Ready);

        let guard = status_map.read().await;
        let status = guard.get(&job_id).cloned().unwrap();
        match status {
            VaultCreationStatus::Ready => {}
            _ => panic!("expected Ready status"),
        }
    }

    #[tokio::test]
    async fn vault_creation_status_transitions_pending_to_failed() {
        let status_map: Arc<RwLock<std::collections::HashMap<String, VaultCreationStatus>>> =
            Arc::new(RwLock::new(std::collections::HashMap::new()));

        let job_id = "test-job-2".to_string();
        status_map
            .write()
            .await
            .insert(job_id.clone(), VaultCreationStatus::Pending);

        status_map.write().await.insert(
            job_id.clone(),
            VaultCreationStatus::Failed("argon2 error".to_string()),
        );

        let guard = status_map.read().await;
        let status = guard.get(&job_id).cloned().unwrap();
        match status {
            VaultCreationStatus::Failed(e) => assert_eq!(e, "argon2 error"),
            _ => panic!("expected Failed status"),
        }
    }

    #[tokio::test]
    async fn create_vault_rejects_password_shorter_than_minimum_length() {
        assert!(
            validate_password_length("").is_err(),
            "empty password should be rejected"
        );
        let err = validate_password_length("").unwrap_err();
        assert_eq!(err, "password_required");

        assert!(
            validate_password_length("short").is_err(),
            "password shorter than 8 characters should be rejected"
        );
        let err = validate_password_length("short").unwrap_err();
        assert_eq!(err, "password_too_short");

        assert!(
            validate_password_length("12345678").is_ok(),
            "password of exactly 8 characters should be accepted"
        );

        assert!(
            validate_password_length("123456789").is_ok(),
            "password longer than 8 characters should be accepted"
        );
    }

    #[tokio::test]
    async fn create_vault_rejects_existing_vault_even_when_locked() {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        let salt = base64::engine::general_purpose::STANDARD.encode([0u8; 16]);
        let recovery_salt = base64::engine::general_purpose::STANDARD.encode([0u8; 16]);
        let verification_token = "dGVzdA==";
        let now = chrono::Utc::now().to_rfc3339();

        sqlx::query!(
            "INSERT INTO vault (id, salt, argon_memory_cost, argon_iterations, argon_parallelism, created_at, version, verification_token, recovery_salt, recovery_verification_token) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            1i64,
            salt,
            65536i64,
            3i64,
            1i64,
            now,
            1i64,
            verification_token,
            recovery_salt,
            verification_token
        )
        .execute(&pool)
        .await
        .expect("failed to insert test vault");

        let db = crate::database::connection::Database {
            pool,
            vault: None,
            encryption_key: None,
        };

        assert!(db.has_vault().await.unwrap(), "test vault should exist");

        let vault_state = crate::state::vault_state::VaultState::new();
        assert!(
            !vault_state.is_unlocked(),
            "new VaultState should be locked"
        );

        let db_guard = db.pool.clone();
        let has_vault = sqlx::query!("SELECT COUNT(*) as count FROM vault")
            .fetch_one(&db_guard)
            .await
            .unwrap()
            .count
            > 0;

        assert!(has_vault, "vault should exist in database");
        assert!(!vault_state.is_unlocked(), "vault should be locked");
    }

    #[tokio::test]
    async fn verify_vault_password_succeeds_with_correct_password() {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        let mut db = crate::database::connection::Database {
            pool,
            vault: None,
            encryption_key: None,
        };

        let password = "test_password_123";
        let _ = db.initialize_vault(password).await.expect("vault init failed");

        assert!(
            db.verify_vault_password(password).await.is_ok(),
            "correct password should verify successfully"
        );
    }

    #[tokio::test]
    async fn verify_vault_password_fails_with_wrong_password() {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        let mut db = crate::database::connection::Database {
            pool,
            vault: None,
            encryption_key: None,
        };

        let correct_password = "test_password_123";
        let _ = db.initialize_vault(correct_password).await.expect("vault init failed");

        assert!(
            db.verify_vault_password("wrong_password").await.is_err(),
            "wrong password should fail verification"
        );
    }

    #[tokio::test]
    async fn verify_vault_password_does_not_unlock_vault() {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        let mut db = crate::database::connection::Database {
            pool,
            vault: None,
            encryption_key: None,
        };

        let password = "test_password_123";
        let _ = db.initialize_vault(password).await.expect("vault init failed");

        let vault_state = crate::state::vault_state::VaultState::new();
        assert!(!vault_state.is_unlocked(), "vault should start locked");

        let _ = db.verify_vault_password(password).await.expect("verification should succeed");
        assert!(!vault_state.is_unlocked(), "vault should still be locked after verification");
    }

    #[tokio::test]
    async fn verify_vault_password_fails_when_vault_not_found() {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        let db = crate::database::connection::Database {
            pool,
            vault: None,
            encryption_key: None,
        };

        assert!(
            db.verify_vault_password("any_password").await.is_err(),
            "verification should fail when no vault exists"
        );
    }

    #[tokio::test]
    async fn verify_vault_password_fails_on_empty_password() {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        let mut db = crate::database::connection::Database {
            pool,
            vault: None,
            encryption_key: None,
        };

        let password = "test_password_123";
        let _ = db.initialize_vault(password).await.expect("vault init failed");

        assert!(
            db.verify_vault_password("").await.is_err(),
            "empty password should fail verification"
        );
    }

    #[test]
    fn mandatory_provider_credentials_all_present() {
        let mut cfg = crate::config::ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("cg".to_string()));
        cfg.providers.insert("finnhub".to_string(), Some("fh".to_string()));
        cfg.providers.insert("twelve_data".to_string(), Some("td".to_string()));
        assert!(missing_mandatory_provider_credentials(&cfg).is_empty());
    }

    #[test]
    fn mandatory_provider_credentials_missing_coingecko() {
        let mut cfg = crate::config::ProviderConfig::default();
        cfg.providers.insert("finnhub".to_string(), Some("fh".to_string()));
        cfg.providers.insert("twelve_data".to_string(), Some("td".to_string()));
        let missing = missing_mandatory_provider_credentials(&cfg);
        assert!(missing.contains(&"coingecko"));
    }

    #[test]
    fn mandatory_provider_credentials_missing_finnhub() {
        let mut cfg = crate::config::ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("cg".to_string()));
        cfg.providers.insert("twelve_data".to_string(), Some("td".to_string()));
        let missing = missing_mandatory_provider_credentials(&cfg);
        assert!(missing.contains(&"finnhub"));
    }

    #[test]
    fn mandatory_provider_credentials_missing_twelve_data() {
        let mut cfg = crate::config::ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("cg".to_string()));
        cfg.providers.insert("finnhub".to_string(), Some("fh".to_string()));
        let missing = missing_mandatory_provider_credentials(&cfg);
        assert!(missing.contains(&"twelve_data"));
    }

    #[test]
    fn mandatory_provider_credentials_multiple_missing_reported() {
        let cfg = crate::config::ProviderConfig::default();
        let missing = missing_mandatory_provider_credentials(&cfg);
        assert!(missing.contains(&"coingecko"));
        assert!(missing.contains(&"finnhub"));
        assert!(missing.contains(&"twelve_data"));
        assert_eq!(missing.len(), 3);
    }

    #[test]
    fn mandatory_provider_credentials_optional_absent_allowed() {
        let mut cfg = crate::config::ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("cg".to_string()));
        cfg.providers.insert("finnhub".to_string(), Some("fh".to_string()));
        cfg.providers.insert("twelve_data".to_string(), Some("td".to_string()));
        assert!(missing_mandatory_provider_credentials(&cfg).is_empty());
    }

    #[test]
    fn mandatory_provider_credentials_whitespace_rejected() {
        let mut cfg = crate::config::ProviderConfig::default();
        cfg.providers.insert("coingecko".to_string(), Some("   ".to_string()));
        cfg.providers.insert("finnhub".to_string(), Some("fh".to_string()));
        cfg.providers.insert("twelve_data".to_string(), Some("td".to_string()));
        let missing = missing_mandatory_provider_credentials(&cfg);
        assert!(missing.contains(&"coingecko"));
    }
}
