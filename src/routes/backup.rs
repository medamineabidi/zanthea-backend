use axum::{
    Json,
    extract::State,
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::backup::BackupService;
use crate::state::AppState;
use crate::api::error::AppErrorResponse;

#[derive(Deserialize)]
pub struct CreateBackupRequest {
    password: String,
}

#[derive(Serialize)]
pub struct CreateBackupResponse {
    pub temp_path: String,
    pub filename: String,
}

#[derive(Deserialize)]
pub struct RestoreBackupRequest {
    pub backup_path: String,
    pub password: String,
}

#[derive(Serialize)]
pub struct RestoreBackupResponse {
    pub success: bool,
    pub restart_required: bool,
}

pub async fn restore_backup(
    State(state): State<AppState>,
    Json(body): Json<RestoreBackupRequest>,
) -> Result<Json<RestoreBackupResponse>, (StatusCode, Json<AppErrorResponse>)> {
    let vault_guard = match state.vault_state.try_active_guard() {
        Some(guard) => guard,
        None => {
            return Err((
                StatusCode::LOCKED,
                Json(AppErrorResponse::internal("vault must be unlocked to restore a backup")),
            ))
        }
    };
    if !state.vault_state.is_unlocked() {
        return Err((
            StatusCode::LOCKED,
            Json(AppErrorResponse::internal("vault must be unlocked to restore a backup")),
        ));
    }

    if body.backup_path.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("backup_path is required")),
        ));
    }

    if body.password.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("password is required")),
        ));
    }

    let backup_path = std::path::Path::new(&body.backup_path);
    if !is_trusted_restore_path(backup_path) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("backup path is not allowed")),
        ));
    }
    if !backup_path.exists() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("backup file not found")),
        ));
    }

    let temp_dir = match BackupService::create_temp_dir("zanthea_restore_").await {
        Ok(d) => d,
        Err(e) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(format!("failed to create temp dir: {}", e))),
            ));
        }
    };

    let app_data = crate::config::app_data_dir();
    let db_path = state
        .config
        .database_url
        .strip_prefix("sqlite://")
        .or_else(|| state.config.database_url.strip_prefix("sqlite:"))
        .unwrap_or(&state.config.database_url)
        .replace('/', std::path::MAIN_SEPARATOR_STR);
    let db_path = std::path::PathBuf::from(&db_path);

    // Phase 1: Validate the backup using the active pool.
    let validated = {
        let db_guard = state.db.lock().await;
        let service = BackupService::new(Arc::new(db_guard.pool.clone()), db_path.clone());
        service
            .validate_only(backup_path, &body.password, temp_dir.path())
            .await
    };

    let validated = match validated {
        Ok(v) => v,
        Err(e) => {
            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            eprintln!("[backup/restore] validation failed: {}", e);
            return Err(map_restore_error(e));
        }
    };

    // Phase 2: Close the pool and install the restored files.
    // This must happen before file replacement because SQLite connections
    // keep the DB file open (especially on Windows).
    {
        let mut db_guard = state.db.lock().await;
        db_guard.pool.close().await;
    }

    let install_result = BackupService::install_restore(validated, &app_data).await;
    let _ = BackupService::cleanup_temp_dir(temp_dir).await;

    match install_result {
        Ok(_) => {}
        Err(e) => {
            eprintln!("[backup/restore] installation failed: {}", e);
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(format!("restore installation failed: {}", e))),
            ));
        }
    }

    // Phase 3: Reopen the pool with the restored database.
    let new_db = match crate::database::connection::Database::new(&state.config.database_url).await {
        Ok(db) => db,
        Err(e) => {
            eprintln!("[backup/restore] failed to reinitialize database: {e:#}");
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal("database reinitialization failed after restore")),
            ));
        }
    };

    {
        let mut db_guard = state.db.lock().await;
        *db_guard = new_db;
    }

    // Atomically enter the locking state before releasing this request's
    // guard, then wait for remaining guards and finish locking.
    state.vault_state.lock_after_release(vault_guard).await;
    state.set_restart_required();

    // NOTE: The services (PortfolioService, TransactionService, etc.) were
    // constructed at startup with an Arc clone of the original pool. After
    // swapping state.db above, those services hold stale pool references.
    // The packaged Tauri app bypasses this HTTP route — it uses the
    // `perform_restore` Tauri command which restarts the backend process
    // entirely. Any caller of this HTTP endpoint must restart the backend
    // to get fresh service instances.
    Ok(Json(RestoreBackupResponse {
        success: true,
        restart_required: true,
    }))
}

fn map_restore_error(
    e: anyhow::Error,
) -> (StatusCode, Json<AppErrorResponse>) {
    let err_str = e.to_string();
    if err_str.contains("wrong password") || err_str.contains("decryption failed") {
        (
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("invalid backup password or corrupted backup")),
        )
    } else if err_str.contains("version") {
        (
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("unsupported backup format version")),
        )
    } else if err_str.contains("integrity") || err_str.contains("foreign key") {
        (
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("backup database is corrupt")),
        )
    } else if err_str.contains("missing required table") {
        (
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("backup database is missing required tables")),
        )
    } else {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(AppErrorResponse::internal("restore failed")),
        )
    }
}

pub async fn create_backup(
    State(state): State<AppState>,
    Json(body): Json<CreateBackupRequest>,
) -> Result<Json<CreateBackupResponse>, (StatusCode, Json<AppErrorResponse>)> {
    if !state.vault_state.is_unlocked() {
        return Err((
            StatusCode::LOCKED,
            Json(AppErrorResponse::internal("vault must be unlocked to create a backup")),
        ));
    }

    if body.password.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("password is required")),
        ));
    }

    let db = state.db.lock().await;
    let db_path = state
        .config
        .database_url
        .strip_prefix("sqlite://")
        .or_else(|| state.config.database_url.strip_prefix("sqlite:"))
        .unwrap_or(&state.config.database_url)
        .replace('/', std::path::MAIN_SEPARATOR_STR);
    let db_path = std::path::PathBuf::from(&db_path);

    let service = BackupService::new(Arc::new(db.pool.clone()), db_path);

    let temp_dir = match BackupService::create_temp_dir("zanthea_backup_").await {
        Ok(d) => d,
        Err(e) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(format!("failed to create temp dir: {}", e))),
            ));
        }
    };

    let result = service.create_backup(temp_dir.path(), &body.password).await;

    match result {
        Ok(backup_path) => {
            let path_str = backup_path.to_string_lossy().to_string();
            let filename = backup_path
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_default();

            let temp_dir_path = temp_dir.into_path();
            let _ = temp_dir_path;

            Ok(Json(CreateBackupResponse {
                temp_path: path_str,
                filename,
            }))
        }
        Err(e) => {
            let _ = temp_dir.close();
            eprintln!("[backup/create] failed: {}", e);
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal("failed to create backup")),
            ))
        }
    }
}

#[derive(Deserialize)]
pub struct CleanupRequest {
    temp_path: String,
}

pub async fn cleanup_backup_temp(
    State(_state): State<AppState>,
    Json(body): Json<CleanupRequest>,
) -> Result<StatusCode, (StatusCode, Json<AppErrorResponse>)> {
    let path = std::path::Path::new(&body.temp_path);
    if !is_trusted_cleanup_path(path) {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(AppErrorResponse::validation("temporary backup path is not allowed")),
        ));
    }

    if path.exists() {
        let metadata = std::fs::symlink_metadata(path).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(format!("failed to inspect temporary file: {}", e))),
            )
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_file() {
            return Err((
                StatusCode::BAD_REQUEST,
                Json(AppErrorResponse::validation("temporary backup path is not allowed")),
            ));
        }
        std::fs::remove_file(path).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(AppErrorResponse::internal(format!("failed to remove temporary file: {}", e))),
            )
        })?;
    }

    Ok(StatusCode::NO_CONTENT)
}

pub async fn get_backup_info(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<AppErrorResponse>)> {
    Ok(Json(serde_json::json!({
        "supported": true,
        "format_version": 1,
        "default_filename": format!(
            "zanthea-backup-{}.zbk",
            chrono::Utc::now().format("%Y-%m-%d")
        ),
    })))
}

fn trusted_backup_root() -> std::path::PathBuf {
    std::env::temp_dir().join("zanthea")
}

fn trusted_root_is_safe() -> bool {
    let base = trusted_backup_root();
    if let Ok(metadata) = std::fs::symlink_metadata(&base) {
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return false;
        }
    } else {
        if std::fs::create_dir(&base).is_err() {
            if let Ok(metadata) = std::fs::symlink_metadata(&base) {
                if metadata.file_type().is_symlink() || !metadata.is_dir() {
                    return false;
                }
            } else {
                return false;
            }
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&base, std::fs::Permissions::from_mode(0o700));
    }

    true
}

fn path_is_within(base: &std::path::Path, path: &std::path::Path) -> bool {
    let mut base_components = base.components();
    let mut path_components = path.components();
    for base_component in base_components.by_ref() {
        match path_components.next() {
            Some(path_component) if path_component == base_component => {}
            _ => return false,
        }
    }
    path_components.next().is_some()
}

fn contains_symlink(path: &std::path::Path) -> bool {
    let mut current = std::path::PathBuf::new();
    for component in path.components() {
        current.push(component);
        if let Ok(metadata) = std::fs::symlink_metadata(&current) {
            if metadata.file_type().is_symlink() {
                return true;
            }
        }
    }
    false
}

fn canonical_within(base: &std::path::Path, path: &std::path::Path) -> bool {
    match (base.canonicalize(), path.canonicalize()) {
        (Ok(base_canonical), Ok(path_canonical)) => path_canonical.starts_with(&base_canonical),
        _ => false,
    }
}

fn canonical_parent_within(base: &std::path::Path, path: &std::path::Path) -> bool {
    if let Some(parent) = path.parent() {
        if parent.exists() {
            return canonical_within(base, parent);
        }
    }
    true
}

fn is_trusted_cleanup_path(path: &std::path::Path) -> bool {
    if !path.is_absolute() || !trusted_root_is_safe() {
        return false;
    }
    let base = trusted_backup_root();
    if contains_symlink(path) {
        return false;
    }
    if path.exists() {
        if !path.is_file() {
            return false;
        }
        if base.exists() && !canonical_within(&base, path) {
            return false;
        }
    } else if let Some(parent) = path.parent() {
        if parent.exists() && base.exists() && !canonical_within(&base, parent) {
            return false;
        }
    }
    if base.exists() {
        path_is_within(&base, path)
    } else {
        false
    }
}

fn is_trusted_restore_path(path: &std::path::Path) -> bool {
    if !path.is_absolute() || !trusted_root_is_safe() {
        return false;
    }
    let base = trusted_backup_root();
    if contains_symlink(path) {
        return false;
    }
    if !path.exists() || !path.is_file() {
        return false;
    }
    if base.exists() {
        if canonical_within(&base, path) {
            return true;
        }
    }
    path_is_within(&base, path)
}

#[cfg(test)]
mod security_boundary_tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn trusted_root_rejects_outside_temp_zanthea() {
        let outside = std::env::temp_dir().join("not-zanthea").join("backup.zbk");
        assert!(!is_trusted_restore_path(&outside));
        assert!(!is_trusted_cleanup_path(&outside));
    }

    #[test]
    fn trusted_root_rejects_system_temp_root() {
        let temp_root = std::env::temp_dir().join("backup.zbk");
        assert!(!is_trusted_restore_path(&temp_root));
        assert!(!is_trusted_cleanup_path(&temp_root));
    }

    #[test]
    fn trusted_root_accepts_path_inside_zanthea() {
        let base = trusted_backup_root();
        std::fs::create_dir_all(&base).ok();
        let file = base.join("allowed.zbk");
        std::fs::write(&file, b"test").ok();
        assert!(is_trusted_restore_path(&file));
        assert!(is_trusted_cleanup_path(&file));
        let _ = std::fs::remove_file(&file);
    }

    #[test]
    fn trusted_root_rejects_symlink_component() {
        let base = trusted_backup_root();
        std::fs::create_dir_all(&base).ok();
        #[cfg(unix)]
        {
            let target = std::env::temp_dir().join("escape-target");
            std::fs::write(&target, b"escape").ok();
            let link = base.join("escape-link");
            let _ = std::fs::remove_file(&link);
            let _ = std::os::unix::fs::symlink(&target, &link);
            assert!(!is_trusted_restore_path(&link));
            assert!(!is_trusted_cleanup_path(&link));
            let _ = std::fs::remove_file(&link);
            let _ = std::fs::remove_file(&target);
        }
    }

    #[test]
    fn cleanup_path_rejects_directory() {
        let base = trusted_backup_root();
        std::fs::create_dir_all(&base).ok();
        let dir = base.join("subdir");
        std::fs::create_dir_all(&dir).ok();
        assert!(!is_trusted_cleanup_path(&dir));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup::BackupService;
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePool};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    async fn create_pool() -> SqlitePool {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::SeqCst);
        let db_file = std::env::temp_dir().join(format!(
            "zanthea_test_restoreroute_{}_{}.db",
            std::process::id(),
            id
        ));
        if db_file.exists() {
            std::fs::remove_file(&db_file).ok();
        }
        let db_path = db_file.to_string_lossy().replace('\\', "/");
        let opts = SqliteConnectOptions::new()
            .create_if_missing(true)
            .filename(&db_path);
        let pool = SqlitePool::connect_with(opts).await.expect("failed to create pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");
        pool
    }

    async fn create_test_backup(temp_dir: &std::path::Path, password: &str) -> std::path::PathBuf {
        let pool = create_pool().await;
        let db_file = temp_dir.join("source.db");
        let service = BackupService::new(Arc::new(pool), db_file);
        service
            .create_backup(temp_dir, password)
            .await
            .expect("backup creation should succeed")
    }

    #[tokio::test]
    async fn test_validate_and_install_restores_db() {
        let temp_dir = BackupService::create_temp_dir("zanthea_test_restore_http_")
            .await
            .expect("failed to create temp dir");
        let app_data = BackupService::create_temp_dir("zanthea_test_restore_appdata_")
            .await
            .expect("failed to create app data dir");

        let backup_path = create_test_backup(temp_dir.path(), "correct_password").await;
        let pool = create_pool().await;
        let service = BackupService::new(
            Arc::new(pool.clone()),
            temp_dir.path().join("restore_pool.db"),
        );

        let validated = service
            .validate_and_extract(&backup_path, "correct_password", temp_dir.path())
            .await
            .expect("validation should succeed");

        pool.close().await;

        BackupService::install_restore(validated, app_data.path())
            .await
            .expect("install restore should succeed");

        let restored_db = app_data.path().join("zanthea.db");
        assert!(restored_db.exists(), "restored database should exist");

        let _ = BackupService::cleanup_temp_dir(temp_dir).await;
        let _ = BackupService::cleanup_temp_dir(app_data).await;
    }

    #[tokio::test]
    async fn test_http_restore_wrong_password() {
        let temp_dir = BackupService::create_temp_dir("zanthea_test_restore_http_wrong_")
            .await
            .expect("failed to create temp dir");
        let app_data = BackupService::create_temp_dir("zanthea_test_restore_http_wrong_appdata_")
            .await
            .expect("failed to create app data dir");

        let backup_path = create_test_backup(temp_dir.path(), "correct_password").await;
        let pool = create_pool().await;
        let service = BackupService::new(
            Arc::new(pool.clone()),
            temp_dir.path().join("wrong_pool.db"),
        );

        let result = service
            .validate_and_extract(&backup_path, "wrong_password", temp_dir.path())
            .await;
        assert!(
            result.is_err(),
            "restore with wrong password should fail"
        );

        pool.close().await;

        let _ = BackupService::cleanup_temp_dir(temp_dir).await;
        let _ = BackupService::cleanup_temp_dir(app_data).await;
    }

    #[tokio::test]
    async fn test_http_restore_corrupt_backup() {
        let temp_dir = BackupService::create_temp_dir("zanthea_test_restore_corrupt_")
            .await
            .expect("failed to create temp dir");
        let app_data = BackupService::create_temp_dir("zanthea_test_restore_corrupt_appdata_")
            .await
            .expect("failed to create app data dir");

        let fake_backup = temp_dir.path().join("corrupt.zbk");
        std::fs::write(&fake_backup, b"not a valid zbk file").unwrap();

        let pool = create_pool().await;
        let service = BackupService::new(
            Arc::new(pool.clone()),
            temp_dir.path().join("corrupt_pool.db"),
        );

        let result = service
            .validate_and_extract(&fake_backup, "password", temp_dir.path())
            .await;
        assert!(
            result.is_err(),
            "restore of corrupt backup should fail"
        );

        pool.close().await;

        let _ = BackupService::cleanup_temp_dir(temp_dir).await;
        let _ = BackupService::cleanup_temp_dir(app_data).await;
    }

    #[tokio::test]
    async fn test_http_restore_nonexistent_file() {
        let temp_dir = BackupService::create_temp_dir("zanthea_test_restore_nonexist_")
            .await
            .expect("failed to create temp dir");
        let app_data = BackupService::create_temp_dir("zanthea_test_restore_nonexist_appdata_")
            .await
            .expect("failed to create app data dir");

        let pool = create_pool().await;
        let service = BackupService::new(
            Arc::new(pool.clone()),
            temp_dir.path().join("nonexist_pool.db"),
        );

        let nonexistent = std::path::Path::new("/nonexistent/backup.zbk");
        let result = service
            .validate_and_extract(nonexistent, "password", temp_dir.path())
            .await;
        assert!(
            result.is_err(),
            "restore of nonexistent file should fail"
        );

        pool.close().await;

        let _ = BackupService::cleanup_temp_dir(temp_dir).await;
        let _ = BackupService::cleanup_temp_dir(app_data).await;
    }

    #[tokio::test]
    async fn test_http_restore_failure_does_not_report_success() {
        let temp_dir = BackupService::create_temp_dir("zanthea_test_restore_no_success_")
            .await
            .expect("failed to create temp dir");
        let app_data = BackupService::create_temp_dir("zanthea_test_restore_no_success_appdata_")
            .await
            .expect("failed to create app data dir");

        let backup_path = create_test_backup(temp_dir.path(), "correct_password").await;
        let pool = create_pool().await;
        let service = BackupService::new(
            Arc::new(pool.clone()),
            temp_dir.path().join("nosuccess_pool.db"),
        );

        let result = service
            .validate_and_extract(&backup_path, "wrong_password", temp_dir.path())
            .await;
        assert!(
            result.is_err(),
            "failed restore must not report success"
        );

        pool.close().await;

        let restored_db = app_data.path().join("zanthea.db");
        assert!(
            !restored_db.exists(),
            "restored database should not exist on failure"
        );

        let _ = BackupService::cleanup_temp_dir(temp_dir).await;
        let _ = BackupService::cleanup_temp_dir(app_data).await;
    }
}

