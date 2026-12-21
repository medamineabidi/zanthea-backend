pub mod format;
pub mod service;

pub use service::{BackupService, ValidatedBackup};

use anyhow::{Context, Result};
use std::path::Path;
use std::sync::Arc;

use crate::config::{app_data_dir, default_local_db_url};
use zeroize::Zeroize;

pub async fn cli_restore(backup_path: &str, password: &str) -> Result<()> {
    eprintln!("[restore] cli_restore START");

    let backup_path = Path::new(backup_path);
    if !backup_path.exists() {
        anyhow::bail!("backup file not found");
    }
    eprintln!("[restore] backup file exists");
    if let Ok(metadata) = std::fs::metadata(backup_path) {
        eprintln!("[restore] backup file size: {} bytes", metadata.len());
    }

    let app_data = app_data_dir();
    eprintln!("[restore] app data directory resolved");

    let temp_dir = BackupService::create_temp_dir("zanthea_restore_")
        .await
        .context("failed to create temp workspace")?;

    let temp_workspace = temp_dir.path();
    eprintln!("[restore] temp workspace created");

    let db_url = default_local_db_url();
    eprintln!("[restore] local database URL resolved");

    let db = crate::database::connection::Database::new(&db_url)
        .await
        .context("failed to open database for restore")?;

    let (db_path, _) = crate::config::parse_db_url(&db_url);
    eprintln!("[restore] database opened");

    let service = BackupService::new(
        Arc::new(db.pool.clone()),
        db_path,
    );

    eprintln!("[restore] backup validation START");
    let validated = service
        .validate_and_extract(backup_path, password, temp_workspace)
        .await
        .context("backup validation failed")?;
    eprintln!("[restore] backup validation SUCCESS");

    drop(service);
    eprintln!("[restore] closing database pool before install");
    db.pool.close().await;
    drop(db);
    eprintln!("[restore] database pool closed");

    eprintln!("[restore] database installation START");
    let install_result = BackupService::install_restore(validated, &app_data).await;
    eprintln!("[restore] database installation complete");

    let _ = BackupService::cleanup_temp_dir(temp_dir).await;

    let password_owned = password.to_string();
    let mut pw_bytes = password_owned.into_bytes();
    pw_bytes.as_mut_slice().zeroize();

    match install_result {
        Ok(_) => {
            eprintln!("[restore] cli_restore SUCCESS");
            Ok(())
        }
        Err(e) => {
            eprintln!("[restore] cli_restore FAILED");
            Err(anyhow::anyhow!("restore failed"))
        }
    }
}
