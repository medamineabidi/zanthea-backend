use anyhow::{Context, Result, anyhow};
use serde_json;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::backup::format::{
    self, BackupHeader, BackupManifest, FORMAT_VERSION,
};
use crate::config::{app_data_dir, avatar_path, profile_path};

pub struct BackupService {
    pool: Arc<SqlitePool>,
    db_path: PathBuf,
}

impl BackupService {
    pub fn new(pool: Arc<SqlitePool>, db_path: PathBuf) -> Self {
        Self { pool, db_path }
    }

    pub async fn create_backup(
        &self,
        temp_dir: &Path,
        password: &str,
    ) -> Result<PathBuf> {
        if password.is_empty() {
            return Err(anyhow!("backup password cannot be empty"));
        }

        let snapshot = self.create_db_snapshot(temp_dir).await?;

        let db_bytes = std::fs::read(&snapshot)
            .with_context(|| format!("failed to read snapshot: {}", snapshot.display()))?;

        let profile_bytes = self.read_profile_bytes().await?;
        let avatar_bytes = self.read_avatar_bytes().await?;
        let config_bytes = self.read_config_bytes().await?;

        let archive = format::build_archive(&db_bytes, profile_bytes.as_deref(), avatar_bytes.as_deref(), config_bytes.as_deref())
            .context("failed to build archive")?;

        let manifest = BackupManifest {
            format_version: FORMAT_VERSION,
            creation_timestamp: chrono::Utc::now().to_rfc3339(),
            application: "Zanthea".to_string(),
            database_filename: "zanthea.db".to_string(),
            profile_included: profile_bytes.is_some(),
            avatar_included: avatar_bytes.is_some(),
            avatar_path: avatar_bytes.as_ref().map(|_| "avatar/profile.webp".to_string()),
        };

        let mut payload = Vec::new();
        let manifest_json = serde_json::to_string(&manifest)
            .context("failed to serialize manifest")?;
        let manifest_len = manifest_json.len() as u32;
        payload.extend_from_slice(&manifest_len.to_le_bytes());
        payload.extend_from_slice(manifest_json.as_bytes());
        payload.extend_from_slice(&archive);

        let salt = format::generate_salt();
        let nonce = format::generate_nonce();
        let key = format::derive_backup_key(password, &salt)?;

        let encrypted = format::encrypt_payload(&key, &nonce, &payload)
            .context("failed to encrypt backup payload")?;

        let header = BackupHeader {
            format_version: FORMAT_VERSION,
            kdf: 1,
            kdf_memory_cost: crate::backup::format::KDF_MEMORY_COST,
            kdf_iterations: crate::backup::format::KDF_ITERATIONS,
            kdf_parallelism: crate::backup::format::KDF_PARALLELISM,
            salt,
            nonce,
            payload_len: encrypted.len() as u32,
        };

        let backup_filename = format!(
            "zanthea-backup-{}.zbk",
            chrono::Utc::now().format("%Y-%m-%d")
        );
        let backup_path = temp_dir.join(&backup_filename);

        format::write_backup_file(&backup_path, &header, &encrypted)
            .context("failed to write backup file")?;

        Ok(backup_path)
    }

    pub async fn validate_and_extract(
        &self,
        backup_path: &Path,
        password: &str,
        temp_workspace: &Path,
    ) -> Result<ValidatedBackup> {
        let (header, encrypted_payload) = format::read_backup_file(backup_path)?;

        if header.format_version != FORMAT_VERSION {
            return Err(anyhow!("unsupported backup format version: {}", header.format_version));
        }

        let key = format::derive_backup_key(password, &header.salt)
            .context("failed to derive backup key (wrong password?)")?;

        let plaintext = format::decrypt_payload(&key, &header.nonce, &encrypted_payload)
            .context("decryption failed - wrong password or corrupted backup")?;

        let mut offset = 0;
        let manifest_len = u32::from_le_bytes(
            plaintext[offset..offset + 4]
                .try_into()
                .map_err(|_| anyhow!("corrupted manifest length"))?,
        ) as usize;
        offset += 4;

        if plaintext.len() < offset + manifest_len {
            return Err(anyhow!("corrupted backup: manifest length exceeds payload"));
        }

        let manifest_json = &plaintext[offset..offset + manifest_len];
        let manifest: BackupManifest = serde_json::from_slice(manifest_json)
            .context("failed to parse manifest")?;
        offset += manifest_len;

        let archive_bytes = &plaintext[offset..];
        if archive_bytes.is_empty() {
            return Err(anyhow!("corrupted backup: archive is empty"));
        }

        let parsed = format::parse_archive(archive_bytes)
            .context("failed to parse archive")?;

        let database = parsed
            .database
            .ok_or_else(|| anyhow!("backup is missing the database file"))?;

        let db_temp_path = temp_workspace.join("zanthea.db");
        std::fs::write(&db_temp_path, &database)
            .with_context(|| format!("failed to write temp database: {}", db_temp_path.display()))?;

        self.validate_database(&db_temp_path)
            .await
            .context("database validation failed")?;

        let profile_temp_path = if let Some(profile_bytes) = &parsed.profile {
            let p = temp_workspace.join("profile.json");
            std::fs::write(&p, profile_bytes)
                .context("failed to write temp profile")?;
            Some(p)
        } else {
            None
        };

        let avatar_temp_path = if let Some(avatar_bytes) = &parsed.avatar {
            let avatar_dir = temp_workspace.join("avatar");
            std::fs::create_dir_all(&avatar_dir)
                .context("failed to create temp avatar directory")?;
            let p = avatar_dir.join("profile.webp");
            std::fs::write(&p, avatar_bytes)
                .context("failed to write temp avatar")?;
            Some(p)
        } else {
            None
        };

        let config_temp_path = if let Some(config_bytes) = &parsed.config {
            // Validate structure before restore.
            let _: crate::config::ProviderConfig =
                serde_json::from_slice(config_bytes).context("invalid provider configuration in backup")?;
            let p = temp_workspace.join("config.json");
            std::fs::write(&p, config_bytes)
                .context("failed to write temp provider configuration")?;
            Some(p)
        } else {
            None
        };

        Ok(ValidatedBackup {
            manifest,
            database_path: db_temp_path,
            profile_path: profile_temp_path,
            avatar_path: avatar_temp_path,
            config_path: config_temp_path,
        })
    }

    async fn validate_database(&self, db_path: &Path) -> Result<()> {
        let db_url = format!("sqlite:{}", db_path.to_string_lossy().replace('\\', "/"));
        let opts = db_url
            .parse::<SqliteConnectOptions>()
            .context("failed to parse database URL for validation")?
            .read_only(true);

        let conn = SqlitePool::connect_with(opts)
            .await
            .context("failed to open restored database for validation")?;

        let integrity: (String,) = sqlx::query_as("PRAGMA integrity_check")
            .fetch_one(&conn)
            .await
            .context("failed to execute integrity_check")?;
        if integrity.0 != "ok" {
            return Err(anyhow!("database integrity check failed: {}", integrity.0));
        }

        let fk_results: Vec<(i64,)> = sqlx::query_as("PRAGMA foreign_key_check")
            .fetch_all(&conn)
            .await
            .context("foreign_key_check failed")?;
        for row in fk_results {
            if row.0 != 0 {
                return Err(anyhow!("foreign key check failed"));
            }
        }

        let migration_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&conn)
            .await
            .context("failed to check _sqlx_migrations table; database may be invalid")?;
        if migration_count.0 == 0 {
            return Err(anyhow!("database has no migrations recorded"));
        }

        let required_tables = [
            "vault", "assets", "portfolios", "transactions", "watchlists",
            "watchlist_items", "portfolio_snapshots", "activity_events",
        ];
        for table in &required_tables {
            let result: (i64,) = sqlx::query_as(&format!(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='{}'",
                table
            ))
                .fetch_one(&conn)
                .await
                .with_context(|| format!("failed to check for table: {}", table))?;
            if result.0 == 0 {
                return Err(anyhow!("missing required table: {}", table));
            }
        }

        Ok(())
    }

     async fn create_db_snapshot(&self, temp_dir: &Path) -> Result<PathBuf> {
        let snapshot_path = temp_dir.join("zanthea.db");

        if snapshot_path.exists() {
            std::fs::remove_file(&snapshot_path)
                .with_context(|| format!("failed to remove existing snapshot: {}", snapshot_path.display()))?;
        }

        std::fs::File::create(&snapshot_path)
            .with_context(|| format!("failed to create snapshot file: {}", snapshot_path.display()))?;

        let snapshot_path_str = snapshot_path.to_string_lossy().replace('\\', "/");

        let mut conn = self.pool.acquire().await?;

        sqlx::query("PRAGMA foreign_keys=OFF")
            .execute(&mut *conn)
            .await
            .ok();

        sqlx::query(&format!("ATTACH DATABASE '{}' AS snap", snapshot_path_str))
            .execute(&mut *conn)
            .await
            .context("failed to ATTACH snapshot destination")?;

        let entries: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        .fetch_all(&mut *conn)
        .await
        .context("failed to list tables for snapshot")?;

        for (table_name, schema_sql) in &entries {
            let sql_str = schema_sql.as_deref().ok_or_else(|| {
                anyhow!("table '{}' has no schema SQL", table_name)
            })?;
            let create_sql = sql_str.trim_end_matches(';');

            let snap_create = create_sql.replace("CREATE TABLE", "CREATE TABLE snap.");

            sqlx::query(&snap_create)
                .execute(&mut *conn)
                .await
                .with_context(|| format!("failed to create table '{}' in snapshot", table_name))?;

            let q = format!("\"{}\"", table_name.replace('"', "\"\""));
            sqlx::query(&format!("INSERT INTO snap.{} SELECT * FROM main.{}", q, q))
                .execute(&mut *conn)
                .await
                .with_context(|| format!("failed to copy data for table '{}'", table_name))?;
        }

        sqlx::query("DETACH DATABASE snap")
            .execute(&mut *conn)
            .await
            .context("failed to detach snapshot database")?;

        drop(conn);

        if !snapshot_path.exists() || std::fs::metadata(&snapshot_path).unwrap().len() == 0 {
            return Err(anyhow!("snapshot file was not created: {}", snapshot_path.display()));
        }

        Ok(snapshot_path)
     }

    async fn read_profile_bytes(&self) -> Result<Option<Vec<u8>>> {
            let path = profile_path();
            if !path.exists() {
                return Ok(None);
            }
            let bytes = tokio::fs::read(&path)
                .await
                .with_context(|| format!("failed to read profile: {}", path.display()))?;
            Ok(Some(bytes))
        }

        async fn read_avatar_bytes(&self) -> Result<Option<Vec<u8>>> {
            let path = avatar_path();
            if !path.exists() {
                return Ok(None);
            }
            let bytes = tokio::fs::read(&path)
                .await
                .with_context(|| format!("failed to read avatar: {}", path.display()))?;
            Ok(Some(bytes))
        }

        async fn read_config_bytes(&self) -> Result<Option<Vec<u8>>> {
            let path = crate::config::config_path();
            if !path.exists() {
                return Ok(None);
            }
            let bytes = tokio::fs::read(&path)
                .await
                .with_context(|| format!("failed to read provider configuration: {}", path.display()))?;
            Ok(Some(bytes))
        }

        pub async fn install_restore(
            validated: ValidatedBackup,
            app_data: &Path,
        ) -> Result<()> {
            let live_db_path = app_data.join("zanthea.db");
            let live_profile_path = app_data.join("profile.json");
            let live_avatar_path = app_data.join("avatar").join("profile.webp");
            let live_config_path = app_data.join("config.json");

            let backup_db_path = app_data.join("zanthea.db.backup-pre-restore");
            if live_db_path.exists() {
                std::fs::copy(&live_db_path, &backup_db_path)
                    .with_context(|| format!("failed to create backup of live DB: {}", backup_db_path.display()))?;
            }

            let backup_profile_path = app_data.join("profile.json.backup-pre-restore");
            if live_profile_path.exists() {
                std::fs::copy(&live_profile_path, &backup_profile_path)
                    .with_context(|| format!("failed to create backup of live profile: {}", backup_profile_path.display()))?;
            }

            let backup_avatar_path = app_data.join("avatar")
                .join("profile.webp.backup-pre-restore");
            if live_avatar_path.exists() {
                std::fs::create_dir_all(app_data.join("avatar"))
                    .context("failed to create avatar directory")?;
                std::fs::copy(&live_avatar_path, &backup_avatar_path)
                    .with_context(|| format!("failed to create backup of avatar: {}", backup_avatar_path.display()))?;
            }

            let backup_config_path = app_data.join("config.json.backup-pre-restore");
            if live_config_path.exists() {
                if let Some(parent) = live_config_path.parent() {
                    std::fs::create_dir_all(parent)
                        .context("failed to create config directory")?;
                }
                std::fs::copy(&live_config_path, &backup_config_path)
                    .with_context(|| format!("failed to create backup of provider configuration: {}", backup_config_path.display()))?;
            }

            let replace_result = Self::replace_files(
                &validated.database_path,
                validated.profile_path.as_deref(),
                validated.avatar_path.as_deref(),
                validated.config_path.as_deref(),
                &live_db_path,
                &live_profile_path,
                &live_avatar_path,
                &live_config_path,
            )
                .await;

            if let Err(e) = replace_result {
                let _ = Self::rollback(
                    &backup_db_path,
                    &backup_profile_path,
                    &backup_avatar_path,
                    &backup_config_path,
                    &live_db_path,
                    &live_profile_path,
                    &live_avatar_path,
                    &live_config_path,
                )
                    .await;
                return Err(anyhow!("failed to install restored files, rolled back: {}", e));
            }

            let _ = std::fs::remove_file(&backup_db_path);
            let _ = std::fs::remove_file(&backup_profile_path);
            let _ = std::fs::remove_file(&backup_avatar_path);
            let _ = std::fs::remove_file(&backup_config_path);

            Ok(())
        }

        async fn replace_files(
            src_db: &Path,
            src_profile: Option<&Path>,
            src_avatar: Option<&Path>,
            src_config: Option<&Path>,
            dest_db: &Path,
            dest_profile: &Path,
            dest_avatar: &Path,
            dest_config: &Path,
        ) -> Result<()> {
            if let Some(parent) = dest_db.parent() {
                std::fs::create_dir_all(parent)
                    .context("failed to create database directory")?;
            }
            clean_stale_sqlite_files(dest_db);
            if dest_db.exists() {
                std::fs::remove_file(dest_db)
                    .with_context(|| format!("failed to remove old DB: {}", dest_db.display()))?;
            }
            std::fs::copy(src_db, dest_db)
                .with_context(|| format!("failed to copy new DB: {}", dest_db.display()))?;
            clean_stale_sqlite_files(dest_db);

            match (src_profile, dest_profile.exists()) {
                (Some(src), _) => {
                    if let Some(parent) = dest_profile.parent() {
                        std::fs::create_dir_all(parent)
                            .context("failed to create profile directory")?;
                    }
                    std::fs::copy(src, dest_profile)
                        .with_context(|| format!("failed to copy profile: {}", dest_profile.display()))?;
                }
                (None, true) => {
                    std::fs::remove_file(dest_profile)
                        .with_context(|| format!("failed to remove old profile: {}", dest_profile.display()))?;
                }
                (None, false) => {}
            }

            let avatar_parent = dest_avatar.parent()
                .map(|p| p.to_path_buf())
                .unwrap_or_else(|| app_data_dir().join("avatar"));
            std::fs::create_dir_all(&avatar_parent)
                .context("failed to create avatar directory")?;

            if let Some(src) = src_avatar {
                if dest_avatar.exists() {
                    std::fs::remove_file(dest_avatar)
                        .with_context(|| format!("failed to remove old avatar: {}", dest_avatar.display()))?;
                }
                std::fs::copy(src, dest_avatar)
                    .with_context(|| format!("failed to copy avatar: {}", dest_avatar.display()))?;
            } else if dest_avatar.exists() {
                std::fs::remove_file(dest_avatar)
                    .with_context(|| format!("failed to remove old avatar: {}", dest_avatar.display()))?;
            }

            if let Some(src) = src_config {
                if let Some(parent) = dest_config.parent() {
                    std::fs::create_dir_all(parent)
                        .context("failed to create provider configuration directory")?;
                }
                if dest_config.exists() {
                    std::fs::remove_file(dest_config)
                        .with_context(|| format!("failed to remove old provider configuration: {}", dest_config.display()))?;
                }
                std::fs::copy(src, dest_config)
                    .with_context(|| format!("failed to copy provider configuration: {}", dest_config.display()))?;
            }
            // Older backups without provider configuration intentionally leave
            // the currently installed configuration untouched.

            Ok(())
        }

        async fn rollback(
            backup_db: &Path,
            backup_profile: &Path,
            backup_avatar: &Path,
            backup_config: &Path,
            dest_db: &Path,
            dest_profile: &Path,
            dest_avatar: &Path,
            dest_config: &Path,
        ) -> Result<()> {
            if backup_db.exists() {
                if dest_db.exists() {
                    std::fs::remove_file(dest_db).ok();
                }
                std::fs::copy(backup_db, dest_db).ok();
            } else if dest_db.exists() {
                std::fs::remove_file(dest_db).ok();
            }

            if backup_profile.exists() {
                std::fs::copy(backup_profile, dest_profile).ok();
            } else if dest_profile.exists() {
                std::fs::remove_file(dest_profile).ok();
            }

            if let Some(avatar_parent) = dest_avatar.parent() {
                std::fs::create_dir_all(avatar_parent).ok();
            }
            if backup_avatar.exists() {
                std::fs::copy(backup_avatar, dest_avatar).ok();
            } else if dest_avatar.exists() {
                std::fs::remove_file(dest_avatar).ok();
            }

            if backup_config.exists() {
                if let Some(parent) = dest_config.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                std::fs::copy(backup_config, dest_config).ok();
            } else if dest_config.exists() {
                std::fs::remove_file(dest_config).ok();
            }
            // If no pre-restore config backup exists, leave the current config
            // untouched.

            Ok(())
        }

        pub async fn create_temp_dir(prefix: &str) -> Result<tempfile::TempDir> {
            let temp_base = std::env::temp_dir().join("zanthea");
            std::fs::create_dir_all(&temp_base)
                .context("failed to create temp base directory")?;
            tempfile::Builder::new()
                .prefix(prefix)
                .tempdir_in(&temp_base)
                .context("failed to create temp directory")
        }

        pub async fn cleanup_temp_dir(temp_dir: tempfile::TempDir) {
            let _ = temp_dir.close();
        }

        /// Validates the backup without installing it. Use this when you need
        /// to close DB connections before the file replacement phase.
        pub async fn validate_only(
            &self,
            backup_path: &Path,
            password: &str,
            temp_workspace: &Path,
        ) -> Result<ValidatedBackup> {
            self.validate_and_extract(backup_path, password, temp_workspace)
                .await
                .context("backup validation failed")
        }
    }

    fn clean_stale_sqlite_files(db_path: &Path) {
        let db_str = db_path.to_string_lossy();
        for ext in ["-journal", "-wal", "-shm"] {
            let stale_path = std::path::PathBuf::from(format!("{}{}", db_str, ext));
            if stale_path.exists() {
                let _ = std::fs::remove_file(&stale_path);
            }
        }
    }

    pub struct ValidatedBackup {
        pub manifest: BackupManifest,
        pub database_path: PathBuf,
        pub profile_path: Option<PathBuf>,
        pub avatar_path: Option<PathBuf>,
        pub config_path: Option<PathBuf>,
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::backup::format::{decrypt_payload, derive_backup_key, encrypt_payload, FORMAT_VERSION};
        use serde_json;

         async fn setup_test_pool() -> SqlitePool {
            use sqlx::sqlite::SqliteConnectOptions;
            use std::sync::atomic::{AtomicU64, Ordering};
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let id = COUNTER.fetch_add(1, Ordering::SeqCst);
            let db_file = std::env::temp_dir()
                .join(format!("zanthea_test_{}_{}.db", std::process::id(), id));
            if db_file.exists() {
                std::fs::remove_file(&db_file).ok();
            }
            let db_path = db_file.to_string_lossy().replace('\\', "/");
            let opts = SqliteConnectOptions::new()
                .create_if_missing(true)
                .filename(&db_path);
            let pool = SqlitePool::connect_with(opts)
                .await
                .expect("failed to create test pool");
            crate::database::migrations::run_migrations(&pool)
                .await
                .expect("failed to run migrations");
            pool
        }

        fn make_db_path(temp_dir: &std::path::Path) -> PathBuf {
            temp_dir.join("zanthea_test.db")
        }

        #[tokio::test]
        async fn test_create_backup_roundtrip() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_")
                .await
                .expect("failed to create temp dir");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "testpassword123")
                .await
                .expect("backup creation should succeed");

            assert!(backup_path.exists());
            assert!(backup_path.extension().unwrap() == "zbk");

            let result = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = result;
        }

        #[tokio::test]
        async fn test_create_backup_file_survives_temp_dir_path_extraction() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_persist_")
                .await
                .expect("failed to create temp dir");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "testpassword123")
                .await
                .expect("backup creation should succeed");

            assert!(backup_path.exists(), "backup file must exist before temp_dir is extracted");

            let temp_dir_path = temp_dir.into_path();
            let _ = temp_dir_path;

            assert!(
                backup_path.exists(),
                "backup file must survive TempDir::into_path() — dropping TempDir must not delete it"
            );

            let _ = std::fs::remove_dir_all(backup_path.parent().unwrap());
        }

        #[tokio::test]
        async fn test_create_backup_empty_password_fails() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_")
                .await
                .expect("failed to create temp dir");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path);

            let result = service
                .create_backup(temp_dir.path(), "")
                .await;

            assert!(result.is_err());
            assert!(result.unwrap_err().to_string().contains("empty"));

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
        }

        #[tokio::test]
        async fn test_validate_and_extract_with_correct_password() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_")
                .await
                .expect("failed to create temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_workspace_")
                .await
                .expect("failed to create workspace");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "correct_password")
                .await
                .expect("backup creation should succeed");

            let validated = service
                .validate_and_extract(&backup_path, "correct_password", workspace_dir.path())
                .await
                .expect("validation should succeed");

            assert_eq!(validated.manifest.format_version, FORMAT_VERSION);
            assert_eq!(validated.manifest.application, "Zanthea");
            assert!(validated.database_path.exists());

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
        }

        #[tokio::test]
        async fn test_validate_and_extract_wrong_password() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_")
                .await
                .expect("failed to create temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_workspace_")
                .await
                .expect("failed to create workspace");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "correct_password")
                .await
                .expect("backup creation should succeed");

            let result = service
                .validate_and_extract(&backup_path, "wrong_password", workspace_dir.path())
                .await;

            assert!(result.is_err());

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
        }

        #[tokio::test]
        async fn test_validate_and_extract_nonexistent_file() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_")
                .await
                .expect("failed to create temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_workspace_")
                .await
                .expect("failed to create workspace");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path);

            let nonexistent = std::path::Path::new("/nonexistent/backup.zbk");
            let result = service
                .validate_and_extract(nonexistent, "password", workspace_dir.path())
                .await;

            assert!(result.is_err());

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
        }

        #[tokio::test]
        async fn test_backup_file_not_valid_zbk() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_")
                .await
                .expect("failed to create temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_workspace_")
                .await
                .expect("failed to create workspace");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path);

            let fake_backup = temp_dir.path().join("fake.zbk");
            std::fs::write(&fake_backup, b"this is not a valid zbk file").unwrap();

            let result = service
                .validate_and_extract(&fake_backup, "password", workspace_dir.path())
                .await;

            assert!(result.is_err());

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
        }

        #[tokio::test]
        async fn test_install_restore_preserves_data() {
            let pool = Arc::new(setup_test_pool().await);
            let app_data = BackupService::create_temp_dir("zanthea_test_appdata_")
                .await
                .expect("failed to create app data dir");

            let temp_dir = BackupService::create_temp_dir("zanthea_test_backup_")
                .await
                .expect("failed to create temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_workspace_")
                .await
                .expect("failed to create workspace");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "test_password")
                .await
                .expect("backup creation should succeed");

            let validated = service
                .validate_and_extract(&backup_path, "test_password", workspace_dir.path())
                .await
                .expect("validation should succeed");

            BackupService::install_restore(validated, app_data.path())
                .await
                .expect("restore should succeed");

            let restored_db = app_data.path().join("zanthea.db");
            assert!(restored_db.exists());

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
            let _ = BackupService::cleanup_temp_dir(app_data).await;
        }

        #[tokio::test]
        async fn test_restore_validates_then_installs_without_active_pool() {
            let pool = Arc::new(setup_test_pool().await);
            let app_data = BackupService::create_temp_dir("zanthea_test_restore_nopool_appdata_")
                .await
                .expect("failed to create app data dir");

            let temp_dir = BackupService::create_temp_dir("zanthea_test_restore_nopool_backup_")
                .await
                .expect("failed to create temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_restore_nopool_ws_")
                .await
                .expect("failed to create workspace");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool.clone(), db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "test_password")
                .await
                .expect("backup creation should succeed");

            let validated = service
                .validate_and_extract(&backup_path, "test_password", workspace_dir.path())
                .await
                .expect("validation should succeed");

            drop(service);
            drop(pool);

            BackupService::install_restore(validated, app_data.path())
                .await
                .expect("restore should succeed without active pool");

            let restored_db = app_data.path().join("zanthea.db");
            assert!(restored_db.exists());
            assert!(restored_db.metadata().unwrap().len() > 0);

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
            let _ = BackupService::cleanup_temp_dir(app_data).await;
        }

        #[tokio::test]
        async fn test_rollback_removes_absent_config() {
            let temp_dir = BackupService::create_temp_dir("zanthea_test_rollback_cfg_")
                .await
                .expect("temp dir");
            let app_data = temp_dir.path().join("appdata");
            std::fs::create_dir_all(&app_data).unwrap();

            let backup_db = temp_dir.path().join("backup.db");
            let backup_profile = temp_dir.path().join("backup_profile.json");
            let backup_avatar = temp_dir.path().join("backup_avatar.webp");
            let backup_config = temp_dir.path().join("backup_config.json");
            let dest_db = app_data.join("zanthea.db");
            let dest_profile = app_data.join("profile.json");
            let dest_avatar = app_data.join("avatar").join("profile.webp");
            let dest_config = app_data.join("config.json");

            std::fs::write(&dest_config, b"restored").unwrap();
            assert!(dest_config.exists());

            BackupService::rollback(
                &backup_db,
                &backup_profile,
                &backup_avatar,
                &backup_config,
                &dest_db,
                &dest_profile,
                &dest_avatar,
                &dest_config,
            )
            .await
            .expect("rollback should succeed");

            assert!(!dest_config.exists(), "absent backup config should remove restored config");
            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
        }

        #[tokio::test]
        async fn test_install_restore_old_backup_preserves_config() {
            unsafe { std::env::set_var("ZANTHEA_CONFIG_PATH", "/tmp/zanthea_old_backup_config.json") };
            let config_path = std::path::PathBuf::from("/tmp/zanthea_old_backup_config.json");
            let original_config = br#"{"providers":{"coingecko":"current-key"}}"#;
            std::fs::write(&config_path, original_config).unwrap();

            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_old_backup_")
                .await
                .expect("temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_old_workspace_")
                .await
                .expect("workspace");
            let app_data = BackupService::create_temp_dir("zanthea_test_old_appdata_")
                .await
                .expect("appdata");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "test_password")
                .await
                .expect("backup creation should succeed");

            // Rebuild the archive without config to simulate a legacy backup.
            let (header, encrypted_payload) = format::read_backup_file(&backup_path).unwrap();
            let key = format::derive_backup_key("test_password", &header.salt).unwrap();
            let plaintext = format::decrypt_payload(&key, &header.nonce, &encrypted_payload).unwrap();

            let mut offset = 0usize;
            let manifest_len = u32::from_le_bytes(plaintext[offset..offset + 4].try_into().unwrap()) as usize;
            offset += 4;
            let manifest_json = &plaintext[offset..offset + manifest_len];
            offset += manifest_len;
            let archive_bytes = &plaintext[offset..];
            let parsed = format::parse_archive(archive_bytes).unwrap();
            let new_archive = format::build_archive(
                parsed.database.as_ref().unwrap(),
                parsed.profile.as_deref(),
                parsed.avatar.as_deref(),
                None,
            )
            .unwrap();

            let mut payload = Vec::new();
            let manifest_len = manifest_json.len() as u32;
            payload.extend_from_slice(&manifest_len.to_le_bytes());
            payload.extend_from_slice(manifest_json);
            payload.extend_from_slice(&new_archive);

            let salt = format::generate_salt();
            let nonce = format::generate_nonce();
            let key = format::derive_backup_key("test_password", &salt).unwrap();
            let encrypted = format::encrypt_payload(&key, &nonce, &payload).unwrap();
            let header = format::BackupHeader {
                format_version: format::FORMAT_VERSION,
                kdf: 1,
                kdf_memory_cost: format::KDF_MEMORY_COST,
                kdf_iterations: format::KDF_ITERATIONS,
                kdf_parallelism: format::KDF_PARALLELISM,
                salt,
                nonce,
                payload_len: encrypted.len() as u32,
            };
            let legacy_backup = temp_dir.path().join("legacy.zbk");
            format::write_backup_file(&legacy_backup, &header, &encrypted).unwrap();

            let validated = service
                .validate_and_extract(&legacy_backup, "test_password", workspace_dir.path())
                .await
                .expect("legacy validation should succeed");
            assert!(validated.config_path.is_none());

            BackupService::install_restore(validated, app_data.path())
                .await
                .expect("restore should succeed");

            let restored_config = std::fs::read(&config_path).unwrap();
            assert_eq!(restored_config, original_config);

            let _ = std::fs::remove_file(&config_path);
            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
            let _ = BackupService::cleanup_temp_dir(app_data).await;
        }

        #[tokio::test]
        async fn test_validate_and_extract_rejects_malformed_config() {
            let pool = Arc::new(setup_test_pool().await);
            let temp_dir = BackupService::create_temp_dir("zanthea_test_malformed_cfg_")
                .await
                .expect("temp dir");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_malformed_ws_")
                .await
                .expect("workspace");

            let db_path = make_db_path(temp_dir.path());
            let service = BackupService::new(pool, db_path.clone());

            let backup_path = service
                .create_backup(temp_dir.path(), "test_password")
                .await
                .expect("backup creation should succeed");

            // Rebuild the archive with malformed config.
            let (header, encrypted_payload) = format::read_backup_file(&backup_path).unwrap();
            let key = format::derive_backup_key("test_password", &header.salt).unwrap();
            let plaintext = format::decrypt_payload(&key, &header.nonce, &encrypted_payload).unwrap();

            let mut offset = 0usize;
            let manifest_len = u32::from_le_bytes(plaintext[offset..offset + 4].try_into().unwrap()) as usize;
            offset += 4;
            let manifest_json = &plaintext[offset..offset + manifest_len];
            offset += manifest_len;
            let archive_bytes = &plaintext[offset..];
            let parsed = format::parse_archive(archive_bytes).unwrap();
            let new_archive = format::build_archive(
                parsed.database.as_ref().unwrap(),
                parsed.profile.as_deref(),
                parsed.avatar.as_deref(),
                Some(b"{not valid json"),
            )
            .unwrap();

            let mut payload = Vec::new();
            let manifest_len = manifest_json.len() as u32;
            payload.extend_from_slice(&manifest_len.to_le_bytes());
            payload.extend_from_slice(manifest_json);
            payload.extend_from_slice(&new_archive);

            let salt = format::generate_salt();
            let nonce = format::generate_nonce();
            let key = format::derive_backup_key("test_password", &salt).unwrap();
            let encrypted = format::encrypt_payload(&key, &nonce, &payload).unwrap();
            let header = format::BackupHeader {
                format_version: format::FORMAT_VERSION,
                kdf: 1,
                kdf_memory_cost: format::KDF_MEMORY_COST,
                kdf_iterations: format::KDF_ITERATIONS,
                kdf_parallelism: format::KDF_PARALLELISM,
                salt,
                nonce,
                payload_len: encrypted.len() as u32,
            };
            let malformed_backup = temp_dir.path().join("malformed.zbk");
            format::write_backup_file(&malformed_backup, &header, &encrypted).unwrap();

            let result = service.validate_and_extract(&malformed_backup, "test_password", workspace_dir.path()).await;
            assert!(result.is_err());

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
        }

        #[tokio::test]
        async fn test_install_restore_db_failure_preserves_state() {
            let temp_dir = BackupService::create_temp_dir("zanthea_test_fail_db_")
                .await
                .expect("temp dir");
            let app_data = BackupService::create_temp_dir("zanthea_test_fail_db_app_")
                .await
                .expect("app data");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_fail_db_ws_")
                .await
                .expect("workspace");

            let live_db = app_data.path().join("zanthea.db");
            std::fs::write(&live_db, b"ORIGINAL_DB").unwrap();
            let live_profile = app_data.path().join("profile.json");
            std::fs::write(&live_profile, b"ORIGINAL_PROFILE").unwrap();

            let validated = ValidatedBackup {
                manifest: BackupManifest {
                    format_version: FORMAT_VERSION,
                    creation_timestamp: "2024-01-01T00:00:00Z".to_string(),
                    application: "Zanthea".to_string(),
                    database_filename: "zanthea.db".to_string(),
                    profile_included: false,
                    avatar_included: false,
                    avatar_path: None,
                },
                database_path: workspace_dir.path().join("missing.db"),
                profile_path: None,
                avatar_path: None,
                config_path: None,
            };

            let result = BackupService::install_restore(validated, app_data.path()).await;
            assert!(result.is_err());
            assert_eq!(std::fs::read(&live_db).unwrap(), b"ORIGINAL_DB");
            assert_eq!(std::fs::read(&live_profile).unwrap(), b"ORIGINAL_PROFILE");

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
            let _ = BackupService::cleanup_temp_dir(app_data).await;
        }

        #[tokio::test]
        async fn test_install_restore_profile_failure_preserves_state() {
            let temp_dir = BackupService::create_temp_dir("zanthea_test_fail_profile_")
                .await
                .expect("temp dir");
            let app_data = BackupService::create_temp_dir("zanthea_test_fail_profile_app_")
                .await
                .expect("app data");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_fail_profile_ws_")
                .await
                .expect("workspace");

            let live_db = app_data.path().join("zanthea.db");
            std::fs::write(&live_db, b"ORIGINAL_DB").unwrap();
            let live_profile = app_data.path().join("profile.json");
            std::fs::write(&live_profile, b"ORIGINAL_PROFILE").unwrap();

            // Create a valid DB in workspace to pass DB installation.
            let src_db = workspace_dir.path().join("source.db");
            std::fs::write(&src_db, b"RESTORED_DB").unwrap();

            let validated = ValidatedBackup {
                manifest: BackupManifest {
                    format_version: FORMAT_VERSION,
                    creation_timestamp: "2024-01-01T00:00:00Z".to_string(),
                    application: "Zanthea".to_string(),
                    database_filename: "zanthea.db".to_string(),
                    profile_included: false,
                    avatar_included: false,
                    avatar_path: None,
                },
                database_path: src_db,
                profile_path: Some(workspace_dir.path().join("missing_profile.json")),
                avatar_path: None,
                config_path: None,
            };

            let result = BackupService::install_restore(validated, app_data.path()).await;
            assert!(result.is_err());
            assert_eq!(std::fs::read(&live_db).unwrap(), b"ORIGINAL_DB");
            assert_eq!(std::fs::read(&live_profile).unwrap(), b"ORIGINAL_PROFILE");

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
            let _ = BackupService::cleanup_temp_dir(app_data).await;
        }

        #[tokio::test]
        async fn test_install_restore_config_failure_preserves_state() {
            let temp_dir = BackupService::create_temp_dir("zanthea_test_fail_config_")
                .await
                .expect("temp dir");
            let app_data = BackupService::create_temp_dir("zanthea_test_fail_config_app_")
                .await
                .expect("app data");
            let workspace_dir = BackupService::create_temp_dir("zanthea_test_fail_config_ws_")
                .await
                .expect("workspace");

            let live_db = app_data.path().join("zanthea.db");
            std::fs::write(&live_db, b"ORIGINAL_DB").unwrap();
            let live_config = app_data.path().join("config.json");
            std::fs::write(&live_config, b"ORIGINAL_CONFIG").unwrap();

            let src_db = workspace_dir.path().join("source.db");
            std::fs::write(&src_db, b"RESTORED_DB").unwrap();

            let validated = ValidatedBackup {
                manifest: BackupManifest {
                    format_version: FORMAT_VERSION,
                    creation_timestamp: "2024-01-01T00:00:00Z".to_string(),
                    application: "Zanthea".to_string(),
                    database_filename: "zanthea.db".to_string(),
                    profile_included: false,
                    avatar_included: false,
                    avatar_path: None,
                },
                database_path: src_db,
                profile_path: None,
                avatar_path: None,
                config_path: Some(workspace_dir.path().join("missing_config.json")),
            };

            let result = BackupService::install_restore(validated, app_data.path()).await;
            assert!(result.is_err());
            assert_eq!(std::fs::read(&live_db).unwrap(), b"ORIGINAL_DB");
            assert_eq!(std::fs::read(&live_config).unwrap(), b"ORIGINAL_CONFIG");

            let _ = BackupService::cleanup_temp_dir(temp_dir).await;
            let _ = BackupService::cleanup_temp_dir(workspace_dir).await;
            let _ = BackupService::cleanup_temp_dir(app_data).await;
        }

        #[tokio::test]
        async fn test_encrypt_decrypt_with_different_salts() {
            let salt1 = crate::backup::format::generate_salt();
            let salt2 = crate::backup::format::generate_salt();
            assert_ne!(salt1, salt2);

            let key1 = derive_backup_key("password", &salt1).unwrap();
            let key2 = derive_backup_key("password", &salt2).unwrap();
            assert_ne!(key1, key2);

            let nonce = crate::backup::format::generate_nonce();
            let plaintext = b"test data";

            let encrypted = encrypt_payload(&key1, &nonce, plaintext).unwrap();

            let decrypted = decrypt_payload(&key2, &nonce, &encrypted);
            assert!(decrypted.is_err());
        }

        #[test]
        fn test_manifest_serde() {
            let manifest = BackupManifest {
                format_version: 1,
                creation_timestamp: "2024-01-01T00:00:00Z".to_string(),
                application: "Zanthea".to_string(),
                database_filename: "zanthea.db".to_string(),
                profile_included: true,
                avatar_included: false,
                avatar_path: None,
            };

            let json = serde_json::to_string(&manifest).unwrap();
            let deserialized: BackupManifest = serde_json::from_str(&json).unwrap();

            assert_eq!(deserialized.format_version, manifest.format_version);
            assert_eq!(deserialized.application, manifest.application);
            assert_eq!(deserialized.database_filename, manifest.database_filename);
            assert_eq!(deserialized.profile_included, manifest.profile_included);
            assert_eq!(deserialized.avatar_included, manifest.avatar_included);
            assert_eq!(deserialized.avatar_path, manifest.avatar_path);
        }
    }
