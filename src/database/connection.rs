use anyhow::Context;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePool};
use std::path::Path;

use crate::database::encryption::{SecureKey, VaultMeta, derive_key, generate_salt};
use crate::database::repositories::vault_repo::VaultRepository;
use crate::models::Vault;
use base64::Engine;

const VERIFICATION_TOKEN_PLAINTEXT: &str = "zanthea:verification:v1";

#[derive(Clone)]
pub struct Database {
    pub pool: SqlitePool,
    pub vault: Option<Vault>,
    pub encryption_key: Option<SecureKey>,
}

impl Database {
    pub async fn new(database_url: &str) -> anyhow::Result<Self> {
        let t0 = std::time::Instant::now();
        let mut sqlite_path = database_url
            .strip_prefix("sqlite://")
            .or_else(|| database_url.strip_prefix("sqlite:"))
            .unwrap_or(database_url);

        if sqlite_path.starts_with('/') && sqlite_path.len() > 2 {
            if let Some(ch) = sqlite_path.chars().nth(1) {
                if ch.is_alphabetic() && sqlite_path.chars().nth(2) == Some(':') {
                    sqlite_path = &sqlite_path[1..];
                }
            }
        }

        let sqlite_path = sqlite_path.replace('/', std::path::MAIN_SEPARATOR_STR);

        if let Some(parent) = Path::new(&sqlite_path).parent() {
            if !parent.as_os_str().is_empty() && parent != Path::new("") {
                std::fs::create_dir_all(parent).context("Failed to create database directory")?;
            }
        }
        eprintln!(
            "[db] new: dir_ready elapsed_ms={}",
            t0.elapsed().as_millis()
        );

        let options = database_url
            .parse::<SqliteConnectOptions>()
            .context("Failed to parse SQLite connection URL")?
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_secs(5));

        let pool = SqlitePool::connect_with(options)
            .await
            .context("Failed to connect to database")?;
        eprintln!(
            "[db] new: connected elapsed_ms={}",
            t0.elapsed().as_millis()
        );

        let db = Self {
            pool: pool.clone(),
            vault: None,
            encryption_key: None,
        };

        db.run_migrations().await?;
        eprintln!(
            "[db] new: migrations_done elapsed_ms={}",
            t0.elapsed().as_millis()
        );

        Ok(db)
    }

    pub async fn run_migrations(&self) -> anyhow::Result<()> {
        crate::database::migrations::run_migrations(&self.pool).await
    }

    /// Schema repair for market_history_cache has been removed.
    /// Migrations 0020/0021/0022 are now the authoritative mechanism for
    /// history cache schema evolution. This function is kept as a no-op
    /// reference only and should not be called.
    pub async fn repair_market_history_cache_schema(
        _pool: &sqlx::sqlite::SqlitePool,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    pub async fn has_vault(&self) -> anyhow::Result<bool> {
        let repo = crate::database::repositories::SqliteVaultRepository::new(std::sync::Arc::new(
            self.pool.clone(),
        ));
        repo.exists().await
    }

        pub async fn initialize_vault(
        &mut self,
        password: &str,
    ) -> anyhow::Result<Vault> {
        let salt = generate_salt();
        let vault_meta = VaultMeta::new(salt);

        let key = derive_key(password, &vault_meta.salt, &vault_meta)?;

        let verification_token =
            crate::database::encryption::encrypt(&key, VERIFICATION_TOKEN_PLAINTEXT)
                .context("Failed to encrypt verification token")?;

        let repo = crate::database::repositories::SqliteVaultRepository::new(std::sync::Arc::new(
            self.pool.clone(),
        ));
        let vault = Vault {
            id: vault_meta.id,
            salt: base64::engine::general_purpose::STANDARD.encode(vault_meta.salt),
            argon_memory_cost: vault_meta.argon_memory_cost as i64,
            argon_iterations: vault_meta.argon_iterations as i64,
            argon_parallelism: vault_meta.argon_parallelism as i64,
            created_at: vault_meta.created_at,
            version: vault_meta.version as i64,
            verification_token,
            recovery_salt: String::new(),
            recovery_verification_token: String::new(),
        };

        repo.create(&vault).await?;

        self.vault = Some(vault.clone());
        self.encryption_key = Some(key);

        Ok(vault)
    }

    pub async fn unlock_vault(&mut self, password: &str) -> anyhow::Result<SecureKey> {
        let repo = crate::database::repositories::SqliteVaultRepository::new(std::sync::Arc::new(
            self.pool.clone(),
        ));
        let vault = repo
            .find()
            .await?
            .ok_or_else(|| anyhow::anyhow!("Vault not found"))?;

        let salt = base64::engine::general_purpose::STANDARD
            .decode(vault.salt.clone())
            .context("Failed to decode vault salt")?;
        let salt_array: [u8; 16] = salt
            .try_into()
            .map_err(|_| anyhow::anyhow!("Vault salt has invalid length"))?;

        let vault_meta = crate::database::encryption::VaultMeta {
            id: vault.id,
            salt: salt_array,
            argon_memory_cost: vault.argon_memory_cost as u32,
            argon_iterations: vault.argon_iterations as u32,
            argon_parallelism: vault.argon_parallelism as u32,
            created_at: vault.created_at.clone(),
            version: vault.version as i32,
        };

        let key = derive_key(password, &vault_meta.salt, &vault_meta)?;

        let decrypted = crate::database::encryption::decrypt(&key, &vault.verification_token);
        match decrypted {
            Ok(plaintext) if plaintext == VERIFICATION_TOKEN_PLAINTEXT => {}
            _ => {
                anyhow::bail!("Invalid password");
            }
        }

        self.vault = Some(vault);
        self.encryption_key = Some(key.clone());

        Ok(key)
    }

    pub async fn verify_vault_password(&self, password: &str) -> anyhow::Result<()> {
        let repo = crate::database::repositories::SqliteVaultRepository::new(std::sync::Arc::new(
            self.pool.clone(),
        ));
        let vault = repo
            .find()
            .await?
            .ok_or_else(|| anyhow::anyhow!("Vault not found"))?;

        let salt = base64::engine::general_purpose::STANDARD
            .decode(vault.salt.clone())
            .context("Failed to decode vault salt")?;
        let salt_array: [u8; 16] = salt
            .try_into()
            .map_err(|_| anyhow::anyhow!("Vault salt has invalid length"))?;

        let vault_meta = crate::database::encryption::VaultMeta {
            id: vault.id,
            salt: salt_array,
            argon_memory_cost: vault.argon_memory_cost as u32,
            argon_iterations: vault.argon_iterations as u32,
            argon_parallelism: vault.argon_parallelism as u32,
            created_at: vault.created_at.clone(),
            version: vault.version as i32,
        };

        let key = derive_key(password, &vault_meta.salt, &vault_meta)?;
        let decrypted = crate::database::encryption::decrypt(&key, &vault.verification_token);
        match decrypted {
            Ok(plaintext) if plaintext == VERIFICATION_TOKEN_PLAINTEXT => Ok(()),
            _ => {
                anyhow::bail!("Invalid password")
            }
        }
    }

    pub fn lock_vault(&mut self) {
        self.vault = None;
        self.encryption_key = None;
    }

    pub async fn change_password(
        &mut self,
        current_password: &str,
        new_password: &str,
    ) -> anyhow::Result<SecureKey> {
        let repo = crate::database::repositories::SqliteVaultRepository::new(std::sync::Arc::new(
            self.pool.clone(),
        ));
        let vault = repo
            .find()
            .await?
            .ok_or_else(|| anyhow::anyhow!("Vault not found"))?;

        let salt = base64::engine::general_purpose::STANDARD
            .decode(vault.salt.clone())
            .context("Failed to decode vault salt")?;
        let salt_array: [u8; 16] = salt
            .try_into()
            .map_err(|_| anyhow::anyhow!("Vault salt has invalid length"))?;

        let vault_meta = crate::database::encryption::VaultMeta {
            id: vault.id,
            salt: salt_array,
            argon_memory_cost: vault.argon_memory_cost as u32,
            argon_iterations: vault.argon_iterations as u32,
            argon_parallelism: vault.argon_parallelism as u32,
            created_at: vault.created_at.clone(),
            version: vault.version as i32,
        };

        let current_key = derive_key(current_password, &vault_meta.salt, &vault_meta)?;

        let decrypted = crate::database::encryption::decrypt(&current_key, &vault.verification_token);
        match decrypted {
            Ok(plaintext) if plaintext == VERIFICATION_TOKEN_PLAINTEXT => {}
            _ => {
                anyhow::bail!("Invalid current password");
            }
        }

        let new_salt = generate_salt();
        let new_vault_meta = crate::database::encryption::VaultMeta::new(new_salt);
        let new_key = derive_key(new_password, &new_vault_meta.salt, &new_vault_meta)?;

        let new_verification_token =
            crate::database::encryption::encrypt(&new_key, VERIFICATION_TOKEN_PLAINTEXT)
                .context("Failed to encrypt new verification token")?;

        let updated_vault = crate::models::Vault {
            id: vault.id,
            salt: base64::engine::general_purpose::STANDARD.encode(new_vault_meta.salt),
            argon_memory_cost: new_vault_meta.argon_memory_cost as i64,
            argon_iterations: new_vault_meta.argon_iterations as i64,
            argon_parallelism: new_vault_meta.argon_parallelism as i64,
            created_at: vault.created_at,
            version: new_vault_meta.version as i64,
            verification_token: new_verification_token,
            recovery_salt: vault.recovery_salt,
            recovery_verification_token: vault.recovery_verification_token,
        };

        repo.update(&updated_vault).await?;

        self.vault = Some(updated_vault);
        self.encryption_key = None;

        Ok(new_key)
    }

}

#[cfg(test)]
mod tests {
    use sqlx::sqlite::SqlitePool;

    #[tokio::test]
    async fn foreign_keys_enabled_on_pooled_connections() {
        let options = "sqlite::memory:"
            .parse::<sqlx::sqlite::SqliteConnectOptions>()
            .unwrap()
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_secs(5));

        let pool = SqlitePool::connect_with(options).await.unwrap();

        for _ in 0..3 {
            let row: (i64,) = sqlx::query_as("PRAGMA foreign_keys")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(row.0, 1);
        }

        let timeout: (i64,) = sqlx::query_as("PRAGMA busy_timeout")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(timeout.0, 5000);

        pool.close().await;
    }

    #[tokio::test]
    async fn foreign_key_violation_is_rejected() {
        let options = "sqlite::memory:"
            .parse::<sqlx::sqlite::SqliteConnectOptions>()
            .unwrap()
            .create_if_missing(true)
            .foreign_keys(true)
            .busy_timeout(std::time::Duration::from_secs(5));

        let pool = SqlitePool::connect_with(options).await.unwrap();

        sqlx::query("CREATE TABLE parent (id INTEGER PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("CREATE TABLE child (id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES parent(id))")
            .execute(&pool)
            .await
            .unwrap();

        let result = sqlx::query("INSERT INTO child (id, parent_id) VALUES (1, 999)")
            .execute(&pool)
            .await;
        assert!(result.is_err());

        pool.close().await;
    }

}
