use anyhow::Context;
use sqlx::FromRow;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

use crate::models::Vault;

pub trait VaultRepository: Send + Sync {
    async fn create(&self, vault: &Vault) -> anyhow::Result<()>;
    async fn find(&self) -> anyhow::Result<Option<Vault>>;
    async fn exists(&self) -> anyhow::Result<bool>;
    async fn update(&self, vault: &Vault) -> anyhow::Result<()>;
}

#[derive(Clone, Debug)]
pub struct SqliteVaultRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteVaultRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl VaultRepository for SqliteVaultRepository {
    async fn create(&self, vault: &Vault) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO vault (id, salt, argon_memory_cost, argon_iterations, argon_parallelism, created_at, version, verification_token, recovery_salt, recovery_verification_token) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)"
        )
        .bind(vault.id)
        .bind(&vault.salt)
        .bind(vault.argon_memory_cost)
        .bind(vault.argon_iterations)
        .bind(vault.argon_parallelism)
        .bind(&vault.created_at)
        .bind(vault.version)
        .bind(&vault.verification_token)
        .bind(&vault.recovery_salt)
        .bind(&vault.recovery_verification_token)
        .execute(&*self.pool)
        .await
        .context("Failed to create vault")?;

        Ok(())
    }

    async fn find(&self) -> anyhow::Result<Option<Vault>> {
        sqlx::query_as::<_, Vault>(
            "SELECT id, salt, argon_memory_cost, argon_iterations, argon_parallelism, created_at, version, verification_token, recovery_salt, recovery_verification_token FROM vault LIMIT 1"
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find vault")
    }

    async fn exists(&self) -> anyhow::Result<bool> {
        let result = sqlx::query("SELECT 1 FROM vault LIMIT 1")
            .fetch_optional(&*self.pool)
            .await
            .context("Failed to check vault existence")?;

        Ok(result.is_some())
    }

    async fn update(&self, vault: &Vault) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE vault SET salt = ?1, argon_memory_cost = ?2, argon_iterations = ?3, argon_parallelism = ?4, version = ?5, verification_token = ?6, recovery_salt = ?7, recovery_verification_token = ?8 WHERE id = ?9"
        )
        .bind(&vault.salt)
        .bind(vault.argon_memory_cost)
        .bind(vault.argon_iterations)
        .bind(vault.argon_parallelism)
        .bind(vault.version)
        .bind(&vault.verification_token)
        .bind(&vault.recovery_salt)
        .bind(&vault.recovery_verification_token)
        .bind(vault.id)
        .execute(&*self.pool)
        .await
        .context("Failed to update vault")?;

        Ok(())
    }
}
