use anyhow::Context;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

use crate::models::Portfolio;

pub trait PortfolioRepository: Send + Sync {
    async fn create(&self, portfolio: &Portfolio) -> anyhow::Result<Portfolio>;
    async fn update(&self, portfolio: &Portfolio) -> anyhow::Result<Portfolio>;
    async fn delete(&self, id: i64) -> anyhow::Result<()>;
    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Portfolio>>;
    async fn list(&self) -> anyhow::Result<Vec<Portfolio>>;
    async fn update_last_refreshed_at(&self, id: i64, timestamp: &str) -> anyhow::Result<()>;
    async fn set_opening_balance_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        portfolio_id: i64,
        opening_balance: f64,
    ) -> anyhow::Result<()>;
}

#[derive(Clone, Debug)]
pub struct SqlitePortfolioRepository {
    pool: Arc<SqlitePool>,
}

impl SqlitePortfolioRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl PortfolioRepository for SqlitePortfolioRepository {
    async fn create(&self, portfolio: &Portfolio) -> anyhow::Result<Portfolio> {
        let result = sqlx::query!(
            "INSERT INTO portfolios (name, base_currency, created_at, updated_at, opening_balance, last_refreshed_at, external_cash_flow_status, external_cash_flow_complete_from, external_cash_flow_complete_through) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",


            portfolio.name,
            portfolio.base_currency,
            portfolio.created_at,
            portfolio.updated_at,
            portfolio.opening_balance,
            portfolio.last_refreshed_at,
            portfolio.external_cash_flow_status,
            portfolio.external_cash_flow_complete_from,
            portfolio.external_cash_flow_complete_through
        )
        .execute(&*self.pool)
        .await
        .context("Failed to create portfolio")?;

        let mut created = portfolio.clone();
        created.id = Some(result.last_insert_rowid());
        Ok(created)
    }

    async fn update(&self, portfolio: &Portfolio) -> anyhow::Result<Portfolio> {
        sqlx::query!(
            "UPDATE portfolios SET name = ?1, base_currency = ?2, updated_at = ?3, opening_balance = ?4, last_refreshed_at = ?5, external_cash_flow_status = ?6, external_cash_flow_complete_from = ?7, external_cash_flow_complete_through = ?8 WHERE id = ?9",
            portfolio.name,
            portfolio.base_currency,
            portfolio.updated_at,
            portfolio.opening_balance,
            portfolio.last_refreshed_at,
            portfolio.external_cash_flow_status,
            portfolio.external_cash_flow_complete_from,
            portfolio.external_cash_flow_complete_through,
            portfolio.id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to update portfolio")?;

        Ok(portfolio.clone())
    }

    async fn delete(&self, id: i64) -> anyhow::Result<()> {
        sqlx::query!("DELETE FROM portfolios WHERE id = ?", id)
            .execute(&*self.pool)
            .await
            .context("Failed to delete portfolio")?;

        Ok(())
    }

    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Portfolio>> {
        sqlx::query_as!(
            Portfolio,
            "SELECT id, name, base_currency, created_at, updated_at, opening_balance, last_refreshed_at, external_cash_flow_status, external_cash_flow_complete_from, external_cash_flow_complete_through FROM portfolios WHERE id = ?",

            id
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find portfolio by id")
    }

    async fn list(&self) -> anyhow::Result<Vec<Portfolio>> {
        sqlx::query_as!(
            Portfolio,
            "SELECT id, name, base_currency, created_at, updated_at, opening_balance, last_refreshed_at, external_cash_flow_status, external_cash_flow_complete_from, external_cash_flow_complete_through FROM portfolios ORDER BY updated_at DESC"

        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to list portfolios")
    }

    async fn update_last_refreshed_at(&self, id: i64, timestamp: &str) -> anyhow::Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query!(
            "UPDATE portfolios SET last_refreshed_at = ?1, updated_at = ?2 WHERE id = ?3",
            timestamp,
            now,
            id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to update portfolio last_refreshed_at")?;

        Ok(())
    }

    async fn set_opening_balance_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        portfolio_id: i64,
        opening_balance: f64,
    ) -> anyhow::Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        sqlx::query(
            "UPDATE portfolios SET opening_balance = ?, updated_at = ? WHERE id = ?",
        )
        .bind(opening_balance)
        .bind(now)
        .bind(portfolio_id)
        .execute(&mut **tx)
        .await
        .context("Failed to update portfolio opening_balance")?;

        Ok(())
    }
}
