use anyhow::Context;
use sqlx::Row;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

use crate::models::portfolio_snapshot::PortfolioSnapshot;

pub trait PortfolioSnapshotRepository: Send + Sync {
    async fn create_or_update(&self, snapshot: &PortfolioSnapshot) -> anyhow::Result<()>;
    async fn create_or_update_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        snapshot: &PortfolioSnapshot,
    ) -> anyhow::Result<()>;
    async fn find_by_portfolio_and_date_range(
        &self,
        portfolio_id: i64,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<PortfolioSnapshot>>;
    async fn find_latest_by_portfolio_excluding_today(
        &self,
        portfolio_id: i64,
        today: &str,
    ) -> anyhow::Result<Option<PortfolioSnapshot>>;
    async fn find_latest_by_portfolio_on_or_before_date(
        &self,
        portfolio_id: i64,
        date: &str,
    ) -> anyhow::Result<Option<PortfolioSnapshot>>;
    async fn find_earliest_by_portfolio(&self, portfolio_id: i64) -> anyhow::Result<Option<PortfolioSnapshot>>;
}

#[derive(Clone, Debug)]
pub struct SqlitePortfolioSnapshotRepository {
    pool: Arc<SqlitePool>,
}

impl SqlitePortfolioSnapshotRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> Arc<SqlitePool> {
        self.pool.clone()
    }
}

fn map_snapshot(row: &sqlx::sqlite::SqliteRow) -> PortfolioSnapshot {
    PortfolioSnapshot {
        portfolio_id: row.get("portfolio_id"),
        date: row.get("date"),
        total_value: row.get("total_value"),
        total_cost_basis: row.get("total_cost_basis"),
        total_pnl: row.get("total_pnl"),
        value_change: row.get("value_change"),
        value_change_percent: row.get("value_change_percent"),
        cash_balance: row.get("cash_balance"),
        portfolio_value_cash_inclusive: row.get("portfolio_value_cash_inclusive"),
        realized_pnl: row.get("realized_pnl"),
        unrealized_pnl: row.get("unrealized_pnl"),
        dividends: row.get("dividends"),
        holdings_completeness_status: row.get("holdings_completeness_status"),
        cash_completeness_status: row.get("cash_completeness_status"),
        portfolio_completeness_status: row.get("portfolio_completeness_status"),
        selection_stale: row.get::<i64, _>("selection_stale") != 0,
        current_generation: row.get("current_generation"),
        created_at: row.get("created_at"),
    }
}

const SNAPSHOT_COLUMNS: &str = "portfolio_id, date, total_value, total_cost_basis, total_pnl, value_change, value_change_percent, cash_balance, portfolio_value_cash_inclusive, realized_pnl, unrealized_pnl, dividends, holdings_completeness_status, cash_completeness_status, portfolio_completeness_status, selection_stale, current_generation, created_at";

impl PortfolioSnapshotRepository for SqlitePortfolioSnapshotRepository {
    async fn create_or_update(&self, snapshot: &PortfolioSnapshot) -> anyhow::Result<()> {
        let sql = format!(
            "INSERT INTO portfolio_snapshots ({}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
             ON CONFLICT(portfolio_id, date) DO UPDATE SET
                total_value = excluded.total_value,
                total_cost_basis = excluded.total_cost_basis,
                total_pnl = excluded.total_pnl,
                value_change = excluded.value_change,
                value_change_percent = excluded.value_change_percent,
                cash_balance = excluded.cash_balance,
                portfolio_value_cash_inclusive = excluded.portfolio_value_cash_inclusive,
                realized_pnl = excluded.realized_pnl,
                unrealized_pnl = excluded.unrealized_pnl,
                dividends = excluded.dividends,
                holdings_completeness_status = excluded.holdings_completeness_status,
                cash_completeness_status = excluded.cash_completeness_status,
                portfolio_completeness_status = excluded.portfolio_completeness_status,
                selection_stale = excluded.selection_stale,
                current_generation = excluded.current_generation,
                created_at = excluded.created_at",
            SNAPSHOT_COLUMNS
        );
        sqlx::query(&sql)
            .bind(snapshot.portfolio_id)
            .bind(&snapshot.date)
            .bind(snapshot.total_value)
            .bind(snapshot.total_cost_basis)
            .bind(snapshot.total_pnl)
            .bind(snapshot.value_change)
            .bind(snapshot.value_change_percent)
            .bind(snapshot.cash_balance)
            .bind(snapshot.portfolio_value_cash_inclusive)
            .bind(snapshot.realized_pnl)
            .bind(snapshot.unrealized_pnl)
            .bind(snapshot.dividends)
            .bind(&snapshot.holdings_completeness_status)
            .bind(&snapshot.cash_completeness_status)
            .bind(&snapshot.portfolio_completeness_status)
            .bind(if snapshot.selection_stale { 1_i64 } else { 0_i64 })
            .bind(snapshot.current_generation)
            .bind(&snapshot.created_at)
            .execute(&*self.pool)
            .await
            .context("Failed to create or update portfolio snapshot")?;

        Ok(())
    }

    async fn create_or_update_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        snapshot: &PortfolioSnapshot,
    ) -> anyhow::Result<()> {
        let sql = format!(
            "INSERT INTO portfolio_snapshots ({}) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)
             ON CONFLICT(portfolio_id, date) DO UPDATE SET
                total_value = excluded.total_value,
                total_cost_basis = excluded.total_cost_basis,
                total_pnl = excluded.total_pnl,
                value_change = excluded.value_change,
                value_change_percent = excluded.value_change_percent,
                cash_balance = excluded.cash_balance,
                portfolio_value_cash_inclusive = excluded.portfolio_value_cash_inclusive,
                realized_pnl = excluded.realized_pnl,
                unrealized_pnl = excluded.unrealized_pnl,
                dividends = excluded.dividends,
                holdings_completeness_status = excluded.holdings_completeness_status,
                cash_completeness_status = excluded.cash_completeness_status,
                portfolio_completeness_status = excluded.portfolio_completeness_status,
                selection_stale = excluded.selection_stale,
                current_generation = excluded.current_generation,
                created_at = excluded.created_at",
            SNAPSHOT_COLUMNS
        );
        sqlx::query(&sql)
            .bind(snapshot.portfolio_id)
            .bind(&snapshot.date)
            .bind(snapshot.total_value)
            .bind(snapshot.total_cost_basis)
            .bind(snapshot.total_pnl)
            .bind(snapshot.value_change)
            .bind(snapshot.value_change_percent)
            .bind(snapshot.cash_balance)
            .bind(snapshot.portfolio_value_cash_inclusive)
            .bind(snapshot.realized_pnl)
            .bind(snapshot.unrealized_pnl)
            .bind(snapshot.dividends)
            .bind(&snapshot.holdings_completeness_status)
            .bind(&snapshot.cash_completeness_status)
            .bind(&snapshot.portfolio_completeness_status)
            .bind(if snapshot.selection_stale { 1_i64 } else { 0_i64 })
            .bind(snapshot.current_generation)
            .bind(&snapshot.created_at)
            .execute(tx.as_mut())
            .await
            .context("Failed to create or update portfolio snapshot in transaction")?;

        Ok(())
    }

    async fn find_by_portfolio_and_date_range(
        &self,
        portfolio_id: i64,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<PortfolioSnapshot>> {
        let sql = format!(
            "SELECT {} FROM portfolio_snapshots WHERE portfolio_id = ?1 AND date >= ?2 AND date <= ?3 ORDER BY date ASC",
            SNAPSHOT_COLUMNS
        );
        let rows = sqlx::query(&sql)
            .bind(portfolio_id)
            .bind(start)
            .bind(end)
            .fetch_all(&*self.pool)
            .await
            .context("Failed to find portfolio snapshots by date range")?;

        Ok(rows.iter().map(map_snapshot).collect())
    }

    async fn find_latest_by_portfolio_excluding_today(
        &self,
        portfolio_id: i64,
        today: &str,
    ) -> anyhow::Result<Option<PortfolioSnapshot>> {
        let sql = format!(
            "SELECT {} FROM portfolio_snapshots WHERE portfolio_id = ?1 AND date < ?2 ORDER BY date DESC LIMIT 1",
            SNAPSHOT_COLUMNS
        );
        let row = sqlx::query(&sql)
            .bind(portfolio_id)
            .bind(today)
            .fetch_optional(&*self.pool)
            .await
            .context("Failed to find latest portfolio snapshot excluding today")?;

        Ok(row.as_ref().map(map_snapshot))
    }

    async fn find_latest_by_portfolio_on_or_before_date(
        &self,
        portfolio_id: i64,
        date: &str,
    ) -> anyhow::Result<Option<PortfolioSnapshot>> {
        let sql = format!(
            "SELECT {} FROM portfolio_snapshots WHERE portfolio_id = ?1 AND date <= ?2 ORDER BY date DESC LIMIT 1",
            SNAPSHOT_COLUMNS
        );
        let row = sqlx::query(&sql)
            .bind(portfolio_id)
            .bind(date)
            .fetch_optional(&*self.pool)
            .await
            .context("Failed to find latest portfolio snapshot on or before date")?;

        Ok(row.as_ref().map(map_snapshot))
    }

    async fn find_earliest_by_portfolio(
        &self,
        portfolio_id: i64,
    ) -> anyhow::Result<Option<PortfolioSnapshot>> {
        let sql = format!(
            "SELECT {} FROM portfolio_snapshots WHERE portfolio_id = ?1 ORDER BY date ASC LIMIT 1",
            SNAPSHOT_COLUMNS
        );
        let row = sqlx::query(&sql)
            .bind(portfolio_id)
            .fetch_optional(&*self.pool)
            .await
            .context("Failed to find earliest portfolio snapshot")?;

        Ok(row.as_ref().map(map_snapshot))
    }
}