use anyhow::Context;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

use crate::models::Transaction;
use crate::models::TransactionType;

pub trait TransactionRepository: Send + Sync {
    async fn create(&self, transaction: &Transaction) -> anyhow::Result<Transaction>;
    async fn create_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        transaction: &Transaction,
    ) -> anyhow::Result<Transaction>;
    async fn update(&self, transaction: &Transaction) -> anyhow::Result<Transaction>;
    async fn update_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        transaction: &Transaction,
    ) -> anyhow::Result<Transaction>;
    async fn delete(&self, id: i64) -> anyhow::Result<()>;
    async fn delete_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        id: i64,
    ) -> anyhow::Result<()>;
    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Transaction>>;
    async fn list(&self) -> anyhow::Result<Vec<Transaction>>;
    async fn list_by_portfolio(&self, portfolio_id: i64) -> anyhow::Result<Vec<Transaction>>;
    async fn list_by_asset(&self, asset_id: i64) -> anyhow::Result<Vec<Transaction>>;
}

#[derive(Clone, Debug)]
pub struct SqliteTransactionRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteTransactionRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl TransactionRepository for SqliteTransactionRepository {
    async fn create(&self, transaction: &Transaction) -> anyhow::Result<Transaction> {
        let transaction_type = transaction.transaction_type.as_str();
        let result = sqlx::query!(
            "INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, notes, executed_at, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            transaction.portfolio_id,
            transaction.asset_id,
            transaction_type,
            transaction.shares,
            transaction.price,
            transaction.fees,
            transaction.exchange_rate,
            transaction.notes,
            transaction.executed_at,
            transaction.created_at
        )
        .execute(&*self.pool)
        .await
        .context("Failed to create transaction")?;

        let mut created = transaction.clone();
        created.id = Some(result.last_insert_rowid());
        Ok(created)
    }

    async fn create_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        transaction: &Transaction,
    ) -> anyhow::Result<Transaction> {
        let transaction_type = transaction.transaction_type.as_str();
        let result = sqlx::query!(
            "INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, notes, executed_at, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            transaction.portfolio_id,
            transaction.asset_id,
            transaction_type,
            transaction.shares,
            transaction.price,
            transaction.fees,
            transaction.exchange_rate,
            transaction.notes,
            transaction.executed_at,
            transaction.created_at
        )
        .execute(tx.as_mut())
        .await
        .context("Failed to create transaction in transaction")?;

        let mut created = transaction.clone();
        created.id = Some(result.last_insert_rowid());
        Ok(created)
    }

    async fn update(&self, transaction: &Transaction) -> anyhow::Result<Transaction> {
        let transaction_type = transaction.transaction_type.as_str();
        sqlx::query!(
            "UPDATE transactions SET portfolio_id = ?1, asset_id = ?2, transaction_type = ?3, shares = ?4, price = ?5, fees = ?6, exchange_rate = ?7, notes = ?8, executed_at = ?9, created_at = ?10 WHERE id = ?11",
            transaction.portfolio_id,
            transaction.asset_id,
            transaction_type,
            transaction.shares,
            transaction.price,
            transaction.fees,
            transaction.exchange_rate,
            transaction.notes,
            transaction.executed_at,
            transaction.created_at,
            transaction.id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to update transaction")?;

        Ok(transaction.clone())
    }

    async fn update_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        transaction: &Transaction,
    ) -> anyhow::Result<Transaction> {
        let transaction_type = transaction.transaction_type.as_str();
        sqlx::query!(
            "UPDATE transactions SET portfolio_id = ?1, asset_id = ?2, transaction_type = ?3, shares = ?4, price = ?5, fees = ?6, exchange_rate = ?7, notes = ?8, executed_at = ?9, created_at = ?10 WHERE id = ?11",
            transaction.portfolio_id,
            transaction.asset_id,
            transaction_type,
            transaction.shares,
            transaction.price,
            transaction.fees,
            transaction.exchange_rate,
            transaction.notes,
            transaction.executed_at,
            transaction.created_at,
            transaction.id
        )
        .execute(tx.as_mut())
        .await
        .context("Failed to update transaction in transaction")?;

        Ok(transaction.clone())
    }

    async fn delete(&self, id: i64) -> anyhow::Result<()> {
        sqlx::query!("DELETE FROM transactions WHERE id = ?", id)
            .execute(&*self.pool)
            .await
            .context("Failed to delete transaction")?;

        Ok(())
    }

    async fn delete_in_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        id: i64,
    ) -> anyhow::Result<()> {
        sqlx::query!("DELETE FROM transactions WHERE id = ?", id)
            .execute(tx.as_mut())
            .await
            .context("Failed to delete transaction in transaction")?;

        Ok(())
    }

    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Transaction>> {
        let row = sqlx::query!(
            "SELECT id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, notes, executed_at, created_at FROM transactions WHERE id = ?",
            id
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find transaction by id")?;

        Ok(row.and_then(|r| {
            let transaction_type = TransactionType::from_str(&r.transaction_type)?;
            Some(Transaction {
                id: Some(r.id),
                portfolio_id: r.portfolio_id,
                asset_id: r.asset_id,
                transaction_type,
                shares: r.shares,
                price: r.price,
                fees: r.fees,
                exchange_rate: r.exchange_rate,
                notes: r.notes,
                executed_at: r.executed_at,
                created_at: r.created_at,
            })
        }))
    }

    async fn list(&self) -> anyhow::Result<Vec<Transaction>> {
        let rows = sqlx::query!(
            "SELECT id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, notes, executed_at, created_at FROM transactions ORDER BY executed_at DESC"
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to list transactions")?;

        let mut transactions = Vec::new();
        for r in rows {
            if let Some(transaction_type) = TransactionType::from_str(&r.transaction_type) {
                transactions.push(Transaction {
                    id: r.id,
                    portfolio_id: r.portfolio_id,
                    asset_id: r.asset_id,
                    transaction_type,
                    shares: r.shares,
                    price: r.price,
                    fees: r.fees,
                    exchange_rate: r.exchange_rate,
                    notes: r.notes,
                    executed_at: r.executed_at,
                    created_at: r.created_at,
                });
            }
        }
        Ok(transactions)
    }

    async fn list_by_portfolio(&self, portfolio_id: i64) -> anyhow::Result<Vec<Transaction>> {
        let rows = sqlx::query!(
            "SELECT id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, notes, executed_at, created_at FROM transactions WHERE portfolio_id = ? ORDER BY executed_at DESC",
            portfolio_id
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to list transactions by portfolio")?;

        let mut transactions = Vec::new();
        for r in rows {
            if let Some(transaction_type) = TransactionType::from_str(&r.transaction_type) {
                transactions.push(Transaction {
                    id: r.id,
                    portfolio_id: r.portfolio_id,
                    asset_id: r.asset_id,
                    transaction_type,
                    shares: r.shares,
                    price: r.price,
                    fees: r.fees,
                    exchange_rate: r.exchange_rate,
                    notes: r.notes,
                    executed_at: r.executed_at,
                    created_at: r.created_at,
                });
            }
        }
        Ok(transactions)
    }

    async fn list_by_asset(&self, asset_id: i64) -> anyhow::Result<Vec<Transaction>> {
        let rows = sqlx::query!(
            "SELECT id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, notes, executed_at, created_at FROM transactions WHERE asset_id = ? ORDER BY executed_at DESC",
            asset_id
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to list transactions by asset")?;

        let mut transactions = Vec::new();
        for r in rows {
            if let Some(transaction_type) = TransactionType::from_str(&r.transaction_type) {
                transactions.push(Transaction {
                    id: r.id,
                    portfolio_id: r.portfolio_id,
                    asset_id: r.asset_id,
                    transaction_type,
                    shares: r.shares,
                    price: r.price,
                    fees: r.fees,
                    exchange_rate: r.exchange_rate,
                    notes: r.notes,
                    executed_at: r.executed_at,
                    created_at: r.created_at,
                });
            }
        }
        Ok(transactions)
    }
}
