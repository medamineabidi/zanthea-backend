use anyhow::Context;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

use crate::models::{Watchlist, WatchlistItem};

pub trait WatchlistRepository: Send + Sync {
    async fn create(&self, watchlist: &Watchlist) -> anyhow::Result<Watchlist>;
    async fn update(&self, watchlist: &Watchlist) -> anyhow::Result<Watchlist>;
    async fn delete(&self, id: i64) -> anyhow::Result<()>;
    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Watchlist>>;
    async fn list(&self) -> anyhow::Result<Vec<Watchlist>>;

    async fn add_item(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<WatchlistItem>;
    async fn remove_item(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<()>;
    async fn list_items(&self, watchlist_id: i64) -> anyhow::Result<Vec<WatchlistItem>>;
    async fn contains_item(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<bool>;
}

#[derive(Clone, Debug)]
pub struct SqliteWatchlistRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteWatchlistRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl WatchlistRepository for SqliteWatchlistRepository {
    async fn create(&self, watchlist: &Watchlist) -> anyhow::Result<Watchlist> {
        let result = sqlx::query!(
            "INSERT INTO watchlists (name, created_at, updated_at) VALUES (?1, ?2, ?3)",
            watchlist.name,
            watchlist.created_at,
            watchlist.updated_at
        )
        .execute(&*self.pool)
        .await
        .context("Failed to create watchlist")?;

        let mut created = watchlist.clone();
        created.id = Some(result.last_insert_rowid());
        Ok(created)
    }

    async fn update(&self, watchlist: &Watchlist) -> anyhow::Result<Watchlist> {
        sqlx::query!(
            "UPDATE watchlists SET name = ?1, updated_at = ?2 WHERE id = ?3",
            watchlist.name,
            watchlist.updated_at,
            watchlist.id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to update watchlist")?;

        Ok(watchlist.clone())
    }

    async fn delete(&self, id: i64) -> anyhow::Result<()> {
        sqlx::query!("DELETE FROM watchlists WHERE id = ?", id)
            .execute(&*self.pool)
            .await
            .context("Failed to delete watchlist")?;

        Ok(())
    }

    async fn find_by_id(&self, id: i64) -> anyhow::Result<Option<Watchlist>> {
        sqlx::query_as!(
            Watchlist,
            "SELECT id, name, created_at, updated_at FROM watchlists WHERE id = ?",
            id
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find watchlist by id")
    }

    async fn list(&self) -> anyhow::Result<Vec<Watchlist>> {
        sqlx::query_as!(
            Watchlist,
            "SELECT id, name, created_at, updated_at FROM watchlists ORDER BY updated_at DESC"
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to list watchlists")
    }

    async fn add_item(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<WatchlistItem> {
        let now = chrono::Utc::now().to_rfc3339();
        let result = sqlx::query!(
            "INSERT INTO watchlist_items (watchlist_id, asset_id, added_at) VALUES (?1, ?2, ?3)",
            watchlist_id,
            asset_id,
            now
        )
        .execute(&*self.pool)
        .await
        .context("Failed to add watchlist item")?;

        Ok(WatchlistItem {
            id: Some(result.last_insert_rowid()),
            watchlist_id,
            asset_id,
            added_at: now,
        })
    }

    async fn remove_item(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<()> {
        sqlx::query!(
            "DELETE FROM watchlist_items WHERE watchlist_id = ? AND asset_id = ?",
            watchlist_id,
            asset_id
        )
        .execute(&*self.pool)
        .await
        .context("Failed to remove watchlist item")?;

        Ok(())
    }

    async fn list_items(&self, watchlist_id: i64) -> anyhow::Result<Vec<WatchlistItem>> {
        sqlx::query_as!(
            WatchlistItem,
            "SELECT id, watchlist_id, asset_id, added_at FROM watchlist_items WHERE watchlist_id = ? ORDER BY added_at DESC",
            watchlist_id
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to list watchlist items")
    }

    async fn contains_item(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<bool> {
        let row = sqlx::query!(
            "SELECT COUNT(*) as count FROM watchlist_items WHERE watchlist_id = ? AND asset_id = ?",
            watchlist_id,
            asset_id
        )
        .fetch_one(&*self.pool)
        .await
        .context("Failed to check watchlist item")?;

        Ok(row.count > 0)
    }
}
