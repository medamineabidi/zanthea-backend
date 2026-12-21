use crate::database::repositories::Asset;
use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
use crate::database::repositories::watchlist_repo::{
    SqliteWatchlistRepository, WatchlistRepository,
};
use crate::models::{Watchlist, WatchlistItem};
use std::sync::Arc;

pub trait WatchlistServiceTrait: Send + Sync {
    async fn create_watchlist(&self, name: String) -> anyhow::Result<Watchlist>;
    async fn update_watchlist(&self, id: i64, name: String) -> anyhow::Result<Watchlist>;
    async fn delete_watchlist(&self, id: i64) -> anyhow::Result<()>;
    async fn get_watchlist(&self, id: i64) -> anyhow::Result<Option<Watchlist>>;
    async fn list_watchlists(&self) -> anyhow::Result<Vec<Watchlist>>;

    async fn add_asset(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<WatchlistItem>;
    async fn remove_asset(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<()>;
    async fn get_items(&self, watchlist_id: i64) -> anyhow::Result<Vec<WatchlistItem>>;
    async fn is_watched(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<bool>;
}

#[derive(Debug, Clone)]
pub struct WatchlistService {
    watchlist_repo: Arc<SqliteWatchlistRepository>,
    asset_repo: Arc<SqliteAssetRepository>,
}

impl WatchlistService {
    pub fn new(
        watchlist_repo: Arc<SqliteWatchlistRepository>,
        asset_repo: Arc<SqliteAssetRepository>,
    ) -> Self {
        Self {
            watchlist_repo,
            asset_repo,
        }
    }

    fn validate_name(name: &str) -> anyhow::Result<()> {
        if name.trim().is_empty() {
            anyhow::bail!("watchlist name cannot be empty");
        }
        Ok(())
    }

    async fn ensure_watchlist_exists(&self, id: i64) -> anyhow::Result<()> {
        let exists = self.watchlist_repo.find_by_id(id).await?;
        if exists.is_none() {
            anyhow::bail!("watchlist not found");
        }
        Ok(())
    }

    async fn ensure_asset_exists(&self, id: i64) -> anyhow::Result<Asset> {
        let asset = self.asset_repo.find_by_id(id).await?;
        asset.ok_or_else(|| anyhow::anyhow!("asset not found"))
    }
}

impl WatchlistServiceTrait for WatchlistService {
    async fn create_watchlist(&self, name: String) -> anyhow::Result<Watchlist> {
        Self::validate_name(&name)?;

        let now = chrono::Utc::now().to_rfc3339();
        let watchlist = Watchlist {
            id: None,
            name,
            created_at: now.clone(),
            updated_at: now,
        };

        self.watchlist_repo.create(&watchlist).await
    }

    async fn update_watchlist(&self, id: i64, name: String) -> anyhow::Result<Watchlist> {
        Self::validate_name(&name)?;
        self.ensure_watchlist_exists(id).await?;

        let mut watchlist = self
            .watchlist_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("watchlist not found"))?;

        watchlist.name = name;
        watchlist.updated_at = chrono::Utc::now().to_rfc3339();

        self.watchlist_repo.update(&watchlist).await
    }

    async fn delete_watchlist(&self, id: i64) -> anyhow::Result<()> {
        self.ensure_watchlist_exists(id).await?;
        self.watchlist_repo.delete(id).await
    }

    async fn get_watchlist(&self, id: i64) -> anyhow::Result<Option<Watchlist>> {
        self.watchlist_repo.find_by_id(id).await
    }

    async fn list_watchlists(&self) -> anyhow::Result<Vec<Watchlist>> {
        self.watchlist_repo.list().await
    }

    async fn add_asset(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<WatchlistItem> {
        self.ensure_watchlist_exists(watchlist_id).await?;
        self.ensure_asset_exists(asset_id).await?;

        self.watchlist_repo.add_item(watchlist_id, asset_id).await
    }

    async fn remove_asset(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<()> {
        self.watchlist_repo
            .remove_item(watchlist_id, asset_id)
            .await
    }

    async fn get_items(&self, watchlist_id: i64) -> anyhow::Result<Vec<WatchlistItem>> {
        if self
            .watchlist_repo
            .find_by_id(watchlist_id)
            .await?
            .is_none()
        {
            return Ok(Vec::new());
        }
        self.watchlist_repo.list_items(watchlist_id).await
    }

    async fn is_watched(&self, watchlist_id: i64, asset_id: i64) -> anyhow::Result<bool> {
        self.watchlist_repo
            .contains_item(watchlist_id, asset_id)
            .await
    }
}
