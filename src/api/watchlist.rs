use serde::Serialize;

use crate::database::repositories::Asset;
use crate::services::ticker_norm::normalize_display_name;

#[derive(Debug, Clone, Serialize)]
pub struct WatchlistResponse {
    pub id: i64,
    pub name: String,
    pub created_at: String,
    pub updated_at: String,
}

impl From<crate::models::Watchlist> for WatchlistResponse {
    fn from(w: crate::models::Watchlist) -> Self {
        Self {
            id: w.id.unwrap_or(0),
            name: w.name,
            created_at: w.created_at,
            updated_at: w.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct WatchlistItemResponse {
    pub id: i64,
    pub asset_id: i64,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub provider: String,
    pub provider_id: String,
    pub exchange: String,
    pub currency: Option<String>,
    pub logo_url: Option<String>,
    pub added_at: String,
}

impl From<(crate::models::WatchlistItem, Asset)> for WatchlistItemResponse {
    fn from((item, asset): (crate::models::WatchlistItem, Asset)) -> Self {
        Self {
            id: item.id.unwrap_or(0),
            asset_id: item.asset_id,
            symbol: asset.symbol,
            name: normalize_display_name(&asset.name),
            asset_type: asset.asset_type,
            provider: asset.provider,
            provider_id: asset.provider_id,
            exchange: asset.exchange.unwrap_or_default(),
            currency: asset.currency,
            logo_url: asset.logo_url,
            added_at: item.added_at,
        }
    }
}
