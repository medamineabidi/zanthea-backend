use crate::models::{
    asset_metadata::AssetMetadata, asset_price_history::HistoricalCandle, market_quote::MarketQuote,
};

/// Provider-agnostic metadata cache interface.
#[async_trait::async_trait]
pub trait MetadataCacheStore: Send + Sync {
    async fn get_metadata(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> Option<AssetMetadata>;
    async fn put_metadata(&self, metadata: &AssetMetadata);
}

/// Provider-agnostic quote cache interface.
#[async_trait::async_trait]
pub trait QuoteCacheStore: Send + Sync {
    async fn get(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> Option<MarketQuote>;
    async fn is_stale(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) -> bool;
    async fn put(&self, quote: MarketQuote, provider: &str, provider_id: &str, asset_type: &str);
}

/// Provider-agnostic history cache interface.
#[async_trait::async_trait]
pub trait HistoryCacheStore: Send + Sync {
    async fn get(
        &self,
        ticker: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
        start: &str,
        end: &str,
    ) -> Option<Vec<HistoricalCandle>>;
    async fn put(
        &self,
        ticker: String,
        provider: String,
        provider_id: String,
        asset_type: String,
        start: String,
        end: String,
        candles: Vec<HistoricalCandle>,
        ttl_secs: i64,
    );
}
