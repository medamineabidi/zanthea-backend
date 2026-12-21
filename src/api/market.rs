use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::models::{
    AssetProfile, MarketQuote, asset_metadata::AssetMetadata, currency::CurrencyCode,
    money_value::MoneyUnit,
};
use crate::providers::provider::HistoricalCandle;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketAssetResponse {
    pub id: Option<i64>,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub exchange: String,
    pub currency: Option<String>,
    pub provider: String,
    pub provider_id: String,
    pub logo_url: Option<String>,
}

impl From<AssetMetadata> for MarketAssetResponse {
    fn from(meta: AssetMetadata) -> Self {
        Self {
            id: None,
            symbol: meta.ticker,
            name: meta.name,
            asset_type: meta.asset_class.as_str().to_string(),
            exchange: meta.exchange,
            currency: Some(meta.currency),
            provider: meta.provider,
            provider_id: meta.provider_id,
            logo_url: meta.logo_url,
        }
    }
}

impl From<AssetProfile> for MarketAssetResponse {
    fn from(profile: AssetProfile) -> Self {
        Self {
            id: None,
            symbol: profile.symbol,
            name: profile.name,
            asset_type: profile.asset_type,
            exchange: profile.exchange.unwrap_or_default(),
            currency: profile.currency,
            provider: profile.provider,
            provider_id: profile.provider_id,
            logo_url: profile.logo_url,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketSearchResponse {
    pub query: String,
    pub count: usize,
    pub assets: Vec<MarketAssetResponse>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketQuoteResponse {
    pub symbol: String,
    pub price: Option<f64>,
    pub change_24h: Option<f64>,
    pub change_percent_24h: Option<f64>,
    pub previous_close: Option<f64>,
    pub market_cap: Option<f64>,
    pub volume: Option<f64>,
    pub timestamp: DateTime<Utc>,
    /// Source/listing currency for all monetary fields in this quote.
    /// `None` when the provider does not disclose the currency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<CurrencyCode>,
    /// Unit for all monetary fields in this quote.
    pub unit: MoneyUnit,
    /// Currency of `volume` when volume is monetary (e.g. USD for CoinGecko).
    /// `None` when volume is a share/base-unit count.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_currency: Option<CurrencyCode>,
    /// Currency of `market_cap` when the provider reports it.
    /// `Some(USD)` for Finnhub, CoinGecko; `None` otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_currency: Option<CurrencyCode>,
}

impl From<MarketQuote> for MarketQuoteResponse {
    fn from(q: MarketQuote) -> Self {
        Self {
            symbol: q.ticker,
            price: Some(q.current_price),
            change_24h: q.previous_close.map(|pc| q.current_price - pc),
            change_percent_24h: q.change_percent_24h,
            previous_close: q.previous_close,
            market_cap: q.market_cap,
            volume: q.volume_24h,
            timestamp: q.retrieved_at,
            currency: q.currency,
            unit: q.unit,
            volume_currency: q.volume_currency,
            market_cap_currency: q.market_cap_currency,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandleResponse {
    pub date: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: Option<f64>,
}

impl From<HistoricalCandle> for CandleResponse {
    fn from(c: HistoricalCandle) -> Self {
        Self {
            date: c.date,
            open: c.close,
            high: c.high,
            low: c.low,
            close: c.close,
            volume: c.volume,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketHistoryResponse {
    pub symbol: String,
    pub candles: Vec<CandleResponse>,
    /// Source currency for all candle OHLC values.
    /// `None` when the provider does not disclose the currency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<CurrencyCode>,
    /// Unit for all candle OHLC values.
    pub unit: MoneyUnit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketDetailsResponse {
    pub asset: MarketAssetResponse,
    pub quote: Option<MarketQuoteResponse>,
    pub candles: Vec<CandleResponse>,
    pub fdv: Option<f64>,
    pub circulating_supply: Option<f64>,
    pub market_cap_rank: Option<f64>,
    pub total_supply: Option<f64>,
    pub max_supply: Option<f64>,
    pub genesis_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub debug_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketDataErrorResponse {
    pub code: String,
    pub message: String,
    pub provider: Option<String>,
}
