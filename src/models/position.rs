use serde::{Deserialize, Serialize};

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MarketDataStatus {
    Complete,
    IncompleteMissingPrice,
    IncompleteMissingFx,
    IncompatibleAdjustment,
    UnknownCurrency,
    StaleObservation,
    UnsupportedAssetClass,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioPosition {
    pub asset_id: i64,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub exchange: Option<String>,
    pub shares: f64,
    pub average_cost: Option<f64>,
    pub cost_basis: Option<f64>,
    pub current_price: Option<f64>,
    /// Market value in source currency (before FX conversion).
    pub source_market_value: Option<f64>,
    /// Market value in canonical USD.
    pub market_value: Option<f64>,
    pub unrealized_pnl: Option<f64>,
    pub allocation_percentage: Option<f64>,
    pub day_change: Option<f64>,
    pub day_change_percent: Option<f64>,
    pub logo_url: Option<String>,
    pub lots: i64,
    /// Source/listing currency of this position.
    /// `None` when the source currency cannot be determined.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_currency: Option<CurrencyCode>,
    /// Unit of the source currency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_unit: Option<MoneyUnit>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_data_status: Option<MarketDataStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price_observation_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fx_observation_date: Option<String>,
}
