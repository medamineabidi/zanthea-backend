use serde::Serialize;

use crate::api::dashboard::DashboardResponse;
use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

#[derive(Debug, Clone, Serialize)]
pub struct PortfolioResponse {
    pub id: i64,
    pub name: String,
    pub base_currency: String,
    pub created_at: String,
    pub updated_at: String,
    pub opening_balance: f64,
    pub last_refreshed_at: Option<String>,
    pub external_cash_flow_status: String,
    pub external_cash_flow_complete_from: Option<String>,
    pub external_cash_flow_complete_through: Option<String>,
}

impl From<crate::models::Portfolio> for PortfolioResponse {
    fn from(p: crate::models::Portfolio) -> Self {
        Self {
            id: p.id.unwrap_or(0),
            name: p.name,
            base_currency: p.base_currency,
            created_at: p.created_at,
            updated_at: p.updated_at,
            opening_balance: p.opening_balance,
            last_refreshed_at: p.last_refreshed_at,
            external_cash_flow_status: p.external_cash_flow_status,
            external_cash_flow_complete_from: p.external_cash_flow_complete_from,
            external_cash_flow_complete_through: p.external_cash_flow_complete_through,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PositionResponse {
    pub asset_id: i64,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub exchange: String,
    pub shares: f64,
    pub average_cost: Option<f64>,
    pub cost_basis: Option<f64>,
    pub current_price: Option<f64>,
    /// Market value in source/listing currency (before FX conversion).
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_currency: Option<CurrencyCode>,
    /// Unit of the source currency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_unit: Option<MoneyUnit>,
}

impl From<crate::models::PortfolioPosition> for PositionResponse {
    fn from(p: crate::models::PortfolioPosition) -> Self {
        Self {
            asset_id: p.asset_id,
            symbol: p.symbol,
            name: p.name,
            asset_type: p.asset_type,
            exchange: p.exchange.unwrap_or_default(),
            shares: p.shares,
            average_cost: p.average_cost,
            cost_basis: p.cost_basis,
            current_price: p.current_price,
            source_market_value: p.source_market_value,
            market_value: p.market_value,
            unrealized_pnl: p.unrealized_pnl,
            allocation_percentage: p.allocation_percentage,
            day_change: p.day_change,
            day_change_percent: p.day_change_percent,
            logo_url: p.logo_url,
            lots: p.lots,
            source_currency: p.source_currency,
            source_unit: p.source_unit,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PortfolioPnlResponse {
    pub daily_change: Option<f64>,
    pub daily_change_percent: Option<f64>,
    pub total_pnl: Option<f64>,
    pub cash_balance: Option<f64>,
    pub portfolio_value: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RefreshPortfolioResponse {
    pub refreshed: bool,
    pub cooldown_remaining_secs: u64,
    pub last_refreshed_at: Option<String>,
    pub dashboard: DashboardResponse,
}
