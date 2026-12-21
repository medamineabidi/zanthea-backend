use serde::Serialize;

use crate::api::portfolio::PositionResponse;

#[derive(Debug, Clone, Serialize)]
pub struct DashboardResponse {
    pub total_value: Option<f64>,
    pub portfolio_value: Option<f64>,
    pub cash_balance: Option<f64>,
    pub opening_balance: Option<f64>,
    pub net_external_capital: Option<f64>,
    pub daily_change: Option<f64>,
    pub daily_change_percent: Option<f64>,
    pub total_pnl: Option<f64>,
    pub positions: Vec<PositionResponse>,
}
