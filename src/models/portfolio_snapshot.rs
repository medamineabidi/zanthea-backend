use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioSnapshot {
    pub portfolio_id: i64,
    pub date: String,
    pub total_value: f64,
    pub total_cost_basis: f64,
    pub total_pnl: f64,
    pub value_change: Option<f64>,
    pub value_change_percent: Option<f64>,
    pub cash_balance: Option<f64>,
    pub portfolio_value_cash_inclusive: Option<f64>,
    pub realized_pnl: Option<f64>,
    pub unrealized_pnl: Option<f64>,
    pub dividends: Option<f64>,
    pub holdings_completeness_status: String,
    pub cash_completeness_status: String,
    pub portfolio_completeness_status: String,
    pub selection_stale: bool,
    pub current_generation: Option<i64>,
    pub created_at: String,
}