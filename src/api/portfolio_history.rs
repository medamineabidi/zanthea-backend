use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize)]
pub struct PortfolioHistoryResponse {
    pub portfolio_id: i64,
    pub points: Vec<PortfolioHistoryPoint>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PortfolioHistoryPoint {
    pub date: String,
    pub total_value: f64,
    pub total_cost_basis: f64,
    pub total_pnl: f64,
    pub value_change: Option<f64>,
    pub value_change_percent: Option<f64>,
    pub cash_balance: f64,
    pub portfolio_value: f64,
    pub total_portfolio_value: f64,
    pub deposits: f64,
    pub withdrawals: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CashFlow {
    pub date: String,
    pub amount: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct HistoryQuery {
    pub start: Option<String>,
    pub end: Option<String>,
}
