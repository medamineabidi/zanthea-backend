use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Portfolio {
    pub id: Option<i64>,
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
