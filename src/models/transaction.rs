use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionType {
    Purchase,
    Sell,
    Dividend,
    Split,
    Deposit,
    Withdrawal,
}

impl TransactionType {
    pub fn as_str(&self) -> &'static str {
        match self {
            TransactionType::Purchase => "purchase",
            TransactionType::Sell => "sell",
            TransactionType::Dividend => "dividend",
            TransactionType::Split => "split",
            TransactionType::Deposit => "deposit",
            TransactionType::Withdrawal => "withdrawal",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "purchase" => Some(TransactionType::Purchase),
            "sell" => Some(TransactionType::Sell),
            "dividend" => Some(TransactionType::Dividend),
            "split" => Some(TransactionType::Split),
            "deposit" => Some(TransactionType::Deposit),
            "withdrawal" => Some(TransactionType::Withdrawal),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Transaction {
    pub id: Option<i64>,
    pub portfolio_id: i64,
    pub asset_id: Option<i64>,
    pub transaction_type: TransactionType,
    pub shares: f64,
    pub price: f64,
    pub fees: f64,
    pub exchange_rate: f64,
    pub notes: Option<String>,
    pub executed_at: String,
    pub created_at: String,
}
