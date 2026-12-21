use serde::{Deserialize, Serialize};

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionTypeDto {
    Purchase,
    Sell,
    Dividend,
    Split,
    Deposit,
    Withdrawal,
}

impl From<crate::models::TransactionType> for TransactionTypeDto {
    fn from(t: crate::models::TransactionType) -> Self {
        match t {
            crate::models::TransactionType::Purchase => TransactionTypeDto::Purchase,
            crate::models::TransactionType::Sell => TransactionTypeDto::Sell,
            crate::models::TransactionType::Dividend => TransactionTypeDto::Dividend,
            crate::models::TransactionType::Split => TransactionTypeDto::Split,
            crate::models::TransactionType::Deposit => TransactionTypeDto::Deposit,
            crate::models::TransactionType::Withdrawal => TransactionTypeDto::Withdrawal,
        }
    }
}

impl From<TransactionTypeDto> for crate::models::TransactionType {
    fn from(t: TransactionTypeDto) -> Self {
        match t {
            TransactionTypeDto::Purchase => crate::models::TransactionType::Purchase,
            TransactionTypeDto::Sell => crate::models::TransactionType::Sell,
            TransactionTypeDto::Dividend => crate::models::TransactionType::Dividend,
            TransactionTypeDto::Split => crate::models::TransactionType::Split,
            TransactionTypeDto::Deposit => crate::models::TransactionType::Deposit,
            TransactionTypeDto::Withdrawal => crate::models::TransactionType::Withdrawal,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TransactionResponse {
    pub id: i64,
    pub portfolio_id: i64,
    pub asset_id: Option<i64>,
    pub ticker: String,
    pub name: String,
    pub provider: String,
    pub provider_id: String,
    pub asset_type: String,
    pub exchange: Option<String>,
    pub logo_url: Option<String>,
    pub transaction_type: TransactionTypeDto,
    /// Immutable original transaction quantity.
    pub shares: f64,
    /// Remaining quantity attributable to this transaction's lot.
    ///
    /// Semantics by type:
    ///   - Purchase: remaining lot quantity after sells/splits
    ///   - Sell:     0.0 (sells consume lots, they do not create them)
    ///   - Dividend: 0.0 (dividends do not affect share quantities)
    ///   - Split:    0.0 (splits modify existing lots, they do not create them)
    ///   - Deposit:  0.0 (deposits do not affect share quantities)
    ///   - Withdrawal: 0.0 (withdrawals do not affect share quantities)
    pub current_shares: f64,
    /// Remaining cost basis attributable to this transaction's lot.
    ///
    /// For purchases: remaining cost basis after sells/splits.
    /// For other types: 0.0.
    pub current_cost_basis: f64,
    /// Realized P&L for sell transactions.
    ///
    /// Computed as: (shares * price * exchange_rate - fees) - consumed_cost_basis.
    /// For purchase/dividend/split/deposit/withdrawal: null.
    pub realized_pnl: Option<f64>,
    pub price: f64,
    /// Currency of `price` — the asset's source/listing currency at transaction time.
    ///
    /// Derived from asset metadata (exchange + currency). Not always USD.
    /// When no asset is available, defaults to `CurrencyCode::Unknown`.
    pub price_currency: CurrencyCode,
    /// Unit of `price` — whether the price is in major or minor units.
    ///
    /// Derived from the asset's exchange via `money_unit_for_exchange`.
    /// London-listed securities may be in pence (Minor); all others are Standard.
    pub price_unit: MoneyUnit,
    pub fees: f64,
    /// Currency of `fees`.
    ///
    /// Fees are always in the portfolio's base/accounting currency (USD),
    /// because the accounting formula `shares * price * exchange_rate + fees`
    /// adds fees directly to the USD-converted subtotal. They are NOT in the
    /// asset's source/listing currency.
    pub fees_currency: CurrencyCode,
    /// Unit of `fees`.
    ///
    /// Fees are always in the standard (major) unit of the accounting currency.
    pub fees_unit: MoneyUnit,
    /// FX rate from the asset's source/listing currency to USD.
    ///
    /// `exchange_rate = 1.0` means price is already in USD.
    /// When `exchange_rate != 1.0`, `price * exchange_rate` converts the
    /// source-currency price to USD for accounting.
    ///
    /// Currently the backend enforces `exchange_rate == 1.0` for all
    /// transactions (USD-only portfolios), so price and fees are both USD.
    /// The field is reserved for future foreign-currency support.
    pub exchange_rate: f64,
    pub notes: Option<String>,
    pub executed_at: String,
    pub created_at: String,
}

impl TransactionResponse {
    pub fn from_transaction(
        t: crate::models::Transaction,
        asset: Option<crate::database::repositories::asset_repo::Asset>,
        current_shares: f64,
        current_cost_basis: f64,
        realized_pnl: Option<f64>,
    ) -> Self {
        let (ticker, name, provider, provider_id, asset_type, exchange, currency_str, logo_url) =
            match asset {
                Some(a) => (
                    a.symbol,
                    a.name,
                    a.provider,
                    a.provider_id,
                    a.asset_type,
                    a.exchange,
                    a.currency,
                    a.logo_url,
                ),
                None => (
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                    None,
                    None,
                    None,
                ),
            };

        let price_currency = crate::services::exchange_norm::normalize_currency(
            exchange.as_deref().unwrap_or(""),
            currency_str.as_deref(),
        )
        .unwrap_or(CurrencyCode::Unknown);

        let price_unit = crate::services::exchange_norm::money_unit_for_exchange(
            exchange.as_deref().unwrap_or(""),
        );

        Self {
            id: t.id.unwrap_or(0),
            portfolio_id: t.portfolio_id,
            asset_id: t.asset_id,
            ticker,
            name,
            provider,
            provider_id,
            asset_type,
            exchange,
            logo_url,
            transaction_type: t.transaction_type.into(),
            shares: t.shares,
            current_shares,
            current_cost_basis,
            realized_pnl,
            price: t.price,
            price_currency,
            price_unit,
            fees: t.fees,
            fees_currency: CurrencyCode::USD,
            fees_unit: MoneyUnit::Standard,
            exchange_rate: t.exchange_rate,
            notes: t.notes,
            executed_at: t.executed_at,
            created_at: t.created_at,
        }
    }
}
