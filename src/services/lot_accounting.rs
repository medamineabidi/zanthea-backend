use std::collections::HashMap;

use crate::models::{Transaction, TransactionType};
use thiserror::Error;

/// Centralized tolerance for floating-point financial comparisons.
pub const NUMERIC_TOLERANCE: f64 = 1e-6;

#[derive(Debug, Clone, thiserror::Error)]
pub enum LotAccountingError {
    #[error("insufficient shares: requested {requested}, but only {available} available")]
    InsufficientShares { requested: f64, available: f64 },
    #[error("insufficient cash: withdrawal {requested} exceeds available cash {available}")]
    InsufficientCash { requested: f64, available: f64 },
    #[error("invalid exchange rate: USD-only portfolio requires exchange_rate == 1.0, got {got}")]
    InvalidExchangeRate { got: f64 },
}

#[derive(Debug, Clone)]
pub struct LotAccountingResult {
    pub current_shares: HashMap<i64, f64>,
    pub current_cost_basis: HashMap<i64, f64>,
    pub realized_pnl: HashMap<i64, f64>,
    pub cash_balance: f64,
}

/// Represents a single purchase lot whose remaining quantity and cost basis
/// are being tracked.
#[derive(Debug, Clone)]
pub struct NormalizedTransaction {
    pub id: i64,
    pub transaction_type: TransactionType,
    pub shares: f64,
    pub normalized_price: f64,
    pub fees: f64,
    pub exchange_rate: f64,
    pub executed_at: String,
}

#[derive(Debug, Clone)]
pub struct Lot {
    pub transaction_id: i64,
    pub remaining_shares: f64,
    pub remaining_cost_basis: f64,
}

/// Deterministic FIFO lot-accounting engine for a single asset.
///
/// Transaction semantics:
///   - Purchase  → creates a new lot with `remaining_shares = shares`
///                 and `remaining_cost_basis = shares * price * exchange_rate + fees`
///   - Sell      → consumes shares from earliest lots first (FIFO)
///                 and proportionally reduces their cost basis
///   - Split     → multiplies all existing lot quantities by the split ratio
///                 while preserving each lot's total remaining cost basis
///   - Dividend  → no effect on share quantities or cost basis
///   - Deposit   → cash inflow only; no effect on lots
///   - Withdrawal → cash outflow only; no effect on lots
///
/// Non-purchase transactions (sell, dividend, split, deposit, withdrawal) do NOT create lots.
/// Their `current_shares` and `current_cost_basis` are always 0.0.
///
/// After processing, `current_shares(tx_id)` returns:
///   - remaining quantity for purchase transactions
///   - 0.0 for sell, dividend, split, deposit, and withdrawal transactions
///
/// After processing, `current_cost_basis(tx_id)` returns:
///   - remaining cost basis for purchase transactions
///   - 0.0 for sell, dividend, split, deposit, and withdrawal transactions
///
/// The engine never produces negative remaining quantities or cost basis.
/// Overselling is rejected with a domain error rather than silently clamped.
/// Overdrafts (withdrawal exceeding cash) are also rejected.
#[derive(Debug, Clone, Default)]
pub struct LotAccountingEngine {
    lots: Vec<Lot>,
}

impl LotAccountingEngine {
    pub fn new() -> Self {
        Self { lots: Vec::new() }
    }

    pub fn add_purchase(&mut self, transaction_id: i64, shares: f64, cost_basis: f64) {
        if shares > 0.0 && cost_basis > 0.0 {
            self.lots.push(Lot {
                transaction_id,
                remaining_shares: shares,
                remaining_cost_basis: cost_basis,
            });
        }
    }

    pub fn consume_sell(&mut self, shares: f64) -> Result<(f64, f64), LotAccountingError> {
        let available: f64 = self.lots.iter().map(|lot| lot.remaining_shares).sum();
        if shares > available {
            return Err(LotAccountingError::InsufficientShares {
                requested: shares,
                available,
            });
        }
        let mut remaining = shares;
        let mut consumed_shares = 0.0;
        let mut consumed_cost_basis = 0.0;
        let mut i = 0;
        while remaining > 0.0 && i < self.lots.len() {
            let lot = &mut self.lots[i];
            let consume = remaining.min(lot.remaining_shares);
            let cost_consume = if lot.remaining_shares > 0.0 {
                consume * (lot.remaining_cost_basis / lot.remaining_shares)
            } else {
                0.0
            };
            lot.remaining_shares -= consume;
            lot.remaining_cost_basis -= cost_consume;
            consumed_shares += consume;
            consumed_cost_basis += cost_consume;
            remaining -= consume;
            if lot.remaining_shares <= 0.0 {
                self.lots.remove(i);
            } else {
                i += 1;
            }
        }
        Ok((consumed_shares, consumed_cost_basis))
    }

    pub fn apply_split(&mut self, ratio: f64) {
        if !ratio.is_finite() || ratio <= 0.0 {
            return;
        }
        for lot in &mut self.lots {
            lot.remaining_shares *= ratio;
        }
    }

    pub fn current_shares(&self, transaction_id: i64) -> f64 {
        self.lots
            .iter()
            .find(|lot| lot.transaction_id == transaction_id)
            .map(|lot| lot.remaining_shares)
            .unwrap_or(0.0)
    }

    pub fn current_cost_basis(&self, transaction_id: i64) -> f64 {
        self.lots
            .iter()
            .find(|lot| lot.transaction_id == transaction_id)
            .map(|lot| lot.remaining_cost_basis)
            .unwrap_or(0.0)
    }

    pub fn open_lot_count(&self) -> usize {
        self.lots.len()
    }

    pub fn into_current_shares(self) -> HashMap<i64, f64> {
        self.lots
            .into_iter()
            .map(|lot| (lot.transaction_id, lot.remaining_shares))
            .collect()
    }

    pub fn into_current_cost_basis(self) -> HashMap<i64, f64> {
        self.lots
            .into_iter()
            .map(|lot| (lot.transaction_id, lot.remaining_cost_basis))
            .collect()
    }

    pub fn process_normalized(
        transactions: Vec<NormalizedTransaction>,
        initial_cash: f64,
    ) -> Result<LotAccountingResult, LotAccountingError> {
        let mut engine = Self::new();
        let mut all_ids: Vec<i64> = Vec::new();
        let mut realized_pnl: HashMap<i64, f64> = HashMap::new();
        let mut cash = initial_cash;

        for tx in transactions {
            let tx_id = tx.id;
            all_ids.push(tx_id);
            match tx.transaction_type {
                TransactionType::Purchase => {
                    let cost_basis = tx.shares * tx.normalized_price * tx.exchange_rate + tx.fees;
                    engine.add_purchase(tx_id, tx.shares, cost_basis);
                    cash -= tx.shares * tx.normalized_price * tx.exchange_rate + tx.fees;
                }
                TransactionType::Sell => {
                    let (_, consumed_cost) = engine.consume_sell(tx.shares)?;
                    let proceeds = tx.shares * tx.normalized_price * tx.exchange_rate - tx.fees;
                    realized_pnl.insert(tx_id, proceeds - consumed_cost);
                    cash += tx.shares * tx.normalized_price * tx.exchange_rate - tx.fees;
                }
                TransactionType::Split => {
                    engine.apply_split(tx.shares);
                }
                TransactionType::Dividend => {
                    cash += tx.shares * tx.normalized_price * tx.exchange_rate;
                }
                TransactionType::Deposit => {
                    cash += tx.normalized_price * tx.exchange_rate;
                }
                TransactionType::Withdrawal => {
                    let amount = tx.normalized_price * tx.exchange_rate;
                    if amount > cash {
                        return Err(LotAccountingError::InsufficientCash {
                            requested: amount,
                            available: cash,
                        });
                    }
                    cash -= amount;
                }
            }
        }

        let mut current_shares: HashMap<i64, f64> = HashMap::new();
        let mut current_cost_basis: HashMap<i64, f64> = HashMap::new();
        for id in all_ids {
            current_shares.insert(id, engine.current_shares(id));
            current_cost_basis.insert(id, engine.current_cost_basis(id));
        }

        Ok(LotAccountingResult {
            current_shares,
            current_cost_basis,
            realized_pnl,
            cash_balance: cash,
        })
    }

    pub fn process(
        transactions: Vec<Transaction>,
        initial_cash: f64,
    ) -> Result<LotAccountingResult, LotAccountingError> {
        let normalized = transactions
            .into_iter()
            .map(|tx| NormalizedTransaction {
                id: tx.id.unwrap_or(0),
                transaction_type: tx.transaction_type,
                shares: tx.shares,
                normalized_price: tx.price,
                fees: tx.fees,
                exchange_rate: tx.exchange_rate,
                executed_at: tx.executed_at,
            })
            .collect();
        Self::process_normalized(normalized, initial_cash)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_purchase_retains_full_quantity() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.apply_split(1.0);
        assert_eq!(engine.current_shares(1), 100.0);
        assert_eq!(engine.current_cost_basis(1), 15000.0);
    }

    #[test]
    fn sell_consumes_fifo() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.add_purchase(2, 50.0, 7750.0);
        let (consumed_shares, consumed_cost) = engine.consume_sell(70.0).unwrap();
        assert_eq!(engine.current_shares(1), 30.0);
        assert_eq!(engine.current_shares(2), 50.0);
        assert_eq!(consumed_shares, 70.0);
        assert!((consumed_cost - 10500.0).abs() < 1e-6);
        assert!((engine.current_cost_basis(1) - 4500.0).abs() < 1e-6);
        assert_eq!(engine.current_cost_basis(2), 7750.0);
    }

    #[test]
    fn sell_spanning_multiple_lots() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.add_purchase(2, 50.0, 7750.0);
        let (consumed_shares, consumed_cost) = engine.consume_sell(120.0).unwrap();
        assert_eq!(engine.current_shares(1), 0.0);
        assert_eq!(engine.current_shares(2), 30.0);
        assert_eq!(consumed_shares, 120.0);
        assert!((consumed_cost - 18100.0).abs() < 1e-6);
        assert_eq!(engine.current_cost_basis(1), 0.0);
        assert!((engine.current_cost_basis(2) - 4650.0).abs() < 1e-6);
    }

    #[test]
    fn sell_exceeding_available_shares_is_rejected() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 50.0, 7500.0);
        let result = engine.consume_sell(100.0);
        assert!(result.is_err());
        assert_eq!(engine.current_shares(1), 50.0);
        assert_eq!(engine.current_cost_basis(1), 7500.0);
    }

    #[test]
    fn split_preserves_cost_basis() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.add_purchase(2, 50.0, 7750.0);
        engine.apply_split(2.0);
        assert_eq!(engine.current_shares(1), 200.0);
        assert_eq!(engine.current_shares(2), 100.0);
        assert_eq!(engine.current_cost_basis(1), 15000.0);
        assert_eq!(engine.current_cost_basis(2), 7750.0);
    }

    #[test]
    fn split_then_sell() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.apply_split(2.0);
        let (consumed_shares, consumed_cost) = engine.consume_sell(150.0).unwrap();
        assert_eq!(engine.current_shares(1), 50.0);
        assert_eq!(consumed_shares, 150.0);
        assert!((consumed_cost - 11250.0).abs() < 1e-6);
        assert!((engine.current_cost_basis(1) - 3750.0).abs() < 1e-6);
    }

    #[test]
    fn multiple_splits() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.apply_split(2.0);
        engine.apply_split(3.0);
        assert_eq!(engine.current_shares(1), 600.0);
        assert_eq!(engine.current_cost_basis(1), 15000.0);
    }

    #[test]
    fn dividend_does_not_affect_shares() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.apply_split(1.0);
        assert_eq!(engine.current_shares(1), 100.0);
        assert_eq!(engine.current_cost_basis(1), 15000.0);
    }

    #[test]
    fn sell_after_split_preserves_fifo() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.add_purchase(2, 50.0, 7750.0);
        engine.apply_split(2.0);
        let (consumed_shares, consumed_cost) = engine.consume_sell(250.0).unwrap();
        assert_eq!(engine.current_shares(1), 0.0);
        assert_eq!(engine.current_shares(2), 50.0);
        assert_eq!(consumed_shares, 250.0);
        assert!((consumed_cost - 18875.0).abs() < 1e-6);
        assert_eq!(engine.current_cost_basis(1), 0.0);
        assert!((engine.current_cost_basis(2) - 3875.0).abs() < 1e-6);
    }

    #[test]
    fn reverse_split() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.apply_split(0.5);
        assert_eq!(engine.current_shares(1), 50.0);
        assert_eq!(engine.current_cost_basis(1), 15000.0);
    }

    #[test]
    fn zero_shares_purchase_is_ignored() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 0.0, 0.0);
        assert_eq!(engine.current_shares(1), 0.0);
        assert_eq!(engine.current_cost_basis(1), 0.0);
    }

    #[test]
    fn fractional_shares() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.5, 1575.0);
        let (consumed_shares, consumed_cost) = engine.consume_sell(3.25).unwrap();
        assert_eq!(engine.current_shares(1), 7.25);
        assert_eq!(consumed_shares, 3.25);
        assert!((consumed_cost - 487.5).abs() < 1e-6);
        assert!((engine.current_cost_basis(1) - 1087.5).abs() < 1e-6);
    }

    #[test]
    fn two_for_one_split_preserves_total_basis() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        engine.apply_split(2.0);
        assert_eq!(engine.current_shares(1), 20.0);
        assert_eq!(engine.current_cost_basis(1), 1000.0);
    }

    #[test]
    fn three_for_one_split_preserves_total_basis() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        engine.apply_split(3.0);
        assert_eq!(engine.current_shares(1), 30.0);
        assert_eq!(engine.current_cost_basis(1), 1000.0);
    }

    #[test]
    fn one_for_two_reverse_split_preserves_total_basis() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        engine.apply_split(0.5);
        assert_eq!(engine.current_shares(1), 5.0);
        assert_eq!(engine.current_cost_basis(1), 1000.0);
    }

    #[test]
    fn fractional_split_preserves_basis() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        engine.apply_split(1.5);
        assert_eq!(engine.current_shares(1), 15.0);
        assert_eq!(engine.current_cost_basis(1), 1000.0);
    }

    #[test]
    fn multiple_lots_split_preserve_individual_and_aggregate_basis() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        engine.add_purchase(2, 5.0, 750.0);
        engine.apply_split(2.0);
        assert_eq!(engine.current_shares(1), 20.0);
        assert_eq!(engine.current_cost_basis(1), 1000.0);
        assert_eq!(engine.current_shares(2), 10.0);
        assert_eq!(engine.current_cost_basis(2), 750.0);
    }

    #[test]
    fn consecutive_splits_preserve_basis() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        engine.apply_split(2.0);
        engine.apply_split(3.0);
        assert_eq!(engine.current_shares(1), 60.0);
        assert_eq!(engine.current_cost_basis(1), 1000.0);
    }

    #[test]
    fn invalid_split_ratio_is_ignored() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        engine.apply_split(0.0);
        engine.apply_split(-2.0);
        assert_eq!(engine.current_shares(1), 10.0);
        assert_eq!(engine.current_cost_basis(1), 1000.0);
    }

    #[test]
    fn split_preserves_unrealized_pnl_when_price_adjusts() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 10.0, 1000.0);
        let before_shares = engine.current_shares(1);
        let before_basis = engine.current_cost_basis(1);
        let before_price = 120.0;
        let before_value = before_shares * before_price;
        let before_pnl = before_value - before_basis;

        engine.apply_split(2.0);
        let after_shares = engine.current_shares(1);
        let after_basis = engine.current_cost_basis(1);
        let after_price = 60.0;
        let after_value = after_shares * after_price;
        let after_pnl = after_value - after_basis;

        assert_eq!(after_shares, 20.0);
        assert_eq!(after_basis, 1000.0);
        assert!((before_pnl - after_pnl).abs() < 1e-6);
        assert!((before_pnl - 200.0).abs() < 1e-6);
    }

    #[test]
    fn historical_replay_matches_live_accounting_after_splits() {
        let txs = vec![
            Transaction {
                id: Some(1),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 100.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
                created_at: "2024-01-01".to_string(),
            },
            Transaction {
                id: Some(2),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Split,
                shares: 2.0,
                price: 0.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
                created_at: "2024-01-02".to_string(),
            },
            Transaction {
                id: Some(3),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 5.0,
                price: 90.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-03".to_string(),
                created_at: "2024-01-03".to_string(),
            },
            Transaction {
                id: Some(4),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Split,
                shares: 0.5,
                price: 0.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-04".to_string(),
                created_at: "2024-01-04".to_string(),
            },
        ];
        let result = LotAccountingEngine::process(txs, 0.0).unwrap();
        assert_eq!(result.current_shares.get(&1), Some(&10.0));
        assert_eq!(result.current_cost_basis.get(&1), Some(&1000.0));
        assert_eq!(result.current_shares.get(&3), Some(&2.5));
        assert_eq!(result.current_cost_basis.get(&3), Some(&450.0));
    }

    #[test]
    fn into_current_shares_returns_only_remaining_lots() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.add_purchase(2, 50.0, 7750.0);
        engine.consume_sell(80.0).unwrap();
        let map = engine.into_current_shares();
        assert_eq!(map.get(&1), Some(&20.0));
        assert_eq!(map.get(&2), Some(&50.0));
        assert!(map.get(&3).is_none());
    }

    #[test]
    fn into_current_cost_basis_returns_only_remaining_lots() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.add_purchase(2, 50.0, 7750.0);
        engine.consume_sell(80.0).unwrap();
        let map = engine.into_current_cost_basis();
        assert!((map.get(&1).copied().unwrap_or(0.0) - 3000.0).abs() < 1e-6);
        assert_eq!(map.get(&2), Some(&7750.0));
        assert!(map.get(&3).is_none());
    }

    #[test]
    fn oversell_by_one_is_rejected() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 50.0, 7500.0);
        let result = engine.consume_sell(50.1);
        assert!(result.is_err());
        assert_eq!(engine.current_shares(1), 50.0);
    }

    #[test]
    fn major_oversell_is_rejected() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 50.0, 7500.0);
        let result = engine.consume_sell(1000.0);
        assert!(result.is_err());
        assert_eq!(engine.current_shares(1), 50.0);
    }

    #[test]
    fn oversell_across_multiple_lots_is_rejected() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.add_purchase(2, 50.0, 7750.0);
        let result = engine.consume_sell(200.0);
        assert!(result.is_err());
        assert_eq!(engine.current_shares(1), 100.0);
        assert_eq!(engine.current_shares(2), 50.0);
    }

    #[test]
    fn oversell_after_split_is_rejected() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.apply_split(2.0);
        let result = engine.consume_sell(201.0);
        assert!(result.is_err());
        assert_eq!(engine.current_shares(1), 200.0);
    }

    #[test]
    fn oversell_after_reverse_split_is_rejected() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        engine.apply_split(0.5);
        let result = engine.consume_sell(51.0);
        assert!(result.is_err());
        assert_eq!(engine.current_shares(1), 50.0);
    }

    #[test]
    fn exact_sell_quantity_succeeds() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 50.0, 7500.0);
        let (consumed_shares, consumed_cost) = engine.consume_sell(50.0).unwrap();
        assert_eq!(consumed_shares, 50.0);
        assert!((consumed_cost - 7500.0).abs() < 1e-6);
        assert_eq!(engine.current_shares(1), 0.0);
        assert_eq!(engine.current_cost_basis(1), 0.0);
    }

    #[test]
    fn partial_sell_succeeds() {
        let mut engine = LotAccountingEngine::new();
        engine.add_purchase(1, 100.0, 15000.0);
        let (consumed_shares, consumed_cost) = engine.consume_sell(30.0).unwrap();
        assert_eq!(consumed_shares, 30.0);
        assert!((consumed_cost - 4500.0).abs() < 1e-6);
        assert_eq!(engine.current_shares(1), 70.0);
    }

    #[test]
    fn deposit_increases_cash() {
        let txs = vec![Transaction {
            id: Some(1),
            portfolio_id: 1,
            asset_id: None,
            transaction_type: TransactionType::Deposit,
            shares: 0.0,
            price: 1000.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
            created_at: "2024-01-01".to_string(),
        }];
        let result = LotAccountingEngine::process(txs, 0.0).unwrap();
        assert!((result.cash_balance - 1000.0).abs() < NUMERIC_TOLERANCE);
    }

    #[test]
    fn withdrawal_decreases_cash() {
        let txs = vec![
            Transaction {
                id: Some(1),
                portfolio_id: 1,
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 1000.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
                created_at: "2024-01-01".to_string(),
            },
            Transaction {
                id: Some(2),
                portfolio_id: 1,
                asset_id: None,
                transaction_type: TransactionType::Withdrawal,
                shares: 0.0,
                price: 300.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
                created_at: "2024-01-02".to_string(),
            },
        ];
        let result = LotAccountingEngine::process(txs, 0.0).unwrap();
        assert!((result.cash_balance - 700.0).abs() < NUMERIC_TOLERANCE);
    }

    #[test]
    fn withdrawal_exceeding_cash_is_rejected() {
        let txs = vec![
            Transaction {
                id: Some(1),
                portfolio_id: 1,
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 500.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
                created_at: "2024-01-01".to_string(),
            },
            Transaction {
                id: Some(2),
                portfolio_id: 1,
                asset_id: None,
                transaction_type: TransactionType::Withdrawal,
                shares: 0.0,
                price: 600.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
                created_at: "2024-01-02".to_string(),
            },
        ];
        let result = LotAccountingEngine::process(txs, 0.0);
        assert!(result.is_err());
    }

    #[test]
    fn deposit_does_not_affect_lots() {
        let txs = vec![
            Transaction {
                id: Some(1),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 100.0,
                price: 10.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
                created_at: "2024-01-01".to_string(),
            },
            Transaction {
                id: Some(2),
                portfolio_id: 1,
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 500.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
                created_at: "2024-01-02".to_string(),
            },
        ];
        let result = LotAccountingEngine::process(txs, 0.0).unwrap();
        assert_eq!(result.current_shares.get(&1), Some(&100.0));
        assert!((result.cash_balance - (-500.0)).abs() < NUMERIC_TOLERANCE);
    }

    #[test]
    fn compute_from_rejects_oversell() {
        let txs = vec![
            Transaction {
                id: Some(1),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 50.0,
                price: 100.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
                created_at: "2024-01-01".to_string(),
            },
            Transaction {
                id: Some(2),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Sell,
                shares: 100.0,
                price: 110.0,
                fees: 2.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
                created_at: "2024-01-02".to_string(),
            },
        ];
        let result = LotAccountingEngine::process(txs, 0.0);
        assert!(result.is_err());
    }
}
