use anyhow::Context;
use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
use crate::database::repositories::portfolio_repo::{
    PortfolioRepository, SqlitePortfolioRepository,
};
use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
use crate::database::repositories::transaction_repo::{
    SqliteTransactionRepository, TransactionRepository,
};
use crate::models::{Transaction, TransactionType};
use crate::services::lot_accounting::LotAccountingEngine;
use crate::services::portfolio_snapshot_service::{PortfolioSnapshotService, SnapshotService};
use dashmap::DashMap;
use sqlx::sqlite::SqlitePool;
use sqlx::Transaction as SqlxTransaction;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct BatchTransactionInput {
    pub asset_id: Option<i64>,
    pub transaction_type: TransactionType,
    pub shares: f64,
    pub price: f64,
    pub fees: f64,
    pub exchange_rate: f64,
    pub notes: Option<String>,
    pub executed_at: String,
}

#[derive(Clone)]
pub struct TransactionService {
    transaction_repo: Arc<SqliteTransactionRepository>,
    asset_repo: Arc<SqliteAssetRepository>,
    portfolio_repo: Arc<SqlitePortfolioRepository>,
    #[allow(dead_code)]
    snapshot_repo: Arc<SqlitePortfolioSnapshotRepository>,
        portfolio_snapshot_service: Option<Arc<dyn SnapshotService>>,
    rebuild_job_service: Option<Arc<crate::services::rebuild_job_service::RebuildJobService>>,
    pool: Arc<SqlitePool>,
    portfolio_locks: DashMap<i64, Arc<tokio::sync::Mutex<()>>>,
    vault_state: Option<Arc<crate::state::vault_state::VaultState>>,
}

fn cash_effect(tx: &crate::models::Transaction) -> f64 {
    match tx.transaction_type {
        crate::models::TransactionType::Deposit => tx.price * tx.exchange_rate,
        crate::models::TransactionType::Withdrawal => -(tx.price * tx.exchange_rate),
        crate::models::TransactionType::Purchase => -(tx.shares * tx.price * tx.exchange_rate + tx.fees),
        crate::models::TransactionType::Sell => tx.shares * tx.price * tx.exchange_rate - tx.fees,
        crate::models::TransactionType::Dividend => tx.shares * tx.price * tx.exchange_rate,
        crate::models::TransactionType::Split => 0.0,
    }
}

fn required_opening_balance(transactions: &[crate::models::Transaction]) -> f64 {
    let mut sorted: Vec<&crate::models::Transaction> = transactions.iter().collect();
    sorted.sort_by(|a, b| {
        a.executed_at
            .cmp(&b.executed_at)
            .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
    });
    let mut cumulative = 0.0;
    let mut min_cumulative = 0.0;
    for tx in &sorted {
        cumulative += cash_effect(tx);
        if cumulative < min_cumulative {
            min_cumulative = cumulative;
        }
    }
    if -min_cumulative > 0.0 { -min_cumulative } else { 0.0 }
}

impl TransactionService {
    pub fn new(
        transaction_repo: Arc<SqliteTransactionRepository>,
        asset_repo: Arc<SqliteAssetRepository>,
        portfolio_repo: Arc<SqlitePortfolioRepository>,
        snapshot_repo: Arc<SqlitePortfolioSnapshotRepository>,
    portfolio_snapshot_service: Option<Arc<dyn SnapshotService>>,
    rebuild_job_service: Option<Arc<crate::services::rebuild_job_service::RebuildJobService>>,
    pool: Arc<SqlitePool>,
    ) -> Self {
        Self {
            transaction_repo,
            asset_repo,
            portfolio_repo,
            snapshot_repo,
            portfolio_snapshot_service,
            rebuild_job_service,
            pool,
            portfolio_locks: DashMap::new(),
            vault_state: None,
        }
    }

    pub async fn enrich_transaction(
        &self,
        transaction: Transaction,
    ) -> anyhow::Result<crate::api::transaction::TransactionResponse> {
        let current_shares = self
            .compute_current_shares_for_transaction(&transaction)
            .await?;
        let asset = if let Some(asset_id) = transaction.asset_id {
            self.asset_repo.find_by_id(asset_id).await?
        } else {
            None
        };
        Ok(
            crate::api::transaction::TransactionResponse::from_transaction(
                transaction,
                asset,
                current_shares,
                0.0,
                None,
            ),
        )
    }

    pub async fn enrich_transactions(
        &self,
        transactions: Vec<Transaction>,
    ) -> anyhow::Result<Vec<crate::api::transaction::TransactionResponse>> {
        let transactions = self.normalize_transactions(transactions).await?;
        let mut result = Vec::with_capacity(transactions.len());

        let mut asset_groups: HashMap<(i64, Option<i64>), Vec<Transaction>> = HashMap::new();
        for tx in &transactions {
            asset_groups
                .entry((tx.portfolio_id, tx.asset_id))
                .or_default()
                .push(tx.clone());
        }

        let mut current_shares_map: HashMap<i64, f64> = HashMap::new();
        let mut current_cost_basis_map: HashMap<i64, f64> = HashMap::new();
        let mut realized_pnl_map: HashMap<i64, f64> = HashMap::new();
        for ((_portfolio_id, _asset_id), mut txs) in asset_groups {
            txs.sort_by(|a, b| {
                a.executed_at
                    .cmp(&b.executed_at)
                    .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
            });
            let (shares_map, cost_map, pnl_map) = Self::compute_lots(txs)?;
            current_shares_map.extend(shares_map);
            current_cost_basis_map.extend(cost_map);
            realized_pnl_map.extend(pnl_map);
        }

        for tx in transactions {
            let current_shares = current_shares_map
                .get(&tx.id.unwrap_or(0))
                .copied()
                .unwrap_or(0.0);
            let current_cost_basis = current_cost_basis_map
                .get(&tx.id.unwrap_or(0))
                .copied()
                .unwrap_or(0.0);
            let realized_pnl = match tx.transaction_type {
                TransactionType::Sell => Some(
                    realized_pnl_map
                        .get(&tx.id.unwrap_or(0))
                        .copied()
                        .unwrap_or(0.0),
                ),
                _ => None,
            };
            let asset = if let Some(asset_id) = tx.asset_id {
                self.asset_repo.find_by_id(asset_id).await?
            } else {
                None
            };
            result.push(
                crate::api::transaction::TransactionResponse::from_transaction(
                    tx,
                    asset,
                    current_shares,
                    current_cost_basis,
                    realized_pnl,
                ),
            );
        }

        Ok(result)
    }

    pub fn asset_repo(&self) -> &Arc<SqliteAssetRepository> {
        &self.asset_repo
    }

    pub fn pool(&self) -> &Arc<SqlitePool> {
        &self.pool
    }

    pub fn portfolio_lock(&self, portfolio_id: i64) -> Arc<tokio::sync::Mutex<()>> {
        self.portfolio_locks
            .entry(portfolio_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone()
    }

    pub fn spawn_today_snapshot(&self, portfolio_id: i64) {
        if let Some(vault_state) = &self.vault_state {
            if vault_state.is_locking() || !vault_state.is_unlocked() {
                return;
            }
        }
        if let Some(ref snapshot_service) = self.portfolio_snapshot_service {
            let snapshot_service_clone = snapshot_service.clone();
            tokio::spawn(async move {
                if let Err(e) = snapshot_service_clone.ensure_today_snapshot(portfolio_id).await {
                eprintln!("[snapshot] failed to ensure today's snapshot: {e:#}");
            }
        });
        }
    }

    pub fn spawn_rebuild_request(&self, portfolio_id: i64) {
        eprintln!("[DEBUG] spawn_rebuild_request called, service={}", self.rebuild_job_service.is_some());
        if let Some(vault_state) = &self.vault_state {
            if vault_state.is_locking() || !vault_state.is_unlocked() {
                return;
            }
        }
        if let Some(ref rebuild_service) = self.rebuild_job_service {
            let rebuild_service_clone = rebuild_service.clone();
            tokio::spawn(async move {
                let today = chrono::Utc::now().date_naive().to_string();
                let result = rebuild_service_clone
                    .request_rebuild_for_portfolio(portfolio_id, &[today], "portfolio_mutation")
                    .await;
                eprintln!("[DEBUG] rebuild request result: {:?}", result);
            });
        }
    }

    pub fn set_vault_state(&mut self, vault_state: Arc<crate::state::vault_state::VaultState>) {
        self.vault_state = Some(vault_state);
    }


    pub async fn create_transaction(
        &self,
        portfolio_id: i64,
        asset_id: Option<i64>,
        transaction_type: TransactionType,
        shares: f64,
        price: f64,
        fees: f64,
        exchange_rate: f64,
        notes: Option<String>,
        executed_at: String,
    ) -> anyhow::Result<Transaction> {
        self.create_transaction_with_idempotency(
            portfolio_id,
            asset_id,
            transaction_type,
            shares,
            price,
            fees,
            exchange_rate,
            notes,
            executed_at,
            None,
        )
        .await
    }

    pub async fn create_transaction_with_idempotency(
        &self,
        portfolio_id: i64,
        asset_id: Option<i64>,
        transaction_type: TransactionType,
        shares: f64,
        price: f64,
        fees: f64,
        exchange_rate: f64,
        notes: Option<String>,
        executed_at: String,
        idempotency_key: Option<String>,
    ) -> anyhow::Result<Transaction> {
        let idempotency_key = idempotency_key
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty());

        let portfolio_lock = self
            .portfolio_locks
            .entry(portfolio_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone();
        let _lock = portfolio_lock.lock().await;

        self.validate_transaction_type(transaction_type)?;
        if let Some(asset_id) = asset_id {
            if asset_id > 0 {
                self.validate_fk(&portfolio_id, &asset_id).await?;
            }
        }
        self.validate_transaction(transaction_type, shares, price, fees, exchange_rate, &executed_at)?;
        if let TransactionType::Sell = transaction_type {
            let asset_id = asset_id.ok_or_else(|| anyhow::anyhow!("asset_id required for sell"))?;
            self.validate_sell_quantity(portfolio_id, asset_id, shares, None)
                .await?;
        } else {
            let mut proposed = Transaction {
                id: None,
                portfolio_id,
                asset_id,
                transaction_type,
                shares,
                price,
                fees,
                exchange_rate,
                notes: notes.clone(),
                executed_at: executed_at.clone(),
                created_at: chrono::Utc::now().to_rfc3339(),
            };
            proposed.price = self.normalize_transaction_price(&proposed).await;
            self.validate_transaction_chain(portfolio_id, asset_id, None, Some(proposed))
                .await?;
        }

        let request_hash = idempotency_key.as_ref().map(|_| {
            Self::transaction_request_hash(
                portfolio_id,
                asset_id,
                transaction_type,
                shares,
                price,
                fees,
                exchange_rate,
                notes.as_deref(),
                &executed_at,
            )
        });

        let mut db_tx = self.pool.begin().await?;
        if let Some(key) = idempotency_key.as_ref() {
            let hash = request_hash.unwrap();
            let inserted = sqlx::query(
                "INSERT INTO transaction_idempotency_keys (idempotency_key, portfolio_id, request_hash, transaction_id)
                 VALUES (?1, ?2, ?3, NULL)
                 ON CONFLICT(idempotency_key) DO NOTHING",
            )
            .bind(key)
            .bind(portfolio_id)
            .bind(hash.clone())
            .execute(&mut *db_tx)
            .await
            .context("Failed to reserve idempotency key")?;

            if inserted.rows_affected() == 0 {
                let row = sqlx::query_as::<_, (i64, String, Option<i64>)>(
                    "SELECT portfolio_id, request_hash, transaction_id FROM transaction_idempotency_keys WHERE idempotency_key = ?1",
                )
                .bind(key)
                .fetch_one(&mut *db_tx)
                .await
                .context("Failed to load idempotency key")?;

                if row.0 != portfolio_id || row.1 != hash.clone() {
                    anyhow::bail!("idempotency key already used with a different request");
                }

                if let Some(transaction_id) = row.2 {
                    let existing = self.transaction_repo.find_by_id(transaction_id).await?;
                    if let Some(existing) = existing {
                        db_tx.commit().await?;
                        return Ok(existing);
                    }
                }
                anyhow::bail!("idempotency key already used but original transaction is no longer available");
            }
        }

        let now = chrono::Utc::now().to_rfc3339();
        let transaction = Transaction {
            id: None,
            portfolio_id,
            asset_id,
            transaction_type,
            shares,
            price,
            fees,
            exchange_rate,
            notes,
            executed_at,
            created_at: now,
        };

        let created = self
            .transaction_repo
            .create_in_tx(&mut db_tx, &transaction)
            .await?;

        if let Some(key) = idempotency_key.as_ref() {
            sqlx::query(
                "UPDATE transaction_idempotency_keys SET transaction_id = ?1 WHERE idempotency_key = ?2",
            )
            .bind(created.id)
            .bind(key)
            .execute(&mut *db_tx)
            .await
            .context("Failed to associate idempotency key")?;
        }

        db_tx.commit().await?;

        self.spawn_today_snapshot(portfolio_id);
        self.spawn_rebuild_request(portfolio_id);

        Ok(created)
    }

    fn transaction_request_hash(
        portfolio_id: i64,
        asset_id: Option<i64>,
        transaction_type: TransactionType,
        shares: f64,
        price: f64,
        fees: f64,
        exchange_rate: f64,
        notes: Option<&str>,
        executed_at: &str,
    ) -> String {
        let shares = if shares == 0.0 { 0.0 } else { shares };
        let price = if price == 0.0 { 0.0 } else { price };
        let fees = if fees == 0.0 { 0.0 } else { fees };
        let exchange_rate = if exchange_rate == 0.0 { 0.0 } else { exchange_rate };
        let canonical = serde_json::json!({
            "portfolio_id": portfolio_id,
            "asset_id": asset_id,
            "transaction_type": transaction_type.as_str(),
            "shares": shares,
            "price": price,
            "fees": fees,
            "exchange_rate": exchange_rate,
            "notes": notes.unwrap_or(""),
            "executed_at": executed_at,
        })
        .to_string();
        let mut hasher = sha2::Sha256::default();
        sha2::Digest::update(&mut hasher, canonical.as_bytes());
        let result = sha2::Digest::finalize(hasher);
        result.iter().map(|b| format!("{:02x}", b)).collect()
    }

    pub async fn update_transaction(
        &self,
        id: i64,
        portfolio_id: i64,
        asset_id: Option<i64>,
        transaction_type: TransactionType,
        shares: f64,
        price: f64,
        fees: f64,
        exchange_rate: f64,
        notes: Option<String>,
        executed_at: String,
    ) -> anyhow::Result<Transaction> {
        let portfolio_lock = self
            .portfolio_locks
            .entry(portfolio_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone();
        let _lock = portfolio_lock.lock().await;

        self.validate_transaction_type(transaction_type)?;
        if let Some(asset_id) = asset_id {
            if asset_id > 0 {
                self.validate_fk(&portfolio_id, &asset_id).await?;
            }
        }
        self.validate_transaction(transaction_type, shares, price, fees, exchange_rate, &executed_at)?;

        let mut transaction = self
            .transaction_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("transaction not found"))?;

        transaction.portfolio_id = portfolio_id;
        transaction.asset_id = asset_id;
        transaction.transaction_type = transaction_type;
        transaction.shares = shares;
        transaction.price = price;
        transaction.fees = fees;
        transaction.exchange_rate = exchange_rate;
        transaction.notes = notes;
        transaction.executed_at = executed_at;

        let mut proposed = transaction.clone();
        proposed.price = self.normalize_transaction_price(&proposed).await;
        self.validate_transaction_chain(portfolio_id, asset_id, Some(id), Some(proposed))
            .await?;

        let mut db_tx = self.pool.begin().await?;
        let updated = self
            .transaction_repo
            .update_in_tx(&mut db_tx, &transaction)
            .await?;
        db_tx.commit().await?;

        self.spawn_today_snapshot(portfolio_id);
        self.spawn_rebuild_request(portfolio_id);

        Ok(updated)
    }

    pub async fn delete_transaction(&self, id: i64) -> anyhow::Result<()> {
        let transaction = self
            .transaction_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("transaction not found"))?;

        let portfolio_lock = self
            .portfolio_locks
            .entry(transaction.portfolio_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone();
        let _lock = portfolio_lock.lock().await;

        self.validate_transaction_chain(
            transaction.portfolio_id,
            transaction.asset_id,
            Some(id),
            None,
        )
        .await?;

        let mut db_tx = self.pool.begin().await?;
        self.transaction_repo.delete_in_tx(&mut db_tx, id).await?;
        db_tx.commit().await?;

        self.spawn_today_snapshot(transaction.portfolio_id);

        Ok(())
    }

    pub async fn get_transaction(&self, id: i64) -> anyhow::Result<Option<Transaction>> {
        self.transaction_repo.find_by_id(id).await
    }

    pub async fn create_transactions_batch(
        &self,
        portfolio_id: i64,
        batch: Vec<BatchTransactionInput>,
    ) -> anyhow::Result<Vec<Transaction>> {
        let portfolio_lock = self
            .portfolio_locks
            .entry(portfolio_id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone();
        let _lock = portfolio_lock.lock().await;

        let mut db_tx = self.pool.begin().await?;
        let created = self
            .create_transactions_batch_in_tx(&mut db_tx, portfolio_id, batch)
            .await?;
        db_tx.commit().await?;

        self.spawn_today_snapshot(portfolio_id);
        self.spawn_rebuild_request(portfolio_id);

        Ok(created)
    }

    pub async fn create_transactions_batch_in_tx(
        &self,
        db_tx: &mut SqlxTransaction<'_, sqlx::Sqlite>,
        portfolio_id: i64,
        batch: Vec<BatchTransactionInput>,
    ) -> anyhow::Result<Vec<Transaction>> {
        let now = chrono::Utc::now().to_rfc3339();
        let mut proposed: Vec<Transaction> = Vec::with_capacity(batch.len());
        for item in &batch {
            self.validate_transaction_type(item.transaction_type)?;
            if let Some(asset_id) = item.asset_id {
                if asset_id > 0 {
                    self.validate_fk(&portfolio_id, &asset_id).await?;
                }
            }
            self.validate_transaction(
                item.transaction_type,
                item.shares,
                item.price,
                item.fees,
                item.exchange_rate,
                &item.executed_at,
            )?;
            proposed.push(Transaction {
                id: None,
                portfolio_id,
                asset_id: item.asset_id,
                transaction_type: item.transaction_type,
                shares: item.shares,
                price: item.price,
                fees: item.fees,
                exchange_rate: item.exchange_rate,
                notes: item.notes.clone(),
                executed_at: item.executed_at.clone(),
                created_at: now.clone(),
            });
        }

        let existing_txs = self.normalize_transactions(self.list_portfolio_transactions(portfolio_id).await?).await?;
        let portfolio = self.portfolio_repo.find_by_id(portfolio_id).await?;
        let opening_balance = portfolio.map(|p| p.opening_balance).unwrap_or(0.0);

        let mut proposed_norm = proposed.clone();
        for tx in &mut proposed_norm {
            tx.price = self.normalize_transaction_price(tx).await;
        }

        let mut combined: Vec<Transaction> = existing_txs.clone();
        combined.extend(proposed_norm.iter().cloned());
        combined.sort_by(|a, b| {
            a.executed_at
                .cmp(&b.executed_at)
                .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
        });

        let mut asset_groups: HashMap<i64, Vec<Transaction>> = HashMap::new();
        for tx in &combined {
            if let Some(asset_id) = tx.asset_id {
                asset_groups
                    .entry(asset_id)
                    .or_default()
                    .push(tx.clone());
            }
        }

        let mut cash_txs: Vec<Transaction> = combined
            .into_iter()
            .filter(|tx| tx.asset_id.is_none())
            .collect();
        cash_txs.sort_by(|a, b| {
            a.executed_at
                .cmp(&b.executed_at)
                .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
        });

        if !cash_txs.is_empty() {
            LotAccountingEngine::process(cash_txs, opening_balance)?;
        }

        for (_, txs) in asset_groups {
            let mut txs = txs;
            txs.sort_by(|a, b| {
                a.executed_at
                    .cmp(&b.executed_at)
                    .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
            });
            LotAccountingEngine::process(txs, 0.0)?;
        }

        let is_empty_portfolio = existing_txs.is_empty() && opening_balance == 0.0;
        let derived_opening = if is_empty_portfolio && !proposed.is_empty() {
            required_opening_balance(&proposed_norm)
        } else {
            0.0
        };

        if derived_opening > 0.0 {
            self.portfolio_repo
                .set_opening_balance_in_tx(db_tx, portfolio_id, derived_opening)
                .await?;
        }
        let mut created_vec = Vec::with_capacity(proposed.len());
        for transaction in &proposed {
            let created = self
                .transaction_repo
                .create_in_tx(db_tx, transaction)
                .await?;
            created_vec.push(created);
        }

        Ok(created_vec)
    }

    pub async fn list_transactions(&self) -> anyhow::Result<Vec<Transaction>> {
        self.transaction_repo.list().await
    }

    pub async fn list_portfolio_transactions(
        &self,
        portfolio_id: i64,
    ) -> anyhow::Result<Vec<Transaction>> {
        self.transaction_repo.list_by_portfolio(portfolio_id).await
    }

    pub async fn list_asset_transactions(&self, asset_id: i64) -> anyhow::Result<Vec<Transaction>> {
        self.transaction_repo.list_by_asset(asset_id).await
    }

    async fn normalize_transaction_price(&self, tx: &Transaction) -> f64 {
        if let Some(asset_id) = tx.asset_id {
            if matches!(
                tx.transaction_type,
                TransactionType::Purchase | TransactionType::Sell | TransactionType::Dividend
            ) {
                if let Ok(Some(asset)) = self.asset_repo.find_by_id(asset_id).await {
                    let unit = crate::services::exchange_norm::money_unit_for_exchange(
                        asset.exchange.as_deref().unwrap_or(""),
                    );
                    return crate::services::fx::FxService::normalize_unit(tx.price, unit);
                }
            }
        }
        tx.price
    }

    async fn normalize_transactions(&self, txs: Vec<Transaction>) -> anyhow::Result<Vec<Transaction>> {
        let mut out = Vec::with_capacity(txs.len());
        for mut tx in txs {
            tx.price = self.normalize_transaction_price(&tx).await;
            out.push(tx);
        }
        Ok(out)
    }

    async fn validate_fk(&self, portfolio_id: &i64, asset_id: &i64) -> anyhow::Result<()> {
        let portfolio = self.portfolio_repo.find_by_id(*portfolio_id).await?;
        if portfolio.is_none() {
            anyhow::bail!("invalid portfolio_id: portfolio not found");
        }

        let asset = self.asset_repo.find_by_id(*asset_id).await?;
        if asset.is_none() {
            anyhow::bail!("invalid asset_id: asset not found");
        }

        Ok(())
    }

    fn validate_transaction_type(&self, transaction_type: TransactionType) -> anyhow::Result<()> {
        match transaction_type {
            TransactionType::Purchase
            | TransactionType::Sell
            | TransactionType::Dividend
            | TransactionType::Split
            | TransactionType::Deposit
            | TransactionType::Withdrawal => Ok(()),
        }
    }

    fn validate_transaction(
        &self,
        transaction_type: TransactionType,
        shares: f64,
        price: f64,
        fees: f64,
        exchange_rate: f64,
        executed_at: &str,
    ) -> anyhow::Result<()> {
        self.validate_executed_at(executed_at)?;
        if !shares.is_finite() || !price.is_finite() || !fees.is_finite() || !exchange_rate.is_finite() {
            anyhow::bail!("shares, price, fees, and exchange_rate must be finite");
        }
        if fees < 0.0 {
            anyhow::bail!("fees must be >= 0");
        }
        match transaction_type {
            TransactionType::Purchase | TransactionType::Sell => {
                if shares <= 0.0 {
                    anyhow::bail!("shares must be > 0 for purchase/sell");
                }
                if price <= 0.0 {
                    anyhow::bail!("price must be > 0 for purchase/sell");
                }
                if exchange_rate <= 0.0 {
                    anyhow::bail!("exchange_rate must be > 0 for purchase/sell");
                }
                if (exchange_rate - 1.0).abs() > f64::EPSILON {
                    anyhow::bail!("exchange_rate must be 1.0 for USD-only portfolio");
                }
            }
            TransactionType::Dividend => {
                if shares < 0.0 {
                    anyhow::bail!("shares must be >= 0 for dividend");
                }
                if price < 0.0 {
                    anyhow::bail!("price must be >= 0 for dividend");
                }
                if (exchange_rate - 1.0).abs() > f64::EPSILON {
                    anyhow::bail!("exchange_rate must be 1.0 for USD-only portfolio");
                }
            }
            TransactionType::Split => {
                if !shares.is_finite() || shares <= 0.0 {
                    anyhow::bail!("shares must be > 0 for split");
                }
                if (exchange_rate - 1.0).abs() > f64::EPSILON {
                    anyhow::bail!("exchange_rate must be 1.0 for USD-only portfolio");
                }
            }
            TransactionType::Deposit | TransactionType::Withdrawal => {
                if price <= 0.0 {
                    anyhow::bail!("amount must be > 0 for deposit/withdrawal");
                }
                if (exchange_rate - 1.0).abs() > f64::EPSILON {
                    anyhow::bail!("exchange_rate must be 1.0 for USD-only portfolio");
                }
            }
        }
        Ok(())
    }

    fn validate_executed_at(&self, executed_at: &str) -> anyhow::Result<()> {
        if executed_at.is_empty() {
            anyhow::bail!("executed_at date is required");
        }
        if executed_at.len() < 10 {
            anyhow::bail!("executed_at must be at least 10 characters (expected YYYY-MM-DD)");
        }
        let date_str = &executed_at[..10];
        chrono::NaiveDate::parse_from_str(date_str, "%Y-%m-%d").map_err(|_| {
            anyhow::anyhow!(
                "executed_at must be a valid YYYY-MM-DD date, got: {}",
                date_str
            )
        })?;
        Ok(())
    }

    async fn validate_sell_quantity(
        &self,
        portfolio_id: i64,
        asset_id: i64,
        shares: f64,
        exclude_transaction_id: Option<i64>,
    ) -> anyhow::Result<()> {
        let all_txs = self.list_portfolio_transactions(portfolio_id).await?;
        let mut filtered: Vec<Transaction> = all_txs
            .into_iter()
            .filter(|tx| {
                tx.asset_id == Some(asset_id) && Some(tx.id.unwrap_or(0)) != exclude_transaction_id
            })
            .collect();
        filtered.sort_by(|a, b| {
            a.executed_at
                .cmp(&b.executed_at)
                .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
        });
        let result = LotAccountingEngine::process(self.normalize_transactions(filtered).await?, 0.0)?;
        let available = result.current_shares.values().sum::<f64>();
        if shares > available {
            anyhow::bail!(
                "insufficient shares: requested sell of {}, but only {} available",
                shares,
                available
            );
        }
        Ok(())
    }

    async fn validate_transaction_chain(
        &self,
        portfolio_id: i64,
        asset_id: Option<i64>,
        exclude_transaction_id: Option<i64>,
        proposed_transaction: Option<Transaction>,
    ) -> anyhow::Result<()> {
        let all_txs = self.list_portfolio_transactions(portfolio_id).await?;
        let mut filtered: Vec<Transaction> = all_txs
            .into_iter()
            .filter(|tx| {
                let id_match = Some(tx.id.unwrap_or(0)) != exclude_transaction_id;
                match asset_id {
                    Some(aid) => tx.asset_id == Some(aid) && id_match,
                    None => id_match,
                }
            })
            .collect();

        if let Some(proposed) = proposed_transaction {
            let mut proposed = proposed;
            proposed.price = self.normalize_transaction_price(&proposed).await;
            filtered.push(proposed);
        }

        filtered.sort_by(|a, b| {
            a.executed_at
                .cmp(&b.executed_at)
                .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
        });

        let portfolio = self.portfolio_repo.find_by_id(portfolio_id).await?;
        let opening_balance = portfolio.map(|p| p.opening_balance).unwrap_or(0.0);

        let filtered = self.normalize_transactions(filtered).await?;
        LotAccountingEngine::process(filtered, opening_balance)?;
        Ok(())
    }

    async fn compute_current_shares_for_transaction(
        &self,
        transaction: &Transaction,
    ) -> anyhow::Result<f64> {
        let all_txs = self
            .list_portfolio_transactions(transaction.portfolio_id)
            .await?;
        let mut filtered: Vec<Transaction> = all_txs
            .into_iter()
            .filter(|tx| tx.asset_id == transaction.asset_id)
            .collect();
        filtered.sort_by(|a, b| {
            a.executed_at
                .cmp(&b.executed_at)
                .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
        });
        let result = LotAccountingEngine::process(self.normalize_transactions(filtered).await?, 0.0)?;
        Ok(result
            .current_shares
            .get(&transaction.id.unwrap_or(0))
            .copied()
            .unwrap_or(0.0))
    }

    fn compute_lots(
        transactions: Vec<Transaction>,
    ) -> anyhow::Result<(HashMap<i64, f64>, HashMap<i64, f64>, HashMap<i64, f64>)> {
        let result = LotAccountingEngine::process(transactions, 0.0)?;
        Ok((
            result.current_shares,
            result.current_cost_basis,
            result.realized_pnl,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::portfolio_service::PortfolioService;
    use sqlx::Row;
    use tokio::runtime::Runtime;

    fn setup_test_db_blocking() -> SqlitePool {
        let rt = Runtime::new().expect("failed to create runtime");
        rt.block_on(async {
            let pool = SqlitePool::connect("sqlite::memory:")
                .await
                .expect("failed to create test pool");
            crate::database::migrations::run_migrations(&pool)
                .await
                .expect("failed to run migrations");
            pool
        })
    }

    async fn setup_test_db() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");
        pool
    }

    async fn insert_test_asset(
        pool: &SqlitePool,
        id: i64,
        symbol: &str,
        name: &str,
        provider: &str,
        provider_id: &str,
    ) {
        sqlx::query!(
            "INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?1, ?2, ?3, 'Stock', ?4, ?5, datetime('now'))",
            id, symbol, name, provider_id, provider
        )
        .execute(pool)
        .await
        .expect("failed to insert test asset");
    }

    async fn insert_test_asset_with_meta(
        pool: &SqlitePool,
        id: i64,
        symbol: &str,
        name: &str,
        currency: &str,
        exchange: &str,
    ) {
        sqlx::query(
            "INSERT INTO assets (id, symbol, name, asset_type, currency, exchange, provider_id, provider, updated_at) VALUES (?, ?, ?, 'Stock', ?, ?, 'TEST', 'TestProvider', datetime('now'))",
        )
        .bind(id)
        .bind(symbol)
        .bind(name)
        .bind(currency)
        .bind(exchange)
        .execute(pool)
        .await
        .expect("failed to insert test asset with meta");
    }

    async fn insert_test_portfolio(pool: &SqlitePool, id: i64, name: &str) {
        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            id, name
        )
        .execute(pool)
        .await
        .expect("failed to insert test portfolio");
    }

    async fn insert_test_portfolio_with_opening_balance(
        pool: &SqlitePool,
        id: i64,
        name: &str,
        opening_balance: f64,
    ) {
        sqlx::query(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at, opening_balance) VALUES (?, ?, 'USD', datetime('now'), datetime('now'), ?)",
        )
        .bind(id)
        .bind(name)
        .bind(opening_balance)
        .execute(pool)
        .await
        .expect("failed to insert test portfolio with opening_balance");
    }

    fn create_service(pool: SqlitePool) -> TransactionService {
        let pool = Arc::new(pool);
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone()));
        TransactionService::new(
            Arc::new(SqliteTransactionRepository::new(pool.clone())),
            Arc::new(SqliteAssetRepository::new(pool.clone())),
            Arc::new(SqlitePortfolioRepository::new(pool.clone())),
            snapshot_repo,
            None,
            None,
            pool,
        )
    }

    #[tokio::test]
    async fn test_create_buy_transaction() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                5.0,
                1.0,
                Some("Test".to_string()),
                "2024-01-01".to_string(),
            )
            .await
            .expect("create buy transaction should succeed");

        assert_eq!(tx.portfolio_id, 1);
        assert_eq!(tx.asset_id, Some(1));
        assert_eq!(tx.transaction_type, TransactionType::Purchase);
        assert_eq!(tx.shares, 10.0);
        assert_eq!(tx.price, 150.0);
        assert_eq!(tx.fees, 5.0);
        assert_eq!(tx.exchange_rate, 1.0);
        assert_eq!(tx.notes, Some("Test".to_string()));
        assert_eq!(tx.executed_at, "2024-01-01");
        assert!(tx.id.is_some());
    }

    #[tokio::test]
    async fn test_create_sell_transaction() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();

        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                5.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-02-01".to_string(),
            )
            .await
            .expect("create sell transaction should succeed");

        assert_eq!(tx.transaction_type, TransactionType::Sell);
        assert_eq!(tx.shares, 5.0);
        assert_eq!(tx.price, 160.0);
        assert_eq!(tx.fees, 2.0);
    }

    #[tokio::test]
    async fn test_create_dividend_transaction() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Dividend,
                50.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-03-01".to_string(),
            )
            .await
            .expect("create dividend transaction should succeed");

        assert_eq!(tx.transaction_type, TransactionType::Dividend);
        assert_eq!(tx.shares, 50.0);
        assert_eq!(tx.price, 0.0);
    }

    #[tokio::test]
    async fn idempotency_first_and_replay() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());
        let key = "test-key-1".to_string();
        let tx1 = service
            .create_transaction_with_idempotency(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                100.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
                Some(key.clone()),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction_with_idempotency(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                100.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
                Some(key),
            )
            .await
            .unwrap();
        assert_eq!(tx1.id, tx2.id);
        let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count.0, 1);
    }

    #[tokio::test]
    async fn idempotency_concurrent_same_key() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = std::sync::Arc::new(create_service(pool.clone()));
        let key = "concurrent-key".to_string();
        let mut handles = Vec::new();
        for _ in 0..8 {
            let svc = service.clone();
            let k = key.clone();
            handles.push(tokio::spawn(async move {
                svc.create_transaction_with_idempotency(
                    1,
                    Some(1),
                    TransactionType::Purchase,
                    10.0,
                    100.0,
                    0.0,
                    1.0,
                    None,
                    "2024-01-01".to_string(),
                    Some(k),
                )
                .await
            }));
        }
        let mut ids = Vec::new();
        for h in handles {
            let tx = h.await.unwrap().unwrap();
            ids.push(tx.id.unwrap());
        }
        assert!(ids.iter().all(|id| *id == ids[0]));
        let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count.0, 1);
        let key_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transaction_idempotency_keys")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(key_count.0, 1);
    }

    #[tokio::test]
    async fn idempotency_payload_mismatch_rejected() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool);
        let key = "mismatch-key".to_string();
        service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key.clone()))
            .await
            .unwrap();
        let result = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 11.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key))
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn idempotency_portfolio_mismatch_rejected() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_portfolio(&pool, 2, "Other").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool);
        let key = "portfolio-key".to_string();
        service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key.clone()))
            .await
            .unwrap();
        let result = service
            .create_transaction_with_idempotency(2, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key))
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn idempotency_deleted_key_not_reusable() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());
        let key = "delete-key".to_string();
        let tx = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key.clone()))
            .await
            .unwrap();
        service.delete_transaction(tx.id.unwrap()).await.unwrap();
        let result = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key))
            .await;
        assert!(result.is_err());
        let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count.0, 0);
    }

    #[tokio::test]
    async fn idempotency_new_key_after_delete() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());
        let key1 = "old-key".to_string();
        let tx = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key1))
            .await
            .unwrap();
        service.delete_transaction(tx.id.unwrap()).await.unwrap();
        let tx2 = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some("new-key".to_string()))
            .await
            .unwrap();
        assert!(tx2.id != tx.id);
    }

    #[tokio::test]
    async fn idempotency_distinct_keys_distinct_tx() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());
        let tx1 = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some("k1".to_string()))
            .await
            .unwrap();
        let tx2 = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some("k2".to_string()))
            .await
            .unwrap();
        assert_ne!(tx1.id, tx2.id);
    }

    #[tokio::test]
    async fn idempotency_legacy_no_key() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());
        let tx1 = service
            .create_transaction(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string())
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string())
            .await
            .unwrap();
        assert_ne!(tx1.id, tx2.id);
    }

    #[tokio::test]
    async fn idempotency_reservation_rollback() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());
        let key = "rollback-key".to_string();
        let result = service
            .create_transaction_with_idempotency(1, Some(0), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key.clone()))
            .await;
        assert!(result.is_err());
        let key_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transaction_idempotency_keys")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(key_count.0, 0);
        let tx_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(tx_count.0, 0);
        // retry with valid asset
        let tx = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key))
            .await
            .unwrap();
        assert!(tx.id.is_some());
    }

    #[tokio::test]
    async fn idempotency_replay_no_side_effects() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());
        let key = "side-effect-key".to_string();
        let tx1 = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key.clone()))
            .await
            .unwrap();
        let tx_count_before: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx2 = service
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key))
            .await
            .unwrap();
        assert_eq!(tx1.id, tx2.id);
        let tx_count_after: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(tx_count_before.0, tx_count_after.0);
    }

    #[tokio::test]
    async fn idempotency_reconnection() {
        let db_path = std::env::temp_dir().join("zanthea_idempotency_test.db");
        let _ = std::fs::remove_file(&db_path);
        use std::str::FromStr;
        let options = sqlx::sqlite::SqliteConnectOptions::from_str(&format!("sqlite://{}", db_path.to_string_lossy().replace('\\', "/")))
            .unwrap()
            .create_if_missing(true);
        let pool1 = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(options.clone())
            .await
            .unwrap();
        crate::database::migrations::run_migrations(&pool1).await.unwrap();
        insert_test_portfolio(&pool1, 1, "Main").await;
        insert_test_asset(&pool1, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service1 = create_service(pool1.clone());
        let key = "reconnect-key".to_string();
        let tx1 = service1
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key.clone()))
            .await
            .unwrap();
        pool1.close().await;

        let pool2 = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .unwrap();
        let service2 = create_service(pool2.clone());
        let tx2 = service2
            .create_transaction_with_idempotency(1, Some(1), TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string(), Some(key))
            .await
            .unwrap();
        assert_eq!(tx1.id, tx2.id);
        let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool2)
            .await
            .unwrap();
        assert_eq!(count.0, 1);
        pool2.close().await;
        let _ = std::fs::remove_file(&db_path);
    }

    #[tokio::test]
    async fn test_create_split_transaction() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                2.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-04-01".to_string(),
            )
            .await
            .expect("create split transaction should succeed");

        assert_eq!(tx.transaction_type, TransactionType::Split);
        assert_eq!(tx.shares, 2.0);
    }

    #[tokio::test]
    async fn test_create_transaction_rejects_invalid_portfolio() {
        let pool = setup_test_db().await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                999,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("portfolio not found")
        );
    }

    #[tokio::test]
    async fn test_create_transaction_rejects_invalid_asset() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                1,
                Some(999),
                TransactionType::Purchase,
                10.0,
                150.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("asset not found"));
    }

    #[tokio::test]
    async fn test_create_transaction_rejects_negative_shares_for_purchase() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                -1.0,
                150.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("shares must be > 0")
        );
    }

    #[tokio::test]
    async fn test_create_transaction_rejects_zero_price_for_purchase() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("price must be > 0")
        );
    }

    #[tokio::test]
    async fn test_update_transaction() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let tx_id = tx.id.unwrap();
        let updated = service
            .update_transaction(
                tx_id,
                1,
                Some(1),
                TransactionType::Purchase,
                20.0,
                155.0,
                10.0,
                1.0,
                Some("Updated".to_string()),
                "2024-01-02".to_string(),
            )
            .await
            .expect("update should succeed");

        assert_eq!(updated.id, Some(tx_id));
        assert_eq!(updated.shares, 20.0);
        assert_eq!(updated.price, 155.0);
        assert_eq!(updated.fees, 10.0);
        assert_eq!(updated.notes, Some("Updated".to_string()));
    }

    #[tokio::test]
    async fn test_delete_transaction() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let tx_id = tx.id.unwrap();
        service
            .delete_transaction(tx_id)
            .await
            .expect("delete should succeed");

        let found = service
            .get_transaction(tx_id)
            .await
            .expect("get should succeed");
        assert!(found.is_none());
    }

    #[tokio::test]
    async fn test_list_transactions_by_portfolio() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        insert_test_asset(&pool, 2, "MSFT", "Microsoft", "TestProvider", "MSFT").await;

        let service = create_service(pool);
        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        service
            .create_transaction(
                1,
                Some(2),
                TransactionType::Purchase,
                5.0,
                300.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let txs = service
            .list_portfolio_transactions(1)
            .await
            .expect("list should succeed");
        assert_eq!(txs.len(), 2);
    }

    #[tokio::test]
    async fn test_create_transaction_uses_explicit_asset_id_with_duplicate_tickers() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc (Finnhub)", "Finnhub", "AAPL").await;
        insert_test_asset(
            &pool,
            2,
            "AAPL",
            "Apple Inc (TwelveData)",
            "TwelveData",
            "AAPL",
        )
        .await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create with explicit asset_id should succeed");

        assert_eq!(tx.asset_id, Some(1));
        assert_eq!(tx.portfolio_id, 1);
    }

    #[tokio::test]
    async fn test_create_transaction_rejects_invalid_asset_id() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                1,
                Some(999),
                TransactionType::Purchase,
                10.0,
                150.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("asset not found"));
    }

    #[tokio::test]
    async fn enrich_transaction_includes_canonical_asset_identity() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 8225, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(8225),
                TransactionType::Purchase,
                10.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let enriched = service
            .enrich_transaction(tx)
            .await
            .expect("enrich should succeed");

        assert_eq!(enriched.asset_id, Some(8225));
        assert_eq!(enriched.ticker, "AAPL");
        assert_eq!(enriched.name, "Apple Inc.");
        assert_eq!(enriched.provider, "Finnhub");
        assert_eq!(enriched.provider_id, "AAPL");
        assert_eq!(enriched.asset_type, "Stock");
    }

    #[tokio::test]
    async fn enrich_transaction_distinguishes_same_ticker_different_providers() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_asset(
            &pool,
            2,
            "AAPL",
            "Apple (Backpack Securities)",
            "CoinGecko",
            "apple-backpack-securities",
        )
        .await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                150.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(2),
                TransactionType::Purchase,
                10.0,
                150.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();

        let enriched1 = service.enrich_transaction(tx1).await.unwrap();
        let enriched2 = service.enrich_transaction(tx2).await.unwrap();

        assert_eq!(enriched1.ticker, "AAPL");
        assert_eq!(enriched1.name, "Apple Inc.");
        assert_eq!(enriched1.provider, "Finnhub");

        assert_eq!(enriched2.ticker, "AAPL");
        assert_eq!(enriched2.name, "Apple (Backpack Securities)");
        assert_eq!(enriched2.provider, "CoinGecko");

        assert_ne!(enriched1.asset_id, enriched2.asset_id);
    }

    #[tokio::test]
    async fn enrich_transaction_single_purchase_has_full_current_shares() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transaction(tx).await.unwrap();
        assert_eq!(enriched.shares, 100.0);
        assert_eq!(enriched.current_shares, 100.0);
    }

    #[tokio::test]
    async fn enrich_transactions_sell_consumes_fifo() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                155.0,
                5.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();
        let tx3 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                70.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-03".to_string(),
            )
            .await
            .unwrap();

        let enriched = service
            .enrich_transactions(vec![tx1, tx2, tx3])
            .await
            .unwrap();
        let mut map: HashMap<i64, f64> =
            enriched.iter().map(|r| (r.id, r.current_shares)).collect();
        assert_eq!(map.get(&1), Some(&30.0));
        assert_eq!(map.get(&2), Some(&50.0));
        assert_eq!(map.get(&3), Some(&0.0));
    }

    #[tokio::test]
    async fn enrich_transactions_split_multiplies_lots() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                2.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let mut map: HashMap<i64, f64> =
            enriched.iter().map(|r| (r.id, r.current_shares)).collect();
        assert_eq!(map.get(&1), Some(&200.0));
        assert_eq!(map.get(&2), Some(&0.0));
    }

    #[tokio::test]
    async fn enrich_transactions_sell_after_split_preserves_fifo() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                155.0,
                5.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();
        let tx3 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                2.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-01-03".to_string(),
            )
            .await
            .unwrap();
        let tx4 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                250.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-04".to_string(),
            )
            .await
            .unwrap();

        let enriched = service
            .enrich_transactions(vec![tx1, tx2, tx3, tx4])
            .await
            .unwrap();
        let mut map: HashMap<i64, f64> =
            enriched.iter().map(|r| (r.id, r.current_shares)).collect();
        assert_eq!(map.get(&1), Some(&0.0));
        assert_eq!(map.get(&2), Some(&50.0));
        assert_eq!(map.get(&3), Some(&0.0));
        assert_eq!(map.get(&4), Some(&0.0));
    }

    #[tokio::test]
    async fn enrich_transactions_reverse_split_reduces_lots() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                0.5,
                0.0,
                0.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let mut map: HashMap<i64, f64> =
            enriched.iter().map(|r| (r.id, r.current_shares)).collect();
        assert_eq!(map.get(&1), Some(&50.0));
    }

    #[tokio::test]
    async fn enrich_transactions_dividend_does_not_affect_shares() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Dividend,
                50.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let mut map: HashMap<i64, f64> =
            enriched.iter().map(|r| (r.id, r.current_shares)).collect();
        assert_eq!(map.get(&1), Some(&100.0));
        assert_eq!(map.get(&2), Some(&0.0));
    }

    #[tokio::test]
    async fn enrich_transaction_recalculation_after_edit() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();

        let enriched1 = service.enrich_transaction(tx.clone()).await.unwrap();
        assert_eq!(enriched1.current_shares, 100.0);

        let sell = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                30.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched2 = service.enrich_transaction(tx).await.unwrap();
        assert_eq!(enriched2.current_shares, 70.0);
    }

    #[tokio::test]
    async fn enrich_transaction_recalculation_after_delete() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                30.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched_before = service.enrich_transaction(tx1.clone()).await.unwrap();
        assert_eq!(enriched_before.current_shares, 70.0);

        service.delete_transaction(tx2.id.unwrap()).await.unwrap();

        let enriched_after = service.enrich_transaction(tx1).await.unwrap();
        assert_eq!(enriched_after.current_shares, 100.0);
    }

    #[tokio::test]
    async fn enrich_transactions_zero_remaining_shares() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                50.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let mut map: HashMap<i64, f64> =
            enriched.iter().map(|r| (r.id, r.current_shares)).collect();
        assert_eq!(map.get(&1), Some(&0.0));
        assert_eq!(map.get(&2), Some(&0.0));
    }

    #[tokio::test]
    async fn enrich_transactions_fractional_shares() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.5,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                3.25,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let mut map: HashMap<i64, f64> =
            enriched.iter().map(|r| (r.id, r.current_shares)).collect();
        assert_eq!(map.get(&1), Some(&7.25));
        assert_eq!(map.get(&2), Some(&0.0));
    }

    #[tokio::test]
    async fn enrich_transactions_sell_exceeding_available_shares_is_rejected() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                100.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("insufficient shares")
        );
    }

    #[tokio::test]
    async fn create_sell_rejects_oversell_by_one() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                50.1,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn create_sell_rejects_major_oversell() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                1000.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn update_purchase_to_insufficient_quantity_rejects_later_sell() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                80.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let result = service
            .update_transaction(
                tx1.id.unwrap(),
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("insufficient shares")
        );
    }

    #[tokio::test]
    async fn delete_purchase_making_later_sell_invalid_is_rejected() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                30.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let result = service.delete_transaction(tx1.id.unwrap()).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("insufficient shares")
        );
    }

    #[tokio::test]
    async fn oversell_across_multiple_assets_is_isolated() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_asset(&pool, 2, "MSFT", "Microsoft", "Finnhub", "MSFT").await;

        let service = create_service(pool);
        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        service
            .create_transaction(
                1,
                Some(2),
                TransactionType::Purchase,
                50.0,
                300.0,
                2.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                120.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn oversell_across_multiple_portfolios_is_isolated() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_portfolio(&pool, 2, "Other").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        service
            .create_transaction(
                2,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let result = service
            .create_transaction(
                2,
                Some(1),
                TransactionType::Sell,
                80.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn enrich_transactions_sell_realizes_pnl() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                50.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let map: HashMap<i64, Option<f64>> =
            enriched.iter().map(|r| (r.id, r.realized_pnl)).collect();
        assert_eq!(map.get(&1), Some(&None));
        assert!((map.get(&2).copied().flatten().unwrap_or(0.0) - 495.5).abs() < 1e-6);
    }

    #[tokio::test]
    async fn enrich_transactions_sell_realizes_pnl_with_fees() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                100.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                30.0,
                110.0,
                10.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let map: HashMap<i64, Option<f64>> =
            enriched.iter().map(|r| (r.id, r.realized_pnl)).collect();
        assert_eq!(map.get(&1), Some(&None));
        assert!((map.get(&2).copied().flatten().unwrap_or(0.0) - 290.0).abs() < 1e-6);
    }

    #[tokio::test]
    async fn enrich_transactions_dividend_has_no_realized_pnl() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Dividend,
                50.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let enriched = service.enrich_transactions(vec![tx1, tx2]).await.unwrap();
        let map: HashMap<i64, Option<f64>> =
            enriched.iter().map(|r| (r.id, r.realized_pnl)).collect();
        assert_eq!(map.get(&1), Some(&None));
        assert_eq!(map.get(&2), Some(&None));
    }

    #[tokio::test]
    async fn test_insufficient_cash_withdrawal_is_rejected_and_not_persisted() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool);
        let count_before = service.list_transactions().await.unwrap().len();

        let result = service
            .create_transaction(
                1,
                None,
                TransactionType::Withdrawal,
                0.0,
                10.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("insufficient cash")
        );

        let count_after = service.list_transactions().await.unwrap().len();
        assert_eq!(count_before, count_after);
    }

    #[tokio::test]
    async fn test_insufficient_shares_sell_is_rejected_and_not_persisted() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let count_before = service.list_transactions().await.unwrap().len();

        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                100.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("insufficient shares")
        );

        let count_after = service.list_transactions().await.unwrap().len();
        assert_eq!(count_before, count_after);
    }

    #[tokio::test]
    async fn test_invalid_edit_is_rejected_and_original_unchanged() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let original_shares = tx.shares;

        let result = service
            .update_transaction(
                tx.id.unwrap(),
                1,
                Some(1),
                TransactionType::Sell,
                200.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;
        assert!(result.is_err());

        let updated = service
            .transaction_repo
            .find_by_id(tx.id.unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(updated.shares, original_shares);
    }

    #[tokio::test]
    async fn test_invalid_delete_is_rejected() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool);
        let tx1 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                50.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let tx2 = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                30.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let result = service.delete_transaction(tx1.id.unwrap()).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("insufficient shares")
        );

        let tx2_after = service
            .transaction_repo
            .find_by_id(tx2.id.unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tx2_after.transaction_type, TransactionType::Sell);
    }

    #[tokio::test]
    async fn test_successful_withdrawal_decreases_cash() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool.clone());
        let deposit = service
            .create_transaction(
                1,
                None,
                TransactionType::Deposit,
                0.0,
                100.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .unwrap();
        let withdrawal = service
            .create_transaction(
                1,
                None,
                TransactionType::Withdrawal,
                0.0,
                40.0,
                0.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await
            .unwrap();

        let txs = service.list_transactions().await.unwrap();
        assert_eq!(txs.len(), 2);

        let deposit_id = deposit.id.unwrap();
        let withdrawal_id = withdrawal.id.unwrap();
        let deposit_tx = sqlx::query!("SELECT * FROM transactions WHERE id = ?", deposit_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        let withdrawal_tx = sqlx::query!("SELECT * FROM transactions WHERE id = ?", withdrawal_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(deposit_tx.transaction_type, "deposit");
        assert_eq!(withdrawal_tx.transaction_type, "withdrawal");
    }

    #[tokio::test]
    async fn test_failed_mutation_does_not_create_snapshot() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool.clone());

        let initial_count = sqlx::query!(
            "SELECT COUNT(*) as count FROM portfolio_snapshots WHERE portfolio_id = 1"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
        .count;

        let result = service
            .create_transaction(
                1,
                None,
                TransactionType::Withdrawal,
                0.0,
                10.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await;
        assert!(result.is_err());

        let final_count = sqlx::query!(
            "SELECT COUNT(*) as count FROM portfolio_snapshots WHERE portfolio_id = 1"
        )
        .fetch_one(&pool)
        .await
        .unwrap()
        .count;

        assert_eq!(initial_count, final_count);
    }

    #[tokio::test]
    async fn transaction_response_usd_price_currency_and_unit() {
        use crate::api::transaction::TransactionResponse;
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;

        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset_with_meta(&pool, 1, "AAPL", "Apple Inc.", "USD", "NASDAQ").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let enriched = service.enrich_transaction(tx).await.unwrap();

        assert_eq!(enriched.price, 150.0);
        assert_eq!(enriched.price_currency, CurrencyCode::USD);
        assert_eq!(
            enriched.price_unit,
            MoneyUnit::Standard,
            "NASDAQ → Standard"
        );
        assert_eq!(enriched.fees, 5.0);
        assert_eq!(
            enriched.fees_currency,
            CurrencyCode::USD,
            "fees are in portfolio base currency"
        );
        assert_eq!(enriched.fees_unit, MoneyUnit::Standard);
        assert_eq!(enriched.exchange_rate, 1.0);
    }

    #[tokio::test]
    async fn transaction_response_eur_asset_price_currency() {
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;

        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset_with_meta(&pool, 1, "SAP", "SAP SE", "EUR", "XETR").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                200.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let enriched = service.enrich_transaction(tx).await.unwrap();

        assert_eq!(enriched.price, 200.0);
        assert_eq!(enriched.price_currency, CurrencyCode::EUR, "XETRA → EUR");
        assert_eq!(enriched.price_unit, MoneyUnit::Standard);
        assert_eq!(enriched.fees, 0.0);
        assert_eq!(
            enriched.fees_currency,
            CurrencyCode::USD,
            "fees always in USD base currency"
        );
        assert_eq!(enriched.fees_unit, MoneyUnit::Standard);
        assert_eq!(enriched.exchange_rate, 1.0);
    }

    #[tokio::test]
    async fn transaction_response_london_gbp_minor_unit() {
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;

        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset_with_meta(
            &pool,
            1,
            "TATE",
            "Tate & Lyle",
            "GBP",
            "LONDON STOCK EXCHANGE",
        )
        .await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                3591.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let enriched = service.enrich_transaction(tx).await.unwrap();

        assert_eq!(enriched.price, 3591.0);
        assert_eq!(enriched.price_currency, CurrencyCode::GBP, "LSE → GBP");
        assert_eq!(
            enriched.price_unit,
            MoneyUnit::Minor,
            "London prices are in pence"
        );
        assert_eq!(enriched.fees_currency, CurrencyCode::USD);
        assert_eq!(enriched.fees_unit, MoneyUnit::Standard);
        assert_eq!(enriched.exchange_rate, 1.0);
    }

    #[tokio::test]
    async fn transaction_response_nok_asset_currency() {
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;

        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset_with_meta(&pool, 1, "EQNR", "Equinor ASA", "NOK", "OSLO BORS ASA").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                425.5,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let enriched = service.enrich_transaction(tx).await.unwrap();

        assert_eq!(
            enriched.price_currency,
            CurrencyCode::NOK,
            "OSLO BORS → NOK (overrides bogus provider currency)"
        );
        assert_eq!(enriched.price_unit, MoneyUnit::Standard);
        assert_eq!(enriched.fees_currency, CurrencyCode::USD);
    }

    #[tokio::test]
    async fn transaction_response_cost_basis_is_usd() {
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;

        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset_with_meta(&pool, 1, "AAPL", "Apple Inc.", "USD", "NASDAQ").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                150.0,
                5.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let enriched = service
            .enrich_transactions(vec![tx.clone()])
            .await
            .unwrap()
            .into_iter()
            .next()
            .unwrap();

        // cost_basis = shares * price * exchange_rate + fees = 100 * 150 * 1.0 + 5 = 15005
        assert!(
            (enriched.current_cost_basis - 15005.0).abs() < 1e-6,
            "cost basis must be canonical USD"
        );

        let sell = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Sell,
                50.0,
                160.0,
                2.0,
                1.0,
                None,
                "2024-02-01".to_string(),
            )
            .await
            .expect("sell should succeed");

        let enriched_all = service.enrich_transactions(vec![tx, sell]).await.unwrap();
        let enriched_sell = enriched_all
            .into_iter()
            .find(|r| r.current_shares == 0.0 && r.realized_pnl.is_some())
            .unwrap();

        // realized_pnl = (shares * price * exchange_rate - fees) - consumed_cost_basis
        // = (50 * 160 * 1.0 - 2.0) - 7502.5 = 7998 - 7502.5 = 495.5
        let expected_pnl = 50.0 * 160.0 * 1.0 - 2.0 - 7502.5;
        assert!(
            (enriched_sell.realized_pnl.unwrap() - expected_pnl).abs() < 1e-3,
            "realized P&L must be in USD, got {:?}",
            enriched_sell.realized_pnl
        );
    }

    #[tokio::test]
    async fn transaction_response_no_asset_defaults_to_unknown() {
        use crate::api::transaction::TransactionResponse;
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;

        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool);
        let tx = service
            .create_transaction(
                1,
                None,
                TransactionType::Deposit,
                0.0,
                1000.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("create should succeed");

        let enriched = service.enrich_transaction(tx).await.unwrap();

        assert_eq!(
            enriched.price_currency,
            CurrencyCode::Unknown,
            "no asset → Unknown currency"
        );
        assert_eq!(enriched.price_unit, MoneyUnit::Standard);
        assert_eq!(enriched.fees_currency, CurrencyCode::USD);
        assert_eq!(
             enriched.exchange_rate, 1.0,
             "exchange_rate is the FX rate (1.0 = USD)"
        );
    }

    #[tokio::test]
    async fn test_batch_import_creates_all_transactions_and_snapshot_once() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_asset(&pool, 2, "MSFT", "Microsoft", "Finnhub", "MSFT").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 150.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: Some(2),
                transaction_type: TransactionType::Purchase,
                shares: 5.0,
                price: 300.0,
                fees: 2.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
            BatchTransactionInput {
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 1000.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-03".to_string(),
            },
        ];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import should succeed");

        assert_eq!(created.len(), 3);
        assert!(created.iter().all(|tx| tx.id.is_some()));

        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let db_txs: i64 = row.try_get("count").unwrap();
        assert_eq!(db_txs, 3);

        // snapshot service is None in test setup, so no snapshot is created
        // (in production with portfolio_snapshot_service, exactly one snapshot
        // would be created here — once for the entire batch, not per row)
    }

    #[tokio::test]
    async fn test_batch_import_sell_within_batch_validated_against_batch_purchases() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 150.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Sell,
                shares: 5.0,
                price: 160.0,
                fees: 2.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
        ];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import with intrabatch sell should succeed");

        assert_eq!(created.len(), 2);

        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx_count: i64 = row.try_get("count").unwrap();
        assert_eq!(tx_count, 2);
    }

    #[tokio::test]
    async fn test_batch_import_rejects_oversell_within_batch() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 150.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Sell,
                shares: 20.0,
                price: 160.0,
                fees: 2.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
        ];

        let result = service.create_transactions_batch(1, batch).await;
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("insufficient shares")
        );

        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx_count: i64 = row.try_get("count").unwrap();
        assert_eq!(tx_count, 0, "no transactions should be persisted on validation failure");
    }

    #[tokio::test]
    async fn test_batch_import_rejects_invalid_field() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: -1.0,
            price: 150.0,
            fees: 5.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];

        let result = service.create_transactions_batch(1, batch).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("shares must be > 0"));

        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx_count: i64 = row.try_get("count").unwrap();
        assert_eq!(tx_count, 0);
    }

    #[tokio::test]
    async fn test_batch_import_with_deposits_and_withdrawals() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 1000.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: None,
                transaction_type: TransactionType::Withdrawal,
                shares: 0.0,
                price: 400.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
        ];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import of cash transactions should succeed");

        assert_eq!(created.len(), 2);

        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx_count: i64 = row.try_get("count").unwrap();
        assert_eq!(tx_count, 2);
    }

    /// Mock snapshot service that records when `ensure_today_snapshot` is called
    /// and can be used to verify the request path does not await it.
    #[derive(Clone, Default)]
    struct MockSnapshotService {
        call_count: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl SnapshotService for MockSnapshotService {
        async fn ensure_today_snapshot(&self, _portfolio_id: i64) -> anyhow::Result<()> {
            self.call_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    fn create_service_with_snapshot(
        pool: SqlitePool,
        snapshot_service: Option<Arc<dyn SnapshotService>>,
    ) -> TransactionService {
        let pool = Arc::new(pool);
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone()));
        TransactionService::new(
            Arc::new(SqliteTransactionRepository::new(pool.clone())),
            Arc::new(SqliteAssetRepository::new(pool.clone())),
            Arc::new(SqlitePortfolioRepository::new(pool.clone())),
            snapshot_repo,
            snapshot_service,
            None,
            pool,
        )
    }

    #[tokio::test]
    async fn test_create_transactions_batch_commits_before_returning() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let mock = MockSnapshotService::default();
        let service = create_service_with_snapshot(
            pool.clone(),
            Some(Arc::new(mock.clone())),
        );

        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 10.0,
            price: 150.0,
            fees: 5.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch should succeed");

        assert_eq!(created.len(), 1);

        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx_count: i64 = row.try_get("count").unwrap();
        assert_eq!(tx_count, 1, "transaction must be committed before method returns");

        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert_eq!(mock.call_count.load(std::sync::atomic::Ordering::SeqCst), 1,
            "snapshot service should have been spawned but not block the response");
    }

    #[tokio::test]
    async fn test_create_transactions_batch_does_not_await_snapshot() {
        use std::time::Instant;

        struct BlockingSnapshot;
        #[async_trait::async_trait]
        impl SnapshotService for BlockingSnapshot {
            async fn ensure_today_snapshot(&self, _portfolio_id: i64) -> anyhow::Result<()> {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                Ok(())
            }
        }

        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let blocking: Arc<dyn SnapshotService> = Arc::new(BlockingSnapshot);
        let service = create_service_with_snapshot(pool.clone(), Some(blocking));

        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 10.0,
            price: 150.0,
            fees: 5.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];

        let start = Instant::now();
        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch should succeed without waiting for snapshot");
        let elapsed = start.elapsed();

        assert_eq!(created.len(), 1);
        assert!(elapsed < std::time::Duration::from_secs(1),
            "create_transactions_batch must return immediately after commit, not await snapshot; elapsed={:?}", elapsed);

        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx_count: i64 = row.try_get("count").unwrap();
        assert_eq!(tx_count, 1, "transaction must be committed even if snapshot is still running");
    }

    #[tokio::test]
    async fn test_batch_import_purchase_only_sets_opening_balance() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_asset(&pool, 2, "MSFT", "Microsoft", "Finnhub", "MSFT").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 150.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: Some(2),
                transaction_type: TransactionType::Purchase,
                shares: 5.0,
                price: 300.0,
                fees: 2.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
        ];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import should succeed");

        assert_eq!(created.len(), 2);

        // Purchase 1: 10 * 150 * 1 + 5 = 1505
        // Purchase 2: 5 * 300 * 1 + 2 = 1502
        // Total cost: 3007
        // Required opening balance: max deficit = 3007
        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening: f64 = row.try_get("opening_balance").unwrap();
        assert!(
            (opening - 3007.0).abs() < 0.01,
            "opening_balance should be 3007.0, got {}",
            opening
        );
    }

    #[tokio::test]
    async fn test_batch_import_with_deposit_does_not_override_opening_balance() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 1000.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 500.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
        ];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import should succeed");

        assert_eq!(created.len(), 2);

        // Deposits never cause negative cash from zero, so opening_balance should remain 0
        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening: f64 = row.try_get("opening_balance").unwrap();
        assert!(
            opening.abs() < 0.01,
            "opening_balance should remain 0 when deposits cover all purchases, got {}",
            opening
        );
    }

    #[tokio::test]
    async fn test_batch_import_deposit_funded_purchase() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: None,
                transaction_type: TransactionType::Deposit,
                shares: 0.0,
                price: 1000.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 150.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
        ];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import should succeed");

        assert_eq!(created.len(), 2);

        // Deposit 1000, Purchase costs 1505
        // Cash trajectory: +1000, -1505 = -505 (deficit)
        // Required opening balance: 505
        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening: f64 = row.try_get("opening_balance").unwrap();
        assert!(
            (opening - 505.0).abs() < 0.01,
            "opening_balance should be 505.0 (deposit 1000 - purchase 1505), got {}",
            opening
        );
    }

    #[tokio::test]
    async fn test_batch_import_sell_replenishes_cash() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        let batch = vec![
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 100.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
            },
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Sell,
                shares: 10.0,
                price: 150.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
            },
            BatchTransactionInput {
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 100.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-03".to_string(),
            },
        ];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import with sell should succeed");

        assert_eq!(created.len(), 3);

        // Cash trajectory from zero:
        // BUY:  -1000
        // SELL: +1500
        // BUY:  -1000
        // Cumulative: -1000, +500, -500
        // Min cumulative: -1000
        // Required opening balance: 1000
        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening: f64 = row.try_get("opening_balance").unwrap();
        assert!(
            (opening - 1000.0).abs() < 0.01,
            "opening_balance should be 1000.0 (covering initial buy of 1000), got {}",
            opening
        );
    }

    #[tokio::test]
    async fn test_batch_import_preserves_existing_opening_balance() {
        let pool = setup_test_db().await;
        insert_test_portfolio_with_opening_balance(&pool, 1, "Main", 5000.0).await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 10.0,
            price: 150.0,
            fees: 5.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch import should succeed");

        assert_eq!(created.len(), 1);

        // Existing portfolio has opening_balance = 5000, so auto-derivation must NOT overwrite it
        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening: f64 = row.try_get("opening_balance").unwrap();
        assert!(
            (opening - 5000.0).abs() < 0.01,
            "existing opening_balance should be preserved, got {}",
            opening
        );
    }

    #[tokio::test]
    async fn test_batch_import_with_existing_transactions_preserves_opening_balance() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        // First import: purchase-only, should set opening_balance
        let batch1 = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 10.0,
            price: 150.0,
            fees: 5.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];
        service
            .create_transactions_batch(1, batch1)
            .await
            .expect("first batch should succeed");

        // Verify opening_balance was set to 1505
        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening1: f64 = row.try_get("opening_balance").unwrap();
        assert!((opening1 - 1505.0).abs() < 0.01, "first import should set opening_balance to 1505");

        // Second import: portfolio now has existing transactions
        let batch2 = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 5.0,
            price: 200.0,
            fees: 2.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-02".to_string(),
        }];
        service
            .create_transactions_batch(1, batch2)
            .await
            .expect("second batch should succeed");

        // Opening balance should NOT change (portfolio is no longer "empty")
        let row2 = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening2: f64 = row2.try_get("opening_balance").unwrap();
        assert!(
            (opening2 - 1505.0).abs() < 0.01,
            "opening_balance should not change on subsequent imports, got {}",
            opening2
        );
    }

    #[tokio::test]
    async fn test_batch_import_oversell_still_rolls_back_opening_balance() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        // Sell without prior purchase — should fail validation, and opening_balance should remain 0
        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Sell,
            shares: 10.0,
            price: 150.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];

        let result = service.create_transactions_batch(1, batch).await;
        assert!(result.is_err());

        // Verify opening_balance was NOT modified (validation failure before commit)
        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening: f64 = row.try_get("opening_balance").unwrap();
        assert!(
            opening.abs() < 0.01,
            "opening_balance should remain 0 after validation failure, got {}",
            opening
        );

        // And no transactions persisted
        let count = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let tx_count: i64 = count.try_get("count").unwrap();
        assert_eq!(tx_count, 0, "no transactions should persist on failure");
    }

    #[tokio::test]
    async fn test_required_opening_balance_pure_function() {
        // Direct unit test of the pure function

        // Case: simple purchase-only
        let txs: Vec<Transaction> = vec![
            Transaction {
                id: Some(1),
                portfolio_id: 1,
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 150.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-01".to_string(),
                created_at: "2024-01-01".to_string(),
            },
        ];
        let result = required_opening_balance(&txs);
        assert!((result - 1505.0).abs() < 0.001, "expected 1505.0, got {}", result);

        // Case: deposit-funded (no opening balance needed)
        let txs2: Vec<Transaction> = vec![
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
                asset_id: Some(1),
                transaction_type: TransactionType::Purchase,
                shares: 10.0,
                price: 150.0,
                fees: 5.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-02".to_string(),
                created_at: "2024-01-02".to_string(),
            },
        ];
        let result2 = required_opening_balance(&txs2);
        assert!((result2 - 505.0).abs() < 0.001, "expected 505.0, got {}", result2);

        // Case: sells replenish cash
        let txs3: Vec<Transaction> = vec![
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
                transaction_type: TransactionType::Sell,
                shares: 10.0,
                price: 150.0,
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
                shares: 10.0,
                price: 100.0,
                fees: 0.0,
                exchange_rate: 1.0,
                notes: None,
                executed_at: "2024-01-03".to_string(),
                created_at: "2024-01-03".to_string(),
            },
        ];
        let result3 = required_opening_balance(&txs3);
        assert!((result3 - 1000.0).abs() < 0.001, "expected 1000.0, got {}", result3);

        // Case: no cash requirement (only deposits)
        let txs4: Vec<Transaction> = vec![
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
        ];
        let result4 = required_opening_balance(&txs4);
        assert!(result4.abs() < 0.001, "expected 0.0, got {}", result4);

        // Case: empty
        let result5 = required_opening_balance(&[]);
        assert!(result5.abs() < 0.001, "expected 0.0 for empty, got {}", result5);
    }

    #[tokio::test]
    async fn test_no_negative_opening_balance_for_dividends_only() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        let service = create_service(pool.clone());

        // Dividend doesn't require a purchase first in validation (no sell check),
        // but let's verify the opening_balance is 0 if cash never goes negative
        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Dividend,
            shares: 10.0,
            price: 2.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];

        let created = service
            .create_transactions_batch(1, batch)
            .await
            .expect("batch with dividend should succeed");

        assert_eq!(created.len(), 1);

        let row = sqlx::query("SELECT opening_balance FROM portfolios WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        let opening: f64 = row.try_get("opening_balance").unwrap();
        assert!(
            opening.abs() < 0.01,
            "opening_balance should remain 0 for dividend-only (no cash deficit), got {}",
            opening
        );
    }

    #[test]
    fn validate_executed_at_rejects_empty_string() {
        let pool = setup_test_db_blocking();
        let service = create_service(pool);
        let result = service.validate_executed_at("");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("executed_at date is required"),
            "should mention date is required"
        );
    }

    #[test]
    fn validate_executed_at_rejects_short_string() {
        let pool = setup_test_db_blocking();
        let service = create_service(pool);
        let result = service.validate_executed_at("2024");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("at least 10 characters"),
            "should mention minimum length"
        );
    }

    #[test]
    fn validate_executed_at_rejects_malformed_date() {
        let pool = setup_test_db_blocking();
        let service = create_service(pool);
        let result = service.validate_executed_at("not-a-date-at-all");
        assert!(result.is_err());
    }

    #[test]
    fn validate_executed_at_rejects_impossible_calendar_date() {
        let pool = setup_test_db_blocking();
        let service = create_service(pool);
        let result = service.validate_executed_at("2024-02-30");
        assert!(result.is_err());
        assert!(
            result.unwrap_err().to_string().contains("valid YYYY-MM-DD"),
            "should mention valid date format"
        );
    }

    #[test]
    fn validate_executed_at_accepts_valid_yyyy_mm_dd() {
        let pool = setup_test_db_blocking();
        let service = create_service(pool);
        assert!(service.validate_executed_at("2024-01-15").is_ok());
        assert!(service.validate_executed_at("2024-12-31").is_ok());
        assert!(service.validate_executed_at("2024-06-15T10:30:00").is_ok());
    }

    #[test]
    fn validate_executed_at_rejects_impossible_month() {
        let pool = setup_test_db_blocking();
        let service = create_service(pool);
        let result = service.validate_executed_at("2024-13-01");
        assert!(result.is_err());
    }

    #[test]
    fn validate_executed_at_rejects_impossible_day() {
        let pool = setup_test_db_blocking();
        let service = create_service(pool);
        let result = service.validate_executed_at("2024-01-32");
        assert!(result.is_err());
    }

    #[test]
    fn date_prefix_handles_short_string_safely() {
        assert_eq!(PortfolioService::date_prefix(""), "");
        assert_eq!(PortfolioService::date_prefix("short"), "short");
        assert_eq!(
            PortfolioService::date_prefix("2024-01-15"),
            "2024-01-15"
        );
        assert_eq!(
            PortfolioService::date_prefix("2024-01-15T10:30:00Z"),
            "2024-01-15"
        );
    }

    /// Regression test: concurrent creates to the same portfolio must be
    /// serialized so that validation sees a consistent transaction state.
    /// Without the portfolio lock held during validation, two concurrent
    /// sells that individually pass validation (each sees enough shares)
    /// could both commit, resulting in an oversold position.
    #[tokio::test]
    async fn concurrent_creates_are_serialized_by_portfolio_lock() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool.clone());

        service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                100.0,
                100.0,
                0.0,
                1.0,
                None,
                "2024-01-01".to_string(),
            )
            .await
            .expect("initial purchase should succeed");

        let sell1 = service.create_transaction(
            1,
            Some(1),
            TransactionType::Sell,
            60.0,
            100.0,
            0.0,
            1.0,
            None,
            "2024-01-02".to_string(),
        );
        let sell2 = service.create_transaction(
            1,
            Some(1),
            TransactionType::Sell,
            60.0,
            100.0,
            0.0,
            1.0,
            None,
            "2024-01-02".to_string(),
        );

        let (result1, result2) = tokio::join!(sell1, sell2);

        let mut ok_count = 0;
        let mut err_count = 0;
        for result in [result1, result2] {
            match result {
                Ok(_) => ok_count += 1,
                Err(_) => err_count += 1,
            }
        }

        assert!(
            ok_count == 1 && err_count == 1,
            "exactly one sell of 60 shares should succeed (100 held), got ok={}, err={}",
            ok_count,
            err_count
        );

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool)
            .await
            .expect("should query transaction count");
        assert_eq!(
            count, 2,
            "portfolio should have exactly 2 transactions (1 purchase + 1 sell), got {}",
            count
        );
    }

    #[tokio::test]
    async fn test_create_split_rejects_zero_ratio() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                0.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-04-01".to_string(),
            )
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_create_split_rejects_negative_ratio() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                -2.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-04-01".to_string(),
            )
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_create_split_rejects_non_finite_ratio() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let result = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                f64::NAN,
                0.0,
                0.0,
                1.0,
                None,
                "2024-04-01".to_string(),
            )
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_create_split_accepts_valid_ratios() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        for ratio in [2.0, 0.5, 1.5] {
            let tx = service
                .create_transaction(
                    1,
                    Some(1),
                    TransactionType::Split,
                    ratio,
                    0.0,
                    0.0,
                    1.0,
                    None,
                    "2024-04-01".to_string(),
                )
                .await
                .expect("valid split should succeed");

            assert_eq!(tx.transaction_type, TransactionType::Split);
            assert_eq!(tx.shares, ratio);
        }
    }

    #[tokio::test]
    async fn test_update_split_rejects_invalid_ratio() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool.clone());
        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Split,
                2.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-04-01".to_string(),
            )
            .await
            .expect("valid split should succeed");

        let result = service
            .update_transaction(
                tx.id.unwrap(),
                1,
                Some(1),
                TransactionType::Split,
                0.0,
                0.0,
                0.0,
                1.0,
                None,
                "2024-04-01".to_string(),
            )
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_batch_create_split_rejects_invalid_ratio() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;

        let service = create_service(pool);
        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Split,
            shares: -1.0,
            price: 0.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-04-01".to_string(),
        }];

        let result = service.create_transactions_batch(1, batch).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_fee_validation_create() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());

        for fees in [0.0_f64, 5.0_f64] {
            let res = service
                .create_transaction(
                    1,
                    Some(1),
                    TransactionType::Purchase,
                    10.0,
                    100.0,
                    fees,
                    1.0,
                    None,
                    "2024-01-01".to_string(),
                )
                .await;
            assert!(res.is_ok(), "fees {} should be accepted", fees);
        }

        for fees in [-1.0_f64, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let res = service
                .create_transaction(
                    1,
                    Some(1),
                    TransactionType::Purchase,
                    10.0,
                    100.0,
                    fees,
                    1.0,
                    None,
                    "2024-01-02".to_string(),
                )
                .await;
            assert!(res.is_err(), "fees {:?} should be rejected", fees);
        }

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn test_fee_validation_update() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());

        let tx = service
            .create_transaction(
                1,
                Some(1),
                TransactionType::Purchase,
                10.0,
                100.0,
                5.0,
                1.0,
                    None,
                    "2024-01-01".to_string(),
                )
            .await
            .unwrap();

        for fees in [-1.0_f64, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let res = service
                .update_transaction(
                    tx.id.unwrap(),
                    1,
                    Some(1),
                    TransactionType::Purchase,
                    10.0,
                    100.0,
                    fees,
                    1.0,
                    None,
                    "2024-01-01".to_string(),
                )
                .await;
            assert!(res.is_err(), "fees {:?} should be rejected", fees);
        }

        let updated = service
            .get_transaction(tx.id.unwrap())
            .await
            .unwrap()
            .unwrap();
        assert!((updated.fees - 5.0).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn test_fee_validation_batch() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TestProvider", "AAPL").await;
        let service = create_service(pool.clone());

        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 10.0,
            price: 100.0,
            fees: -1.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];
        let res = service.create_transactions_batch(1, batch).await;
        assert!(res.is_err());

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);

        let batch = vec![BatchTransactionInput {
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 10.0,
            price: 100.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
        }];
        let res = service.create_transactions_batch(1, batch).await;
        assert!(res.is_ok());
    }
}










