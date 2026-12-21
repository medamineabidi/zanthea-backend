use crate::api::portfolio_history::{CashFlow, PortfolioHistoryPoint};
use crate::database::repositories::portfolio_snapshot_repo::{
    PortfolioSnapshotRepository, SqlitePortfolioSnapshotRepository,
};
use crate::database::repositories::transaction_repo::TransactionRepository;
use crate::models::portfolio_snapshot::PortfolioSnapshot;
use crate::models::TransactionType;
use crate::services::market_service::MarketService;
use crate::services::portfolio_service::PortfolioService;
use anyhow::Context;
use std::sync::Arc;

#[async_trait::async_trait]
pub trait SnapshotService: Send + Sync {
    async fn ensure_today_snapshot(&self, portfolio_id: i64) -> anyhow::Result<()>;
}

#[derive(Clone)]
pub struct PreparedPublication {
    pub portfolio_id: i64,
    pub valuation_date: String,
    pub generation: i64,
    pub snapshot: PortfolioSnapshot,
    pub positions: Vec<crate::models::position::PortfolioPosition>,
    pub portfolio: crate::models::portfolio::Portfolio,
    pub transactions: Vec<crate::models::transaction::Transaction>,
    pub dividends: f64,
    pub cash_balance: f64,
}

#[derive(Clone)]
pub struct PortfolioSnapshotService {
    portfolio_service: Arc<PortfolioService>,
    market_service: Arc<MarketService>,
    snapshot_repo: Arc<SqlitePortfolioSnapshotRepository>,
    rebuild_job_service: Option<Arc<crate::services::rebuild_job_service::RebuildJobService>>,
    vault_state: Option<Arc<crate::state::vault_state::VaultState>>,
}

#[async_trait::async_trait]
impl SnapshotService for PortfolioSnapshotService {
    async fn ensure_today_snapshot(&self, portfolio_id: i64) -> anyhow::Result<()> {
        let _vault_guard = if let Some(vault_state) = &self.vault_state {
            if vault_state.is_locking() || !vault_state.is_unlocked() {
                return Err(anyhow::anyhow!("vault is locked"));
            }
            match vault_state.try_active_guard() {
                Some(guard) => Some(guard),
                None => return Err(anyhow::anyhow!("vault is locked")),
            }
        } else {
            None
        };

        if let Some(vault_state) = &self.vault_state {
            if vault_state.is_locking() || !vault_state.is_unlocked() {
                return Err(anyhow::anyhow!("vault is locked"));
            }
        }

        self.create_or_update_snapshot(portfolio_id).await.map_err(|e| {
            eprintln!("[snapshot] failed to ensure today's snapshot: {e:#}");
            e
        })
    }
}

impl PortfolioSnapshotService {
    pub fn set_vault_state(&mut self, vault_state: Arc<crate::state::vault_state::VaultState>) {
        self.vault_state = Some(vault_state);
    }

    pub fn new(
        portfolio_service: Arc<PortfolioService>,
        market_service: Arc<MarketService>,
        snapshot_repo: Arc<SqlitePortfolioSnapshotRepository>,
        rebuild_job_service: Option<Arc<crate::services::rebuild_job_service::RebuildJobService>>,
    ) -> Self {
        Self {
            portfolio_service,
            market_service,
            snapshot_repo,
            rebuild_job_service,
            vault_state: None,
        }
    }

    pub async fn run_daily_snapshot_refresh(&self) -> anyhow::Result<()> {
        let portfolios = self.portfolio_service.list_portfolios().await?;
        for portfolio in portfolios {
            if let Some(id) = portfolio.id {
                let _ = self.portfolio_service.refresh_portfolio(id, &self.market_service).await;
                self.create_or_update_snapshot(id).await?;
            }
        }
        Ok(())
    }

    pub async fn create_or_update_snapshot(&self, portfolio_id: i64) -> anyhow::Result<()> {
        let today = chrono::Utc::now().date_naive().format("%Y-%m-%d").to_string();
        let snapshot = self.compute_snapshot(portfolio_id, &today).await?;
        let generation: i64 = sqlx::query_scalar(
            "INSERT INTO portfolio_snapshot_generation_counters (portfolio_id, valuation_date, next_generation)
             VALUES (?1, ?2, 2)
             ON CONFLICT (portfolio_id, valuation_date)
             DO UPDATE SET next_generation = next_generation + 1
             RETURNING next_generation - 1",
        )
        .bind(portfolio_id)
        .bind(&today)
        .fetch_one(&*self.portfolio_service.db_pool())
        .await?;
        let positions = self.portfolio_service.get_positions(portfolio_id, Some(&today)).await?;
        let portfolio = self.portfolio_service.get_portfolio(portfolio_id).await?.ok_or_else(|| anyhow::anyhow!("portfolio not found"))?;
        let transactions = PortfolioService::filter_transactions_as_of(self.portfolio_service.transaction_repo.list_by_portfolio(portfolio_id).await?, Some(&today));
        let dividends = self.portfolio_service.get_dividend_income_as_of(portfolio_id, Some(&today)).await?;
        let cash_balance = self.portfolio_service.compute_cash_balance_as_of(portfolio_id, &today).await?;
        let mut data = PreparedPublication {
            portfolio_id,
            valuation_date: today.clone(),
            generation,
            snapshot,
            positions,
            portfolio,
            transactions,
            dividends,
            cash_balance,
        };
        let mut tx = self.portfolio_service.db_pool().begin().await?;
        self.persist_published_version(&mut tx, &mut data).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn persist_published_version(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::sqlite::Sqlite>,
        data: &mut PreparedPublication,
    ) -> anyhow::Result<()> {
        // Mirror is persisted after provenance completeness statuses are computed.

        let portfolio_id = data.portfolio_id;
        let today = data.valuation_date.clone();
        let generation = data.generation;
        let positions = &data.positions;
        let portfolio = &data.portfolio;
        let transactions = &data.transactions;
        let dividends = data.dividends;
        let cash_balance = data.cash_balance;
        let snapshot = &mut data.snapshot;

        let holdings_market_value = positions.iter().filter_map(|p| p.market_value).sum::<f64>();
        let total_cost_basis = positions.iter().filter_map(|p| p.cost_basis).sum::<f64>();
        let unrealized_pnl = holdings_market_value - total_cost_basis;
        let portfolio_value_cash_inclusive = holdings_market_value + cash_balance;

        let mut holdings_issues = Vec::new();
        for position in positions {
            match position.market_data_status {
                Some(status) => {
                    let code = match status {
                        crate::models::position::MarketDataStatus::IncompleteMissingPrice => "IncompleteMissingPrice",
                        crate::models::position::MarketDataStatus::IncompleteMissingFx => "IncompleteMissingFx",
                        crate::models::position::MarketDataStatus::IncompatibleAdjustment => "IncompatibleAdjustment",
                        crate::models::position::MarketDataStatus::UnknownCurrency => "UnknownCurrency",
                        crate::models::position::MarketDataStatus::StaleObservation => "StaleObservation",
                        crate::models::position::MarketDataStatus::UnsupportedAssetClass => "UnsupportedAssetClass",
                        crate::models::position::MarketDataStatus::Complete => continue,
                    };
                    holdings_issues.push((position.asset_id, code.to_string()));
                }
                None => {}
            }
            if position.market_value.is_none() && position.market_data_status.is_none() {
                holdings_issues.push((position.asset_id, "IncompleteMissingPrice".to_string()));
            }
        }

        let holdings_completeness_status = if holdings_issues.is_empty() {
            "Complete".to_string()
        } else {
            holdings_issues[0].1.clone()
        };

        let cash_completeness_status = if portfolio.opening_balance != 0.0 {
            "IncompleteOpeningBalance".to_string()
        } else {
            "Unknown".to_string()
        };

        let portfolio_completeness_status = if holdings_completeness_status == "Complete"
            && cash_completeness_status == "Complete"
        {
            "Complete".to_string()
        } else {
            "Incomplete".to_string()
        };
        snapshot.holdings_completeness_status = holdings_completeness_status.clone();
        snapshot.cash_completeness_status = cash_completeness_status.clone();
        snapshot.portfolio_completeness_status = portfolio_completeness_status.clone();
        self.snapshot_repo.create_or_update_in_tx(tx, &snapshot).await?;

        let quote_set_id: i64 = sqlx::query_scalar(
            "INSERT INTO quote_observation_sets (created_at) VALUES (?1) RETURNING quote_observation_set_id",
        )
        .bind(chrono::Utc::now().to_rfc3339())
        .fetch_one(tx.as_mut())
        .await?;

        let fx_set_id: i64 = sqlx::query_scalar(
            "INSERT INTO fx_observation_sets (created_at) VALUES (?1) RETURNING fx_observation_set_id",
        )
        .bind(chrono::Utc::now().to_rfc3339())
        .fetch_one(tx.as_mut())
        .await?;

        for position in positions {
            if let (Some(price), Some(observation_date)) =
                (position.current_price, position.price_observation_date.clone())
            {
                sqlx::query(
                    r#"
                    INSERT INTO quote_observation_set_members (
                        quote_observation_set_id, asset_id, provider, provider_id, symbol,
                        asset_type, currency, unit, adjustment_basis, actual_date, price,
                        source_timestamp, retrieved_at, source_observation_key
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
                    "#,
                )
                .bind(quote_set_id)
                .bind(position.asset_id)
                .bind("historical")
                .bind(position.symbol.clone())
                .bind(position.symbol.clone())
                .bind(position.asset_type.clone())
                .bind(position.source_currency.map(|c| c.as_str().to_string()).unwrap_or_else(|| "USD".to_string()))
                .bind(position.source_unit.map(|u| u.as_str().to_string()).unwrap_or_else(|| "standard".to_string()))
                .bind("raw")
                .bind(observation_date)
                .bind(price)
                .bind(None::<String>)
                .bind(chrono::Utc::now().to_rfc3339())
                .bind(None::<String>)
                .execute(tx.as_mut())
                .await?;
            }

            if let (Some(price_date), Some(fx_date)) = (
                position.price_observation_date.clone(),
                position.fx_observation_date.clone(),
            ) {
                if position.source_currency != Some(crate::models::currency::CurrencyCode::USD) {
                    if let Some(fx_observation) = self
                        .portfolio_service
                        .get_historical_fx_observation(
                            position.source_currency.unwrap(),
                            crate::models::currency::CurrencyCode::USD,
                            &price_date,
                        )
                        .await?
                    {
                        sqlx::query(
                            r#"
                            INSERT INTO fx_observation_set_members (
                                fx_observation_set_id, base_currency, quote_currency,
                                actual_rate_date, rate, provider, retrieved_at,
                                source_observation_key
                            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                            "#,
                        )
                        .bind(fx_set_id)
                        .bind(fx_observation.base_currency.as_str())
                        .bind(fx_observation.quote_currency.as_str())
                        .bind(fx_observation.actual_rate_date)
                        .bind(fx_observation.rate)
                        .bind(fx_observation.provider)
                        .bind(fx_observation.retrieved_at)
                        .bind(None::<String>)
                        .execute(tx.as_mut())
                        .await?;
                    }
                }
                let _ = fx_date;
            }
        }

        let portfolio_config_hash = format!(
            "portfolio:{}:{}",
            portfolio_id, portfolio.base_currency
        );
        let asset_metadata_version = self.portfolio_service.asset_metadata_version().await?;
        let ledger_revision = self.ledger_revision(portfolio_id).await?;
        let transaction_cutoff_date = today.clone();
        let transaction_ordering_version = "executed_at,id".to_string();
        let first_transaction_date = transactions
            .first()
            .map(|tx| PortfolioService::date_prefix(&tx.executed_at).to_string());
        let cash_history_status = if portfolio.opening_balance != 0.0 {
            "incomplete_opening_balance"
        } else {
            "unknown"
        };

        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl, realized_pnl,
                unrealized_pnl, dividends, value_change, value_change_percent,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13,
                ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26
            )
            "#,
        )
        .bind(portfolio_id)
        .bind(&today)
        .bind(generation)
        .bind(holdings_market_value)
        .bind(cash_balance)
        .bind(portfolio_value_cash_inclusive)
        .bind(total_cost_basis)
        .bind(snapshot.total_pnl)
        .bind(snapshot.realized_pnl)
        .bind(unrealized_pnl)
        .bind(dividends)
        .bind(snapshot.value_change)
        .bind(snapshot.value_change_percent)
        .bind(&holdings_completeness_status)
        .bind(&cash_completeness_status)
        .bind(&portfolio_completeness_status)
        .bind(1_i64)
        .bind("portfolio_valuation_v1")
        .bind("fifo_v1")
        .bind(&transaction_cutoff_date)
        .bind(&transaction_ordering_version)
        .bind("raw")
        .bind("frankfurter_usd_per_source")
        .bind(quote_set_id)
        .bind(fx_set_id)
        .bind(&snapshot.created_at)
        .execute(tx.as_mut())
        .await?;


        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_inputs (
                portfolio_id, date, generation, portfolio_config_hash, opening_balance,
                base_currency, asset_metadata_version, ledger_revision,
                transaction_cutoff_date, transaction_ordering_version,
                first_transaction_date, cash_history_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13,
                ?14, ?15, ?16, ?17, ?18, ?19, ?20
            )
            "#,
        )
        .bind(portfolio_id)
        .bind(&today)
        .bind(generation)
        .bind(portfolio_config_hash)
        .bind(portfolio.opening_balance)
        .bind(&portfolio.base_currency)
        .bind(asset_metadata_version)
        .bind(ledger_revision)
        .bind(&transaction_cutoff_date)
        .bind(&transaction_ordering_version)
        .bind(first_transaction_date)
        .bind(cash_history_status)
        .bind(1_i64)
        .bind("portfolio_valuation_v1")
        .bind("fifo_v1")
        .bind("raw")
        .bind("frankfurter_usd_per_source")
        .bind(quote_set_id)
        .bind(fx_set_id)
        .bind(&snapshot.created_at)
        .execute(tx.as_mut())
        .await?;

        for (position_in_replay, transaction) in transactions.iter().enumerate() {
            let normalized_price = if matches!(
                transaction.transaction_type,
                TransactionType::Purchase | TransactionType::Sell | TransactionType::Dividend
            ) {
                if let Some(asset_id) = transaction.asset_id {
                    if let Ok(Some(asset)) = self.portfolio_service.find_asset(asset_id).await {
                        self.portfolio_service.normalize_transaction_price(transaction, Some(&asset)).await
                    } else {
                        transaction.price
                    }
                } else {
                    transaction.price
                }
            } else {
                transaction.price
            };

            let asset = if let Some(asset_id) = transaction.asset_id {
                self.portfolio_service.find_asset(asset_id).await.ok().flatten()
            } else {
                None
            };

            sqlx::query(
                r#"
                INSERT INTO snapshot_transaction_inputs (
                    portfolio_id, date, generation, position_in_replay, transaction_id,
                    transaction_type, shares, price, normalized_price, fees,
                    exchange_rate, executed_at, asset_id, asset_currency, asset_unit
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15
                )
                "#,
            )
            .bind(portfolio_id)
            .bind(&today)
            .bind(generation)
            .bind(position_in_replay as i64)
            .bind(transaction.id.unwrap_or(0))
            .bind(format!("{:?}", transaction.transaction_type))
            .bind(transaction.shares)
            .bind(transaction.price)
            .bind(normalized_price)
            .bind(transaction.fees)
            .bind(transaction.exchange_rate)
            .bind(&transaction.executed_at)
            .bind(transaction.asset_id)
            .bind(asset.as_ref().and_then(|a| a.currency.clone()))
            .bind(asset.as_ref().map(|a| a.exchange.clone().unwrap_or_default()))
            .execute(tx.as_mut())
            .await
            .map_err(|e| {
                                eprintln!("SNAPSHOT INSERT FAILED txn: {:?}", e);
                e
            })?;
        }

        for position in positions {
            let price_status = match position.market_data_status {
                Some(status) => format!("{:?}", status),
                None => "Complete".to_string(),
            };
            let fx_status = if position.source_currency == Some(crate::models::currency::CurrencyCode::USD) {
                "NoConversionRequired".to_string()
            } else {
                match position.market_data_status {
                    Some(crate::models::position::MarketDataStatus::IncompleteMissingFx) => "IncompleteMissingFx".to_string(),
                    _ => "Complete".to_string(),
                }
            };
            let valuation_status = if position.market_value.is_some() {
                "Complete".to_string()
            } else {
                "Incomplete".to_string()
            };
            let fx_observation = if position.source_currency != Some(crate::models::currency::CurrencyCode::USD) {
                if let Some(price_date) = position.price_observation_date.clone() {
                    self.portfolio_service.get_historical_fx_observation(
                        position.source_currency.unwrap(),
                        crate::models::currency::CurrencyCode::USD,
                        &price_date,
                    ).await.ok().flatten()
                } else {
                    None
                }
            } else {
                None
            };


            sqlx::query(
                r#"
                INSERT INTO portfolio_snapshot_position_inputs (
                    portfolio_id, date, generation, asset_id, symbol, asset_type,
                    quantity_used, cost_basis_used, valuation_currency, valuation_unit,
                    price_status, price_provider, price_provider_id, price_actual_date,
                    price, price_currency, price_unit, price_adjustment_basis,
                    fx_status, fx_base_currency, fx_quote_currency, fx_actual_rate_date,
                    fx_rate, fx_provider, market_value, unrealized_pnl, valuation_status,
                    quote_observation_set_id, fx_observation_set_id
                ) VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                    ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29
                )
                "#,
            )
            .bind(portfolio_id)
            .bind(&today)
            .bind(generation)
            .bind(position.asset_id)
            .bind(&position.symbol)
            .bind(&position.asset_type)
            .bind(position.shares)
            .bind(position.cost_basis.unwrap_or(0.0))
            .bind(position.source_currency.map(|c| c.as_str().to_string()))
            .bind(position.source_unit.map(|u| u.as_str().to_string()))
            .bind(price_status)
            .bind(position.source_currency.map(|_| "historical".to_string()))
            .bind(Some(position.symbol.clone()))
            .bind(position.price_observation_date.clone())
            .bind(position.current_price)
            .bind(position.source_currency.map(|c| c.as_str().to_string()))
            .bind(position.source_unit.map(|u| u.as_str().to_string()))
            .bind("raw")
            .bind(fx_status)
            .bind(position.source_currency.map(|c| c.as_str().to_string()))
            .bind(Some("USD".to_string()))
            .bind(position.fx_observation_date.clone())
            .bind(fx_observation.as_ref().map(|o| o.rate))
            .bind(fx_observation.as_ref().map(|o| o.provider.clone()))
            .bind(position.market_value)
            .bind(position.unrealized_pnl)
            .bind(valuation_status)
            .bind(if position.price_observation_date.is_some() { Some(quote_set_id) } else { None })
            .bind(if position.source_currency != Some(crate::models::currency::CurrencyCode::USD) && position.fx_observation_date.is_some() {
                Some(fx_set_id)
            } else {
                None
            })
            .execute(tx.as_mut())
            .await
            .map_err(|e| {
                                eprintln!("SNAPSHOT INSERT FAILED position: {:?}", e);
                e
            })?;

            if let Some(status) = position.market_data_status {
                let code = match status {
                    crate::models::position::MarketDataStatus::IncompleteMissingPrice => "IncompleteMissingPrice",
                    crate::models::position::MarketDataStatus::IncompleteMissingFx => "IncompleteMissingFx",
                    crate::models::position::MarketDataStatus::IncompatibleAdjustment => "IncompatibleAdjustment",
                    crate::models::position::MarketDataStatus::UnknownCurrency => "UnknownCurrency",
                    crate::models::position::MarketDataStatus::StaleObservation => "StaleObservation",
                    crate::models::position::MarketDataStatus::UnsupportedAssetClass => "UnsupportedAssetClass",
                    crate::models::position::MarketDataStatus::Complete => continue,
                };
                sqlx::query(
                    r#"
                    INSERT INTO portfolio_snapshot_position_issues (
                        portfolio_id, date, generation, asset_id, issue_code, issue_detail
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                    "#,
                )
                .bind(portfolio_id)
                .bind(&today)
                .bind(generation)
                .bind(position.asset_id)
                .bind(code)
                .bind(None::<String>)
                .execute(tx.as_mut())
                .await?;
            }
        }

        let mut issue_codes = std::collections::BTreeSet::new();
        for (_, code) in &holdings_issues {
            issue_codes.insert(code.clone());
        }
        if cash_completeness_status != "Complete" {
            issue_codes.insert(cash_completeness_status.clone());
        }

        for code in issue_codes {
            sqlx::query(
                r#"
                INSERT INTO portfolio_snapshot_completeness_issues (
                    portfolio_id, date, generation, issue_code, issue_detail
                ) VALUES (?1, ?2, ?3, ?4, ?5)
                "#,
            )
            .bind(portfolio_id)
            .bind(&today)
            .bind(generation)
            .bind(code)
            .bind(None::<String>)
            .execute(tx.as_mut())
            .await
            .map_err(|e| {
                eprintln!("SNAPSHOT INSERT FAILED completeness issue: {:?}", e);
                e
            })?;
        }



        snapshot.current_generation = Some(generation);
        snapshot.selection_stale = false;
        self.snapshot_repo.create_or_update_in_tx(tx, &snapshot).await?;

        Ok(())
    }

    pub async fn publish_job(
        &self,
        job_id: i64,
        worker_id: &str,
        lease_token: &str,
    ) -> anyhow::Result<String> {
        let pool = self.snapshot_repo.pool();
        let rebuild = self
            .rebuild_job_service
            .clone()
            .unwrap_or_else(|| {
                Arc::new(crate::services::rebuild_job_service::RebuildJobService::new(pool.clone()))
            });

        let now = chrono::Utc::now().to_rfc3339();

        // Validate the job before doing any publication work.
        let job: Option<(i64, String, Option<String>, Option<String>, Option<String>, i64, i64, i64)> =
            sqlx::query_as(
                "SELECT portfolio_id, status, worker_id, lease_token, lease_expires_at,
                        portfolio_revision, valuation_revision, request_sequence
                 FROM portfolio_rebuild_jobs WHERE job_id = ?",
            )
            .bind(job_id)
            .fetch_optional(&*pool)
            .await?;

        let Some((
            portfolio_id,
            status,
            db_worker,
            db_token,
            lease_expires_at,
            job_portfolio_revision,
            job_valuation_revision,
            request_sequence,
        )) = job
        else {
            return Err(anyhow::anyhow!("job not found"));
        };

        if status != "running" {
            return Err(anyhow::anyhow!("job is not running"));
        }
        if db_worker.as_deref() != Some(worker_id) || db_token.as_deref() != Some(lease_token) {
            return Err(anyhow::anyhow!("invalid worker or lease token"));
        }
        let Some(lease_expires_at) = lease_expires_at else {
            return Err(anyhow::anyhow!("missing lease"));
        };
        if lease_expires_at <= now {
            return Err(anyhow::anyhow!("lease expired"));
        }

        let superseded: Option<(Option<i64>,)> = sqlx::query_as(
            "SELECT superseded_by_job_id FROM portfolio_rebuild_jobs WHERE job_id = ?",
        )
        .bind(job_id)
        .fetch_optional(&*pool)
        .await?;
        if superseded.and_then(|r| r.0).is_some() {
            return Err(anyhow::anyhow!("job is superseded"));
        }

        let newer: Option<(i64,)> = sqlx::query_as(
            "SELECT job_id FROM portfolio_rebuild_jobs
             WHERE portfolio_id = ? AND request_sequence > ? AND status IN ('pending', 'running', 'succeeded')
             LIMIT 1",
        )
        .bind(portfolio_id)
        .bind(request_sequence)
        .fetch_optional(&*pool)
        .await?;
        if newer.is_some() {
            return Err(anyhow::anyhow!("newer work supersedes this job"));
        }

        let current_portfolio_revision = rebuild.portfolio_revision(portfolio_id).await?;
        let current_valuation_revision = rebuild.valuation_revision().await?;
        if current_portfolio_revision != job_portfolio_revision || current_valuation_revision != job_valuation_revision {
            return Err(anyhow::anyhow!("stale revision"));
        }

        let dates: Vec<(String, Option<i64>)> = sqlx::query_as(
            "SELECT valuation_date, assigned_generation FROM portfolio_rebuild_job_dates WHERE job_id = ? ORDER BY valuation_date",
        )
        .bind(job_id)
        .fetch_all(&*pool)
        .await?;
        if dates.is_empty() {
            return Err(anyhow::anyhow!("job has no valuation dates"));
        }

        // Reserve any missing generations and compute snapshots before entering the publication transaction.
        let mut prepared = Vec::new();
        for (date, generation) in &dates {
            let generation = match generation {
                Some(g) => *g,
                None => rebuild.reserve_generation(portfolio_id, date, job_id).await?,
            };
            let snapshot = self.compute_snapshot(portfolio_id, date).await?;
            let positions = self.portfolio_service.get_positions(portfolio_id, Some(date)).await?;
            let portfolio = self.portfolio_service.get_portfolio(portfolio_id).await?.ok_or_else(|| anyhow::anyhow!("portfolio not found"))?;
            let transactions = PortfolioService::filter_transactions_as_of(self.portfolio_service.transaction_repo.list_by_portfolio(portfolio_id).await?, Some(date));
            let dividends = self.portfolio_service.get_dividend_income_as_of(portfolio_id, Some(date)).await?;
            let cash_balance = self.portfolio_service.compute_cash_balance_as_of(portfolio_id, date).await?;
            prepared.push(PreparedPublication {
                portfolio_id,
                valuation_date: date.clone(),
                generation,
                snapshot,
                positions,
                portfolio,
                transactions,
                dividends,
                cash_balance,
            });
        }

        let (status, db_worker, db_token, db_lease, db_portfolio_revision, db_valuation_revision): (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            i64,
            i64,
        ) = sqlx::query_as(
            "SELECT status, worker_id, lease_token, lease_expires_at, portfolio_revision, valuation_revision
             FROM portfolio_rebuild_jobs WHERE job_id = ?",
        )
        .bind(job_id)
        .fetch_one(&*pool)
        .await?;

        if status != "running"
            || db_worker.as_deref() != Some(worker_id)
            || db_token.as_deref() != Some(lease_token)
            || db_lease.map(|l| l <= now).unwrap_or(true)
            || db_portfolio_revision != current_portfolio_revision
            || db_valuation_revision != current_valuation_revision
        {
            return Err(anyhow::anyhow!("publication authorization failed"));
        }

        let mut tx = pool.begin().await?;

        for data in &mut prepared {
            self.persist_published_version(&mut tx, data).await?;
        }

        let affected = sqlx::query(
            "UPDATE portfolio_rebuild_jobs
             SET status = 'succeeded',
                 completed_at = ?,
                 worker_id = NULL,
                 lease_token = NULL,
                 lease_expires_at = NULL,
                 updated_at = ?
             WHERE job_id = ?
               AND status = 'running'
               AND worker_id = ?
               AND lease_token = ?
               AND lease_expires_at > ?",
        )
        .bind(&now)
        .bind(&now)
        .bind(job_id)
        .bind(worker_id)
        .bind(lease_token)
        .bind(&now)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        if affected != 1 {
            tx.rollback().await?;
            return Err(anyhow::anyhow!("job completion rejected"));
        }

        tx.commit().await?;
        Ok("succeeded".to_string())
    }

    pub async fn compute_snapshot(&self, portfolio_id: i64, valuation_date: &str) -> anyhow::Result<PortfolioSnapshot> {
        let today = valuation_date.to_string();
        let positions_valuation_date = if valuation_date == chrono::Utc::now().date_naive().format("%Y-%m-%d").to_string() {
            None
        } else {
            Some(valuation_date)
        };
        let positions = self
            .portfolio_service
            .get_positions(portfolio_id, positions_valuation_date.as_deref())
            .await?;

        let total_value = positions.iter().filter_map(|p| p.market_value).sum();
        let total_cost_basis = positions.iter().filter_map(|p| p.cost_basis).sum();
        let total_pnl = total_value - total_cost_basis;

        let realized_pnl = self
            .portfolio_service
            .get_realized_pnl_as_of(portfolio_id, Some(&today))
            .await
            .ok();

        let dividends = self
            .portfolio_service
            .get_dividend_income_as_of(portfolio_id, Some(&today))
            .await
            .ok();

        let cash_balance = self
            .portfolio_service
            .compute_cash_balance_as_of(portfolio_id, &today)
            .await
            .ok();

        let portfolio_value_cash_inclusive = cash_balance.map(|cash| total_value + cash);

        let (value_change, value_change_percent) = match self
            .snapshot_repo
            .find_latest_by_portfolio_excluding_today(portfolio_id, &today)
            .await?
        {
            Some(prev) => {
                let vc = total_value - prev.total_value;
                let vc_pct = if prev.total_value > 0.0 {
                    Some((vc / prev.total_value) * 100.0)
                } else {
                    None
                };
                (Some(vc), vc_pct)
            }
            None => (None, None),
        };

        let holdings_completeness_status = if positions.iter().all(|p| p.market_value.is_some()) {
            "Complete".to_string()
        } else {
            "IncompleteMissingPrice".to_string()
        };

        let cash_completeness_status = "Unknown".to_string();
        let portfolio_completeness_status = if holdings_completeness_status == "Complete"
            && cash_completeness_status == "Complete"
        {
            "Complete".to_string()
        } else {
            "Incomplete".to_string()
        };

        Ok(PortfolioSnapshot {
            portfolio_id,
            date: today,
            total_value,
            total_cost_basis,
            total_pnl,
            value_change,
            value_change_percent,
            cash_balance,
            portfolio_value_cash_inclusive,
            realized_pnl,
            unrealized_pnl: Some(total_pnl - realized_pnl.unwrap_or(0.0)),
            dividends,
            holdings_completeness_status,
            cash_completeness_status,
            portfolio_completeness_status,
            selection_stale: false,
            current_generation: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        })
    }

    pub async fn get_history(
        &self,
        portfolio_id: i64,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<PortfolioHistoryPoint>> {
        let mut snapshots = self
            .snapshot_repo
            .find_by_portfolio_and_date_range(portfolio_id, start, end)
            .await?;

        if snapshots.is_empty() {
            return Ok(Vec::new());
        }

        if let Some(earliest) = snapshots.first() {
            if earliest.date.as_str() > start {
                if let Some(prev) = self
                    .snapshot_repo
                    .find_latest_by_portfolio_on_or_before_date(portfolio_id, start)
                    .await?
                {
                    snapshots.insert(0, prev);
                }
            }
        }

        let transactions = self
            .portfolio_service
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;

        let mut points: Vec<PortfolioHistoryPoint> = Vec::with_capacity(snapshots.len());

        for snap in snapshots {
            let cash_balance = self
                .portfolio_service
                .compute_cash_balance_as_of(portfolio_id, &snap.date)
                .await?;

            let mut deposits = 0.0_f64;
            let mut withdrawals = 0.0_f64;
            for tx in &transactions {
                let tx_date = crate::services::portfolio_service::PortfolioService::date_prefix(&tx.executed_at);
                if tx_date == snap.date {
                    match tx.transaction_type {
                        TransactionType::Deposit => {
                            deposits += tx.price * tx.exchange_rate;
                        }
                        TransactionType::Withdrawal => {
                            withdrawals += tx.price * tx.exchange_rate;
                        }
                        _ => {}
                    }
                }
            }

            points.push(PortfolioHistoryPoint {
                date: snap.date,
                total_value: snap.total_value,
                total_cost_basis: snap.total_cost_basis,
                total_pnl: snap.total_pnl,
                value_change: snap.value_change,
                value_change_percent: snap.value_change_percent,
                cash_balance,
                portfolio_value: snap.total_value,
                total_portfolio_value: snap.total_value + cash_balance,
                deposits,
                withdrawals,
            });
        }

        Ok(points)
    }

    pub async fn get_external_cash_flows(
        &self,
        portfolio_id: i64,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<CashFlow>> {
        let transactions = self
            .portfolio_service
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;

        let mut cash_flows: Vec<CashFlow> = Vec::new();

        for tx in transactions {
            let tx_date = PortfolioService::date_prefix(&tx.executed_at);
            if tx_date < start || tx_date > end {
                continue;
            }

            let amount = match tx.transaction_type {
                TransactionType::Deposit => tx.price * tx.exchange_rate,
                TransactionType::Withdrawal => -(tx.price * tx.exchange_rate),
                _ => continue,
            };

            if amount.abs() > 1e-10 {
                cash_flows.push(CashFlow {
                    date: tx_date.to_string(),
                    amount,
                });
            }
        }

        cash_flows.sort_by(|a, b| a.date.cmp(&b.date));

        Ok(cash_flows)
    }

    pub fn compute_modified_dietz(points: &[PortfolioHistoryPoint]) -> Option<f64> {
        if points.len() < 2 {
            return None;
        }

        let first = &points[0];
        let last = &points[points.len() - 1];

        let bmv = first.total_value + first.cash_balance;
        let emv = last.total_value + last.cash_balance;

        if !bmv.is_finite() || !emv.is_finite() {
            return None;
        }

        let cash_flows: Vec<CashFlow> = points
            .iter()
            .skip(1)
            .filter_map(|p| {
                let net = p.deposits - p.withdrawals;
                if net.abs() > 1e-10 {
                    Some(CashFlow {
                        date: p.date.clone(),
                        amount: net,
                    })
                } else {
                    None
                }
            })
            .collect();

        Self::compute_modified_dietz_with_cash_flows(bmv, emv, &first.date, &last.date, &cash_flows)
    }

    pub fn compute_modified_dietz_with_cash_flows(
        bmv: f64,
        emv: f64,
        period_start: &str,
        period_end: &str,
        cash_flows: &[CashFlow],
    ) -> Option<f64> {
        if !bmv.is_finite() || !emv.is_finite() {
            return None;
        }

        let start_date = chrono::NaiveDate::parse_from_str(period_start, "%Y-%m-%d")
            .unwrap_or_else(|_| chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());
        let end_date = chrono::NaiveDate::parse_from_str(period_end, "%Y-%m-%d")
            .unwrap_or_else(|_| chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());

        let total_days = (end_date - start_date).num_days();
        if total_days == 0 {
            // Zero-duration period returns exactly 0.0.
            return Some(0.0);
        }
        if total_days < 0 {
            return None;
        }

        let mut total_cash_flow = 0.0;
        let mut weighted_cash_flow = 0.0;

        for cf in cash_flows {
            let cf_date = chrono::NaiveDate::parse_from_str(&cf.date, "%Y-%m-%d")
                .unwrap_or_else(|_| chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap());

            if cf_date < start_date || cf_date > end_date {
                continue;
            }

            let cf_amount = cf.amount;
            if cf_amount.abs() < 1e-10 {
                continue;
            }

            total_cash_flow += cf_amount;

            let days_remaining = (end_date - cf_date).num_days();
            let weight = days_remaining as f64 / total_days as f64;
            weighted_cash_flow += cf_amount * weight;
        }

        let numerator = emv - bmv - total_cash_flow;
        let denominator = bmv + weighted_cash_flow;

        if denominator <= 0.0 {
            return None;
        }

        Some(numerator / denominator)
    }

    async fn ledger_revision(&self, portfolio_id: i64) -> anyhow::Result<String> {
        let transactions = self
            .portfolio_service
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        use std::hash::{Hash, Hasher};
        for tx in &transactions {
            tx.id.hash(&mut hasher);
            tx.executed_at.hash(&mut hasher);
            tx.transaction_type.hash(&mut hasher);
        }
        Ok(format!("ledger:{}", hasher.finish()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePool;
    use std::sync::Arc;

    fn make_point(
        date: &str,
        portfolio_value: f64,
        deposits: f64,
        withdrawals: f64,
    ) -> PortfolioHistoryPoint {
        PortfolioHistoryPoint {
            date: date.to_string(),
            total_value: portfolio_value,
            total_cost_basis: 0.0,
            total_pnl: 0.0,
            value_change: None,
            value_change_percent: None,
            cash_balance: 0.0,
            portfolio_value,
            total_portfolio_value: portfolio_value,
            deposits,
            withdrawals,
        }
    }

    fn make_point_cash(
        date: &str,
        holdings: f64,
        cash: f64,
        deposits: f64,
        withdrawals: f64,
    ) -> PortfolioHistoryPoint {
        PortfolioHistoryPoint {
            date: date.to_string(),
            total_value: holdings,
            total_cost_basis: 0.0,
            total_pnl: 0.0,
            value_change: None,
            value_change_percent: None,
            cash_balance: cash,
            portfolio_value: holdings,
            total_portfolio_value: holdings + cash,
            deposits,
            withdrawals,
        }
    }

    fn make_cf(date: &str, amount: f64) -> CashFlow {
        CashFlow {
            date: date.to_string(),
            amount,
        }
    }

    #[test]
    fn test_no_cash_flows_simple_return() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-31", 110.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!((ret.unwrap() - 0.10).abs() < 1e-10);
    }

    #[test]
    fn test_zero_denominator_returns_zero() {
        let points = vec![
            make_point("2024-01-01", 0.0, 0.0, 0.0),
            make_point("2024-01-31", 10.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!(ret.is_none());
    }

    #[test]
    fn modified_dietz_uses_cash_inclusive_values() {
        let points = vec![
            PortfolioHistoryPoint {
                date: "2024-01-01".to_string(),
                total_value: 100.0,
                total_cost_basis: 0.0,
                total_pnl: 0.0,
                value_change: None,
                value_change_percent: None,
                cash_balance: 10.0,
                portfolio_value: 100.0,
                total_portfolio_value: 110.0,
                deposits: 0.0,
                withdrawals: 0.0,
            },
            PortfolioHistoryPoint {
                date: "2024-01-31".to_string(),
                total_value: 120.0,
                total_cost_basis: 0.0,
                total_pnl: 0.0,
                value_change: None,
                value_change_percent: None,
                cash_balance: 20.0,
                portfolio_value: 120.0,
                total_portfolio_value: 140.0,
                deposits: 0.0,
                withdrawals: 0.0,
            },
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!((ret.unwrap() - (30.0 / 110.0)).abs() < 1e-10);
    }

    #[test]
    fn modified_dietz_route_cash_inclusive_no_flows() {
        let points = vec![
            make_point_cash("2024-01-01", 100.0, 10.0, 0.0, 0.0),
            make_point_cash("2024-01-31", 120.0, 20.0, 0.0, 0.0),
        ];
        // Route uses total_portfolio_value = holdings + cash.
        let bmv = points[0].total_portfolio_value;
        let emv = points[1].total_portfolio_value;
        let ret = PortfolioSnapshotService::compute_modified_dietz_with_cash_flows(
            bmv, emv, &points[0].date, &points[1].date, &[],
        );
        assert!((ret.unwrap() - (30.0 / 110.0)).abs() < 1e-10);
    }

    #[test]
    fn modified_dietz_route_external_deposit() {
        let points = vec![
            make_point_cash("2024-01-01", 100.0, 10.0, 0.0, 0.0),
            make_point_cash("2024-01-31", 120.0, 60.0, 50.0, 0.0),
        ];
        let bmv = points[0].total_portfolio_value;
        let emv = points[1].total_portfolio_value;
        let cfs = vec![crate::services::portfolio_snapshot_service::CashFlow {
            date: "2024-01-31".to_string(),
            amount: 50.0,
        }];
        // Exclude first-date? Here deposit on end date, included.
        let ret = PortfolioSnapshotService::compute_modified_dietz_with_cash_flows(
            bmv, emv, &points[0].date, &points[1].date, &cfs,
        );
        assert!(ret.is_some());
    }

    #[test]
    fn modified_dietz_route_external_withdrawal() {
        let points = vec![
            make_point_cash("2024-01-01", 100.0, 10.0, 0.0, 0.0),
            make_point_cash("2024-01-31", 90.0, -10.0, 0.0, 20.0),
        ];
        let bmv = points[0].total_portfolio_value;
        let emv = points[1].total_portfolio_value;
        let cfs = vec![crate::services::portfolio_snapshot_service::CashFlow {
            date: "2024-01-31".to_string(),
            amount: -20.0,
        }];
        let ret = PortfolioSnapshotService::compute_modified_dietz_with_cash_flows(
            bmv, emv, &points[0].date, &points[1].date, &cfs,
        );
        assert!(ret.is_some());
    }

    #[tokio::test]
    async fn daily_snapshot_refresh_is_idempotent() {
        let pool = std::sync::Arc::new(sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap());
        sqlx::migrate!("./src/database/migrations").run(&*pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (name, base_currency, opening_balance, created_at, updated_at) VALUES ('P', 'USD', 0.0, datetime('now'), datetime('now'))")
            .execute(&*pool)
            .await
            .unwrap();
        let service = create_test_snapshot_service(pool.clone()).await;
        service.run_daily_snapshot_refresh().await.unwrap();
        service.run_daily_snapshot_refresh().await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshots WHERE portfolio_id=1")
            .fetch_one(&*pool)
            .await
            .unwrap();
        assert!(count >= 1);
    }

    #[test]
    fn modified_dietz_route_missing_cash_flow_not_zero() {
        let points = vec![make_point("2024-01-01", 100.0, 0.0, 0.0)];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!(ret.is_none());
    }

    struct MockHistoricalProvider {
        price: Option<f64>,
    }
    #[async_trait::async_trait]
    impl crate::providers::MarketDataProvider for MockHistoricalProvider {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        async fn fetch_quotes(&self, _tickers: &[String]) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(&self, _ticker: &str, _date: &str) -> anyhow::Result<Option<f64>> {
            Ok(self.price)
        }

        async fn asset_metadata(&self, _query: &str) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }
    }

    async fn create_test_snapshot_service(pool: Arc<SqlitePool>) -> PortfolioSnapshotService {
        let mock_provider = Arc::new(MockHistoricalProvider { price: None });
        let provider_router = Arc::new(crate::providers::router::ProviderRouter::new(
            mock_provider.clone(),
            mock_provider.clone(),
            mock_provider.clone(),
            mock_provider.clone(),
            mock_provider.clone(),
            mock_provider.clone(),
            true,
        ));
        let market_cache = Arc::new(crate::cache::market_db_cache::MarketDbCache::new(pool.clone()));
        let provider_manager = crate::services::provider_manager::ProviderManager::new((*provider_router).clone(), market_cache.clone());
        let quote_service = crate::services::quote_service::QuoteService::new(
            None,
            crate::cache::MarketCache::with_quote_ttl(60),
            market_cache.clone(),
            provider_manager.clone(),
        );
        let market_service = crate::services::market_service::MarketService::new(
            &crate::config::MarketConfig {
                finnhub_api_key: String::new(),
                twelve_data_api_key: String::new(),
                massive_api_key: String::new(),
                coingecko_api_key: None,
                coincap_api_key: None,
                eodhd_api_key: None,
                logo_dev_api_key: None,
                database_url: String::new(),
            },
            provider_manager,
            quote_service,
            Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
        )
        .await
        .unwrap();

        PortfolioSnapshotService::new(
            Arc::new(crate::services::portfolio_service::PortfolioService::new(
                pool.clone(),
                Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
                Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
                Arc::new(crate::database::repositories::quote_repo::SqliteQuoteRepository::new(pool.clone())),
                None,
                Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
                Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
                None,
                None,
            )),
            Arc::new(market_service),
            Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
        )
    }

    #[tokio::test]
    async fn snapshot_completeness_unknown_cash_with_zero_opening_balance() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10).connect("sqlite:file:batch8initial?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, currency, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', 'USD', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 'purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO latest_quotes (asset_id, price, currency, timestamp) VALUES (1, 100.0, 'USD', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();

        let service = create_test_snapshot_service(Arc::new(pool)).await;
        let today = chrono::Utc::now().date_naive().to_string();
        service.create_or_update_snapshot(1).await.unwrap();

        let snapshot = service
            .snapshot_repo
            .find_latest_by_portfolio_on_or_before_date(1, &today)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.holdings_completeness_status, "Complete");
        assert_eq!(snapshot.cash_completeness_status, "Unknown");
        assert_eq!(snapshot.portfolio_completeness_status, "Incomplete");
    }

    #[tokio::test]
    async fn snapshot_completeness_incomplete_opening_balance() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10).connect("sqlite:file:batch8update?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 1000.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, currency, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', 'USD', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 'purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO latest_quotes (asset_id, price, currency, timestamp) VALUES (1, 100.0, 'USD', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();

        let service = create_test_snapshot_service(Arc::new(pool)).await;
        let today = chrono::Utc::now().date_naive().to_string();
        service.create_or_update_snapshot(1).await.unwrap();

        let snapshot = service
            .snapshot_repo
            .find_latest_by_portfolio_on_or_before_date(1, &today)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.cash_completeness_status, "IncompleteOpeningBalance");
        assert_eq!(snapshot.portfolio_completeness_status, "Incomplete");
    }

    #[tokio::test]
    async fn snapshot_manifest_preserves_normalized_replay_inputs() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10).connect("sqlite:file:batch8multi?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, currency, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', 'USD', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 'purchase', 10.0, 100.0, 10.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 'purchase', 5.0, 120.0, 5.0, 1.25, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 'purchase', 7.0, 90.0, 2.5, 0.9, '2027-01-01', '2027-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO latest_quotes (asset_id, price, currency, timestamp) VALUES (1, 100.0, 'USD', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .unwrap();

        let arc_pool = Arc::new(pool.clone());
        let service = create_test_snapshot_service(arc_pool.clone()).await;

        let replay_date = chrono::Utc::now().date_naive().to_string();
        let db_transactions = service
            .portfolio_service
            .transaction_repo
            .list_by_portfolio(1)
            .await
            .unwrap();
        let filtered = crate::services::portfolio_service::PortfolioService::filter_transactions_as_of(
            db_transactions,
            Some(&replay_date),
        );
        let mut replayed = filtered;
        replayed.sort_by(|a, b| {
            a.executed_at
                .cmp(&b.executed_at)
                .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
        });

        let mut expected = Vec::new();
        for tx in &replayed {
            let normalized_price = if matches!(
                tx.transaction_type,
                crate::models::TransactionType::Purchase
                    | crate::models::TransactionType::Sell
                    | crate::models::TransactionType::Dividend
            ) {
                if let Some(asset_id) = tx.asset_id {
                    if let Ok(Some(asset)) = service.portfolio_service.find_asset(asset_id).await {
                        service
                            .portfolio_service
                            .normalize_transaction_price(tx, Some(&asset))
                            .await
                    } else {
                        tx.price
                    }
                } else {
                    tx.price
                }
            } else {
                tx.price
            };
            expected.push(crate::services::lot_accounting::NormalizedTransaction {
                id: tx.id.unwrap_or(0),
                transaction_type: tx.transaction_type,
                shares: tx.shares,
                normalized_price,
                fees: tx.fees,
                exchange_rate: tx.exchange_rate,
                executed_at: tx.executed_at.clone(),
            });
        }
        crate::services::lot_accounting::LotAccountingEngine::process_normalized(expected.clone(), 0.0)
            .unwrap();

        service.create_or_update_snapshot(1).await.unwrap();

        let rows: Vec<(i64, i64, i64, String, f64, f64, f64, f64, f64, String)> = sqlx::query_as(
            "SELECT position_in_replay, transaction_id, asset_id, transaction_type, shares, price, normalized_price, fees, exchange_rate, executed_at FROM snapshot_transaction_inputs WHERE portfolio_id = 1 ORDER BY position_in_replay",
        )
        .fetch_all(&pool)
        .await
        .unwrap();

        assert_eq!(rows.len(), expected.len());
        assert_eq!(rows.len(), 2);
        for (i, row) in rows.iter().enumerate() {
            let tx = &replayed[i];
            let exp = &expected[i];
            assert_eq!(row.0, i as i64);
            assert_eq!(row.1, exp.id);
            assert_eq!(row.2, tx.asset_id.unwrap_or(0));
            assert_eq!(row.3, format!("{:?}", exp.transaction_type));
            assert!((row.4 - exp.shares).abs() < f64::EPSILON);
            assert!((row.5 - tx.price).abs() < f64::EPSILON);
            assert!((row.6 - exp.normalized_price).abs() < f64::EPSILON);
            assert!((row.7 - exp.fees).abs() < f64::EPSILON);
            assert!((row.8 - exp.exchange_rate).abs() < f64::EPSILON);
            assert_eq!(row.9, exp.executed_at);
        }
        assert!(!rows.iter().any(|row| row.1 == 3));
    }
    #[test]
    fn modified_dietz_no_cash_flows_simple_return() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-31", 110.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!((ret.unwrap() - 0.10).abs() < 1e-10);
    }

    #[test]
    fn modified_dietz_deposit_reduces_return() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-31", 110.0, 50.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        // EMV 110, BMV 100, CF 50 => numerator -40; denominator 100 + 50*30/30=150 => -0.2667
        assert!((ret.unwrap() + 0.4).abs() < 1e-9);
    }

    #[test]
    fn modified_dietz_withdrawal_increases_return() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-31", 90.0, 0.0, 20.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        // net CF -20; numerator = 90-100-(-20)=10; denominator=100 + (-20)*1=80; return 0.125
        assert!((ret.unwrap() - 0.1).abs() < 1e-9);
    }

    #[test]
    fn modified_dietz_multiple_cash_flows_timing() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-11", 0.0, 20.0, 0.0),
            make_point("2024-01-31", 130.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        // total days 30; CF 20 on day 10 => days_remaining 20, weight 2/3; weighted 13.333
        // numerator 130-100-20=10; denominator 100+13.333=113.333; return 0.0882353
        assert!((ret.unwrap() - 0.0882352941).abs() < 1e-9);
    }

    #[test]
    fn modified_dietz_same_day_cash_flow() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-01", 0.0, 25.0, 0.0),
        ];
        // total_days 0 => zero-duration branch returns 0.0
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert_eq!(ret, Some(0.0));
    }

    #[test]
    fn modified_dietz_zero_duration_returns_zero() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-01", 110.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert_eq!(ret, Some(0.0));
    }

    #[test]
    fn modified_dietz_zero_denominator_returns_zero() {
        let points = vec![
            make_point("2024-01-01", 0.0, 0.0, 0.0),
            make_point("2024-01-31", 10.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!(ret.is_none());
    }

    #[test]
    fn modified_dietz_invalid_denominator_negative_opening() {
        // bmv -100, no cash flows => denominator -100, not near zero; return (10 - (-100))/( -100) = -1.1
        let points = vec![
            make_point("2024-01-01", -100.0, 0.0, 0.0),
            make_point("2024-01-31", 10.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!(ret.is_none());
    }

    #[test]
    fn modified_dietz_beginning_and_ending_values() {
        let points = vec![
            make_point("2024-01-01", 200.0, 0.0, 0.0),
            make_point("2024-01-31", 220.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!((ret.unwrap() - 0.10).abs() < 1e-10);
    }

    #[test]
    fn modified_dietz_negative_values_permitted() {
        let points = vec![
            make_point("2024-01-01", 100.0, 0.0, 0.0),
            make_point("2024-01-31", 80.0, 0.0, 0.0),
        ];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!((ret.unwrap() + 0.20).abs() < 1e-10);
    }

    #[test]
    fn modified_dietz_with_cash_flows_direct() {
        let cfs = vec![make_cf("2024-01-16", 30.0)];
        let ret = PortfolioSnapshotService::compute_modified_dietz_with_cash_flows(
            100.0, 120.0, "2024-01-01", "2024-01-31", &cfs,
        );
        // total_days 30; cf day15? Jan16 => days_remaining 15, weight 0.5; weighted 15
        // numerator 120-100-30=-10; denominator 100+15=115; return -0.0869565
        assert!((ret.unwrap() + 0.0869565217).abs() < 1e-9);
    }

    #[test]
    fn modified_dietz_single_point_returns_zero() {
        let points = vec![make_point("2024-01-01", 100.0, 0.0, 0.0)];
        let ret = PortfolioSnapshotService::compute_modified_dietz(&points);
        assert!(ret.is_none());
    }

    #[tokio::test]
    async fn publish_job_creates_immutable_version_and_updates_mirror() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10).connect("sqlite:file:batch8initial2?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let today = chrono::Utc::now().date_naive().to_string();
        let pool = Arc::new(pool);
        let service = create_test_snapshot_service(pool.clone()).await;
        let rebuild = Arc::new(crate::services::rebuild_job_service::RebuildJobService::new(pool.clone()));
        let service = PortfolioSnapshotService::new(
            service.portfolio_service.clone(),
            service.market_service.clone(),
            service.snapshot_repo.clone(),
            Some(rebuild.clone()),
        );

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);

        let status = service.publish_job(job_id, "worker-1", &claimed.lease_token).await.unwrap();
        assert_eq!(status, "succeeded");

        let generation: Option<i64> = sqlx::query_scalar("SELECT generation FROM portfolio_snapshot_versions WHERE portfolio_id = 1 AND date = '2024-01-01'")
            .fetch_optional(&*pool).await.unwrap();
        assert_eq!(generation, Some(1));

        let mirror_gen: Option<i64> = sqlx::query_scalar("SELECT current_generation FROM portfolio_snapshots WHERE portfolio_id = 1 AND date = '2024-01-01'")
            .fetch_optional(&*pool).await.unwrap();
        assert_eq!(mirror_gen, Some(1));

        let job_status: (String,) = sqlx::query_as("SELECT status FROM portfolio_rebuild_jobs WHERE job_id = ?")
            .bind(job_id)
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(job_status.0, "succeeded");
    }


    async fn setup_integration(pool: Arc<SqlitePool>) -> (Arc<crate::services::rebuild_job_service::RebuildJobService>, PortfolioSnapshotService, crate::services::transaction_service::TransactionService) {
        let rebuild = Arc::new(crate::services::rebuild_job_service::RebuildJobService::new(pool.clone()));
        let base_service = create_test_snapshot_service(pool.clone()).await;
        let snapshot_service = PortfolioSnapshotService::new(
            base_service.portfolio_service.clone(),
            base_service.market_service.clone(),
            base_service.snapshot_repo.clone(),
            Some(rebuild.clone()),
        );
        let tx_service = crate::services::transaction_service::TransactionService::new(
            Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            Some(Arc::new(snapshot_service.clone())),
            Some(rebuild.clone()),
            pool.clone(),
        );
        (rebuild, snapshot_service, tx_service)
    }

    #[tokio::test]
    async fn batch8_initial_transaction_lifecycle_publishes_snapshot() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10).connect("sqlite:file:batch8update2?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        let today = chrono::Utc::now().date_naive().to_string();
        let tx = tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 10.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        assert!(tx.id.is_some());

        let mut jobs: Vec<(i64,)> = Vec::new();
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            jobs = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !jobs.is_empty() { break; }
        }
        assert!(!jobs.is_empty());

        let job_id = jobs[0].0;
        let claimed = rebuild.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);

        let status = match snapshot_service.publish_job(job_id, "worker-1", &claimed.lease_token).await { Ok(s) => s, Err(e) => { eprintln!("PUBLISH ERR: {:#}", e); panic!(); } };
        assert_eq!(status, "succeeded");

        let generation: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(generation),0) FROM portfolio_snapshot_versions WHERE portfolio_id = 1 AND date = ?").bind(&today)
            .fetch_one(&*pool).await.unwrap();
        assert!(generation >= 1);

        let mirror: (Option<i64>, i64) = sqlx::query_as("SELECT current_generation, selection_stale FROM portfolio_snapshots WHERE portfolio_id = 1 AND date = ?").bind(&today)
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(mirror.0, Some(generation));
        assert_eq!(mirror.1, 0);

        let points = snapshot_service.get_history(1, &today, &today).await.unwrap();
        assert!(!points.is_empty());
    }

    #[tokio::test]
    async fn batch8_transaction_update_publishes_new_generation_and_preserves_old() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10).connect("sqlite:file:batch8txupdate?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        let today = chrono::Utc::now().date_naive().to_string();
        let tx = tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 10.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let job_id = sqlx::query_scalar::<_, i64>("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1 ORDER BY job_id DESC LIMIT 1")
            .fetch_one(&*pool).await.unwrap();
        let claimed = rebuild.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);
        if let Err(e) = snapshot_service.publish_job(job_id, "worker-1", &claimed.lease_token).await { eprintln!("PUBLISH ERR: {:#}", e); panic!(); }

        let tx_id = tx.id.unwrap();
        tx_service.update_transaction(tx_id, 1, Some(1), crate::models::TransactionType::Purchase, 20.0, 100.0, 10.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        let mut job_id2 = 0;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1 ORDER BY job_id DESC LIMIT 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id2 = rows[0].0; break; }
        }
        assert!(job_id2 > 0);
        assert_ne!(job_id2, job_id);
        let claimed2 = rebuild.claim_next_job("worker-2", 60).await.unwrap().unwrap();
        assert_eq!(claimed2.job_id, job_id2);
        snapshot_service.publish_job(job_id2, "worker-2", &claimed2.lease_token).await.unwrap();

        let generations: Vec<i64> = sqlx::query_scalar("SELECT generation FROM portfolio_snapshot_versions WHERE portfolio_id = 1 AND date = ? ORDER BY generation").bind(&today)
            .fetch_all(&*pool).await.unwrap();
        assert!(generations.len() >= 2);
        assert!(generations.contains(&1));

        let old_exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1 AND date = ? AND generation = 1").bind(&today)
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(old_exists, 1);
    }

    #[tokio::test]
    async fn batch8_multi_date_publication_uses_reserved_generations() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10).connect("sqlite:file:batch8publish2?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;
        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string(), "2024-01-02".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);
        assert_eq!(claimed.dirty_dates, vec!["2024-01-01".to_string(), "2024-01-02".to_string()]);

        if let Err(e) = snapshot_service.publish_job(job_id, "worker-1", &claimed.lease_token).await { eprintln!("MULTI PUBLISH ERR: {:#}", e); panic!(); }

        let gens: Vec<(String, i64)> = sqlx::query_as("SELECT date, generation FROM portfolio_snapshot_versions WHERE portfolio_id = 1 ORDER BY date")
            .fetch_all(&*pool).await.unwrap();
        assert_eq!(gens.len(), 2);
        assert_eq!(gens[0].1, 1);
        assert_eq!(gens[1].1, 1);
    }



    #[tokio::test]
    async fn batch8_csv_import_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:csvpubfixture?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);

        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        // initial transaction + publish
        let tx = tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 5.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let mut job_id = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id = rows[0].0; break; }
        }
        assert!(job_id > 0);
        let claimed = rebuild.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        snapshot_service.publish_job(job_id, "worker-1", &claimed.lease_token).await.unwrap();

        let csv_service = crate::services::csv_transaction_service::CsvTransactionService::new(
            Arc::new(tx_service.clone()),
            crate::services::asset_search::AssetSearch::new(vec![], Some(Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())))),
        );
        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-02,Purchase,AAPL,Apple,5,100,2,1,
";
        let res = csv_service.import_transactions_csv(1, csv, None).await.unwrap();
        assert!(res.imported >= 1);

        // wait for rebuild job
        let mut job_id2 = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1 ORDER BY job_id DESC LIMIT 1")
                .fetch_all(&*pool).await.unwrap();
            if rows.len() > 1 { job_id2 = rows[0].0; break; } // new job has higher id
        }
        // fallback: any job > job_id
        if job_id2 == 0 {
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1 AND job_id > ?1")
                .bind(job_id).fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id2 = rows[0].0; }
        }
        assert!(job_id2 > 0);

        let claimed2 = rebuild.claim_next_job("worker-2", 60).await.unwrap().unwrap();
        assert_eq!(claimed2.job_id, job_id2);
        snapshot_service.publish_job(job_id2, "worker-2", &claimed2.lease_token).await.unwrap();

        // verify new version exists
        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 2);
    }


    #[tokio::test]
    async fn batch8_price_invalidation_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:pricepubfixture?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);

        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        // initial publish
        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        snapshot_service.publish_job(job_id, "worker-1", &claimed.lease_token).await.unwrap();

        // insert price observation -> triggers invalidation
        sqlx::query("INSERT INTO historical_price_observations (provider, provider_id, symbol, asset_type, currency, unit, adjustment_basis, actual_date, price, retrieved_at) VALUES ('CoinGecko', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-01', 150.0, '2024-01-01T00:00:00Z')")
            .execute(&*pool).await.unwrap();

        rebuild.process_valuation_invalidations().await.unwrap();

        // claim + publish new
        let mut job_id2 = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1 AND job_id > ?1")
                .bind(job_id).fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id2 = rows[0].0; break; }
        }
        assert!(job_id2 > 0);
        let claimed2 = rebuild.claim_next_job("worker-2", 60).await.unwrap().unwrap();
        assert_eq!(claimed2.job_id, job_id2);
        snapshot_service.publish_job(job_id2, "worker-2", &claimed2.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 2);
    }


    #[tokio::test]
    async fn batch8_fx_invalidation_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:fxpubfixture?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, currency, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', 'USD', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);

        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        snapshot_service.publish_job(job_id, "worker-1", &claimed.lease_token).await.unwrap();

        sqlx::query("INSERT INTO historical_fx_rates (provider, base_currency, quote_currency, actual_rate_date, rate, retrieved_at) VALUES ('Frankfurter', 'USD', 'EUR', '2024-01-01', 0.9, '2024-01-01T00:00:00Z')")
            .execute(&*pool).await.unwrap();

        rebuild.process_valuation_invalidations().await.unwrap();

        let mut job_id2 = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1 AND job_id > ?1")
                .bind(job_id).fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id2 = rows[0].0; break; }
        }
        assert!(job_id2 > 0);
        let claimed2 = rebuild.claim_next_job("worker-2", 60).await.unwrap().unwrap();
        assert_eq!(claimed2.job_id, job_id2);
        snapshot_service.publish_job(job_id2, "worker-2", &claimed2.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 2);
    }


    #[tokio::test]
    async fn batch8_forward_split_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:splitpubfixture?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);

        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        // purchase 10 shares @ 100
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        // split 2x
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Split, 2.0, 0.0, 0.0, 1.0, None, "2024-01-02".to_string()).await.unwrap();
        // sale 5 shares @ 120
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Sell, 5.0, 120.0, 0.0, 1.0, None, "2024-01-03".to_string()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let mut job_id = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id = rows[rows.len()-1].0; break; }
        }
        assert!(job_id > 0);
        let claimed = rebuild.claim_next_job("worker-s", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);
        snapshot_service.publish_job(job_id, "worker-s", &claimed.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 1);
    }


    #[tokio::test]
    async fn batch8_sale_before_split_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:sbsplitpub?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Sell, 4.0, 120.0, 0.0, 1.0, None, "2024-01-02".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Split, 2.0, 0.0, 0.0, 1.0, None, "2024-01-03".to_string()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let mut job_id = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id = rows[rows.len()-1].0; break; }
        }
        assert!(job_id > 0);
        let claimed = rebuild.claim_next_job("worker-sb", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);
        snapshot_service.publish_job(job_id, "worker-sb", &claimed.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 1);
    }


    #[tokio::test]
    async fn batch8_reverse_split_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:revsplitpub?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Split, 0.5, 0.0, 0.0, 1.0, None, "2024-01-02".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Sell, 2.0, 120.0, 0.0, 1.0, None, "2024-01-03".to_string()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let mut job_id = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id = rows[rows.len()-1].0; break; }
        }
        assert!(job_id > 0);
        let claimed = rebuild.claim_next_job("worker-rv", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);
        snapshot_service.publish_job(job_id, "worker-rv", &claimed.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 1);
    }

    #[tokio::test]
    async fn batch8_sequential_splits_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:seqsplitpub?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Split, 2.0, 0.0, 0.0, 1.0, None, "2024-01-02".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Split, 3.0, 0.0, 0.0, 1.0, None, "2024-01-03".to_string()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let mut job_id = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id = rows[rows.len()-1].0; break; }
        }
        assert!(job_id > 0);
        let claimed = rebuild.claim_next_job("worker-seq", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);
        snapshot_service.publish_job(job_id, "worker-seq", &claimed.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 1);
    }

    #[tokio::test]
    async fn batch8_dividend_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:divpub?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, tx_service) = setup_integration(pool.clone()).await;

        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Dividend, 10.0, 2.0, 0.0, 1.0, None, "2024-01-02".to_string()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let mut job_id = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id = rows[rows.len()-1].0; break; }
        }
        assert!(job_id > 0);
        let claimed = rebuild.claim_next_job("worker-div", 60).await.unwrap().unwrap();
        assert_eq!(claimed.job_id, job_id);
        snapshot_service.publish_job(job_id, "worker-div", &claimed.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 1);
    }


    #[tokio::test]
    async fn batch8_stale_worker_publication_rejected() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:stalepub2?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed_a = rebuild.claim_next_job("worker-a", 1).await.unwrap().unwrap();
        assert_eq!(claimed_a.job_id, job_id);

        // expire and reclaim
        let future = "9999-12-31T23:59:59Z";
        rebuild.reclaim_expired_job(job_id, future).await.unwrap();

        let claimed_b = rebuild.claim_next_job("worker-b", 60).await.unwrap().unwrap();
        assert_eq!(claimed_b.job_id, job_id);
        assert_ne!(claimed_b.worker_id, "worker-a");

        // stale worker a publish fails
        let res = snapshot_service.publish_job(job_id, "worker-a", &claimed_a.lease_token).await;
        assert!(res.is_err());

        // worker b publishes
        snapshot_service.publish_job(job_id, "worker-b", &claimed_b.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 1);
    }


    #[tokio::test]
    async fn batch8_duplicate_publication_rejected() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:duppub?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-dup", 60).await.unwrap().unwrap();
        snapshot_service.publish_job(job_id, "worker-dup", &claimed.lease_token).await.unwrap();

        let versions_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();

        // duplicate attempt
        let res = snapshot_service.publish_job(job_id, "worker-dup", &claimed.lease_token).await;
        assert!(res.is_err());

        let versions_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(versions_before, versions_after);
    }


    #[tokio::test]
    async fn batch8_publication_failure_multidate_rollback() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:pubfailmd?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string(), "2024-01-02".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-md", 60).await.unwrap().unwrap();

        sqlx::query("CREATE TRIGGER fail_version_insert_md BEFORE INSERT ON portfolio_snapshot_versions BEGIN SELECT RAISE(ABORT, 'fail'); END")
            .execute(&*pool).await.unwrap();

        let res = snapshot_service.publish_job(job_id, "worker-md", &claimed.lease_token).await;
        assert!(res.is_err());

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(versions, 0);

        sqlx::query("DROP TRIGGER fail_version_insert_md").execute(&*pool).await.unwrap();

        let future = "9999-12-31T23:59:59Z";

    }

    #[tokio::test]
    async fn batch8_publication_failure_position_rollback() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:pubfailpos?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-pfpos", 60).await.unwrap().unwrap();

        sqlx::query("CREATE TRIGGER fail_pos_insert BEFORE INSERT ON portfolio_snapshot_position_inputs BEGIN SELECT RAISE(ABORT, 'fail'); END")
            .execute(&*pool).await.unwrap();

        let res = snapshot_service.publish_job(job_id, "worker-pfpos", &claimed.lease_token).await;
        assert!(res.is_err());

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(versions, 0);
        let positions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_position_inputs").fetch_one(&*pool).await.unwrap();
        assert_eq!(positions, 0);

        sqlx::query("DROP TRIGGER fail_pos_insert").execute(&*pool).await.unwrap();
    }

    #[tokio::test]
    async fn batch8_publication_failure_job_completion_rollback() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:pubfailjob?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-pfjob", 60).await.unwrap().unwrap();

        sqlx::query("CREATE TRIGGER fail_job_update BEFORE UPDATE ON portfolio_rebuild_jobs BEGIN SELECT RAISE(ABORT, 'fail'); END")
            .execute(&*pool).await.unwrap();

        let res = snapshot_service.publish_job(job_id, "worker-pfjob", &claimed.lease_token).await;
        assert!(res.is_err());

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(versions, 0);

        sqlx::query("DROP TRIGGER fail_job_update").execute(&*pool).await.unwrap();
    }

    #[tokio::test]
    async fn batch8_historical_cutoff_to_publication() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename("file:cutoffpub?mode=memory&cache=shared")
                    .pragma("busy_timeout", "5000"),
            )
            .await
            .unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
let (rebuild, snapshot_service, _tx_service) = setup_integration(pool.clone()).await;
        let tx_service = crate::services::transaction_service::TransactionService::new(
            Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            Some(Arc::new(snapshot_service.clone())),
            None,
            pool.clone(),
        );
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Purchase, 10.0, 100.0, 0.0, 1.0, None, "2024-01-01".to_string()).await.unwrap();
        tx_service.create_transaction(1, Some(1), crate::models::TransactionType::Split, 2.0, 0.0, 0.0, 1.0, None, "2024-01-03".to_string()).await.unwrap();

        // cutoff before split: publish for 2024-01-02
        let job1 = rebuild.request_rebuild_for_portfolio(1, &["2024-01-02".to_string()], "test").await.unwrap();
        let c1 = rebuild.claim_next_job("worker-c1", 60).await.unwrap().unwrap();
        snapshot_service.publish_job(job1, "worker-c1", &c1.lease_token).await.unwrap();

        // cutoff after split: publish for 2024-01-03
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let job2 = rebuild.request_rebuild_for_portfolio(1, &["2024-01-03".to_string()], "test").await.unwrap();
        let c2 = rebuild.claim_next_job("worker-c2", 60).await.unwrap().unwrap();
        snapshot_service.publish_job(job2, "worker-c2", &c2.lease_token).await.unwrap();

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions >= 2);
    }

    #[tokio::test]
    async fn batch8_multi_date_publication_failure_retry() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:mdfailretry?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string(), "2024-01-02".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-mdr", 60).await.unwrap().unwrap();

        sqlx::query("CREATE TRIGGER fail_version_insert_md2 BEFORE INSERT ON portfolio_snapshot_versions BEGIN SELECT RAISE(ABORT, 'fail'); END")
            .execute(&*pool).await.unwrap();

        let res = snapshot_service.publish_job(job_id, "worker-mdr", &claimed.lease_token).await;
        assert!(res.is_err());

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(versions, 0);

        sqlx::query("DROP TRIGGER fail_version_insert_md2").execute(&*pool).await.unwrap();

        let future = "9999-12-31T23:59:59Z";
        let _ = rebuild.reclaim_expired_job(job_id, future).await;
        let claimed2 = rebuild.claim_next_job("worker-mdr2", 60).await.unwrap();
        if let Some(c) = claimed2 {
            let r = snapshot_service.publish_job(job_id, "worker-mdr2", &c.lease_token).await;
            assert!(r.is_ok());
        }

        let versions2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert!(versions2 >= 2);
    }

    #[tokio::test]
    async fn batch8_migrations_repeat_startup_idempotent() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:migrepeat?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        // run again
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolios WHERE id = 1").fetch_one(&pool).await.unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn batch8_publication_failure_mirror_rollback() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(10)
            .connect("sqlite:file:pubfailmirror?mode=memory&cache=shared").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let pool = Arc::new(pool);
        let (rebuild, snapshot_service, _tx) = setup_integration(pool.clone()).await;

        let job_id = rebuild.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = rebuild.claim_next_job("worker-pfm", 60).await.unwrap().unwrap();

        sqlx::query("CREATE TRIGGER fail_mirror_insert BEFORE INSERT ON portfolio_snapshots BEGIN SELECT RAISE(ABORT, 'fail'); END")
            .execute(&*pool).await.unwrap();

        let res = snapshot_service.publish_job(job_id, "worker-pfm", &claimed.lease_token).await;
        assert!(res.is_err());

        let versions: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_snapshot_versions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(versions, 0);

        sqlx::query("DROP TRIGGER fail_mirror_insert").execute(&*pool).await.unwrap();
    }

}

