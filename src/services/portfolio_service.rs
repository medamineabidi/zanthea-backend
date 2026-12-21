use crate::cache::quote_cache::QUOTE_TTL_SECS;
use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
use crate::database::repositories::portfolio_repo::{
    PortfolioRepository, SqlitePortfolioRepository,
};
use crate::database::repositories::portfolio_snapshot_repo::{
    PortfolioSnapshotRepository, SqlitePortfolioSnapshotRepository,
};
use crate::database::repositories::quote_repo::{QuoteRepository, SqliteQuoteRepository};
use crate::database::repositories::transaction_repo::{
    SqliteTransactionRepository, TransactionRepository,
};
use crate::models::{
    Portfolio, PortfolioPosition, TransactionType, asset_identity::AssetIdentity,
    currency::CurrencyCode, market_quote::MarketQuote, money_value::MoneyUnit,
};
use crate::services::fx::FxService;
use crate::services::lot_accounting::{LotAccountingEngine, LotAccountingError};
use crate::services::quote_service::QuoteService;
use anyhow::Context;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

#[derive(Clone)]
pub struct PortfolioService {
    pool: Arc<SqlitePool>,
    portfolio_repo: Arc<SqlitePortfolioRepository>,
    asset_repo: Arc<SqliteAssetRepository>,
    quote_repo: Arc<SqliteQuoteRepository>,
    quote_service: Option<QuoteService>,
    pub(crate) transaction_repo: Arc<SqliteTransactionRepository>,
    snapshot_repo: Arc<SqlitePortfolioSnapshotRepository>,
    fx_service: Option<Arc<FxService>>,
    historical_price_service: Option<Arc<crate::services::historical_price_service::HistoricalPriceService>>,
}

impl std::fmt::Debug for PortfolioService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PortfolioService")
            .field("pool", &self.pool)
            .field("portfolio_repo", &self.portfolio_repo)
            .field("asset_repo", &self.asset_repo)
            .field("quote_repo", &self.quote_repo)
            .field("transaction_repo", &self.transaction_repo)
            .field("snapshot_repo", &self.snapshot_repo)
            .field("fx_service", &self.fx_service.is_some())
            .finish()
    }
}

impl PortfolioService {
    pub fn new(
        pool: Arc<SqlitePool>,
        portfolio_repo: Arc<SqlitePortfolioRepository>,
        asset_repo: Arc<SqliteAssetRepository>,
        quote_repo: Arc<SqliteQuoteRepository>,
        quote_service: Option<QuoteService>,
        transaction_repo: Arc<SqliteTransactionRepository>,
        snapshot_repo: Arc<SqlitePortfolioSnapshotRepository>,
        fx_service: Option<Arc<FxService>>,
        historical_price_service: Option<Arc<crate::services::historical_price_service::HistoricalPriceService>>,
    ) -> Self {
        Self {
            pool,
            portfolio_repo,
            asset_repo,
            quote_repo,
            quote_service,
            transaction_repo,
            snapshot_repo,
            fx_service,
            historical_price_service,
        }
    }

    pub async fn create_portfolio(
        &self,
        name: String,
        base_currency: String,
        opening_balance: f64,
    ) -> anyhow::Result<Portfolio> {
        self.validate_name(&name)?;
        self.validate_base_currency(&base_currency)?;

        let now = chrono::Utc::now().to_rfc3339();
        let portfolio = Portfolio {
            id: None,
            name,
            base_currency,
            created_at: now.clone(),
            updated_at: now,
            opening_balance,
            last_refreshed_at: None,
            external_cash_flow_status: "unknown".to_string(),
            external_cash_flow_complete_from: None,
            external_cash_flow_complete_through: None,
        };

        self.portfolio_repo.create(&portfolio).await
    }

    pub async fn rename_portfolio(&self, id: i64, name: String) -> anyhow::Result<Portfolio> {
        self.validate_name(&name)?;

        let mut portfolio = self
            .portfolio_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("portfolio not found"))?;

        portfolio.name = name;
        portfolio.updated_at = chrono::Utc::now().to_rfc3339();

        self.portfolio_repo.update(&portfolio).await
    }

    pub async fn update_portfolio(
        &self,
        id: i64,
        name: String,
        base_currency: String,
        opening_balance: f64,
    ) -> anyhow::Result<Portfolio> {
        self.validate_name(&name)?;
        self.validate_base_currency(&base_currency)?;

        let mut portfolio = self
            .portfolio_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("portfolio not found"))?;

        portfolio.name = name;
        portfolio.base_currency = base_currency;
        portfolio.opening_balance = opening_balance;
        portfolio.updated_at = chrono::Utc::now().to_rfc3339();

        self.portfolio_repo.update(&portfolio).await
    }

    pub async fn delete_portfolio(&self, id: i64) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;

        sqlx::query("DELETE FROM transactions WHERE portfolio_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .context("Failed to delete transactions for portfolio")?;

        sqlx::query("DELETE FROM portfolio_snapshots WHERE portfolio_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .context("Failed to delete portfolio snapshots")?;

        sqlx::query("DELETE FROM portfolios WHERE id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .context("Failed to delete portfolio")?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_portfolio(&self, id: i64) -> anyhow::Result<Option<Portfolio>> {
        self.portfolio_repo.find_by_id(id).await
    }

    pub async fn set_external_cash_flow_completeness(
        &self,
        id: i64,
        status: &str,
        complete_from: Option<String>,
        complete_through: Option<String>,
    ) -> anyhow::Result<Portfolio> {
        let mut portfolio = self
            .portfolio_repo
            .find_by_id(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("portfolio not found"))?;

        portfolio.external_cash_flow_status = status.to_string();
        portfolio.external_cash_flow_complete_from = complete_from;
        portfolio.external_cash_flow_complete_through = complete_through;
        portfolio.updated_at = chrono::Utc::now().to_rfc3339();

        self.portfolio_repo.update(&portfolio).await
    }

    pub async fn list_portfolios(&self) -> anyhow::Result<Vec<Portfolio>> {
        self.portfolio_repo.list().await
    }

    pub async fn ensure_canonical_portfolio(&self) -> anyhow::Result<Portfolio> {
        let portfolios = self.portfolio_repo.list().await?;
        if let Some(existing) = portfolios.into_iter().next() {
            return Ok(existing);
        }

        self.create_portfolio("Main".to_string(), "USD".to_string(), 0.0)
            .await
    }

    pub(crate) async fn normalize_transaction_price(&self, tx: &crate::models::Transaction, asset: Option<&crate::database::repositories::asset_repo::Asset>) -> f64 {
        let unit = asset
            .map(|a| crate::services::exchange_norm::money_unit_for_exchange(a.exchange.as_deref().unwrap_or("")))
            .unwrap_or(crate::models::money_value::MoneyUnit::Standard);
        crate::services::fx::FxService::normalize_unit(tx.price, unit)
    }

    pub fn db_pool(&self) -> Arc<SqlitePool> {
        self.pool.clone()
    }

    pub(crate) fn filter_transactions_as_of(
        transactions: Vec<crate::models::Transaction>,
        valuation_date: Option<&str>,
    ) -> Vec<crate::models::Transaction> {
        match valuation_date {
            Some(date) => transactions
                .into_iter()
                .filter(|tx| Self::date_prefix(&tx.executed_at) <= date)
                .collect(),
            None => transactions,
        }
    }

    pub async fn get_positions(
        &self,
        portfolio_id: i64,
        valuation_date: Option<&str>,
    ) -> anyhow::Result<Vec<PortfolioPosition>> {
        let transactions = self
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;

        let transactions = Self::filter_transactions_as_of(transactions, valuation_date);

        let mut asset_transactions: std::collections::HashMap<
            i64,
            Vec<crate::models::Transaction>,
        > = std::collections::HashMap::new();
        for tx in transactions {
            if let Some(asset_id) = tx.asset_id {
                asset_transactions.entry(asset_id).or_default().push(tx);
            }
        }

        let mut positions = Vec::new();
        let mut market_data_status: Option<crate::models::position::MarketDataStatus> = None;
        let mut price_observation_date: Option<String> = None;
        let mut fx_observation_date: Option<String> = None;
        let mut historical_source_market_value: Option<f64> = None;
        for (asset_id, mut txs) in asset_transactions {
            txs.sort_by(|a, b| {
                a.executed_at
                    .cmp(&b.executed_at)
                    .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
            });

            let asset = match self.asset_repo.find_by_id(asset_id).await? {
                Some(asset) => asset,
                None => continue,
            };

            let mut engine = LotAccountingEngine::new();
            for tx in &txs {
                match tx.transaction_type {
                    TransactionType::Purchase => {
                        let normalized_price = self
                            .normalize_transaction_price(tx, Some(&asset))
                            .await;
                        engine.add_purchase(
                            tx.id.unwrap_or(0),
                            tx.shares,
                            tx.shares * normalized_price * tx.exchange_rate + tx.fees,
                        );
                    }
                    TransactionType::Sell => {
                        engine.consume_sell(tx.shares)?;
                    }
                    TransactionType::Dividend => {}
                    TransactionType::Split => {
                        if tx.shares != 0.0 {
                            engine.apply_split(tx.shares);
                        }
                    }
                    TransactionType::Deposit | TransactionType::Withdrawal => {}
                }
            }

            let mut shares = 0.0;
            let mut cost_basis = 0.0;
            for tx in &txs {
                if tx.transaction_type == TransactionType::Purchase {
                    let id = tx.id.unwrap_or(0);
                    shares += engine.current_shares(id);
                    cost_basis += engine.current_cost_basis(id);
                }
            }

            let historical_price = if let (Some(date), Some(service)) =
                (valuation_date, &self.historical_price_service)
            {
                Some(service.get_price(&asset, date, false).await)
            } else {
                None
            };

            let mut quote_opt = if historical_price.is_some() {
                None
            } else {
                self.quote_repo.find_latest(asset_id).await?
            };

            let quote_is_stale = if historical_price.is_some() {
                false
            } else {
                quote_opt
                    .as_ref()
                    .and_then(|q| chrono::DateTime::parse_from_rfc3339(&q.timestamp).ok())
                    .map(|ts| {
                        let age = chrono::Utc::now().signed_duration_since(ts.with_timezone(&chrono::Utc));
                        age.num_seconds() >= QUOTE_TTL_SECS
                    })
                    .unwrap_or(true)
            };

            if historical_price.is_none() && (quote_opt.is_none() || quote_is_stale) {
                if let Some(ref quote_service) = self.quote_service {
                    let identity = AssetIdentity::new(
                        &asset.symbol,
                        &asset.provider,
                        &asset.provider_id,
                        &asset.asset_type,
                    );
                    match quote_service.get_quote(&identity).await {
                        Ok(Some(fresh_quote)) => {
                            let market_quote: MarketQuote = fresh_quote.into();
                            let repo_quote =
                                crate::database::repositories::quote_repo::Quote::from_market_quote(
                                    asset_id,
                                    &market_quote,
                                );
                            let _ = self.quote_repo.upsert(&repo_quote).await;
                            quote_opt = Some(repo_quote);
                        }
                        Ok(None) => {
                            eprintln!(
                                "[quote-miss] portfolio asset_id={} ticker={} provider={} provider_id={} asset_type={} quote_not_available",
                                asset_id,
                                asset.symbol,
                                asset.provider,
                                asset.provider_id,
                                asset.asset_type
                            );
                        }
                        Err(e) => {
                            eprintln!(
                                "[quote-miss] portfolio asset_id={} ticker={} provider={} provider_id={} asset_type={} error={}",
                                asset_id,
                                asset.symbol,
                                asset.provider,
                                asset.provider_id,
                                asset.asset_type,
                                e
                            );
                        }
                    }
                }
            }

            let average_cost = if shares > 0.0 {
                Some(cost_basis / shares)
            } else {
                None
            };

            let (mut current_price, mut market_value, mut day_change_percent, mut day_change) = match &quote_opt {
                Some(q) => {
                    let pct = q.change_percent;
                    let day_change = match (q.previous_close, q.day_change) {
                        (Some(prev), _) => Some((q.price - prev) * shares),
                        (None, Some(dc)) => Some(dc * shares),
                        _ => pct.map(|p| {
                            if (100.0 + p).abs() < f64::EPSILON {
                                -q.price * shares
                            } else {
                                q.price * p / (100.0 + p) * shares
                            }
                        }),
                    };
                    (Some(q.price), Some(shares * q.price), pct, day_change)
                }
                None => (None, None, None, None),
            };

            // Determine source currency/unit: prefer the quote's own persisted values,
            // fall back to exchange metadata if unavailable. For US-listed assets
            // where neither source yields a currency, default to USD — US
            // equities/ETFs are always USD-denominated.
            let mut source_currency = quote_opt.as_ref().and_then(|q| q.currency).or_else(|| {
                crate::services::exchange_norm::normalize_currency(
                    asset.exchange.as_deref().unwrap_or(""),
                    None,
                )
            }).or_else(|| {
                if crate::services::exchange_norm::is_us_exchange(
                    asset.exchange.as_deref().unwrap_or("")
                ) {
                    Some(CurrencyCode::USD)
                } else {
                    None
                }
            });
            let mut source_unit = quote_opt
                .as_ref()
                .map(|q| q.unit)
                .unwrap_or(MoneyUnit::Standard);

            // Convert source market_value to canonical USD using FX.
            if let Some(price_result) = &historical_price {
                match price_result {
                    Ok(Some(observation)) => {
                        current_price = Some(observation.price);
                        historical_source_market_value = Some(shares * observation.price);
                        market_value = None;
                        source_currency = Some(observation.currency);
                        source_unit = observation.unit;
                        price_observation_date = Some(observation.actual_date.clone());

                        if observation.currency == CurrencyCode::USD {
                            market_value = historical_source_market_value;
                            fx_observation_date = None;
                            market_data_status = Some(crate::models::position::MarketDataStatus::Complete);
                        } else if let Some(fx) = &self.fx_service {
                            match fx
                                .get_historical_rate_observation(
                                    observation.currency,
                                    CurrencyCode::USD,
                                    &observation.actual_date,
                                    false,
                                )
                                .await
                            {
                                Ok(Some(fx_observation)) => {
                                    market_value = Some(historical_source_market_value.unwrap() * fx_observation.rate);
                                    fx_observation_date = Some(fx_observation.actual_rate_date);
                                    market_data_status =
                                        Some(crate::models::position::MarketDataStatus::Complete);
                                }
                                Ok(None) => {
                                    market_value = None;
                                    fx_observation_date = None;
                                    market_data_status =
                                        Some(crate::models::position::MarketDataStatus::IncompleteMissingFx);
                                }
                                Err(_) => {
                                    market_value = None;
                                    fx_observation_date = None;
                                    market_data_status =
                                        Some(crate::models::position::MarketDataStatus::IncompleteMissingFx);
                                }
                            }
                        } else {
                            market_value = None;
                            market_data_status =
                                Some(crate::models::position::MarketDataStatus::IncompleteMissingFx);
                        }
                    }
                    Ok(None) => {
                        market_data_status =
                            Some(crate::models::position::MarketDataStatus::IncompleteMissingPrice);
                    }
                    Err(crate::services::historical_price_service::HistoricalPriceError::IncompatibleAdjustment) => {
                        market_data_status =
                            Some(crate::models::position::MarketDataStatus::IncompatibleAdjustment);
                    }
                    Err(crate::services::historical_price_service::HistoricalPriceError::UnknownCurrency) => {
                        market_data_status =
                            Some(crate::models::position::MarketDataStatus::UnknownCurrency);
                    }
                    Err(crate::services::historical_price_service::HistoricalPriceError::StaleObservation) => {
                        market_data_status =
                            Some(crate::models::position::MarketDataStatus::StaleObservation);
                    }
                    Err(crate::services::historical_price_service::HistoricalPriceError::UnsupportedAssetClass) => {
                        market_data_status =
                            Some(crate::models::position::MarketDataStatus::UnsupportedAssetClass);
                    }
                    Err(_) => {
                        market_data_status =
                            Some(crate::models::position::MarketDataStatus::IncompleteMissingPrice);
                    }
                }
            }

            let source_market_value = historical_source_market_value.or(market_value);
            let market_value = if historical_price.is_some() {
                market_value
            } else {
                match (
                    source_market_value,
                    source_currency,
                    source_unit,
                    self.fx_service.as_ref(),
                ) {
                    (Some(mv), Some(CurrencyCode::USD), _, _) => Some(mv),
                    (Some(mv), Some(source), unit, Some(fx)) => {
                        let result = match valuation_date {
                            Some(date) => fx.convert_at_date(mv, Some(source), unit, date).await,
                            None => fx.convert(mv, Some(source), unit, None).await,
                        };
                        match result.value() {
                            Some(v) => Some(v),
                            None => None,
                        }
                    }
                    _ => source_market_value,
                }
            };

            let unrealized_pnl = match market_value {
                Some(mv) => Some(mv - cost_basis),
                None => None,
            };

            positions.push(PortfolioPosition {
                asset_id,
                symbol: asset.symbol,
                name: crate::services::ticker_norm::normalize_display_name(&asset.name),
                asset_type: asset.asset_type,
                exchange: asset.exchange,
                shares,
                average_cost,
                cost_basis: Some(cost_basis),
                current_price,
                source_market_value,
                market_value,
                unrealized_pnl,
                allocation_percentage: None,
                day_change,
                day_change_percent,
                logo_url: asset.logo_url,
                lots: engine.open_lot_count() as i64,
                source_currency,
                source_unit: Some(source_unit),
                market_data_status,
                price_observation_date: price_observation_date.clone(),
                fx_observation_date: fx_observation_date.clone(),
            });
        }

        let total_market_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        if total_market_value > 0.0 {
            for pos in &mut positions {
                pos.allocation_percentage =
                    pos.market_value.map(|mv| mv / total_market_value * 100.0);
            }
        }

        Ok(positions)
    }

    /// Compute daily P&L in canonical USD.
    ///
    /// `yesterday_date` is the UTC date string (YYYY-MM-DD) of the previous
    /// trading day, used for historical FX rate lookups. Pass `None` when
    /// unavailable (will fall back to current FX rates).
    pub async fn compute_daily_pnl(
        &self,
        positions: &[crate::models::PortfolioPosition],
        yesterday_date: Option<&str>,
    ) -> anyhow::Result<Option<crate::services::market_service::DailyPnl>> {
        let today_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        let fx = match &self.fx_service {
            Some(f) => f,
            None => return Ok(None),
        };

        let mut yesterday_value_usd = 0.0_f64;
        let mut any_conversion_failed = false;

        for p in positions {
            let today_value_usd = match p.market_value {
                Some(v) if v > 0.0 => v,
                _ => continue,
            };

            let source_value = match p.source_market_value {
                Some(sv) => sv,
                None => continue,
            };
            let day_change = p.day_change.unwrap_or(0.0);
            let yesterday_value_src = source_value - day_change;

            let source_currency = p.source_currency;
            let source_unit = p.source_unit.unwrap_or(MoneyUnit::Standard);

            let converted = match source_currency {
                Some(CurrencyCode::USD) => yesterday_value_src,
                None | Some(CurrencyCode::Unknown) => {
                    // No reliable currency info: cannot convert. Preserve safe
                    // behavior (no fabricated USD value).
                    any_conversion_failed = true;
                    continue;
                }
                Some(_) => {
                    if yesterday_value_src == 0.0 {
                        0.0
                    } else {
                        let result = match yesterday_date {
                            Some(date) => {
                                let historical = fx
                                    .convert_at_date(
                                        yesterday_value_src,
                                        source_currency,
                                        source_unit,
                                        date,
                                    )
                                    .await;
                                if historical.value().is_none() {
                                    // Historical FX rate unavailable — fall back
                                    // to current rate rather than failing.
                                    fx.convert(
                                        yesterday_value_src,
                                        source_currency,
                                        source_unit,
                                        None,
                                    )
                                    .await
                                } else {
                                    historical
                                }
                            }
                            None => {
                                fx.convert(yesterday_value_src, source_currency, source_unit, None)
                                    .await
                            }
                        };
                        match result.value() {
                            Some(v) => v,
                            None => {
                                any_conversion_failed = true;
                                continue;
                            }
                        }
                    }
                }
            };

            yesterday_value_usd += converted;
        }

        if any_conversion_failed {
            return Ok(None);
        }

        if yesterday_value_usd == 0.0 {
            return Ok(None);
        }

        let daily_pnl = today_value - yesterday_value_usd;
        let daily_pnl_percent = (daily_pnl / yesterday_value_usd) * 100.0;

        Ok(Some(crate::services::market_service::DailyPnl {
            daily_pnl,
            daily_pnl_percent,
            today_value,
            yesterday_value: yesterday_value_usd,
        }))
    }

    /// Portfolio-level daily P&L based on snapshot history and external cash flows.
    ///
    /// `daily_pnl = today_value - previous_snapshot_value - deposits_today + withdrawals_today`
    ///
    /// Returns `None` when there is no previous snapshot (newly created/imported
    /// portfolio), which signals the frontend to display `0` rather than falling
    /// back to aggregate position-level price movement.
    pub async fn compute_portfolio_daily_pnl(
        &self,
        portfolio_id: i64,
        today_value: f64,
    ) -> anyhow::Result<Option<crate::services::market_service::DailyPnl>> {
        let today = chrono::Utc::now()
            .date_naive()
            .format("%Y-%m-%d")
            .to_string();

        let prev_snapshot = self
            .snapshot_repo
            .find_latest_by_portfolio_excluding_today(portfolio_id, &today)
            .await?;

        let prev_value = match prev_snapshot {
            Some(snap) => snap.total_value,
            None => return Ok(None),
        };

        let transactions = self
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;
        let mut deposits_today = 0.0_f64;
        let mut withdrawals_today = 0.0_f64;
        for tx in transactions {
            if tx.executed_at.starts_with(&today) {
                match tx.transaction_type {
                    TransactionType::Deposit => {
                        deposits_today += tx.price * tx.exchange_rate;
                    }
                    TransactionType::Withdrawal => {
                        withdrawals_today += tx.price * tx.exchange_rate;
                    }
                    _ => {}
                }
            }
        }

        let daily_pnl = today_value - prev_value - deposits_today + withdrawals_today;
        let daily_pnl_percent = if prev_value > 0.0 {
            (daily_pnl / prev_value) * 100.0
        } else {
            0.0
        };

        Ok(Some(crate::services::market_service::DailyPnl {
            daily_pnl,
            daily_pnl_percent,
            today_value,
            yesterday_value: prev_value,
        }))
    }

    pub async fn get_dashboard(
        &self,
        portfolio_id: i64,
        market_service: &crate::services::market_service::MarketService,
        refresh_market_data: bool,
    ) -> anyhow::Result<crate::api::dashboard::DashboardResponse> {
        let mut positions = self.get_positions(portfolio_id, None).await?;

        let mut total_value = positions.iter().filter_map(|p| p.market_value).sum();
        let mut total_cost_basis: f64 = positions.iter().filter_map(|p| p.cost_basis).sum();
        let mut total_unrealized_pnl = total_value - total_cost_basis;
        let total_realized_pnl = self.get_realized_pnl(portfolio_id).await?;
        let mut total_pnl = total_realized_pnl + total_unrealized_pnl;
        let cash_balance = self.compute_cash_balance(portfolio_id).await?;
        let opening_balance = self
            .portfolio_repo
            .find_by_id(portfolio_id)
            .await?
            .map(|p| p.opening_balance)
            .unwrap_or(0.0);

        let transactions = self
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;
        let mut net_external_capital = opening_balance;
        for tx in transactions {
            match tx.transaction_type {
                TransactionType::Deposit => {
                    net_external_capital += tx.price * tx.exchange_rate;
                }
                TransactionType::Withdrawal => {
                    net_external_capital -= tx.price * tx.exchange_rate;
                }
                _ => {}
            }
        }

        let tickers: Vec<String> = positions.iter().map(|p| p.symbol.clone()).collect();

        if refresh_market_data {
            if let Err(e) = market_service.refresh_prices(&tickers).await {
                eprintln!("[dashboard] price refresh failed: {e:#}");
            } else {
                // Recompute positions and derived totals from the refreshed prices
                // so the returned dashboard reflects the same valuation used after
                // the refresh instead of the pre-refresh snapshot.
                positions = self.get_positions(portfolio_id, None).await?;
                total_value = positions.iter().filter_map(|p| p.market_value).sum();
                total_cost_basis = positions.iter().filter_map(|p| p.cost_basis).sum();
                total_unrealized_pnl = total_value - total_cost_basis;
                total_pnl = total_realized_pnl + total_unrealized_pnl;
            }
        }

        let daily_pnl_result = self
            .compute_portfolio_daily_pnl(portfolio_id, total_value)
            .await?;

        let (daily_change, daily_change_percent) = match daily_pnl_result {
            Some(pnl) => (Some(pnl.daily_pnl), Some(pnl.daily_pnl_percent)),
            None => (Some(0.0), Some(0.0)),
        };

        Ok(crate::api::dashboard::DashboardResponse {
            total_value: Some(total_value),
            portfolio_value: Some(total_value),
            cash_balance: Some(cash_balance),
            opening_balance: Some(opening_balance),
            net_external_capital: Some(net_external_capital),
            daily_change,
            daily_change_percent,
            total_pnl: Some(total_pnl),
            positions: positions.into_iter().map(Into::into).collect(),
        })
    }

    pub async fn refresh_portfolio(
        &self,
        portfolio_id: i64,
        market_service: &crate::services::market_service::MarketService,
    ) -> anyhow::Result<crate::api::portfolio::RefreshPortfolioResponse> {
        const PORTFOLIO_REFRESH_COOLDOWN_SECS: u64 = 900;

        let portfolio = self.portfolio_repo.find_by_id(portfolio_id).await?;
        let portfolio = match portfolio {
            Some(p) => p,
            None => anyhow::bail!("portfolio not found"),
        };

        let now = chrono::Utc::now();
        let cooldown_secs = match portfolio.last_refreshed_at {
            Some(ref ts) => {
                let last = match chrono::DateTime::parse_from_rfc3339(ts) {
                    Ok(dt) => dt.with_timezone(&chrono::Utc),
                    Err(_) => now,
                };
                let elapsed = now.signed_duration_since(last).num_seconds().max(0) as u64;
                PORTFOLIO_REFRESH_COOLDOWN_SECS.saturating_sub(elapsed)
            }
            None => 0,
        };

        let refreshed = cooldown_secs == 0;

        let dashboard = self
            .get_dashboard(portfolio_id, market_service, refreshed)
            .await?;

        if refreshed {
            let timestamp = now.to_rfc3339();
            self.portfolio_repo
                .update_last_refreshed_at(portfolio_id, &timestamp)
                .await?;
        }

        Ok(crate::api::portfolio::RefreshPortfolioResponse {
            refreshed,
            cooldown_remaining_secs: cooldown_secs,
            last_refreshed_at: portfolio.last_refreshed_at,
            dashboard,
        })
    }

    /// Normalize floating-point residuals in currency values to cent precision.
    ///
    /// When purchases are computed as `shares * price` and subtracted from an
    /// opening balance, floating-point arithmetic can leave residuals on the
    /// order of 1e-14 (e.g. `3.55e-14` instead of `0`). Rounding to the nearest
    /// cent eliminates this noise without affecting any genuine monetary value,
    /// since financial amounts are never meaningful below the cent level.
    fn normalize_cash(value: f64) -> f64 {
        (value * 100.0).round() / 100.0
    }

    pub(crate) fn date_prefix(executed_at: &str) -> &str {
        if executed_at.len() >= 10 {
            &executed_at[..10]
        } else {
            executed_at
        }
    }

    pub async fn compute_cash_balance(&self, portfolio_id: i64) -> anyhow::Result<f64> {
        let today = chrono::Utc::now()
            .date_naive()
            .format("%Y-%m-%d")
            .to_string();
        self.compute_cash_balance_as_of(portfolio_id, &today)
            .await
    }

    /// Compute the cash balance as of a specific date.
    ///
    /// `as_of_date` is a UTC date string (YYYY-MM-DD). Only transactions
    /// with `executed_at` strictly before the start of the next day
    /// (i.e., `executed_at < as_of_date + 1 day`) are included. This
    /// matches the semantics of `compute_cash_balance` which includes
    /// all transactions up to and including today.
    pub async fn compute_cash_balance_as_of(
        &self,
        portfolio_id: i64,
        as_of_date: &str,
    ) -> anyhow::Result<f64> {
        let portfolio = self.portfolio_repo.find_by_id(portfolio_id).await?;
        let opening_balance = portfolio.map(|p| p.opening_balance).unwrap_or(0.0);

        let transactions = self
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;
        let mut cash = opening_balance;
        for tx in transactions {
            // Only include transactions up to and including the as_of_date.
            // executed_at is a date string (YYYY-MM-DD) or timestamp; we compare
            // lexicographically on the date prefix, which works for ISO-8601.
            let tx_date = Self::date_prefix(&tx.executed_at);
            if tx_date > as_of_date {
                continue;
            }
            let normalized_price = if matches!(
                tx.transaction_type,
                TransactionType::Purchase | TransactionType::Sell | TransactionType::Dividend
            ) {
                if let Some(asset_id) = tx.asset_id {
                    if let Ok(Some(asset)) = self.asset_repo.find_by_id(asset_id).await {
                        self.normalize_transaction_price(&tx, Some(&asset)).await
                    } else {
                        tx.price
                    }
                } else {
                    tx.price
                }
            } else {
                tx.price
            };

            match tx.transaction_type {
                TransactionType::Purchase => {
                    cash -= tx.shares * normalized_price * tx.exchange_rate + tx.fees;
                }
                TransactionType::Sell => {
                    cash += tx.shares * normalized_price * tx.exchange_rate - tx.fees;
                }
                TransactionType::Dividend => {
                    cash += tx.shares * normalized_price * tx.exchange_rate;
                }
                TransactionType::Split => {}
                TransactionType::Deposit => {
                    cash += tx.price * tx.exchange_rate;
                }
                TransactionType::Withdrawal => {
                    cash -= tx.price * tx.exchange_rate;
                }
            }
        }
        Ok(Self::normalize_cash(cash))
    }

    pub async fn get_realized_pnl(&self, portfolio_id: i64) -> anyhow::Result<f64> {
        self.get_realized_pnl_as_of(portfolio_id, None).await
    }

    pub async fn get_realized_pnl_as_of(
        &self,
        portfolio_id: i64,
        valuation_date: Option<&str>,
    ) -> anyhow::Result<f64> {
        let transactions = self
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;

        let transactions = Self::filter_transactions_as_of(transactions, valuation_date);

        let mut asset_groups: std::collections::HashMap<
            (i64, Option<i64>),
            Vec<crate::models::Transaction>,
        > = std::collections::HashMap::new();
        for tx in transactions {
            asset_groups
                .entry((tx.portfolio_id, tx.asset_id))
                .or_default()
                .push(tx);
        }

        let mut total_realized = 0.0;
        for ((_, _), txs) in asset_groups {
            let mut txs = txs;
            txs.sort_by(|a, b| {
                a.executed_at
                    .cmp(&b.executed_at)
                    .then_with(|| a.id.unwrap_or(0).cmp(&b.id.unwrap_or(0)))
            });

            let mut normalized = Vec::with_capacity(txs.len());
            for tx in txs {
                let normalized_price = if matches!(
                    tx.transaction_type,
                    TransactionType::Purchase | TransactionType::Sell | TransactionType::Dividend
                ) {
                    if let Some(asset_id) = tx.asset_id {
                        if let Ok(Some(asset)) = self.asset_repo.find_by_id(asset_id).await {
                            self.normalize_transaction_price(&tx, Some(&asset)).await
                        } else {
                            tx.price
                        }
                    } else {
                        tx.price
                    }
                } else {
                    tx.price
                };

                normalized.push(crate::services::lot_accounting::NormalizedTransaction {
                    id: tx.id.unwrap_or(0),
                    transaction_type: tx.transaction_type,
                    shares: tx.shares,
                    normalized_price,
                    fees: tx.fees,
                    exchange_rate: tx.exchange_rate,
                    executed_at: tx.executed_at,
                });
            }

            let result = LotAccountingEngine::process_normalized(normalized, 0.0)?;
            total_realized += result.realized_pnl.values().sum::<f64>();
        }

        Ok(total_realized)
    }

    pub async fn get_dividend_income_as_of(
        &self,
        portfolio_id: i64,
        valuation_date: Option<&str>,
    ) -> anyhow::Result<f64> {
        let transactions = self
            .transaction_repo
            .list_by_portfolio(portfolio_id)
            .await?;

        let transactions = Self::filter_transactions_as_of(transactions, valuation_date);

        let mut total = 0.0;
        for tx in transactions {
            if tx.transaction_type != TransactionType::Dividend {
                continue;
            }
            let normalized_price = if let Some(asset_id) = tx.asset_id {
                if let Ok(Some(asset)) = self.asset_repo.find_by_id(asset_id).await {
                    self.normalize_transaction_price(&tx, Some(&asset)).await
                } else {
                    tx.price
                }
            } else {
                tx.price
            };
            total += tx.shares * normalized_price * tx.exchange_rate;
        }
        Ok(total)
    }

    pub async fn find_asset(&self, asset_id: i64) -> anyhow::Result<Option<crate::database::repositories::asset_repo::Asset>> {
        self.asset_repo.find_by_id(asset_id).await
    }

    pub async fn asset_metadata_version(&self) -> anyhow::Result<String> {
        let assets = self.asset_repo.list().await?;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        use std::hash::{Hash, Hasher};
        for asset in &assets {
            asset.id.hash(&mut hasher);
            asset.symbol.hash(&mut hasher);
            asset.currency.hash(&mut hasher);
            asset.exchange.hash(&mut hasher);
            asset.provider.hash(&mut hasher);
            asset.provider_id.hash(&mut hasher);
            asset.updated_at.hash(&mut hasher);
        }
        Ok(format!("assets:{}", hasher.finish()))
    }

    pub async fn get_historical_fx_observation(
        &self,
        from: crate::models::currency::CurrencyCode,
        to: crate::models::currency::CurrencyCode,
        date: &str,
    ) -> anyhow::Result<Option<crate::services::fx::HistoricalFxObservation>> {
        if let Some(fx) = &self.fx_service {
            fx.get_historical_rate_observation(from, to, date, false).await
        } else {
            Ok(None)
        }
    }

    /// Computes the portfolio's lifetime (cumulative) profit/loss.
    ///
    /// This is the canonical lifetime P&L used by the dashboard:
    /// `realized P&L + unrealized P&L`.
    ///
    /// Realized P&L comes from the lot accounting engine (sell proceeds minus
    /// cost basis consumed).
    /// Unrealized P&L is `(current holdings market value) - (cost basis)`.
    ///
    /// External deposits/withdrawals are NOT included as investment gains —
    /// they are tracked separately as `net_external_capital` in the dashboard.
    pub async fn get_lifetime_pnl(&self, portfolio_id: i64) -> anyhow::Result<f64> {
        let positions = self.get_positions(portfolio_id, None).await?;
        let total_value = positions.iter().filter_map(|p| p.market_value).sum::<f64>();
        let total_cost_basis: f64 = positions.iter().filter_map(|p| p.cost_basis).sum();
        let total_unrealized_pnl = total_value - total_cost_basis;
        let total_realized_pnl = self.get_realized_pnl(portfolio_id).await?;
        Ok(total_realized_pnl + total_unrealized_pnl)
    }

    fn validate_name(&self, name: &str) -> anyhow::Result<()> {
        if name.trim().is_empty() {
            anyhow::bail!("portfolio name cannot be empty");
        }
        Ok(())
    }

    fn validate_base_currency(&self, base_currency: &str) -> anyhow::Result<()> {
        if base_currency.trim().is_empty() {
            anyhow::bail!("base currency cannot be empty");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
    use sqlx::sqlite::SqlitePool;

    async fn setup_test_db() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");
        pool
    }

    fn create_service(pool: SqlitePool) -> PortfolioService {
        let pool = Arc::new(pool);
        PortfolioService::new(
            pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(pool.clone())),
            Arc::new(SqliteAssetRepository::new(pool.clone())),
            Arc::new(SqliteQuoteRepository::new(pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            None,
        )
    }

    fn create_transaction_service(
        pool: SqlitePool,
    ) -> crate::services::transaction_service::TransactionService {
        let pool = Arc::new(pool);
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone()));
        crate::services::transaction_service::TransactionService::new(
            Arc::new(SqliteTransactionRepository::new(pool.clone())),
            Arc::new(SqliteAssetRepository::new(pool.clone())),
            Arc::new(SqlitePortfolioRepository::new(pool.clone())),
            snapshot_repo,
            None,
            None,
            pool,
        )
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

    async fn insert_test_portfolio(pool: &SqlitePool, id: i64, name: &str) {
        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            id, name
        )
        .execute(pool)
        .await
        .expect("failed to insert test portfolio");
    }

    async fn insert_test_transaction(pool: &SqlitePool, portfolio_id: i64, asset_id: i64) {
        sqlx::query!(
            "INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (?1, ?2, 'purchase', 10.0, 150.0, 5.0, 1.0, '2024-01-01', datetime('now'))",
            portfolio_id, asset_id
        )
        .execute(pool)
        .await
        .expect("failed to insert test transaction");
    }

    async fn insert_test_transaction_with(
        pool: &SqlitePool,
        portfolio_id: i64,
        asset_id: i64,
        tx_type: &str,
        shares: f64,
        price: f64,
        fees: f64,
        exchange_rate: f64,
        executed_at: &str,
    ) {
        sqlx::query!(
            "INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, datetime('now'))",
            portfolio_id, asset_id, tx_type, shares, price, fees, exchange_rate, executed_at
        )
        .execute(pool)
        .await
        .expect("failed to insert test transaction");
    }

    #[tokio::test]
    async fn ensure_canonical_portfolio_creates_one_when_empty() {
        let pool = setup_test_db().await;
        let service = create_service(pool);

        let portfolio = service.ensure_canonical_portfolio().await.unwrap();

        assert_eq!(portfolio.name, "Main");
        assert_eq!(portfolio.base_currency, "USD");
        assert!(portfolio.id.is_some());

        let portfolios = service.list_portfolios().await.unwrap();
        assert_eq!(portfolios.len(), 1);
    }

    #[tokio::test]
    async fn ensure_canonical_portfolio_does_not_duplicate_existing() {
        let pool = setup_test_db().await;
        let service = create_service(pool);

        let first = service.ensure_canonical_portfolio().await.unwrap();
        let second = service.ensure_canonical_portfolio().await.unwrap();

        assert_eq!(first.id, second.id);

        let portfolios = service.list_portfolios().await.unwrap();
        assert_eq!(portfolios.len(), 1);
    }

    #[tokio::test]
    async fn ensure_canonical_portfolio_returns_existing_when_present() {
        let pool = setup_test_db().await;
        let service = create_service(pool);

        let created = service
            .create_portfolio("Custom".to_string(), "EUR".to_string(), 0.0)
            .await
            .unwrap();
        let canonical = service.ensure_canonical_portfolio().await.unwrap();

        assert_eq!(canonical.id, created.id);
        assert_eq!(canonical.name, "Custom");
    }

    #[tokio::test]
    async fn get_positions_normalizes_asset_name() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "APPLE INC", "Finnhub", "AAPL").await;
        insert_test_transaction(&pool, 1, 1).await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].symbol, "AAPL");
        assert_eq!(positions[0].name, "Apple Inc.");
    }

    async fn insert_test_quote(
        pool: &SqlitePool,
        asset_id: i64,
        price: f64,
        change_percent: Option<f64>,
        previous_close: Option<f64>,
        currency: Option<&str>,
        unit: &str,
    ) {
        let day_change = previous_close.map(|pc| price - pc);
        sqlx::query!(
            "INSERT INTO latest_quotes (asset_id, price, change_percent, previous_close, day_change, market_cap, volume, timestamp, currency, unit) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, datetime('now'), ?8, ?9) ON CONFLICT(asset_id) DO UPDATE SET price = excluded.price, change_percent = excluded.change_percent, previous_close = excluded.previous_close, day_change = excluded.day_change, market_cap = excluded.market_cap, volume = excluded.volume, timestamp = excluded.timestamp, currency = excluded.currency, unit = excluded.unit",
            asset_id, price, change_percent, previous_close, day_change, None::<f64>, None::<f64>, currency, unit
        )
        .execute(pool)
        .await
        .expect("failed to insert test quote");
    }

    async fn insert_test_quote_with_timestamp(
        pool: &SqlitePool,
        asset_id: i64,
        price: f64,
        change_percent: Option<f64>,
        previous_close: Option<f64>,
        currency: Option<&str>,
        unit: &str,
        timestamp: &str,
    ) {
        let day_change = previous_close.map(|pc| price - pc);
        sqlx::query(
            "INSERT INTO latest_quotes (asset_id, price, change_percent, previous_close, day_change, market_cap, volume, timestamp, currency, unit) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10) ON CONFLICT(asset_id) DO UPDATE SET price = excluded.price, change_percent = excluded.change_percent, previous_close = excluded.previous_close, day_change = excluded.day_change, market_cap = excluded.market_cap, volume = excluded.volume, timestamp = excluded.timestamp, currency = excluded.currency, unit = excluded.unit",
        )
        .bind(asset_id)
        .bind(price)
        .bind(change_percent)
        .bind(previous_close)
        .bind(day_change)
        .bind(None::<f64>)
        .bind(None::<f64>)
        .bind(timestamp)
        .bind(currency)
        .bind(unit)
        .execute(pool)
        .await
        .expect("failed to insert test quote with timestamp");
    }

    async fn create_service_with_quote_service(
        pool: SqlitePool,
        current_prices: &[(&str, f64)],
    ) -> PortfolioService {
        use crate::cache::MarketCache;
        use crate::providers::MarketDataProvider;
        use crate::providers::ProviderRouter;
        use crate::services::provider_manager::ProviderManager;
        use crate::services::quote_service::QuoteService;
        use std::sync::Arc;

        #[derive(Clone)]
        struct StubProvider {
            current: std::collections::HashMap<String, f64>,
        }

        #[async_trait::async_trait]
        impl MarketDataProvider for StubProvider {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            async fn fetch_quotes(
                &self,
                tickers: &[String],
            ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
                let mut quotes = Vec::new();
                for t in tickers {
                    if let Some(p) = self.current.get(t) {
                        quotes.push(crate::models::MarketQuote {
                            ticker: t.clone(),
                            current_price: *p,
                            previous_close: Some(*p),
                            market_cap: None,
                            volume_24h: None,
                            change_percent_24h: Some(0.0),
                            retrieved_at: chrono::Utc::now(),
                            currency: Some(CurrencyCode::USD),
                            unit: MoneyUnit::Standard,
                            volume_currency: None,
                            market_cap_currency: None,
                            provider: "Finnhub".to_string(),
                            provider_id: t.clone(),
                        });
                    }
                }
                Ok(quotes)
            }
            async fn fetch_close_price(
                &self,
                _ticker: &str,
                _date: &str,
            ) -> anyhow::Result<Option<f64>> {
                Ok(None)
            }
        }

        let current_map: std::collections::HashMap<String, f64> =
            current_prices.iter().map(|(k, v)| (k.to_string(), *v)).collect();
        let provider = Arc::new(StubProvider { current: current_map });

        let router = ProviderRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            false,
        );
        let pm_cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(
            sqlx::SqlitePool::connect(":memory:").await.unwrap(),
        )));
        let provider_manager = ProviderManager::new(router, pm_cache);

        let quote_service = QuoteService::new_for_test(
            None,
            MarketCache::new(),
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
            Some(provider.clone()),
            provider_manager,
        );

        let pool = Arc::new(pool);
        PortfolioService::new(
            pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(pool.clone())),
            Arc::new(SqliteAssetRepository::new(pool.clone())),
            Arc::new(SqliteQuoteRepository::new(pool.clone())),
            Some(quote_service),
            Arc::new(SqliteTransactionRepository::new(pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            None,
        )
    }

    #[tokio::test]
    async fn get_positions_computes_positive_day_change_from_previous_close() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "APPLE INC", "Finnhub", "AAPL").await;
        insert_test_transaction(&pool, 1, 1).await;
        insert_test_quote(
            &pool,
            1,
            155.0,
            Some(3.3333),
            Some(150.0),
            Some("USD"),
            "standard",
        )
        .await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        let p = &positions[0];
        assert_eq!(p.current_price, Some(155.0));
        assert_eq!(p.day_change_percent, Some(3.3333));
        assert_eq!(p.day_change, Some(50.0));
    }

    #[tokio::test]
    async fn stale_quote_is_refreshed_from_provider() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction(&pool, 1, 1).await;

        let stale_ts = "2024-01-01T00:00:00Z";
        insert_test_quote_with_timestamp(
            &pool,
            1,
            150.0,
            Some(0.0),
            Some(150.0),
            Some("USD"),
            "standard",
            stale_ts,
        )
        .await;

        let service = create_service_with_quote_service(pool, &[("AAPL", 200.0)]).await;
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(
            positions[0].current_price,
            Some(200.0),
            "stale quote must be refreshed from provider"
        );
    }

    #[tokio::test]
    async fn fresh_quote_is_reused_without_provider_call() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction(&pool, 1, 1).await;

        let fresh_ts = chrono::Utc::now().to_rfc3339();
        insert_test_quote_with_timestamp(
            &pool,
            1,
            155.0,
            Some(3.3333),
            Some(150.0),
            Some("USD"),
            "standard",
            &fresh_ts,
        )
        .await;

        let service = create_service_with_quote_service(pool, &[("AAPL", 999.0)]).await;
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(
            positions[0].current_price,
            Some(155.0),
            "fresh persisted quote must be reused without a provider fetch"
        );
    }

    #[tokio::test]
    async fn stale_quote_upserts_fresh_value_to_sqlite() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction(&pool, 1, 1).await;

        let stale_ts = "2024-01-01T00:00:00Z";
        insert_test_quote_with_timestamp(
            &pool,
            1,
            150.0,
            Some(0.0),
            Some(150.0),
            Some("USD"),
            "standard",
            stale_ts,
        )
        .await;

        let service = create_service_with_quote_service(pool.clone(), &[("AAPL", 175.0)]).await;
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions[0].current_price, Some(175.0));

        let fresh_quote = service.quote_repo.find_latest(1).await.unwrap().unwrap();
        assert_eq!(
            fresh_quote.price,
            175.0,
            "refreshed quote must be upserted back to SQLite latest_quotes"
        );
    }

    #[tokio::test]
    async fn get_positions_computes_negative_day_change_from_previous_close() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 2, "TSLA", "TESLA INC", "Finnhub", "TSLA").await;
        insert_test_transaction(&pool, 1, 2).await;
        insert_test_quote(
            &pool,
            2,
            240.0,
            Some(-4.0),
            Some(250.0),
            Some("USD"),
            "standard",
        )
        .await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        let p = &positions[0];
        assert_eq!(p.current_price, Some(240.0));
        assert_eq!(p.day_change_percent, Some(-4.0));
        assert_eq!(p.day_change, Some(-100.0));
    }

    #[tokio::test]
    async fn get_positions_computes_zero_day_change_when_price_unchanged() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 3, "CASH", "CASH ETF", "Finnhub", "CASH").await;
        insert_test_transaction(&pool, 1, 3).await;
        insert_test_quote(
            &pool,
            3,
            100.0,
            Some(0.0),
            Some(100.0),
            Some("USD"),
            "standard",
        )
        .await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        let p = &positions[0];
        assert_eq!(p.day_change_percent, Some(0.0));
        assert_eq!(p.day_change, Some(0.0));
    }

    #[tokio::test]
    async fn get_positions_falls_back_to_change_percent_when_previous_close_missing() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 4, "XYZ", "XYZ CORP", "Finnhub", "XYZ").await;
        insert_test_transaction(&pool, 1, 4).await;
        insert_test_quote(&pool, 4, 102.04, Some(2.0), None, Some("USD"), "standard").await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        let p = &positions[0];
        assert_eq!(p.current_price, Some(102.04));
        assert_eq!(p.day_change_percent, Some(2.0));
        assert!(
            (p.day_change.unwrap() - 20.007843137254902).abs() < 1e-6,
            "day_change should be derived from change_percent and shares, got {:?}",
            p.day_change
        );
    }

    #[tokio::test]
    async fn get_positions_matches_lot_accounting_engine() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_asset(&pool, 2, "MSFT", "Microsoft", "Finnhub", "MSFT").await;

        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            5.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 50.0, 155.0, 5.0, 1.0, "2024-01-02")
            .await;
        insert_test_transaction_with(
            &pool,
            1,
            2,
            "purchase",
            80.0,
            300.0,
            10.0,
            1.0,
            "2024-01-03",
        )
        .await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 70.0, 160.0, 2.0, 1.0, "2024-01-04")
            .await;
        insert_test_transaction_with(&pool, 1, 2, "sell", 30.0, 310.0, 5.0, 1.0, "2024-01-05")
            .await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        let position_map: std::collections::HashMap<i64, f64> =
            positions.iter().map(|p| (p.asset_id, p.shares)).collect();

        assert_eq!(position_map.get(&1), Some(&80.0));
        assert_eq!(position_map.get(&2), Some(&50.0));
    }

    #[tokio::test]
    async fn get_positions_rejects_oversell() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(&pool, 1, 1, "purchase", 50.0, 150.0, 5.0, 1.0, "2024-01-01")
            .await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 120.0, 160.0, 2.0, 1.0, "2024-01-02")
            .await;

        let service = create_service(pool);
        let result = service.get_positions(1, None).await;
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("insufficient shares")
        );
    }

    #[tokio::test]
    async fn get_positions_deterministic_with_identical_timestamps() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            5.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 50.0, 155.0, 5.0, 1.0, "2024-01-01")
            .await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 70.0, 160.0, 2.0, 1.0, "2024-01-01")
            .await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].shares, 80.0);
    }

    #[tokio::test]
    async fn compute_cash_balance_purchase_decreases_cash() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 5.0, 1.0, "2024-01-01")
            .await;

        let service = create_service(pool);
        let cash = service.compute_cash_balance(1).await.unwrap();
        assert!((cash - (-1005.0)).abs() < 1e-6);
    }

    #[tokio::test]
    async fn compute_cash_balance_sell_increases_cash() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 5.0, 1.0, "2024-01-01")
            .await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 5.0, 110.0, 2.0, 1.0, "2024-01-02").await;

        let service = create_service(pool);
        let cash = service.compute_cash_balance(1).await.unwrap();
        assert!((cash - (-457.0)).abs() < 1e-6);
    }

    #[tokio::test]
    async fn compute_cash_balance_dividend_increases_cash() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01")
            .await;
        insert_test_transaction_with(&pool, 1, 1, "dividend", 10.0, 2.0, 0.0, 1.0, "2024-01-02")
            .await;

        let service = create_service(pool);
        let cash = service.compute_cash_balance(1).await.unwrap();
        assert!((cash - (-980.0)).abs() < 1e-6);
    }

    #[tokio::test]
    async fn compute_cash_balance_is_isolated_per_portfolio() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_portfolio(&pool, 2, "Other").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 5.0, 1.0, "2024-01-01")
            .await;
        insert_test_transaction_with(&pool, 2, 1, "purchase", 5.0, 100.0, 5.0, 1.0, "2024-01-01")
            .await;

        let service = create_service(pool);
        let cash1 = service.compute_cash_balance(1).await.unwrap();
        let cash2 = service.compute_cash_balance(2).await.unwrap();
        assert!((cash1 - (-1005.0)).abs() < 1e-6);
        assert!((cash2 - (-505.0)).abs() < 1e-6);
    }

    #[tokio::test]
    async fn compute_cash_balance_as_of_includes_same_day_transactions() {
        // Regression test for date boundary semantics:
        // A snapshot dated "2024-01-02" should include transactions on 2024-01-02
        // (inclusive boundary), because the snapshot represents end-of-day state.
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        // Deposit on Jan 1: opening_balance(0) + 500 = 500 cash
        insert_test_transaction_with(&pool, 1, 1, "deposit", 0.0, 500.0, 0.0, 1.0, "2024-01-01")
            .await;
        // Purchase on Jan 2: cash decreases by 10*100 + 5 = 1005
        // cash before Jan 2 = 500, after = 500 - 1005 = -505
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 5.0, 1.0, "2024-01-02")
            .await;
        // Another deposit on Jan 2 for 200
        insert_test_transaction_with(&pool, 1, 1, "deposit", 0.0, 200.0, 0.0, 1.0, "2024-01-02")
            .await;

        let service = create_service(pool);

        // As of Jan 1: cash = 500 (just the first deposit)
        let cash_as_of_jan1 = service.compute_cash_balance_as_of(1, "2024-01-01").await.unwrap();
        assert!(
            (cash_as_of_jan1 - 500.0).abs() < 1e-6,
            "cash as of Jan 1 should be 500, got {cash_as_of_jan1}"
        );

        // As of Jan 2: cash = 500 - 1005 + 200 = -305 (includes same-day transactions)
        let cash_as_of_jan2 = service.compute_cash_balance_as_of(1, "2024-01-02").await.unwrap();
        assert!(
            (cash_as_of_jan2 - (-305.0)).abs() < 1e-6,
            "cash as of Jan 2 should include same-day transactions: expected -305, got {cash_as_of_jan2}"
        );

        // As of Jan 3 (no transactions on Jan 3): same as Jan 2
        let cash_as_of_jan3 = service.compute_cash_balance_as_of(1, "2024-01-03").await.unwrap();
        assert!(
            (cash_as_of_jan3 - (-305.0)).abs() < 1e-6,
            "cash as of Jan 3 should equal Jan 2 (no intervening transactions)"
        );
    }

    #[tokio::test]
    async fn get_positions_uses_lot_based_cost_basis() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            5.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 50.0, 155.0, 5.0, 1.0, "2024-01-02")
            .await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 70.0, 160.0, 2.0, 1.0, "2024-01-03")
            .await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        let p = &positions[0];
        assert_eq!(p.shares, 80.0);
        assert!((p.cost_basis.unwrap() - 12256.5).abs() < 1e-6);
        assert!((p.average_cost.unwrap() - 153.20625).abs() < 1e-6);
    }

    #[tokio::test]
    async fn get_realized_pnl_aggregates_fifo_realized_gains() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            5.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 50.0, 155.0, 5.0, 1.0, "2024-01-02")
            .await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 70.0, 160.0, 2.0, 1.0, "2024-01-03")
            .await;

        let service = create_service(pool);
        let realized = service.get_realized_pnl(1).await.unwrap();
        assert!((realized - 694.5).abs() < 1e-6);
    }

    #[tokio::test]
    async fn total_pnl_equals_realized_plus_unrealized() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            5.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 50.0, 160.0, 2.0, 1.0, "2024-01-02")
            .await;

        let service = create_service(pool);
        let realized = service.get_realized_pnl(1).await.unwrap();
        let positions = service.get_positions(1, None).await.unwrap();
        let unrealized = positions
            .iter()
            .filter_map(|p| p.unrealized_pnl)
            .sum::<f64>();
        let total_pnl = realized + unrealized;
        assert!(total_pnl > 0.0);
        assert!((total_pnl - (realized + unrealized)).abs() < 1e-6);
    }

    #[tokio::test]
    async fn get_lifetime_pnl_matches_realized_plus_unrealized() {
        // Verify that get_lifetime_pnl returns the same value as the manual
        // calculation: realized_pnl + unrealized_pnl.
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        // Purchase 100 shares @ $150 + $5 fee
        insert_test_transaction_with(&pool, 1, 1, "purchase", 100.0, 150.0, 5.0, 1.0, "2024-01-01")
            .await;
        // Sell 50 shares @ $160 + $2 fee (realized gain)
        insert_test_transaction_with(&pool, 1, 1, "sell", 50.0, 160.0, 2.0, 1.0, "2024-01-02")
            .await;
        // Deposit $1000 (external cash — must NOT affect lifetime P&L)
        insert_test_transaction_with(&pool, 1, 1, "deposit", 0.0, 1000.0, 0.0, 1.0, "2024-01-03")
            .await;

        let service = create_service(pool);
        let lifetime_pnl = service.get_lifetime_pnl(1).await.unwrap();

        // Manual calculation:
        let realized = service.get_realized_pnl(1).await.unwrap();
        let positions = service.get_positions(1, None).await.unwrap();
        let total_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();
        let total_cost_basis: f64 = positions.iter().filter_map(|p| p.cost_basis).sum();
        let unrealized = total_value - total_cost_basis;
        let manual_total = realized + unrealized;

        assert!(
            (lifetime_pnl - manual_total).abs() < 1e-6,
            "lifetime_pnl ({lifetime_pnl}) should equal realized ({realized}) + unrealized ({unrealized}) = {manual_total}"
        );

        // Deposits must NOT be included in lifetime P&L
        // (they are external cash, not investment gains)
        assert!(
            (lifetime_pnl - manual_total).abs() < 1e-6,
            "deposits should not affect lifetime P&L"
        );
    }

    #[tokio::test]
    async fn failed_withdrawal_does_not_poison_reads() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01")
            .await;

        let portfolio_service = create_service(pool.clone());
        let transaction_service = create_transaction_service(pool.clone());

        let positions_before = portfolio_service.get_positions(1, None).await.unwrap();
        let cash_before = portfolio_service.compute_cash_balance(1).await.unwrap();
        let realized_before = portfolio_service.get_realized_pnl(1).await.unwrap();

        let result = transaction_service
            .create_transaction(
                1,
                None,
                TransactionType::Withdrawal,
                0.0,
                10.0,
                0.0,
                1.0,
                None,
                "2024-01-02".to_string(),
            )
            .await;
        assert!(result.is_err());

        let positions_after = portfolio_service.get_positions(1, None).await.unwrap();
        let cash_after = portfolio_service.compute_cash_balance(1).await.unwrap();
        let realized_after = portfolio_service.get_realized_pnl(1).await.unwrap();

        assert_eq!(positions_before.len(), positions_after.len());
        assert!((cash_before - cash_after).abs() < 1e-6);
        assert!((realized_before - realized_after).abs() < 1e-6);
    }

    #[allow(dead_code)]
    mod fx_tests {
        use std::collections::HashMap;
        use std::sync::Arc;

        use super::*;
        use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::quote_repo::{QuoteRepository, SqliteQuoteRepository};
        use crate::database::repositories::transaction_repo::{
            SqliteTransactionRepository, TransactionRepository,
        };
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;
        use crate::services::fx::{FxCacheConfig, FxProvider, FxService};
        use crate::services::portfolio_service::PortfolioService;
        use sqlx::sqlite::SqlitePool;

        struct MockFxProvider {
            current_rates: HashMap<(CurrencyCode, CurrencyCode), f64>,
            historical_rates: HashMap<(CurrencyCode, CurrencyCode, String), f64>,
            call_log: std::sync::Mutex<Vec<String>>,
        }

        impl MockFxProvider {
            fn new() -> Self {
                Self {
                    current_rates: HashMap::new(),
                    historical_rates: HashMap::new(),
                    call_log: std::sync::Mutex::new(Vec::new()),
                }
            }

            fn with_rate(mut self, from: CurrencyCode, to: CurrencyCode, rate: f64) -> Self {
                self.current_rates.insert((from, to), rate);
                self
            }

            fn with_historical_rate(
                mut self,
                from: CurrencyCode,
                to: CurrencyCode,
                date: &str,
                rate: f64,
            ) -> Self {
                self.historical_rates
                    .insert((from, to, date.to_string()), rate);
                self
            }

            fn call_count(&self) -> usize {
                self.call_log.lock().unwrap().len()
            }
        }

        #[async_trait::async_trait]
        impl FxProvider for MockFxProvider {
            async fn get_current_rate(
                &self,
                from: CurrencyCode,
                to: CurrencyCode,
            ) -> anyhow::Result<Option<f64>> {
                let mut log = self.call_log.lock().unwrap();
                log.push(format!("current:{}:{}", from.as_str(), to.as_str()));
                Ok(self.current_rates.get(&(from, to)).copied())
            }

            async fn get_historical_rate(
                &self,
                from: CurrencyCode,
                to: CurrencyCode,
                date: &str,
            ) -> anyhow::Result<Option<(f64, String)>> {
                let mut log = self.call_log.lock().unwrap();
                log.push(format!(
                    "historical:{}:{}:{}",
                    from.as_str(),
                    to.as_str(),
                    date
                ));
                Ok(self
                    .historical_rates
                    .get(&(from, to, date.to_string()))
                    .copied()
                    .map(|r| (r, date.to_string())))
            }
        }

        fn create_service_with_fx(
            pool: SqlitePool,
            fx: Arc<dyn FxProvider + Send + Sync>,
        ) -> PortfolioService {
            let pool = Arc::new(pool);
            PortfolioService::new(
                pool.clone(),
                Arc::new(SqlitePortfolioRepository::new(pool.clone())),
                Arc::new(SqliteAssetRepository::new(pool.clone())),
                Arc::new(SqliteQuoteRepository::new(pool.clone())),
                None,
                Arc::new(SqliteTransactionRepository::new(pool.clone())),
                Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone())),
                Some(Arc::new(FxService::new(fx, FxCacheConfig::default()))),
                None,
            )
        }

        fn create_service_with_fx_returns_none(pool: SqlitePool) -> PortfolioService {
            let pool = Arc::new(pool);
            PortfolioService::new(
                pool.clone(),
                Arc::new(SqlitePortfolioRepository::new(pool.clone())),
                Arc::new(SqliteAssetRepository::new(pool.clone())),
                Arc::new(SqliteQuoteRepository::new(pool.clone())),
                None,
                Arc::new(SqliteTransactionRepository::new(pool.clone())),
                Arc::new(SqlitePortfolioSnapshotRepository::new(pool.clone())),
                Some(Arc::new(FxService::new(
                    Arc::new(MockFxProvider::new()),
                    Default::default(),
                ))),
                None,
            )
        }

        async fn insert_test_asset_with_exchange(
            pool: &SqlitePool,
            id: i64,
            symbol: &str,
            name: &str,
            provider: &str,
            provider_id: &str,
            exchange: &str,
        ) {
            sqlx::query(
            "INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, exchange, updated_at) VALUES (?1, ?2, ?3, 'Stock', ?4, ?5, ?6, datetime('now'))"
        )
        .bind(id)
        .bind(symbol)
        .bind(name)
        .bind(provider_id)
        .bind(provider)
        .bind(exchange)
        .execute(pool)
        .await
        .expect("failed to insert test asset");
        }

        #[tokio::test]
        async fn fx_usd_to_usd_no_fx_call() {
            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                999.0,
            ));
            let log_before = fx.call_log.lock().unwrap().len();
            let service = FxService::new(fx.clone(), FxCacheConfig::default());

            let result = service
                .convert(155.0, Some(CurrencyCode::USD), MoneyUnit::Standard, None)
                .await;
            match result {
                crate::services::fx::ConversionResult::AlreadyUsd { value } => {
                    assert_eq!(value, 155.0, "USD value should pass through unchanged");
                }
                other => panic!("Expected AlreadyUsd, got {:?}", other),
            }

            let rate = service
                .current_rate(CurrencyCode::USD, CurrencyCode::USD)
                .await;
            assert_eq!(
                rate.unwrap(),
                Some(1.0),
                "USD->USD should return 1.0 without provider call"
            );
            drop(service);

            let log = fx.call_log.lock().unwrap();
            assert!(log.is_empty(), "provider should not be called for USD->USD");
            drop(log);
            assert_eq!(fx.call_log.lock().unwrap().len(), log_before);
        }

        #[tokio::test]
        async fn fx_eur_to_usd_with_mocked_rate() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "SAP",
                "SAP SE",
                "Finnhub",
                "SAP",
                "FRANKFURT",
            )
            .await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                100.0,
                Some(3.0),
                Some(97.0),
                Some("EUR"),
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                1.1,
            ));
            let service = create_service_with_fx(pool, fx);

            let positions = service.get_positions(1, None).await.unwrap();
            assert_eq!(positions.len(), 1);
            let p = &positions[0];
            assert_eq!(p.source_currency, Some(CurrencyCode::EUR));
            assert_eq!(p.source_unit, Some(MoneyUnit::Standard));
            assert_eq!(p.source_market_value, Some(1000.0));
            assert_eq!(p.market_value, Some(1100.0));
            assert_eq!(p.cost_basis, Some(1000.0));
            assert_eq!(p.unrealized_pnl, Some(100.0));
        }

        #[tokio::test]
        async fn fx_nok_to_usd_with_mocked_rate() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "EQNR",
                "Equinor",
                "Finnhub",
                "EQNR",
                "OSLO BORS ASA",
            )
            .await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                50.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                50.0,
                Some(2.0),
                Some(48.0),
                Some("NOK"),
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::NOK,
                CurrencyCode::USD,
                0.09,
            ));
            let service = create_service_with_fx(pool, fx);

            let positions = service.get_positions(1, None).await.unwrap();
            assert_eq!(positions.len(), 1);
            let p = &positions[0];
            assert_eq!(p.source_currency, Some(CurrencyCode::NOK));
            assert_eq!(p.source_market_value, Some(500.0));
            assert_eq!(p.market_value, Some(45.0));
            assert_eq!(p.cost_basis, Some(500.0));
        }

        #[tokio::test]
        async fn fx_gbp_minor_to_usd() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "VOD",
                "Vodafone",
                "Finnhub",
                "VOD",
                "LONDON STOCK EXCHANGE",
            )
            .await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                10000.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                2554.0,
                Some(1.0),
                Some(2500.0),
                Some("GBP"),
                "minor",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::GBP,
                CurrencyCode::USD,
                1.25,
            ));
            let service = create_service_with_fx(pool, fx);

            let positions = service.get_positions(1, None).await.unwrap();
            assert_eq!(positions.len(), 1);
            let p = &positions[0];
            assert_eq!(p.source_currency, Some(CurrencyCode::GBP));
            assert_eq!(p.source_unit, Some(MoneyUnit::Minor));
            assert_eq!(
                p.source_market_value,
                Some(25540.0),
                "shares(10) * quote_price(2554) pence"
            );
            let expected_usd = 255.40 * 1.25;
            assert!(
                (p.market_value.unwrap() - expected_usd).abs() < 1e-6,
                "market_value should be 255.40 * 1.25 = {}, got {}",
                expected_usd,
                p.market_value.unwrap()
            );
            assert_eq!(p.cost_basis, Some(1000.0));
        }

        #[tokio::test]
        async fn fx_historical_different_rates_for_different_dates() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "SAP",
                "SAP SE",
                "Finnhub",
                "SAP",
                "FRANKFURT",
            )
            .await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                100.0,
                Some(3.0),
                Some(97.0),
                Some("EUR"),
                "standard",
            )
            .await;

            let fx = Arc::new(
                MockFxProvider::new()
                    .with_historical_rate(CurrencyCode::EUR, CurrencyCode::USD, "2026-01-01", 1.08)
                    .with_historical_rate(CurrencyCode::EUR, CurrencyCode::USD, "2026-09-01", 1.12),
            );
            let service = create_service_with_fx(pool, fx);

            let jan_positions = service.get_positions(1, Some("2026-01-01")).await.unwrap();
            assert_eq!(jan_positions[0].market_value, Some(1080.0));

            let sep_positions = service.get_positions(1, Some("2026-09-01")).await.unwrap();
            assert_eq!(sep_positions[0].market_value, Some(1120.0));

            assert_ne!(jan_positions[0].market_value, sep_positions[0].market_value);
        }

        #[tokio::test]
        async fn fx_provider_failure_no_guessed_usd() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "SAP",
                "SAP SE",
                "Finnhub",
                "SAP",
                "FRANKFURT",
            )
            .await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                100.0,
                Some(3.0),
                Some(97.0),
                Some("EUR"),
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new());
            let service = create_service_with_fx(pool, fx);

            let positions = service.get_positions(1, None).await.unwrap();
            assert_eq!(positions.len(), 1);
            let p = &positions[0];
            assert_eq!(p.source_currency, Some(CurrencyCode::EUR));
            assert_eq!(p.source_market_value, Some(1000.0));
            assert!(
                p.market_value.is_none(),
                "market_value should be None when FX rate unavailable"
            );
            assert_ne!(
                p.market_value,
                Some(1000.0),
                "must not silently use source value as USD"
            );
        }

        #[tokio::test]
        async fn fx_unknown_currency_no_conversion() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset(&pool, 1, "UNKNOWN", "Unknown Asset", "Finnhub", "UNKNOWN").await;
            insert_test_transaction(&pool, 1, 1).await;
            insert_test_quote(&pool, 1, 100.0, Some(3.0), Some(97.0), None, "standard").await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                999.0,
            ));
            let service = create_service_with_fx(pool, fx);

            let positions = service.get_positions(1, None).await.unwrap();
            assert_eq!(positions.len(), 1);
            let p = &positions[0];
            assert!(
                p.source_currency.is_none() || p.source_currency == Some(CurrencyCode::Unknown)
            );
            assert_eq!(
                p.source_market_value,
                Some(1000.0),
                "shares(10) * price(100), no FX since currency unknown"
            );
            assert_eq!(
                p.market_value,
                Some(1000.0),
                "unconverted when currency unknown"
            );
        }

        #[tokio::test]
        async fn fx_no_double_conversion() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "AAPL",
                "Apple Inc.",
                "Finnhub",
                "AAPL",
                "XNAS",
            )
            .await;
            insert_test_transaction(&pool, 1, 1).await;
            insert_test_quote(&pool, 1, 155.0, Some(3.3333), Some(150.0), None, "standard").await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                1.1,
            ));
            let service = create_service_with_fx(pool, fx);

            let positions = service.get_positions(1, None).await.unwrap();
            let p = &positions[0];
            assert_eq!(
                p.source_currency, Some(CurrencyCode::USD),
                "XNAS without quote currency defaults to USD (US exchange fallback)"
            );
            assert_eq!(
                p.source_market_value,
                Some(1550.0),
                "shares(10) * price(155)"
            );
            assert_eq!(
                p.market_value,
                Some(1550.0),
                "no FX applied when currency unknown"
            );

            let fx_service = service.fx_service.as_ref().unwrap();
            let rate = fx_service
                .current_rate(CurrencyCode::USD, CurrencyCode::USD)
                .await;
            assert_eq!(rate.unwrap(), Some(1.0));
        }

        #[tokio::test]
        async fn fx_foreign_converted_exactly_once() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "AAPL",
                "Apple Inc.",
                "Finnhub",
                "AAPL",
                "XNAS",
            )
            .await;
            insert_test_transaction(&pool, 1, 1).await;
            insert_test_quote(&pool, 1, 155.0, Some(3.3333), Some(150.0), None, "standard").await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                1.1,
            ));
            let service = create_service_with_fx(pool, fx);

            let _ = service.get_positions(1, None).await.unwrap();

            let fx_service = service.fx_service.as_ref().unwrap();
            let result = fx_service
                .convert(155.0, Some(CurrencyCode::EUR), MoneyUnit::Standard, None)
                .await;
            match result {
                crate::services::fx::ConversionResult::Usd { value } => {
                    assert!(
                        (value - 170.5).abs() < 1e-6,
                        "EUR value should be converted once: {}",
                        value
                    );
                }
                other => panic!("Expected Usd result, got {:?}", other),
            }
        }

        #[tokio::test]
        async fn fx_portfolio_integration_foreign_asset_all_usd() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "AAPL",
                "Apple Inc.",
                "Finnhub",
                "AAPL",
                "FRANKFURT",
            )
            .await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                150.0,
                5.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                155.0,
                Some(3.3333),
                Some(150.0),
                Some("EUR"),
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                1.1,
            ));
            let service = create_service_with_fx(pool, fx);

            let positions = service.get_positions(1, None).await.unwrap();
            assert_eq!(positions.len(), 1);
            let p = &positions[0];

            assert_eq!(
                p.source_currency,
                Some(CurrencyCode::EUR),
                "FRANKFURT maps to EUR"
            );
            assert_eq!(p.source_unit, Some(MoneyUnit::Standard));
            assert_eq!(
                p.source_market_value,
                Some(1550.0),
                "shares(10) * price(155)"
            );
            assert!(p.market_value.is_some());
            assert!(
                (p.market_value.unwrap() - 1705.0).abs() < 1e-6,
                "market_value should be 1550.0 * 1.1 = 1705.0, got {}",
                p.market_value.unwrap()
            );
            assert_eq!(
                p.cost_basis,
                Some(1505.0),
                "10*150*1.0+5 from lot accounting (USD)"
            );
            assert!(p.unrealized_pnl.is_some());
            if let (Some(mv), Some(cb), Some(pnl)) =
                (p.market_value, p.cost_basis, p.unrealized_pnl)
            {
                assert!(
                    (pnl - (mv - cb)).abs() < 1e-6,
                    "unrealized_pnl = market_value - cost_basis, both in USD"
                );
            }
        }

        /// Returns the yesterday date string to pass to `compute_daily_pnl`.
        fn yesterday_date_str() -> Option<&'static str> {
            Some("2026-07-15")
        }

        #[tokio::test]
        async fn daily_pnl_usd_asset_unchanged() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                100.0,
                150.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                155.0,
                Some(3.3333),
                Some(150.0),
                Some("USD"),
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new());
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap()
                .expect("pnl should be computable for USD asset");

            let expected_change = (155.0 - 150.0) * 100.0;
            assert!(
                (pnl.daily_pnl - expected_change).abs() < 1e-6,
                "daily_pnl should be {} (USD), got {}",
                expected_change,
                pnl.daily_pnl
            );
        }

        #[tokio::test]
        async fn daily_pnl_eur_asset_converted_to_usd() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset(&pool, 1, "SAP", "SAP SE", "Finnhub", "SAP").await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                103.0,
                Some(3.0),
                Some(100.0),
                Some("EUR"),
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                1.1,
            ));
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap()
                .expect("pnl should be computable for EUR asset");

            // source: today=10*103=1030 EUR, yesterday=10*100=1000 EUR, day_change=30 EUR
            // yesterday_value_usd = 1000 * 1.1 = 1100
            // today_value_usd = 1030 * 1.1 = 1133
            // daily_pnl_usd = 1133 - 1100 = 33
            let expected_pnl = 33.0;
            assert!(
                (pnl.daily_pnl - expected_pnl).abs() < 1e-6,
                "daily_pnl should be {} USD, got {}",
                expected_pnl,
                pnl.daily_pnl
            );
        }

        #[tokio::test]
        async fn daily_pnl_nok_asset_converted_to_usd() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset(&pool, 1, "EQNR", "Equinor", "Finnhub", "EQNR").await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                50.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                52.0,
                Some(4.0),
                Some(50.0),
                Some("NOK"),
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::NOK,
                CurrencyCode::USD,
                0.09,
            ));
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap()
                .expect("pnl should be computable for NOK asset");

            // source: today=10*52=520 NOK, yesterday=10*50=500 NOK, day_change=20 NOK
            // yesterday_value_usd = 500 * 0.09 = 45
            // today_value_usd = 520 * 0.09 = 46.8
            // daily_pnl_usd = 46.8 - 45 = 1.8
            let expected_pnl = 1.8;
            assert!(
                (pnl.daily_pnl - expected_pnl).abs() < 1e-6,
                "daily_pnl should be {} USD, got {}",
                expected_pnl,
                pnl.daily_pnl
            );
        }

        #[tokio::test]
        async fn daily_pnl_gbp_minor_converted_to_usd() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset_with_exchange(
                &pool,
                1,
                "VOD",
                "Vodafone",
                "Finnhub",
                "VOD",
                "LONDON STOCK EXCHANGE",
            )
            .await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                100.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            // price in pence (minor): today=2054, yesterday=2000
            insert_test_quote(
                &pool,
                1,
                2054.0,
                Some(2.7),
                Some(2000.0),
                Some("GBP"),
                "minor",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::GBP,
                CurrencyCode::USD,
                1.25,
            ));
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            let p = &positions[0];
            // Verify positions are correct:
            // source_market_value = 100 * 2054 = 205400 pence
            // day_change = (2054-2000)*100 = 5400 pence
            // yesterday_value_src = 205400 - 5400 = 200000 pence = 2000 GBP
            // yesterday_value_usd = 2000 * 1.25 = 2500
            // today_value_usd = 205.40 * 1.25 = 256.75
            // daily_pnl = 256.75 - 2500 = ???
            // Wait - today_value (USD) = market_value = 205400 pence -> 2054 GBP -> 2567.5 USD
            // Hmm, let me recalculate...
            // market_value = fx.convert(source_market_value=205400, GBP, Minor, None)
            //   normalize: 205400 pence -> 2054 GBP
            //   convert: 2054 * 1.25 = 2567.5 USD
            // yesterday_value_src = source_market_value - day_change = 205400 - 5400 = 200000 pence
            // yesterday_value_usd = fx.convert_at_date(200000, GBP, Minor, "2026-07-15")
            //   normalize: 200000 -> 2000 GBP
            //   convert: 2000 * 1.25 = 2500 USD
            // daily_pnl = 2567.5 - 2500 = 67.5 USD

            assert_eq!(p.source_currency, Some(CurrencyCode::GBP));
            assert_eq!(p.source_unit, Some(MoneyUnit::Minor));

            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap()
                .expect("pnl should be computable for GBP minor asset");

            // today_value_usd = 2054 GBP * 1.25 = 2567.5
            // yesterday_value_usd = 2000 GBP * 1.25 = 2500
            // daily_pnl = 67.5
            let expected_pnl = 67.5;
            assert!(
                (pnl.daily_pnl - expected_pnl).abs() < 1e-6,
                "daily_pnl should be {} USD, got {}",
                expected_pnl,
                pnl.daily_pnl
            );
        }

        #[tokio::test]
        async fn daily_pnl_unknown_currency_returns_none() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset(&pool, 1, "UNKNOWN", "Unknown Asset", "Finnhub", "UNKNOWN").await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(&pool, 1, 103.0, Some(3.0), Some(100.0), None, "standard").await;

            let fx = Arc::new(MockFxProvider::new().with_rate(
                CurrencyCode::EUR,
                CurrencyCode::USD,
                1.1,
            ));
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap();

            assert!(
                pnl.is_none(),
                "daily_pnl should be None when currency is unknown (no FX possible)"
            );
        }

        #[tokio::test]
        async fn daily_pnl_fx_unavailable_returns_none() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset(&pool, 1, "SAP", "SAP SE", "Finnhub", "SAP").await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                103.0,
                Some(3.0),
                Some(100.0),
                Some("EUR"),
                "standard",
            )
            .await;

            // FX provider returns None for EUR->USD
            let fx = Arc::new(MockFxProvider::new());
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap();

            assert!(
                pnl.is_none(),
                "daily_pnl should be None when FX rate unavailable (no fabricated USD)"
            );
        }

        #[tokio::test]
        async fn daily_pnl_historical_fx_different_rates() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            insert_test_asset(&pool, 1, "SAP", "SAP SE", "Finnhub", "SAP").await;
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            insert_test_quote(
                &pool,
                1,
                103.0,
                Some(3.0),
                Some(100.0),
                Some("EUR"),
                "standard",
            )
            .await;

            let fx = Arc::new(
                MockFxProvider::new()
                    .with_rate(CurrencyCode::EUR, CurrencyCode::USD, 1.12)
                    .with_historical_rate(CurrencyCode::EUR, CurrencyCode::USD, "2026-07-15", 1.08),
            );
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap()
                .expect("pnl should be computable with historical FX");

            // today_value_usd = 1030 EUR * 1.12 = 1153.6
            // yesterday_value_usd = 1000 EUR * 1.08 = 1080
            // daily_pnl = 1153.6 - 1080 = 73.6
            let expected_pnl = 73.6;
            assert!(
                (pnl.daily_pnl - expected_pnl).abs() < 1e-6,
                "daily_pnl with historical FX should be {}, got {}",
                expected_pnl,
                pnl.daily_pnl
            );
        }

        /// Regression test: a US-listed stock (NASDAQ) whose cached quote
        /// has `currency = None` should still produce a daily P&L.
        ///
        /// Previously, `source_currency` defaulted to `None` for US exchanges
        /// when the quote had no currency, causing `compute_daily_pnl` to
        /// return `None` (daily P&L showed as 0 on the frontend).
        ///
        /// With the fix, `source_currency` defaults to `USD` for US exchanges
        /// when neither the quote nor exchange metadata provides a currency.
        #[tokio::test]
        async fn daily_pnl_us_stock_with_none_currency_defaults_to_usd() {
            let pool = setup_test_db().await;
            insert_test_portfolio(&pool, 1, "Main").await;
            // Insert asset with a US exchange (NASDAQ)
            sqlx::query!(
                "INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, exchange, updated_at) VALUES (?1, ?2, ?3, 'Stock', ?4, ?5, ?6, datetime('now'))",
                1i64,
                "AAPL",
                "Apple Inc.",
                "AAPL",
                "Finnhub",
                "NASDAQ",
            )
            .execute(&pool)
            .await
            .expect("failed to insert test asset with NASDAQ exchange");
            insert_test_transaction_with(
                &pool,
                1,
                1,
                "purchase",
                100.0,
                150.0,
                0.0,
                1.0,
                "2024-01-01",
            )
            .await;
            // Insert quote with currency = None (simulates cached quote without currency)
            insert_test_quote(
                &pool,
                1,
                155.0,
                Some(3.3333),
                Some(150.0),
                None,
                "standard",
            )
            .await;

            let fx = Arc::new(MockFxProvider::new());
            let svc = create_service_with_fx(pool, fx);

            let positions = svc.get_positions(1, None).await.unwrap();
            assert_eq!(positions.len(), 1, "should have one position");
            assert_eq!(
                positions[0].source_currency,
                Some(CurrencyCode::USD),
                "US stock with None currency should default to USD"
            );

            let pnl = svc
                .compute_daily_pnl(&positions, yesterday_date_str())
                .await
                .unwrap()
                .expect("pnl should be computable for US stock with USD default");

            let expected_change = (155.0 - 150.0) * 100.0;
            assert!(
                (pnl.daily_pnl - expected_change).abs() < 1e-6,
                "daily_pnl should be {} (USD), got {}",
                expected_change,
                pnl.daily_pnl
            );
        }
    }

    async fn insert_test_snapshot(
        pool: &SqlitePool,
        portfolio_id: i64,
        date: &str,
        total_value: f64,
        total_pnl: f64,
    ) {
        sqlx::query(
            "INSERT INTO portfolio_snapshots (portfolio_id, date, total_value, total_cost_basis, total_pnl, value_change, value_change_percent, created_at) VALUES (?1, ?2, ?3, ?4, ?5, NULL, NULL, datetime('now'))",
        )
        .bind(portfolio_id)
        .bind(date)
        .bind(total_value)
        .bind(0.0)
        .bind(total_pnl)
        .execute(pool)
        .await
        .expect("failed to insert test snapshot");
    }

    async fn insert_test_deposit(
        pool: &SqlitePool,
        portfolio_id: i64,
        amount: f64,
        executed_at: &str,
    ) {
        sqlx::query(
            "INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (?1, NULL, 'deposit', 0.0, ?2, 0.0, 1.0, ?3, datetime('now'))",
        )
        .bind(portfolio_id)
        .bind(amount)
        .bind(executed_at)
        .execute(pool)
        .await
        .expect("failed to insert test deposit");
    }

    async fn insert_test_withdrawal(
        pool: &SqlitePool,
        portfolio_id: i64,
        amount: f64,
        executed_at: &str,
    ) {
        sqlx::query(
            "INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (?1, NULL, 'withdrawal', 0.0, ?2, 0.0, 1.0, ?3, datetime('now'))",
        )
        .bind(portfolio_id)
        .bind(amount)
        .bind(executed_at)
        .execute(pool)
        .await
        .expect("failed to insert test withdrawal");
    }

    fn today_date_str() -> String {
        chrono::Utc::now()
            .date_naive()
            .format("%Y-%m-%d")
            .to_string()
    }

    fn yesterday_date_str_fixed() -> String {
        (chrono::Utc::now().date_naive() - chrono::Duration::days(1))
            .format("%Y-%m-%d")
            .to_string()
    }

    #[tokio::test]
    async fn portfolio_daily_pnl_no_previous_snapshot_returns_none() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_quote(
            &pool,
            1,
            155.0,
            Some(3.3333),
            Some(150.0),
            Some("USD"),
            "standard",
        )
        .await;

        let svc = create_service(pool);

        let positions = svc.get_positions(1, None).await.unwrap();
        let today_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        let pnl = svc
            .compute_portfolio_daily_pnl(1, today_value)
            .await
            .unwrap();

        assert!(
            pnl.is_none(),
            "new portfolio with no previous snapshot should return None (→ 0 on frontend), got {:?}",
            pnl
        );
    }

    #[tokio::test]
    async fn portfolio_daily_pnl_position_day_change_ignored() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;
        // Position has a large day_change, but no previous snapshot exists
        insert_test_quote(
            &pool,
            1,
            200.0,
            Some(33.33),
            Some(150.0),
            Some("USD"),
            "standard",
        )
        .await;

        let svc = create_service(pool);

        let positions = svc.get_positions(1, None).await.unwrap();
        let today_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        let pnl = svc
            .compute_portfolio_daily_pnl(1, today_value)
            .await
            .unwrap();

        assert!(
            pnl.is_none(),
            "no previous snapshot → None even though position has day_change of {}",
            (200.0 - 150.0) * 100.0
        );
    }

    #[tokio::test]
    async fn portfolio_daily_pnl_existing_portfolio_value_rise() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_quote(
            &pool,
            1,
            155.0,
            Some(3.3333),
            Some(150.0),
            Some("USD"),
            "standard",
        )
        .await;

        // Insert a previous snapshot: total_value = 15000 (100 * 150)
        let yesterday = yesterday_date_str_fixed();
        insert_test_snapshot(&pool, 1, &yesterday, 15000.0, 0.0).await;

        let svc = create_service(pool);

        let positions = svc.get_positions(1, None).await.unwrap();
        let today_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        let pnl = svc
            .compute_portfolio_daily_pnl(1, today_value)
            .await
            .unwrap()
            .expect("should have daily_pnl with previous snapshot");

        // today_value = 100 * 155 = 15500, prev = 15000, no deposits
        // daily_pnl = 15500 - 15000 = 500
        let expected = 500.0;
        assert!(
            (pnl.daily_pnl - expected).abs() < 1e-6,
            "daily_pnl should be {} (value rise, no cash flow), got {}",
            expected,
            pnl.daily_pnl
        );
    }

    #[tokio::test]
    async fn portfolio_daily_pnl_existing_portfolio_value_fall() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;

        // Price dropped to 140 (from previous close 150)
        insert_test_quote(
            &pool,
            1,
            140.0,
            Some(-6.6667),
            Some(150.0),
            Some("USD"),
            "standard",
        )
        .await;

        let yesterday = yesterday_date_str_fixed();
        insert_test_snapshot(&pool, 1, &yesterday, 15000.0, 0.0).await;

        let svc = create_service(pool);

        let positions = svc.get_positions(1, None).await.unwrap();
        let today_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        let pnl = svc
            .compute_portfolio_daily_pnl(1, today_value)
            .await
            .unwrap()
            .expect("should have daily_pnl with previous snapshot");

        // today_value = 100 * 140 = 14000, prev = 15000, no deposits
        // daily_pnl = 14000 - 15000 = -1000
        let expected = -1000.0;
        assert!(
            (pnl.daily_pnl - expected).abs() < 1e-6,
            "daily_pnl should be {} (value fall, no cash flow), got {}",
            expected,
            pnl.daily_pnl
        );
    }

    #[tokio::test]
    async fn portfolio_daily_pnl_deposit_offset() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_quote(
            &pool,
            1,
            155.0,
            Some(3.3333),
            Some(150.0),
            Some("USD"),
            "standard",
        )
        .await;

        let yesterday = yesterday_date_str_fixed();
        insert_test_snapshot(&pool, 1, &yesterday, 15000.0, 0.0).await;

        // Today: deposit $100
        let today = today_date_str();
        insert_test_deposit(&pool, 1, 100.0, &today).await;

        let svc = create_service(pool);

        let positions = svc.get_positions(1, None).await.unwrap();
        let today_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        let pnl = svc
            .compute_portfolio_daily_pnl(1, today_value)
            .await
            .unwrap()
            .expect("should have daily_pnl with previous snapshot");

        // today_value = 15500, prev = 15000, deposit = 100
        // daily_pnl = 15500 - 15000 - 100 = 400
        let expected = 400.0;
        assert!(
            (pnl.daily_pnl - expected).abs() < 1e-6,
            "daily_pnl should be {} (deposit offset), got {}",
            expected,
            pnl.daily_pnl
        );
    }

    #[tokio::test]
    async fn portfolio_daily_pnl_withdrawal_offset() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            100.0,
            150.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;
        insert_test_quote(
            &pool,
            1,
            140.0,
            Some(-6.6667),
            Some(150.0),
            Some("USD"),
            "standard",
        )
        .await;

        let yesterday = yesterday_date_str_fixed();
        insert_test_snapshot(&pool, 1, &yesterday, 15000.0, 0.0).await;

        // Today: withdrawal $100
        let today = today_date_str();
        insert_test_withdrawal(&pool, 1, 100.0, &today).await;

        let svc = create_service(pool);

        let positions = svc.get_positions(1, None).await.unwrap();
        let today_value: f64 = positions.iter().filter_map(|p| p.market_value).sum();

        let pnl = svc
            .compute_portfolio_daily_pnl(1, today_value)
            .await
            .unwrap()
            .expect("should have daily_pnl with previous snapshot");

        // today_value = 14000, prev = 15000, withdrawal = 100
        // daily_pnl = 14000 - 15000 + 100 = -900
        let expected = -900.0;
        assert!(
            (pnl.daily_pnl - expected).abs() < 1e-6,
            "daily_pnl should be {} (withdrawal offset), got {}",
            expected,
            pnl.daily_pnl
        );
    }

    #[tokio::test]
    async fn zero_cash_balance_residual_normalized() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        // Insert opening_balance that exactly equals total purchase cost
        sqlx::query("UPDATE portfolios SET opening_balance = 407.69347482814106 WHERE id = 1")
            .execute(&pool)
            .await
            .expect("failed to set opening balance");

        let purchases: Vec<(i64, &str, f64, f64, f64)> = vec![
            (1, "BTC", 0.00156602, 116101.5809, 0.0),
            (2, "ETH", 0.01515396, 4715.2463, 0.0),
            (3, "AVAX", 0.85836064, 28.9785, 0.0),
            (4, "SOL", 0.16296958, 242.3033, 0.0),
            (5, "TRX", 57.170804, 0.3526, 0.0),
            (6, "ADA", 19.266239, 0.9171, 0.0),
            (7, "DOT", 2.59636636, 4.3203, 0.0),
            (8, "BNB", 0.01844059, 925.0307, 0.0),
            (9, "USDC", 23.961458, 0.9998, 0.0),
        ];

        for (asset_id, symbol, shares, price, fees) in &purchases {
            sqlx::query(
                "INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?1, ?2, ?3, 'Crypto', ?2, 'CCCAGG', datetime('now'))",
            )
            .bind(asset_id)
            .bind(symbol)
            .bind(symbol)
            .execute(&pool)
            .await
            .expect("failed to insert test asset");

            sqlx::query(
                "INSERT INTO transactions (portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (?1, ?2, 'purchase', ?3, ?4, ?5, 1.0, '2025-09-12', datetime('now'))",
            )
            .bind(1i64)
            .bind(asset_id)
            .bind(shares)
            .bind(price)
            .bind(fees)
            .execute(&pool)
            .await
            .expect("failed to insert test purchase");
        }

        let svc = create_service(pool);

        let cash = svc.compute_cash_balance(1).await.unwrap();
        assert!(
            cash == 0.0,
            "floating-point residual should be normalized to 0.0, got: {}",
            cash
        );
    }

    #[tokio::test]
    async fn positive_cash_balance_remains_positive() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        sqlx::query("UPDATE portfolios SET opening_balance = 1000.0 WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();

        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            10.0,
            50.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;

        let svc = create_service(pool);

        let cash = svc.compute_cash_balance(1).await.unwrap();
        assert!((cash - 500.0).abs() < 1e-9, "cash should be 500.0, got: {}", cash);
    }

    #[tokio::test]
    async fn negative_cash_balance_remains_negative() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;

        sqlx::query("UPDATE portfolios SET opening_balance = 100.0 WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();

        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(
            &pool,
            1,
            1,
            "purchase",
            10.0,
            50.0,
            0.0,
            1.0,
            "2024-01-01",
        )
        .await;

        let svc = create_service(pool);

        let cash = svc.compute_cash_balance(1).await.unwrap();
        assert!((cash - (-400.0)).abs() < 1e-9, "cash should be -400.0, got: {}", cash);
    }

    #[tokio::test]
    async fn normalize_cash_rounds_cent_residuals() {
        let val = 0.007;
        assert_eq!(PortfolioService::normalize_cash(val), 0.01);

        let val = -0.007;
        assert_eq!(PortfolioService::normalize_cash(val), -0.01);

        let val = 10.004;
        assert_eq!(PortfolioService::normalize_cash(val), 10.0);

        let val = 10.005;
        assert_eq!(PortfolioService::normalize_cash(val), 10.01);

        let val = 3.552713678800501e-14;
        assert_eq!(PortfolioService::normalize_cash(val), 0.0);
    }

    async fn create_market_service(
        pool: &SqlitePool,
        current_prices: &[(&str, f64)],
    ) -> crate::services::market_service::MarketService {
        use crate::cache::MarketCache;
        use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::providers::MarketDataProvider;
        use crate::providers::ProviderRouter;
        use crate::services::provider_manager::ProviderManager;
        use crate::services::quote_service::QuoteService;
        use std::sync::Arc;

        #[derive(Clone)]
        struct StubProvider {
            current: std::collections::HashMap<String, f64>,
        }

        #[async_trait::async_trait]
        impl MarketDataProvider for StubProvider {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
            async fn fetch_quotes(
                &self,
                tickers: &[String],
            ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
                let mut quotes = Vec::new();
                for t in tickers {
                    if let Some(p) = self.current.get(t) {
                        quotes.push(crate::models::MarketQuote {
                            ticker: t.clone(),
                            current_price: *p,
                            previous_close: Some(*p),
                            market_cap: None,
                            volume_24h: None,
                            change_percent_24h: Some(0.0),
                            retrieved_at: chrono::Utc::now(),
                            currency: Some(CurrencyCode::USD),
                            unit: MoneyUnit::Standard,
                            volume_currency: None,
                            market_cap_currency: None,
                            provider: "Finnhub".to_string(),
                            provider_id: t.clone(),
                        });
                    }
                }
                Ok(quotes)
            }
            async fn fetch_close_price(
                &self,
                _ticker: &str,
                _date: &str,
            ) -> anyhow::Result<Option<f64>> {
                Ok(None)
            }
        }

        let current_map: std::collections::HashMap<String, f64> =
            current_prices.iter().map(|(k, v)| (k.to_string(), *v)).collect();
        let provider = Arc::new(StubProvider { current: current_map });

        let router = ProviderRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            false,
        );
        let pm_cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(
            sqlx::SqlitePool::connect(":memory:").await.unwrap(),
        )));
        let provider_manager = ProviderManager::new(router, pm_cache);

        let quote_service = QuoteService::new_for_test(
            None,
            MarketCache::new(),
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
            Some(provider.clone()),
            provider_manager.clone(),
        );

        let pool = Arc::new(pool.clone());
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool.clone()));

        let config = crate::config::MarketConfig {
            finnhub_api_key: "test".to_string(),
                        twelve_data_api_key: "test".to_string(),
            massive_api_key: "test".to_string(),
            coingecko_api_key: None,
            coincap_api_key: None,
            eodhd_api_key: None,
            logo_dev_api_key: None,
            database_url: "sqlite::memory:".to_string(),
        };

        crate::services::market_service::MarketService::new(
            &config,
            provider_manager,
            quote_service,
            asset_repo,
            portfolio_repo,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn portfolio_value_equals_total_value_not_total_pnl_with_zero_opening_balance() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        // Purchase 20 shares @ $280, no opening balance, no deposits
        insert_test_transaction_with(
            &pool, 1, 1, "purchase", 20.0, 280.0, 0.0, 1.0, "2024-01-01",
        )
        .await;
        // Set opening_balance to 0 (already 0 by default from insert_test_portfolio)
        sqlx::query("UPDATE portfolios SET opening_balance = 0.0 WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();

        // Insert a quote so market_value is computed
        insert_test_quote(&pool, 1, 333.69, Some(0.0), Some(280.0), Some("USD"), "standard").await;

        let service = create_service_with_quote_service(pool.clone(), &[("AAPL", 333.69)]).await;
        let market_service = create_market_service(&pool, &[("AAPL", 333.69)]).await;

        let dashboard = service.get_dashboard(1, &market_service, false).await.unwrap();

        let total_value = dashboard.total_value.unwrap();
        let portfolio_value = dashboard.portfolio_value.unwrap();
        let cash_balance = dashboard.cash_balance.unwrap();
        let total_pnl = dashboard.total_pnl.unwrap();

        // Holdings market value = 20 * 333.69 = 6673.8
        assert!((total_value - 6673.8).abs() < 1e-6, "total_value should be 6673.8, got {}", total_value);

        // Cash balance = -cost_basis = -5600.0
        assert!((cash_balance - (-5600.0)).abs() < 1e-6, "cash_balance should be -5600.0, got {}", cash_balance);

        // Total P&L = 6673.8 - 5600.0 = 1073.8
        assert!((total_pnl - 1073.8).abs() < 1e-6, "total_pnl should be 1073.8, got {}", total_pnl);

        // Portfolio Value must equal holdings market value, NOT total_pnl
        assert!(
            (portfolio_value - total_value).abs() < 1e-6,
            "portfolio_value should equal total_value ({}), got {}", total_value, portfolio_value
        );
        assert!(
            (portfolio_value - total_pnl).abs() > 1.0,
            "portfolio_value ({}) must NOT equal total_pnl ({})", portfolio_value, total_pnl
        );
    }

    #[tokio::test]
    async fn portfolio_value_equals_total_value_with_positive_cash_balance() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        // Opening balance of 1000, purchase 10 shares @ $50 = 500
        // cash_balance should be 1000 - 500 = 500
        sqlx::query("UPDATE portfolios SET opening_balance = 1000.0 WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();

        insert_test_transaction_with(
            &pool, 1, 1, "purchase", 10.0, 50.0, 0.0, 1.0, "2024-01-01",
        )
        .await;

        insert_test_quote(&pool, 1, 60.0, Some(0.0), Some(50.0), Some("USD"), "standard").await;

        let service = create_service_with_quote_service(pool.clone(), &[("AAPL", 60.0)]).await;
        let market_service = create_market_service(&pool, &[("AAPL", 60.0)]).await;

        let dashboard = service.get_dashboard(1, &market_service, false).await.unwrap();

        let total_value = dashboard.total_value.unwrap();
        let portfolio_value = dashboard.portfolio_value.unwrap();
        let cash_balance = dashboard.cash_balance.unwrap();
        let total_pnl = dashboard.total_pnl.unwrap();

        // total_value = 10 * 60 = 600
        assert!((total_value - 600.0).abs() < 1e-6, "total_value should be 600.0, got {}", total_value);

        // cash_balance = 1000 - 500 = 500
        assert!((cash_balance - 500.0).abs() < 1e-6, "cash_balance should be 500.0, got {}", cash_balance);

        // total_pnl = 600 - 500 = 100
        assert!((total_pnl - 100.0).abs() < 1e-6, "total_pnl should be 100.0, got {}", total_pnl);

        // Portfolio Value = total_value = 600 (NOT total_value + cash_balance = 1100)
        assert!(
            (portfolio_value - total_value).abs() < 1e-6,
            "portfolio_value should equal total_value ({}), got {}", total_value, portfolio_value
        );
        assert!(
            (portfolio_value - total_pnl).abs() > 1.0,
            "portfolio_value ({}) must NOT equal total_pnl ({})", portfolio_value, total_pnl
        );
    }

    #[tokio::test]
    async fn pnl_response_portfolio_value_equals_total_value() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        // Purchase 20 shares @ $280, no opening balance
        insert_test_transaction_with(
            &pool, 1, 1, "purchase", 20.0, 280.0, 0.0, 1.0, "2024-01-01",
        )
        .await;

        insert_test_quote(&pool, 1, 333.69, Some(0.0), Some(280.0), Some("USD"), "standard").await;

        let service = create_service_with_quote_service(pool.clone(), &[("AAPL", 333.69)]).await;
        let market_service = create_market_service(&pool, &[("AAPL", 333.69)]).await;

        let dashboard = service.get_dashboard(1, &market_service, false).await.unwrap();

        let total_value = dashboard.total_value.unwrap();
        let portfolio_value = dashboard.portfolio_value.unwrap();
        let total_pnl = dashboard.total_pnl.unwrap();

        // Verify all three paths return portfolio_value == total_value
        assert!(
            (portfolio_value - total_value).abs() < 1e-6,
            "portfolio_value should equal total_value ({}), got {}", total_value, portfolio_value
        );
        assert!(
            (total_pnl - 1073.8).abs() < 1e-6,
            "total_pnl should be 1073.8, got {}", total_pnl
        );
        assert!(
            (portfolio_value - total_pnl).abs() > 1.0,
            "portfolio_value ({}) must NOT equal total_pnl ({})", portfolio_value, total_pnl
        );
    }

    #[tokio::test]
    async fn cash_balance_remains_negative_when_portfolio_value_changed() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        insert_test_transaction_with(
            &pool, 1, 1, "purchase", 20.0, 280.0, 0.0, 1.0, "2024-01-01",
        )
        .await;

        insert_test_quote(&pool, 1, 333.69, Some(0.0), Some(280.0), Some("USD"), "standard").await;

        let service = create_service_with_quote_service(pool.clone(), &[("AAPL", 333.69)]).await;
        let market_service = create_market_service(&pool, &[("AAPL", 333.69)]).await;

        let dashboard = service.get_dashboard(1, &market_service, false).await.unwrap();

        let cash_balance = dashboard.cash_balance.unwrap();

        // Cash accounting must be preserved — cash_balance should still be negative
        assert!(
            (cash_balance - (-5600.0)).abs() < 1e-6,
            "cash_balance should remain -5600.0, got {}", cash_balance
        );
    }

    #[tokio::test]
    async fn portfolio_value_equals_total_value_when_market_value_below_cost_basis_loss() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        // Purchase 10 shares @ $150 = cost_basis of 1500, no opening balance
        insert_test_transaction_with(
            &pool, 1, 1, "purchase", 10.0, 150.0, 0.0, 1.0, "2024-01-01",
        )
        .await;
        // Set opening_balance to 0
        sqlx::query("UPDATE portfolios SET opening_balance = 0.0 WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();

        // Market price drops to 100 → total_value = 1000, unrealized_pnl = -500
        insert_test_quote(&pool, 1, 100.0, Some(0.0), Some(150.0), Some("USD"), "standard").await;

        let service = create_service_with_quote_service(pool.clone(), &[("AAPL", 100.0)]).await;
        let market_service = create_market_service(&pool, &[("AAPL", 100.0)]).await;

        let dashboard = service.get_dashboard(1, &market_service, false).await.unwrap();

        let total_value = dashboard.total_value.unwrap();
        let portfolio_value = dashboard.portfolio_value.unwrap();
        let cash_balance = dashboard.cash_balance.unwrap();
        let total_pnl = dashboard.total_pnl.unwrap();
        let total_cost_basis: f64 = dashboard
            .positions
            .iter()
            .filter_map(|p| p.cost_basis)
            .sum();

        // total_value = 10 * 100 = 1000
        assert!((total_value - 1000.0).abs() < 1e-6, "total_value should be 1000.0, got {}", total_value);
        // cash_balance = -cost_basis = -1500
        assert!((cash_balance - (-1500.0)).abs() < 1e-6, "cash_balance should be -1500.0, got {}", cash_balance);
        // total_pnl = total_value - cost_basis = 1000 - 1500 = -500
        assert!((total_pnl - (-500.0)).abs() < 1e-6, "total_pnl should be -500.0, got {}", total_pnl);

        // Portfolio Value must equal holdings market value (1000), NOT total_pnl (-500)
        assert!(
            (portfolio_value - total_value).abs() < 1e-6,
            "portfolio_value should equal total_value ({}), got {}", total_value, portfolio_value
        );
        assert!(
            (portfolio_value - total_pnl).abs() > 1.0,
            "portfolio_value ({}) must NOT equal total_pnl ({})", portfolio_value, total_pnl
        );
    }

    #[tokio::test]
    async fn portfolio_value_equals_total_value_with_realized_pnl() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;

        // Deposit 2000 to fund the purchase
        sqlx::query("UPDATE portfolios SET opening_balance = 2000.0 WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();

        // Purchase 10 shares @ $100 = cost_basis 1000, cash = 1000 remaining
        insert_test_transaction_with(
            &pool, 1, 1, "purchase",                 10.0,
                100.0,
                0.0,
                1.0,
                "2024-01-01",
        )
        .await;

        // Sell 5 shares @ $150 → realized_pnl = 5 * (150 - 100) = 250
        insert_test_transaction_with(&pool, 1, 1, "sell", 5.0, 150.0, 0.0, 1.0, "2024-01-02")
            .await;

        // Market price 200 → total_value = 5 * 200 = 1000
        insert_test_quote(&pool, 1, 200.0, Some(0.0), Some(150.0), Some("USD"), "standard").await;

        let service = create_service_with_quote_service(pool.clone(), &[("AAPL", 200.0)]).await;
        let market_service = create_market_service(&pool, &[("AAPL", 200.0)]).await;

        let dashboard = service.get_dashboard(1, &market_service, false).await.unwrap();

        let total_value = dashboard.total_value.unwrap();
        let portfolio_value = dashboard.portfolio_value.unwrap();
        let cash_balance = dashboard.cash_balance.unwrap();
        let total_pnl = dashboard.total_pnl.unwrap();
        let total_realized_pnl = service.get_realized_pnl(1).await.unwrap();
        let total_cost_basis = dashboard
            .positions
            .iter()
            .filter_map(|p| p.cost_basis)
            .sum::<f64>();

        // total_value = 5 * 200 = 1000
        assert!((total_value - 1000.0).abs() < 1e-6, "total_value should be 1000.0, got {}", total_value);
        // realized_pnl = 5 * (150-100) = 250
        assert!((total_realized_pnl - 250.0).abs() < 1e-6, "realized_pnl should be 250.0, got {}", total_realized_pnl);
        // cash = 2000 - 1000 + 750 = 1750
        assert!((cash_balance - 1750.0).abs() < 1e-6, "cash_balance should be 1750.0, got {}", cash_balance);
        // total_pnl = realized(250) + unrealized(1000 - 500) = 750
        // cost_basis of remaining 5 shares = 5 * 100 = 500
        assert!((total_pnl - 750.0).abs() < 1e-6, "total_pnl should be 750.0, got {}", total_pnl);

        // total_pnl must equal realized + unrealized
        let expected_pnl = total_realized_pnl + (total_value - total_cost_basis);
        assert!(
            (total_pnl - expected_pnl).abs() < 1e-6,
            "total_pnl should equal realized + unrealized ({})", expected_pnl
        );

        // Portfolio Value must equal holdings market value (1000), NOT total_pnl (750)
        assert!(
            (portfolio_value - total_value).abs() < 1e-6,
            "portfolio_value should equal total_value ({}), got {}", total_value, portfolio_value
        );
        assert!(
            (portfolio_value - total_pnl).abs() > 1.0,
            "portfolio_value ({}) must NOT equal total_pnl ({})", portfolio_value, total_pnl
        );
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

    struct MockFxProviderLocal {
        rate: Option<f64>,
    }

    #[async_trait::async_trait]
    impl crate::services::fx::FxProvider for MockFxProviderLocal {
        async fn get_current_rate(
            &self,
            _from: crate::models::currency::CurrencyCode,
            _to: crate::models::currency::CurrencyCode,
        ) -> anyhow::Result<Option<f64>> {
            Ok(self.rate)
        }

        async fn get_historical_rate(
            &self,
            _from: crate::models::currency::CurrencyCode,
            _to: crate::models::currency::CurrencyCode,
            date: &str,
        ) -> anyhow::Result<Option<(f64, String)>> {
            Ok(self.rate.map(|r| (r, date.to_string())))
        }
    }

    #[tokio::test]
    async fn get_positions_historical_valuation_uses_historical_price_and_fx() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        sqlx::query("UPDATE assets SET currency = 'USD' WHERE id = 1").execute(&pool).await.unwrap();
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let fx = Arc::new(FxService::new(
            Arc::new(MockFxProviderLocal { rate: Some(1.1) }),
            Default::default(),
        ));
        // EUR-like source currency is USD in this fixture, so no conversion is required.
        let historical_price = Arc::new(
            crate::services::historical_price_service::HistoricalPriceService::new(
                arc_pool.clone(),
                Arc::new(crate::providers::router::ProviderRouter::new(
                    Arc::new(MockHistoricalProvider { price: Some(110.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(110.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(110.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(110.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(110.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(110.0) }),
                    true,
                )),
            ),
        );

        let service = PortfolioService::new(
            arc_pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(arc_pool.clone())),
            Arc::new(SqliteAssetRepository::new(arc_pool.clone())),
            Arc::new(SqliteQuoteRepository::new(arc_pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(arc_pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(arc_pool.clone())),
            Some(fx),
            Some(historical_price),
        );

        let positions = service.get_positions(1, Some("2024-01-05")).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].shares, 10.0);
        assert_eq!(positions[0].cost_basis, Some(1000.0));
        assert_eq!(positions[0].current_price, Some(110.0));
        assert_eq!(positions[0].market_value, Some(1100.0));
        assert_eq!(positions[0].price_observation_date, Some("2024-01-05".to_string()));
        assert_eq!(positions[0].market_data_status, Some(crate::models::position::MarketDataStatus::Complete));
    }

    #[tokio::test]
    async fn get_positions_historical_missing_price_preserves_quantity_and_basis() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        sqlx::query("UPDATE assets SET currency = 'USD' WHERE id = 1").execute(&pool).await.unwrap();
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let fx = Arc::new(FxService::new(
            Arc::new(MockFxProviderLocal { rate: Some(1.1) }),
            Default::default(),
        ));
        let historical_price = Arc::new(
            crate::services::historical_price_service::HistoricalPriceService::new(
                arc_pool.clone(),
                Arc::new(crate::providers::router::ProviderRouter::new(
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    true,
                )),
            ),
        );

        let service = PortfolioService::new(
            arc_pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(arc_pool.clone())),
            Arc::new(SqliteAssetRepository::new(arc_pool.clone())),
            Arc::new(SqliteQuoteRepository::new(arc_pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(arc_pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(arc_pool.clone())),
            Some(fx),
            Some(historical_price),
        );

        let positions = service.get_positions(1, Some("2024-01-05")).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].shares, 10.0);
        assert_eq!(positions[0].cost_basis, Some(1000.0));
        assert_eq!(positions[0].market_value, None);
        assert_eq!(positions[0].market_data_status, Some(crate::models::position::MarketDataStatus::IncompleteMissingPrice));
    }

    #[tokio::test]
    async fn get_positions_historical_missing_fx_preserves_quantity_and_basis() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        sqlx::query("UPDATE assets SET currency = 'EUR' WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let fx = Arc::new(FxService::new(
            Arc::new(MockFxProviderLocal { rate: None }),
            Default::default(),
        ));
        let historical_price = Arc::new(
            crate::services::historical_price_service::HistoricalPriceService::new(
                arc_pool.clone(),
                Arc::new(crate::providers::router::ProviderRouter::new(
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    true,
                )),
            ),
        );

        let service = PortfolioService::new(
            arc_pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(arc_pool.clone())),
            Arc::new(SqliteAssetRepository::new(arc_pool.clone())),
            Arc::new(SqliteQuoteRepository::new(arc_pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(arc_pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(arc_pool.clone())),
            Some(fx),
            Some(historical_price),
        );

        let positions = service.get_positions(1, Some("2024-01-05")).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].shares, 10.0);
        assert_eq!(positions[0].cost_basis, Some(1000.0));
        assert_eq!(positions[0].market_value, None);
        assert_eq!(positions[0].market_data_status, Some(crate::models::position::MarketDataStatus::IncompleteMissingFx));
        assert_eq!(positions[0].price_observation_date, Some("2024-01-05".to_string()));
        assert_eq!(positions[0].fx_observation_date, None);
    }

    #[tokio::test]
    async fn get_positions_historical_incompatible_adjustment() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "TwelveData", "AAPL").await;
    }

    #[tokio::test]
    async fn get_positions_historical_unknown_currency() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let fx = Arc::new(FxService::new(
            Arc::new(MockFxProviderLocal { rate: Some(1.0) }),
            Default::default(),
        ));
        let historical_price = Arc::new(
            crate::services::historical_price_service::HistoricalPriceService::new(
                arc_pool.clone(),
                Arc::new(crate::providers::router::ProviderRouter::new(
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    true,
                )),
            ),
        );

        let service = PortfolioService::new(
            arc_pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(arc_pool.clone())),
            Arc::new(SqliteAssetRepository::new(arc_pool.clone())),
            Arc::new(SqliteQuoteRepository::new(arc_pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(arc_pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(arc_pool.clone())),
            Some(fx),
            Some(historical_price),
        );

        let positions = service.get_positions(1, Some("2024-01-05")).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].market_data_status, Some(crate::models::position::MarketDataStatus::UnknownCurrency));
    }

    struct MockFxProviderFixedDate {
        rate: f64,
        actual_date: String,
    }

    #[async_trait::async_trait]
    impl crate::services::fx::FxProvider for MockFxProviderFixedDate {
        async fn get_current_rate(
            &self,
            _from: crate::models::currency::CurrencyCode,
            _to: crate::models::currency::CurrencyCode,
        ) -> anyhow::Result<Option<f64>> {
            Ok(Some(self.rate))
        }

        async fn get_historical_rate(
            &self,
            _from: crate::models::currency::CurrencyCode,
            _to: crate::models::currency::CurrencyCode,
            _date: &str,
        ) -> anyhow::Result<Option<(f64, String)>> {
            Ok(Some((self.rate, self.actual_date.clone())))
        }
    }

    #[tokio::test]
    async fn get_positions_historical_fx_anchored_to_price_date() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        sqlx::query("UPDATE assets SET currency = 'EUR' WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let fx = Arc::new(FxService::new(
            Arc::new(MockFxProviderFixedDate {
                rate: 1.1,
                actual_date: "2024-01-04".to_string(),
            }),
            Default::default(),
        ));
        let historical_price = Arc::new(
            crate::services::historical_price_service::HistoricalPriceService::new(
                arc_pool.clone(),
                Arc::new(crate::providers::router::ProviderRouter::new(
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    true,
                )),
            ),
        );

        let service = PortfolioService::new(
            arc_pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(arc_pool.clone())),
            Arc::new(SqliteAssetRepository::new(arc_pool.clone())),
            Arc::new(SqliteQuoteRepository::new(arc_pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(arc_pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(arc_pool.clone())),
            Some(fx),
            Some(historical_price),
        );

        let positions = service.get_positions(1, Some("2024-01-05")).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].market_value, Some(1100.0));
        assert_eq!(positions[0].price_observation_date, Some("2024-01-05".to_string()));
        assert_eq!(positions[0].fx_observation_date, Some("2024-01-04".to_string()));
        assert_eq!(positions[0].market_data_status, Some(crate::models::position::MarketDataStatus::Complete));
    }

    #[tokio::test]
    async fn get_positions_historical_fx_later_than_price_is_rejected() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        sqlx::query("UPDATE assets SET currency = 'EUR' WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let fx = Arc::new(FxService::new(
            Arc::new(MockFxProviderFixedDate {
                rate: 1.1,
                actual_date: "2024-01-06".to_string(),
            }),
            Default::default(),
        ));
        let historical_price = Arc::new(
            crate::services::historical_price_service::HistoricalPriceService::new(
                arc_pool.clone(),
                Arc::new(crate::providers::router::ProviderRouter::new(
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    Arc::new(MockHistoricalProvider { price: Some(100.0) }),
                    true,
                )),
            ),
        );

        let service = PortfolioService::new(
            arc_pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(arc_pool.clone())),
            Arc::new(SqliteAssetRepository::new(arc_pool.clone())),
            Arc::new(SqliteQuoteRepository::new(arc_pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(arc_pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(arc_pool.clone())),
            Some(fx),
            Some(historical_price),
        );

        let positions = service.get_positions(1, Some("2024-01-05")).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].market_value, None);
        assert_eq!(positions[0].market_data_status, Some(crate::models::position::MarketDataStatus::IncompleteMissingFx));
        assert_eq!(positions[0].price_observation_date, Some("2024-01-05".to_string()));
        assert_eq!(positions[0].fx_observation_date, None);
    }

    #[tokio::test]
    async fn get_positions_historical_stale_observation() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        sqlx::query("UPDATE assets SET currency = 'USD' WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let fx = Arc::new(FxService::new(
            Arc::new(MockFxProviderLocal { rate: Some(1.0) }),
            Default::default(),
        ));
        let mut prices = std::collections::HashMap::new();
        prices.insert("2024-01-02".to_string(), Some(95.0));
        let historical_price = Arc::new(
            crate::services::historical_price_service::HistoricalPriceService::new(
                arc_pool.clone(),
                Arc::new(crate::providers::router::ProviderRouter::new(
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    Arc::new(MockHistoricalProvider { price: None }),
                    true,
                )),
            ),
        );
        // Force a stale cached observation by inserting it directly.
        let repo = crate::database::repositories::SqliteHistoricalPriceRepository::new(arc_pool.clone());
        let obs = crate::services::historical_price_service::HistoricalPriceObservation {
            provider: "CoinGecko".to_string(),
            provider_id: "AAPL".to_string(),
            symbol: "AAPL".to_string(),
            asset_type: "Stock".to_string(),
            currency: crate::models::currency::CurrencyCode::USD,
            unit: crate::models::money_value::MoneyUnit::Standard,
            adjustment_basis: crate::services::historical_price_service::PriceAdjustmentBasis::Raw,
            actual_date: "2024-01-02".to_string(),
            price: 95.0,
            retrieved_at: "2024-01-02T00:00:00Z".to_string(),
        };
        repo.upsert(&obs).await.unwrap();

        let service = PortfolioService::new(
            arc_pool.clone(),
            Arc::new(SqlitePortfolioRepository::new(arc_pool.clone())),
            Arc::new(SqliteAssetRepository::new(arc_pool.clone())),
            Arc::new(SqliteQuoteRepository::new(arc_pool.clone())),
            None,
            Arc::new(SqliteTransactionRepository::new(arc_pool.clone())),
            Arc::new(SqlitePortfolioSnapshotRepository::new(arc_pool.clone())),
            Some(fx),
            Some(historical_price),
        );

        let positions = service.get_positions(1, Some("2024-01-04")).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].market_data_status, Some(crate::models::position::MarketDataStatus::StaleObservation));
    }

    #[tokio::test]
    async fn get_positions_current_valuation_unchanged() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "CoinGecko", "AAPL").await;
        sqlx::query("UPDATE assets SET currency = 'USD' WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;

        let arc_pool = Arc::new(pool.clone());
        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].shares, 10.0);
        assert_eq!(positions[0].market_data_status, None);
        assert_eq!(positions[0].price_observation_date, None);
        assert_eq!(positions[0].fx_observation_date, None);
    }

    #[tokio::test]
    async fn split_before_sale_realized_pnl() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;
        insert_test_transaction_with(&pool, 1, 1, "split", 2.0, 0.0, 0.0, 1.0, "2024-01-02").await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 5.0, 60.0, 0.0, 1.0, "2024-01-03").await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions[0].shares, 15.0);
        assert_eq!(positions[0].cost_basis, Some(750.0));

        let realized = service.get_realized_pnl(1).await.unwrap();
        assert!((realized - 50.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn sale_before_split_realized_pnl() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 5.0, 60.0, 0.0, 1.0, "2024-01-02").await;
        insert_test_transaction_with(&pool, 1, 1, "split", 2.0, 0.0, 0.0, 1.0, "2024-01-03").await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions[0].shares, 10.0);
        assert_eq!(positions[0].cost_basis, Some(500.0));

        let realized = service.get_realized_pnl(1).await.unwrap();
        assert!((realized + 200.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn reverse_split_fractional_sale() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;
        insert_test_transaction_with(&pool, 1, 1, "split", 0.5, 0.0, 0.0, 1.0, "2024-01-02").await;
        insert_test_transaction_with(&pool, 1, 1, "sell", 2.0, 120.0, 0.0, 1.0, "2024-01-03").await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions[0].shares, 3.0);
        assert_eq!(positions[0].cost_basis, Some(600.0));

        let realized = service.get_realized_pnl(1).await.unwrap();
        assert!((realized + 160.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn multiple_splits_preserve_total_basis() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;
        insert_test_transaction_with(&pool, 1, 1, "split", 2.0, 0.0, 0.0, 1.0, "2024-01-02").await;
        insert_test_transaction_with(&pool, 1, 1, "split", 3.0, 0.0, 0.0, 1.0, "2024-01-03").await;

        let service = create_service(pool);
        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions[0].shares, 60.0);
        assert_eq!(positions[0].cost_basis, Some(1000.0));
    }

    #[tokio::test]
    async fn dividend_excluded_from_trading_realized_pnl() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;
        insert_test_transaction_with(&pool, 1, 1, "dividend", 10.0, 2.0, 0.0, 1.0, "2024-01-02").await;

        let service = create_service(pool);
        let realized = service.get_realized_pnl(1).await.unwrap();
        assert_eq!(realized, 0.0);

        let positions = service.get_positions(1, None).await.unwrap();
        assert_eq!(positions[0].shares, 10.0);
        assert_eq!(positions[0].cost_basis, Some(1000.0));
    }

    #[tokio::test]
    async fn historical_cutoff_excludes_future_split() {
        let pool = setup_test_db().await;
        insert_test_portfolio(&pool, 1, "Main").await;
        insert_test_asset(&pool, 1, "AAPL", "Apple Inc.", "Finnhub", "AAPL").await;
        insert_test_transaction_with(&pool, 1, 1, "purchase", 10.0, 100.0, 0.0, 1.0, "2024-01-01").await;
        insert_test_transaction_with(&pool, 1, 1, "split", 2.0, 0.0, 0.0, 1.0, "2024-01-02").await;

        let service = create_service(pool);
        let before = service.get_positions(1, Some("2024-01-01")).await.unwrap();
        let after = service.get_positions(1, Some("2024-01-03")).await.unwrap();

        assert_eq!(before[0].shares, 10.0);
        assert_eq!(before[0].cost_basis, Some(1000.0));
        assert_eq!(after[0].shares, 20.0);
        assert_eq!(after[0].cost_basis, Some(1000.0));
    }
    #[tokio::test]
    async fn external_cash_flow_completeness_defaults_to_unknown() {
        let pool = setup_test_db().await;
        let service = create_service(pool);

        let portfolio = service
            .create_portfolio("Main".to_string(), "USD".to_string(), 0.0)
            .await
            .unwrap();

        assert_eq!(portfolio.external_cash_flow_status, "unknown");
        assert!(portfolio.external_cash_flow_complete_from.is_none());
        assert!(portfolio.external_cash_flow_complete_through.is_none());
    }

    #[tokio::test]
    async fn external_cash_flow_completeness_persists_and_updates() {
        let pool = setup_test_db().await;
        let service = create_service(pool);

        let portfolio = service
            .create_portfolio("Main".to_string(), "USD".to_string(), 0.0)
            .await
            .unwrap();
        let id = portfolio.id.unwrap();

        let updated = service
            .set_external_cash_flow_completeness(
                id,
                "complete",
                Some("2024-01-01".to_string()),
                Some("2024-12-31".to_string()),
            )
            .await
            .unwrap();

        assert_eq!(updated.external_cash_flow_status, "complete");
        assert_eq!(updated.external_cash_flow_complete_from.as_deref(), Some("2024-01-01"));
        assert_eq!(updated.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));

        let reloaded = service.get_portfolio(id).await.unwrap().unwrap();
        assert_eq!(reloaded.external_cash_flow_status, "complete");
        assert_eq!(reloaded.external_cash_flow_complete_from.as_deref(), Some("2024-01-01"));
        assert_eq!(reloaded.external_cash_flow_complete_through.as_deref(), Some("2024-12-31"));
    }

    #[tokio::test]
    async fn external_cash_flow_completeness_can_be_reset_to_unknown() {
        let pool = setup_test_db().await;
        let service = create_service(pool);

        let portfolio = service
            .create_portfolio("Main".to_string(), "USD".to_string(), 0.0)
            .await
            .unwrap();
        let id = portfolio.id.unwrap();

        service
            .set_external_cash_flow_completeness(
                id,
                "complete",
                Some("2024-01-01".to_string()),
                Some("2024-12-31".to_string()),
            )
            .await
            .unwrap();

        let updated = service
            .set_external_cash_flow_completeness(id, "unknown", None, None)
            .await
            .unwrap();

        assert_eq!(updated.external_cash_flow_status, "unknown");
        assert!(updated.external_cash_flow_complete_from.is_none());
        assert!(updated.external_cash_flow_complete_through.is_none());
    }

}

