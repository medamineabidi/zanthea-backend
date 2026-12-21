use crate::config::MarketConfig;
use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
use crate::database::repositories::portfolio_repo::{
    PortfolioRepository, SqlitePortfolioRepository,
};
use crate::models::asset_identity::AssetIdentity;
use crate::providers::ProviderRouter;
use crate::services::historical_cache::HistoricalPriceCache;
use crate::services::historical_resolver::HistoricalPriceResolver;
use crate::services::price_snapshot::{
    PriceSnapshotCache, RefreshStatus, is_exactly_one_day_before, today_and_yesterday,
};
use crate::services::provider_manager::ProviderManager;
use crate::services::quote_service::QuoteService;
use serde::Serialize;
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::Mutex as AsyncMutex;

const QUOTE_TTL_SECS: i64 = 60;

/// A single portfolio position used for P&L: an asset ticker plus the held
/// quantity.
#[derive(Debug, Clone)]
pub struct Position {
    pub ticker: String,
    pub quantity: f64,
}

/// Daily P&L result for the whole portfolio.
#[derive(Debug, Clone, Serialize)]
pub struct DailyPnl {
    pub daily_pnl: f64,
    pub daily_pnl_percent: f64,
    pub today_value: f64,
    pub yesterday_value: f64,
}

/// Result of a cooldown-gated manual refresh.
#[derive(Debug, Clone)]
pub struct ManualRefreshResult {
    /// True when the snapshot was actually refreshed.
    pub refreshed: bool,
    /// True when the request was rejected because the cooldown had not elapsed.
    pub cooldown: bool,
    /// Seconds remaining in the cooldown (0 when `refreshed` is true).
    pub cooldown_remaining_secs: u64,
    /// Updated snapshot status after the call.
    pub status: RefreshStatus,
}

#[derive(Clone)]
pub struct MarketService {
    provider_manager: ProviderManager,
    /// Resolves historical closing prices across providers, trying
    /// them in order and tolerating partial failures. Only used to fill a
    /// missing "yesterday" when the user skipped one or more days.
    pub historical: HistoricalPriceResolver,
    /// Two-day rolling price snapshot (today + yesterday) used for daily P&L.
    pub snapshot: PriceSnapshotCache,
    quote_service: QuoteService,
    asset_repo: Arc<SqliteAssetRepository>,
    portfolio_repo: Arc<SqlitePortfolioRepository>,
    refresh_lock: Arc<AsyncMutex<()>>,
}

impl MarketService {
    pub async fn new(
        _config: &MarketConfig,
        provider_manager: ProviderManager,
        quote_service: QuoteService,
        asset_repo: Arc<SqliteAssetRepository>,
        portfolio_repo: Arc<SqlitePortfolioRepository>,
    ) -> anyhow::Result<Self> {
        let historical = HistoricalPriceResolver::new(provider_manager.historical_chain())
            .with_cache(HistoricalPriceCache::load());

        Ok(Self {
            provider_manager,
            historical,
            snapshot: PriceSnapshotCache::load(),
            quote_service,
            asset_repo,
            portfolio_repo,
            refresh_lock: Arc::new(AsyncMutex::new(())),
        })
    }

    /// Fetch current (today) prices for the given tickers. Returns a map of
    /// ticker -> current price, omitting any asset that failed to resolve.
    async fn fetch_current_prices(
        &self,
        tickers: &[String],
    ) -> anyhow::Result<HashMap<String, f64>> {
        let mut map = HashMap::new();
        for ticker in tickers {
            let identity = match self.asset_repo.find_by_symbol_any(ticker).await {
                Ok(Some(a))
                    if !crate::services::asset_type_norm::is_crypto_asset_type(&a.asset_type) =>
                {
                    AssetIdentity::new(ticker, &a.provider, &a.provider_id, &a.asset_type)
                }
                Ok(Some(a)) => {
                    // Crypto: preserve the canonical provider identity from DB
                    // so the quote-cache key (ticker|provider|provider_id|asset_type)
                    // can be matched. The asset_type is the only field that was
                    // previously used; provider/provider_id were discarded.
                    AssetIdentity::new(ticker, &a.provider, &a.provider_id, &a.asset_type)
                }
                _ => AssetIdentity::new(ticker, "", "", ""),
            };
            if let Some(quote) = self.quote_service.get_quote(&identity).await? {
                map.insert(quote.symbol, quote.current_price);
            }
        }
        Ok(map)
    }

    /// Ensure the two-day rolling snapshot is up to date for the current UTC
    /// day and the portfolio's tickers. Call on startup and whenever the
    /// portfolio changes. Implements the three startup cases:
    ///
    /// * A) No snapshot: fetch today's prices AND yesterday's closes.
    /// * B) Next day (exactly one day elapsed): roll yesterday = old today
    ///      (no historical call); fetch only fresh today prices.
    /// * C) Skipped days: fetch today's prices AND only yesterday's close via
    ///      the historical resolver (one historical call per asset).
    ///
    /// Normal daily users therefore make zero historical API calls; users who
    /// skip days make exactly one (for yesterday only). The historical
    /// resolver's throttle/retry logic is preserved for that single call.
    pub async fn refresh_prices(&self, tickers: &[String]) -> anyhow::Result<()> {
        let _guard = self.refresh_lock.lock().await;
        let (today, yesterday) = today_and_yesterday();
        self.refresh_prices_inner(tickers, &today, &yesterday).await
    }

    /// Core refresh logic with explicit `today`/`yesterday` so behaviour is
    /// deterministic and testable without depending on the wall clock.
    async fn refresh_prices_inner(
        &self,
        tickers: &[String],
        today: &str,
        yesterday: &str,
    ) -> anyhow::Result<()> {
        // Case B/C shortcut: snapshot already current for today -> nothing to do.
        if self.snapshot.is_current(today).await {
            eprintln!(
                "[snapshot] already current for {} ({} assets); no refresh needed",
                today,
                self.snapshot.snapshot().await.assets.len()
            );
            self.snapshot.touch_refresh().await?;
            return Ok(());
        }

        let existing_today = self.snapshot.today_date().await;

        // Fetch today's current prices (always needed on a roll/refresh).
        let today_prices = self.fetch_current_prices(tickers).await?;

        if existing_today.is_empty() {
            // Case A: first launch. Need yesterday's closes too.
            eprintln!(
                "[snapshot] first launch: fetching today + yesterday({}) prices",
                yesterday
            );
            let yesterday_prices = self.fetch_historical_closes(tickers, yesterday).await;
            self.snapshot
                .set_both_days(today, yesterday, &today_prices, &yesterday_prices)
                .await?;
            self.snapshot.touch_refresh().await?;
            return Ok(());
        }

        if is_exactly_one_day_before(&existing_today, today) {
            // Case B: exactly one day elapsed. Reuse old today as yesterday.
            eprintln!(
                "[snapshot] next-day rollover {} -> {}: reusing previous today as yesterday (no historical call)",
                existing_today, today
            );
            self.snapshot
                .rollover_one_day(today, yesterday, &today_prices)
                .await?;
            self.snapshot.touch_refresh().await?;
            return Ok(());
        }

        // Case C: skipped days. Discard old history; fetch only yesterday's
        // close (current UTC "yesterday") for the new pair of dates.
        eprintln!(
            "[snapshot] skipped days {} -> {}: fetching today + yesterday({}) only",
            existing_today, today, yesterday
        );
        let yesterday_prices = self.fetch_historical_closes(tickers, yesterday).await;
        self.snapshot
            .replace_both_days(today, yesterday, &today_prices, &yesterday_prices)
            .await?;
        self.snapshot.touch_refresh().await?;
        Ok(())
    }

    /// Status of the snapshot's freshness and manual-refresh eligibility.
    /// Cheap read used by the frontend to drive the "last updated" label,
    /// refresh status, and cooldown countdown.
    pub async fn refresh_status(&self) -> RefreshStatus {
        let (today, _yesterday) = today_and_yesterday();
        self.snapshot.refresh_status(&today).await
    }

    /// Manual refresh with the 15-minute cooldown enforced server-side.
    ///
    /// The authoritative global cooldown is the canonical portfolio's
    /// `last_refreshed_at` timestamp. Any explicit user-triggered market
    /// refresh must respect the same 15-minute window regardless of which
    /// backend endpoint handles it. When allowed, this performs a full
    /// structural refresh (the startup A/B/C cases) so a day change or
    /// skipped days is handled correctly, then stamps both the snapshot
    /// `last_refresh` and the portfolio `last_refreshed_at`.
    pub async fn manual_refresh(&self, tickers: &[String]) -> anyhow::Result<ManualRefreshResult> {
        const MANUAL_REFRESH_COOLDOWN_SECS: u64 = 900;

        let canonical = match self.portfolio_repo.list().await {
            Ok(portfolios) => portfolios.into_iter().next(),
            Err(_) => None,
        };
        if let Some(ref portfolio) = canonical {
            let now = chrono::Utc::now();
            let portfolio_cooldown = match portfolio.last_refreshed_at {
                Some(ref ts) => {
                    let last = match chrono::DateTime::parse_from_rfc3339(ts) {
                        Ok(dt) => dt.with_timezone(&chrono::Utc),
                        Err(_) => now,
                    };
                    let elapsed = now.signed_duration_since(last).num_seconds().max(0) as u64;
                    MANUAL_REFRESH_COOLDOWN_SECS.saturating_sub(elapsed)
                }
                None => 0,
            };
            if portfolio_cooldown > 0 {
                let status = self.refresh_status().await;
                return Ok(ManualRefreshResult {
                    refreshed: false,
                    cooldown: true,
                    cooldown_remaining_secs: portfolio_cooldown,
                    status,
                });
            }
        }

        let status = self.refresh_status().await;
        if !status.can_refresh {
            return Ok(ManualRefreshResult {
                refreshed: false,
                cooldown: true,
                cooldown_remaining_secs: status.cooldown_remaining_secs,
                status,
            });
        }

        self.refresh_prices(tickers).await?;

        if let Some(portfolio) = canonical {
            if let Some(id) = portfolio.id {
                let timestamp = chrono::Utc::now().to_rfc3339();
                self.portfolio_repo
                    .update_last_refreshed_at(id, &timestamp)
                    .await?;
            }
        }

        Ok(ManualRefreshResult {
            refreshed: true,
            cooldown: false,
            cooldown_remaining_secs: 0,
            status: self.refresh_status().await,
        })
    }

    /// Lightweight background refresh: update *only* today's current prices
    /// without touching the historical "yesterday" and without any historical
    /// API calls. Used by the periodic auto-refresh while the dashboard is
    /// open. It only runs when the snapshot is for the current UTC day
    /// (i.e. a structural rollover/refresh already happened), so it never
    /// silently substitutes today's price for a missing yesterday close.
    pub async fn refresh_current_prices(&self, tickers: &[String]) -> anyhow::Result<bool> {
        let (today, yesterday) = today_and_yesterday();
        if !self.snapshot.is_current(&today).await {
            // Structural change needed (new day / skipped days) — the caller
            // must trigger a full refresh, not a price-only update.
            return Ok(false);
        }
        if tickers.is_empty() {
            return Ok(false);
        }
        let today_prices = self.fetch_current_prices(tickers).await?;
        self.snapshot
            .set_today_prices(&today, &yesterday, &today_prices)
            .await?;
        self.snapshot.touch_refresh().await?;
        Ok(true)
    }

    /// Resolve yesterday's closing price for each ticker via the historical
    /// resolver. Only real provider results are returned; assets that cannot
    /// be resolved are simply absent (no fake price). This is the single
    /// historical call permitted per asset on skipped days.
    async fn fetch_historical_closes(
        &self,
        tickers: &[String],
        date: &str,
    ) -> HashMap<String, f64> {
        let requests: Vec<(String, String)> = tickers
            .iter()
            .map(|t| (t.clone(), date.to_string()))
            .collect();

        let resolution = self.historical.resolve_many(&requests).await;
        // `resolution.ok` already holds only successfully-resolved closes.
        resolution.ok
    }

    /// Compute daily P&L for the portfolio from the two-day snapshot.
    ///
    /// today_value     = Σ qty * today_price
    /// yesterday_value = Σ qty * yesterday_price
    /// daily_pnl       = today_value - yesterday_value
    /// daily_pnl_pct   = (daily_pnl / yesterday_value) * 100
    ///
    /// For any position whose today price is missing from the snapshot, the
    /// live price is fetched and stored. A missing yesterday price means the
    /// snapshot is stale/incomplete; in that case we cannot compute a reliable
    /// P&L and return `None` (caller should trigger `refresh_prices` / a
    /// historical fetch). No current price is ever substituted for yesterday's
    /// close.
    pub async fn daily_pnl(&self, positions: &[Position]) -> anyhow::Result<Option<DailyPnl>> {
        // Ensure every position has a current price in the snapshot.
        let mut missing_today: Vec<String> = Vec::new();
        for p in positions {
            if self.snapshot.today_price(&p.ticker).await.is_none() {
                missing_today.push(p.ticker.clone());
            }
        }
        if !missing_today.is_empty() {
            let fresh = self.fetch_current_prices(&missing_today).await?;
            let today = self.snapshot.today_date().await;
            let yesterday = self.snapshot.yesterday_date().await;
            // Merge into today; yesterday prices for brand-new assets stay 0.0
            // until a rollover/skip-day refresh populates them.
            let mut merged = HashMap::new();
            for p in positions {
                if let Some(price) = self.snapshot.today_price(&p.ticker).await {
                    merged.insert(p.ticker.clone(), price);
                }
            }
            for (t, price) in &fresh {
                merged.insert(t.clone(), *price);
            }
            if !today.is_empty() && !yesterday.is_empty() {
                self.snapshot
                    .set_today_prices(&today, &yesterday, &merged)
                    .await?;
            }
        }

        let mut today_value = 0.0_f64;
        let mut yesterday_value = 0.0_f64;

        for p in positions {
            let today_price = match self.snapshot.today_price(&p.ticker).await {
                Some(v) if v > 0.0 => v,
                _ => continue,
            };
            let yesterday_price = match self.snapshot.yesterday_price(&p.ticker).await {
                Some(v) if v > 0.0 => v,
                _ => {
                    // Cannot compute a reliable delta without yesterday's close.
                    eprintln!(
                        "[snapshot] daily_pnl skipped: no yesterday price for {}",
                        p.ticker
                    );
                    return Ok(None);
                }
            };
            today_value += p.quantity * today_price;
            yesterday_value += p.quantity * yesterday_price;
        }

        if yesterday_value == 0.0 {
            return Ok(None);
        }

        let daily_pnl = today_value - yesterday_value;
        let daily_pnl_percent = (daily_pnl / yesterday_value) * 100.0;

        Ok(Some(DailyPnl {
            daily_pnl,
            daily_pnl_percent,
            today_value,
            yesterday_value,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::MarketDataProvider;
    use crate::services::historical_resolver::HistoricalPriceResolver;
    use crate::services::price_snapshot::PriceSnapshotCache;
    use async_trait::async_trait;
    use sqlx;
    use sqlx::SqlitePool;
    use std::collections::HashMap;
    use std::sync::Arc;

    /// Mock provider: returns fixed current prices and fixed historical
    /// closes keyed by (ticker, date). Counts historical calls so we can
    /// assert the API-usage rules (zero normal calls; one per asset on skip).
    struct MockProvider {
        current: HashMap<String, f64>,
        /// date -> ticker -> close
        historical: HashMap<String, HashMap<String, f64>>,
        historical_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl MarketDataProvider for MockProvider {
        fn as_any(&self) -> &dyn Any {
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
                        previous_close: None,
                        market_cap: None,
                        volume_24h: None,
                        change_percent_24h: None,
                        retrieved_at: chrono::Utc::now(),
                        currency: None,
                        unit: crate::models::money_value::MoneyUnit::Standard,
                        volume_currency: None,
                        market_cap_currency: None,
                    
                        provider: String::new(),
                        provider_id: String::new(),});
                }
            }
            Ok(quotes)
        }

        async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
            self.historical_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self
                .historical
                .get(date)
                .and_then(|m| m.get(ticker))
                .copied())
        }
    }

    /// Mock provider that also counts fetch_quotes invocations (for cache-hit tests).
    struct CallCountingProvider {
        current: HashMap<String, f64>,
        historical: HashMap<String, HashMap<String, f64>>,
        historical_calls: Arc<std::sync::atomic::AtomicUsize>,
        fetch_quotes_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl MarketDataProvider for CallCountingProvider {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn fetch_quotes(
            &self,
            tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            self.fetch_quotes_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut quotes = Vec::new();
            for t in tickers {
                if let Some(p) = self.current.get(t) {
                    quotes.push(crate::models::MarketQuote {
                        ticker: t.clone(),
                        current_price: *p,
                        previous_close: None,
                        market_cap: None,
                        volume_24h: None,
                        change_percent_24h: None,
                        retrieved_at: chrono::Utc::now(),
                        currency: None,
                        unit: crate::models::money_value::MoneyUnit::Standard,
                        volume_currency: None,
                        market_cap_currency: None,
                        provider: String::new(),
                        provider_id: String::new(),
                    });
                }
            }
            Ok(quotes)
        }

        async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
            self.historical_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self
                .historical
                .get(date)
                .and_then(|m| m.get(ticker))
                .copied())
        }
    }

    async fn service_with(
        current: &[(&str, f64)],
        historical: &[(&str, &[(&str, f64)])],
        calls: Arc<std::sync::atomic::AtomicUsize>,
    ) -> MarketService {
        let current_map: HashMap<String, f64> =
            current.iter().map(|(k, v)| (k.to_string(), *v)).collect();
        let mut hist_map: HashMap<String, HashMap<String, f64>> = HashMap::new();
        for (date, pairs) in historical {
            let inner: HashMap<String, f64> =
                pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect();
            hist_map.insert(date.to_string(), inner);
        }
        let provider = Arc::new(MockProvider {
            current: current_map,
            historical: hist_map,
            historical_calls: calls,
        }) as Arc<dyn MarketDataProvider + Send + Sync>;

        let router = ProviderRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            true,
        );
        let cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(
            sqlx::SqlitePool::connect(":memory:").await.unwrap(),
        )));
        let provider_manager = ProviderManager::new(router, cache);

        let quote_service = QuoteService::new_for_test(
            None,
            crate::cache::MarketCache::new(),
            Arc::new(crate::cache::MarketDbCache::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
            Some(provider.clone()),
            provider_manager.clone(),
        );

        MarketService {
            provider_manager,
            historical: HistoricalPriceResolver::new(vec![("Mock".to_string(), provider.clone())]),
            snapshot: PriceSnapshotCache::in_memory(),
            quote_service,
            asset_repo: Arc::new(SqliteAssetRepository::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
            portfolio_repo: Arc::new(SqlitePortfolioRepository::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
            refresh_lock: Arc::new(AsyncMutex::new(())),
        }
    }

    fn positions(pairs: &[(&str, f64)]) -> Vec<Position> {
        pairs
            .iter()
            .map(|(t, q)| Position {
                ticker: t.to_string(),
                quantity: *q,
            })
            .collect()
    }

    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn first_launch_creates_two_day_snapshot() {
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(
            &[("BTC", 65000.0), ("ETH", 3450.0)],
            &[("2026-07-15", &[("BTC", 64964.0), ("ETH", 3440.0)])],
            calls.clone(),
        )
        .await;

        svc.refresh_prices_inner(
            &["BTC".to_string(), "ETH".to_string()],
            "2026-07-16",
            "2026-07-15",
        )
        .await
        .unwrap();

        let snap = svc.snapshot.snapshot().await;
        assert_eq!(snap.today_date, "2026-07-16");
        assert_eq!(snap.yesterday_date, "2026-07-15");
        assert_eq!(snap.assets.len(), 2);
        assert_eq!(snap.assets["BTC"].today_price, 65000.0);
        assert_eq!(snap.assets["BTC"].yesterday_price, 64964.0);
        // First launch: one historical call per asset (2).
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn next_day_rollover_makes_no_historical_call() {
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(
            &[("BTC", 65000.0)],
            &[("2026-07-15", &[("BTC", 64964.0)])],
            calls.clone(),
        )
        .await;

        // Seed a prior-day snapshot: today=July 15.
        svc.snapshot
            .set_both_days(
                "2026-07-15",
                "2026-07-14",
                &mapt(&[("BTC", 64964.0)]),
                &mapt(&[("BTC", 64000.0)]),
            )
            .await
            .unwrap();

        // Open app next day (July 16): exactly one day later.
        svc.refresh_prices_inner(&["BTC".to_string()], "2026-07-16", "2026-07-15")
            .await
            .unwrap();

        let snap = svc.snapshot.snapshot().await;
        assert_eq!(snap.today_date, "2026-07-16");
        assert_eq!(snap.yesterday_date, "2026-07-15");
        let btc = &snap.assets["BTC"];
        assert_eq!(btc.today_price, 65000.0);
        // Old today (64964) reused as yesterday, NOT the old 64000.
        assert_eq!(btc.yesterday_price, 64964.0);
        // Crucially: zero historical API calls.
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn skipped_days_fetches_yesterday_only() {
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(
            &[("BTC", 65000.0)],
            &[("2026-07-15", &[("BTC", 64964.0)])],
            calls.clone(),
        )
        .await;

        // Last opened July 10.
        svc.snapshot
            .set_both_days(
                "2026-07-10",
                "2026-07-09",
                &mapt(&[("BTC", 60000.0)]),
                &mapt(&[("BTC", 59000.0)]),
            )
            .await
            .unwrap();

        // Reopen July 16 (skipped days): must fetch ONLY July 15.
        svc.refresh_prices_inner(&["BTC".to_string()], "2026-07-16", "2026-07-15")
            .await
            .unwrap();

        let snap = svc.snapshot.snapshot().await;
        assert_eq!(snap.today_date, "2026-07-16");
        assert_eq!(snap.yesterday_date, "2026-07-15");
        assert_eq!(snap.assets["BTC"].today_price, 65000.0);
        assert_eq!(snap.assets["BTC"].yesterday_price, 64964.0);
        // Exactly one historical call per asset, and only for the new
        // "yesterday" date (July 15) — intermediate days ignored.
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn daily_pnl_percentage_calculation() {
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(&[("BTC", 65000.0), ("ETH", 3450.0)], &[], calls.clone()).await;

        svc.snapshot
            .set_both_days(
                "2026-07-16",
                "2026-07-15",
                &mapt(&[("BTC", 65000.0), ("ETH", 3450.0)]),
                &mapt(&[("BTC", 64964.0), ("ETH", 3440.0)]),
            )
            .await
            .unwrap();

        // 2 BTC @ 65,000 = 130,000 ; 10 ETH @ 3,450 = 34,500 -> today = 164,500
        // yesterday = 2*64964 + 10*3440 = 129,928 + 34,400 = 164,328
        let pnl = svc
            .daily_pnl(&positions(&[("BTC", 2.0), ("ETH", 10.0)]))
            .await
            .unwrap()
            .expect("pnl should be computable");

        assert!((pnl.today_value - 164500.0).abs() < 1e-6);
        assert!((pnl.yesterday_value - 164328.0).abs() < 1e-6);
        let expected_pnl = 164500.0 - 164328.0;
        let expected_pct = expected_pnl / 164328.0 * 100.0;
        assert!((pnl.daily_pnl - expected_pnl).abs() < 1e-6);
        assert!((pnl.daily_pnl_percent - expected_pct).abs() < 1e-6);
    }

    #[tokio::test]
    async fn snapshot_never_holds_more_than_two_days() {
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(
            &[("BTC", 65000.0), ("ETH", 3450.0)],
            &[("2026-07-15", &[("BTC", 64964.0), ("ETH", 3440.0)])],
            calls.clone(),
        )
        .await;

        svc.refresh_prices_inner(
            &["BTC".to_string(), "ETH".to_string()],
            "2026-07-16",
            "2026-07-15",
        )
        .await
        .unwrap();

        // Roll several more days; snapshot must still expose only today/yesterday.
        svc.snapshot
            .rollover_one_day(
                "2026-07-17",
                "2026-07-16",
                &mapt(&[("BTC", 65100.0), ("ETH", 3460.0)]),
            )
            .await
            .unwrap();
        svc.snapshot
            .rollover_one_day(
                "2026-07-18",
                "2026-07-17",
                &mapt(&[("BTC", 65200.0), ("ETH", 3470.0)]),
            )
            .await
            .unwrap();

        let snap = svc.snapshot.snapshot().await;
        assert_eq!(snap.today_date, "2026-07-18");
        assert_eq!(snap.yesterday_date, "2026-07-17");
        assert_eq!(snap.assets.len(), 2);
        assert!(!snap.assets.contains_key(""));
    }

    #[tokio::test]
    async fn manual_refresh_enforces_server_side_cooldown() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        // Seeded with a recent last_refresh so the cooldown is active.
        let svc = service_with(&[("BTC", 65000.0)], &[], calls.clone()).await;
        svc.snapshot
            .set_both_days(
                "2026-07-16",
                "2026-07-15",
                &mapt(&[("BTC", 65000.0)]),
                &mapt(&[("BTC", 64964.0)]),
            )
            .await
            .unwrap();
        // Stamp a fresh last_refresh; cooldown should now block.
        svc.snapshot.touch_refresh().await.unwrap();

        let result = svc.manual_refresh(&["BTC".to_string()]).await.unwrap();
        assert!(!result.refreshed, "should be blocked by cooldown");
        assert!(result.cooldown);
        assert!(result.cooldown_remaining_secs > 0);
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "no network calls while cooling down"
        );
    }

    #[tokio::test]
    async fn current_price_refresh_does_not_call_historical() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(&[("BTC", 65100.0)], &[], calls.clone()).await;
        let (today, yesterday) = crate::services::price_snapshot::today_and_yesterday();
        svc.snapshot
            .set_both_days(
                &today,
                &yesterday,
                &mapt(&[("BTC", 65000.0)]),
                &mapt(&[("BTC", 64964.0)]),
            )
            .await
            .unwrap();

        let updated = svc
            .refresh_current_prices(&["BTC".to_string()])
            .await
            .unwrap();
        assert!(updated);
        let snap = svc.snapshot.snapshot().await;
        assert_eq!(snap.assets["BTC"].today_price, 65100.0);
        assert_eq!(snap.assets["BTC"].yesterday_price, 64964.0);
        assert_eq!(calls.load(Ordering::SeqCst), 0, "no historical calls");
    }

    #[tokio::test]
    async fn daily_pnl_handles_zero_yesterday_safely() {
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(&[("BTC", 65000.0)], &[], calls.clone()).await;
        svc.snapshot
            .set_both_days(
                "2026-07-16",
                "2026-07-15",
                &mapt(&[("BTC", 65000.0)]),
                // yesterday price 0 -> division by zero must be avoided.
                &mapt(&[("BTC", 0.0)]),
            )
            .await
            .unwrap();

        let pnl = svc.daily_pnl(&positions(&[("BTC", 1.0)])).await.unwrap();
        // Zero/empty yesterday value yields no P&L rather than NaN/inf.
        assert!(
            pnl.is_none(),
            "must not compute P&L when yesterday value is 0"
        );
    }

    fn mapt(pairs: &[(&str, f64)]) -> HashMap<String, f64> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    #[tokio::test]
    async fn fetch_current_prices_uses_asset_identity_from_db() {
        let calls = Arc::new(AtomicUsize::new(0));
        let svc = service_with(&[], &[], calls.clone()).await;

        let pool = sqlx::SqlitePool::connect(":memory:").await.unwrap();
        sqlx::query("CREATE TABLE assets (id INTEGER PRIMARY KEY, symbol TEXT, name TEXT, asset_type TEXT, provider_id TEXT, provider TEXT)")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO assets (symbol, asset_type, provider_id, provider) VALUES (?1, ?2, ?3, ?4)")
            .bind("SOL")
            .bind("Crypto")
            .bind("solana")
            .bind("CoinGecko")
            .execute(&pool)
            .await
            .unwrap();

        let asset_repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));
        let mut svc_with_repo = svc.clone();
        svc_with_repo.asset_repo = asset_repo;

        let result = svc_with_repo
            .fetch_current_prices(&["SOL".to_string()])
            .await
            .unwrap();

        assert!(
            result.is_empty(),
            "no mock prices configured, result should be empty"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "no provider calls for missing asset"
        );
    }

    /// Regression test: when a persisted crypto asset has canonical
    /// provider=CoinGecko / provider_id=bitcoin, the AssetIdentity
    /// constructed by `fetch_current_prices` must preserve those
    /// values so the composite quote-cache key
    /// `BTC|CoinGecko|bitcoin|Crypto` is used.
    ///
    /// The test pre-seeds the in-memory quote cache with that exact key
    /// and then asserts the cache is hit (zero provider calls).
    /// With the pre-fix code (empty provider/provider_id), the cache key
    /// would be `BTC|||Crypto` — a miss — forcing a provider call.
    #[tokio::test]
    async fn fetch_current_prices_preserves_canonical_crypto_identity() {
        use crate::models::MarketQuote;
        use crate::models::money_value::MoneyUnit;

        let provider_calls = Arc::new(AtomicUsize::new(0));
        let call_counter = provider_calls.clone();
        let provider = Arc::new(CallCountingProvider {
            current: HashMap::new(),
            historical: HashMap::new(),
            historical_calls: Arc::new(AtomicUsize::new(0)),
            fetch_quotes_calls: call_counter,
        }) as Arc<dyn MarketDataProvider + Send + Sync>;

        let router = ProviderRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            false,
        );
        let db_cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(
            sqlx::SqlitePool::connect(":memory:").await.unwrap(),
        )));
        let provider_manager = ProviderManager::new(router, db_cache.clone());

        let market_cache = crate::cache::MarketCache::with_quote_ttl(60);
        let btc_quote = MarketQuote {
            ticker: "BTC".to_string(),
            current_price: 65000.0,
            previous_close: None,
            market_cap: None,
            volume_24h: None,
            change_percent_24h: None,
            retrieved_at: chrono::Utc::now(),
            currency: None,
            unit: MoneyUnit::Standard,
            volume_currency: None,
            market_cap_currency: None,
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
        };
        market_cache
            .quotes
            .put(btc_quote, "CoinGecko", "bitcoin", "Crypto")
            .await;

        let quote_service = QuoteService::new_for_test(
            None,
            market_cache,
            db_cache,
            None,
            provider_manager.clone(),
        );

        let pool = sqlx::SqlitePool::connect(":memory:").await.unwrap();
        sqlx::query(
            "CREATE TABLE assets (
                id INTEGER PRIMARY KEY, symbol TEXT, name TEXT, asset_type TEXT,
                currency TEXT, exchange TEXT, provider_id TEXT, provider TEXT,
                market_cap_rank INTEGER, logo_url TEXT, catalog_name TEXT, updated_at TEXT
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO assets (symbol, asset_type, provider_id, provider)
             VALUES (?1, ?2, ?3, ?4)",
        )
        .bind("BTC")
        .bind("Crypto")
        .bind("bitcoin")
        .bind("CoinGecko")
        .execute(&pool)
        .await
        .unwrap();

        let asset_repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let svc = MarketService {
            provider_manager,
            historical: HistoricalPriceResolver::new(vec![]),
            snapshot: PriceSnapshotCache::in_memory(),
            quote_service,
            asset_repo,
            portfolio_repo: Arc::new(SqlitePortfolioRepository::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
            refresh_lock: Arc::new(AsyncMutex::new(())),
        };

        let result = svc
            .fetch_current_prices(&["BTC".to_string()])
            .await
            .unwrap();

        assert_eq!(
            result.get("BTC"),
            Some(&65000.0),
            "BTC price should come from cache hit"
        );
        assert_eq!(
            provider_calls.load(Ordering::SeqCst),
            0,
            "canonical identity should produce a cache hit, not a provider call"
        );
    }

    /// Counterpart to the canonical-identity test: when the cache has no
    /// entry for the canonical key, the provider should be called exactly
    /// once (cache miss). This confirms the fix does not break the fallback
    /// path.
    #[tokio::test]
    async fn fetch_current_prices_crypto_cache_miss_calls_provider() {
        let provider_calls = Arc::new(AtomicUsize::new(0));
        let call_counter = provider_calls.clone();
        let provider = Arc::new(CallCountingProvider {
            current: HashMap::from([("BTC".to_string(), 70000.0)]),
            historical: HashMap::new(),
            historical_calls: Arc::new(AtomicUsize::new(0)),
            fetch_quotes_calls: call_counter,
        }) as Arc<dyn MarketDataProvider + Send + Sync>;

        let router = ProviderRouter::new(
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            provider.clone(),
            false,
        );
        let db_cache = Arc::new(crate::cache::MarketDbCache::new(Arc::new(
            sqlx::SqlitePool::connect(":memory:").await.unwrap(),
        )));
        let provider_manager = ProviderManager::new(router, db_cache.clone());

        let market_cache = crate::cache::MarketCache::with_quote_ttl(60);
        let quote_service = QuoteService::new_for_test(
            None,
            market_cache,
            db_cache,
            None,
            provider_manager.clone(),
        );

        let pool = sqlx::SqlitePool::connect(":memory:").await.unwrap();
        sqlx::query(
            "CREATE TABLE assets (
                id INTEGER PRIMARY KEY, symbol TEXT, name TEXT, asset_type TEXT,
                currency TEXT, exchange TEXT, provider_id TEXT, provider TEXT,
                market_cap_rank INTEGER, logo_url TEXT, catalog_name TEXT, updated_at TEXT
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO assets (symbol, asset_type, provider_id, provider)
             VALUES (?1, ?2, ?3, ?4)",
        )
        .bind("BTC")
        .bind("Crypto")
        .bind("bitcoin")
        .bind("CoinGecko")
        .execute(&pool)
        .await
        .unwrap();

        let asset_repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let svc = MarketService {
            provider_manager,
            historical: HistoricalPriceResolver::new(vec![]),
            snapshot: PriceSnapshotCache::in_memory(),
            quote_service,
            asset_repo,
            portfolio_repo: Arc::new(SqlitePortfolioRepository::new(Arc::new(
                sqlx::SqlitePool::connect(":memory:").await.unwrap(),
            ))),
            refresh_lock: Arc::new(AsyncMutex::new(())),
        };

        let result = svc
            .fetch_current_prices(&["BTC".to_string()])
            .await
            .unwrap();

        assert_eq!(
            result.get("BTC"),
            Some(&70000.0),
            "BTC price should come from provider fallback"
        );
        assert_eq!(
            provider_calls.load(Ordering::SeqCst),
            1,
            "cache miss should trigger exactly one provider call"
        );
    }
}

