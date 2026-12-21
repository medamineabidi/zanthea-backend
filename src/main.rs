use std::sync::Arc;

use tower_http::cors::CorsLayer;

use crate::cache::{MarketCache, MarketDbCache};
use crate::config::MarketConfig;
use crate::database::connection::Database;
use crate::providers::ProviderRouter;
use crate::services::activity_service::ActivityService;
use crate::services::asset_profile_service::AssetProfileService;
use crate::services::avatar_service::AvatarService;
use crate::services::history_service::HistoryService;
use crate::services::historical_price_service::HistoricalPriceService;
use crate::services::logo_resolver::LogoResolver;
use crate::services::market_service::MarketService;
use crate::services::portfolio_service::PortfolioService;
use crate::services::portfolio_snapshot_service::PortfolioSnapshotService;
use crate::services::profile_service::ProfileService;
use crate::services::provider_manager::ProviderManager;
use crate::services::quote_service::QuoteService;
use crate::services::transaction_service::TransactionService;
use crate::services::watchlist_service::WatchlistService;
use crate::state::AppState;
use crate::state::vault_state::VaultState;
use anyhow::Context;
use axum::Router;
use rand::Rng;

mod api;
mod backup;
mod cache;
#[macro_use]
mod trace;
mod config;
mod database;
mod models;
mod providers;
mod routes;
mod services;
mod state;

pub static STARTUP_BEGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = STARTUP_BEGIN.set(std::time::Instant::now());
    let startup_begin = std::time::Instant::now();

    let args: Vec<String> = std::env::args().collect();

    if args.len() > 1 {
        let mut iter = args.iter().skip(1);
        let mut mode: Option<String> = None;
        let mut backup_path: Option<String> = None;

        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "--restore" => {
                    mode = Some("restore".to_string());
                }
                "--backup-path" => {
                    backup_path = iter.next().cloned();
                }
                _ => {}
            }
        }

        if mode.as_deref() == Some("restore") {
            let backup_path = backup_path.ok_or_else(|| {
                anyhow::anyhow!("--restore requires --backup-path <path>")
            })?;

            eprintln!("[restore] starting restore from: {}", backup_path);

            use tokio::io::AsyncReadExt;
            let mut stdin = tokio::io::stdin();
            let mut len_buf = [0u8; 4];
            stdin.read_exact(&mut len_buf).await.map_err(|e| {
                anyhow::anyhow!("failed to read restore password length: {}", e)
            })?;
            let password_len = u32::from_be_bytes(len_buf) as usize;
            if password_len == 0 || password_len > 1_000_000 {
                return Err(anyhow::anyhow!("invalid restore password length"));
            }
            let mut password_buf = vec![0u8; password_len];
            stdin.read_exact(&mut password_buf).await.map_err(|e| {
                anyhow::anyhow!("failed to read restore password: {}", e)
            })?;
            let password = String::from_utf8(password_buf)
                .map_err(|_| anyhow::anyhow!("restore password is not valid UTF-8"))?;

            return crate::backup::cli_restore(&backup_path, &password).await;
        }
    }

    eprintln!("[startup] loading configuration ({} ms)", STARTUP_BEGIN.get().unwrap().elapsed().as_millis());

    let config = match config::MarketConfig::from_sources() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("[startup-error] configuration failed: {e:#}");
            std::process::exit(1);
        }
    };

    let git_commit = option_env!("GIT_COMMIT").unwrap_or("unknown");
    let build_time = option_env!("BUILD_TIME").unwrap_or("unknown");
    eprintln!(
        "[BACKEND VERSION] git_commit={} build_time={}",
        git_commit, build_time
    );

    let _bs_start = std::time::Instant::now();
    let state = build_state(&config).await;
    eprintln!("[startup] build_state completed ({} ms)", _bs_start.elapsed().as_millis());

    let cors_origin =
        std::env::var("CORS_ORIGIN").unwrap_or_else(|_| "http://localhost:1420".to_string());
    eprintln!("[startup] CORS origin={}", cors_origin);

    let cors = if cors_origin == "*" {
        eprintln!(
            "[startup-warning] CORS_ORIGIN=* is not allowed with credentials; falling back to localhost"
        );
        CorsLayer::new().allow_origin(tower_http::cors::AllowOrigin::list([
            "http://localhost:1420".parse().unwrap(),
            "tauri://localhost".parse().unwrap(),
            "http://tauri.localhost".parse().unwrap(),
            "https://tauri.localhost".parse().unwrap(),
        ]))
    } else {
        eprintln!("[startup] allowed CORS origins: [http://localhost:1420, tauri://localhost, http://tauri.localhost, https://tauri.localhost, {}]", cors_origin);
        CorsLayer::new().allow_origin(tower_http::cors::AllowOrigin::list([
            "http://localhost:1420".parse().unwrap(),
            "tauri://localhost".parse().unwrap(),
            "http://tauri.localhost".parse().unwrap(),
            "https://tauri.localhost".parse().unwrap(),
            cors_origin.parse().unwrap(),
        ]))
    };

    let _router_start = std::time::Instant::now();
    let _rr_start = std::time::Instant::now();
    let _routes = routes::router(&state);
    eprintln!("[startup] routes::router ({} ms)", _rr_start.elapsed().as_millis());
    let app = Router::new()
        .merge(_routes)
        .layer(
            cors.allow_methods([
                axum::http::Method::GET,
                axum::http::Method::POST,
                axum::http::Method::PUT,
                axum::http::Method::DELETE,
                axum::http::Method::OPTIONS,
            ])
            .allow_headers([
                axum::http::header::CONTENT_TYPE,
                axum::http::header::AUTHORIZATION,
            ])
            .allow_credentials(true),
        )
        .with_state(state);

    let port = std::env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let addr = format!("127.0.0.1:{}", port);
    eprintln!("[startup] router construction ({} ms)", _router_start.elapsed().as_millis());
    let listener = tokio::net::TcpListener::bind(&addr)
        .await
        .with_context(|| format!("Failed to bind to {}", addr))?;

    eprintln!("[startup] server listening port={} ({} ms)", port, STARTUP_BEGIN.get().unwrap().elapsed().as_millis());
    eprintln!("[startup] PID={}", std::process::id());
    eprintln!(
        "[startup] binary_time={:?}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
    );

    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            eprintln!("[shutdown] Failed to listen for ctrl_c: {e}");
        }
    };

    axum::serve(listener, app)
        .with_graceful_shutdown(ctrl_c)
        .await?;

    eprintln!("[shutdown] Server stopped");
    Ok(())
}

pub async fn build_state(config: &MarketConfig) -> AppState {
    let api_token = std::env::var("ZANTHEA_API_TOKEN").unwrap_or_default();
    #[cfg(not(debug_assertions))]
    if api_token.is_empty() {
        eprintln!("[startup-error] ZANTHEA_API_TOKEN is not set");
        std::process::exit(1);
    }
    #[cfg(debug_assertions)]
    if api_token.is_empty() {
        if std::env::var("ZANTHEA_ALLOW_UNAUTHENTICATED_DEV").ok().as_deref() == Some("1") {
            eprintln!("[startup-warning] ZANTHEA_API_TOKEN not set; unauthenticated development mode explicitly enabled");
        } else {
            eprintln!("[startup-error] ZANTHEA_API_TOKEN is not set. Set ZANTHEA_ALLOW_UNAUTHENTICATED_DEV=1 to override in development.");
            std::process::exit(1);
        }
    }
    let _prov_start = std::time::Instant::now();
    eprintln!("[startup] Initializing providers... ({} ms, cumulative {} ms)", _prov_start.elapsed().as_millis(), STARTUP_BEGIN.get().unwrap().elapsed().as_millis());

    let coingecko = Arc::new(
        match providers::coingecko::CoinGeckoProvider::new(config.coingecko_api_key.clone()).await {
            Ok(p) => p,
            Err(e) => {
                eprintln!("[provider-error] CoinGecko initialization failed: {e:#}");
                std::process::exit(1);
            }
        },
    );

    let finnhub = Arc::new(providers::finnhub::FinnhubProvider::new(&config));
    let twelve_data = Arc::new(providers::twelve_data::TwelveDataProvider::new(&config));
    let massive = Arc::new(providers::massive::MassiveProvider::new(&config));
    let coincap = Arc::new(providers::coincap::CoinCapProvider::new(
        coingecko.clone(),
        config.coincap_api_key.clone(),
    ));
    let eodhd = Arc::new(providers::eodhd::EodhdProvider::new(&config));

    eprintln!("[startup] Initializing local database... ({} ms)", STARTUP_BEGIN.get().unwrap().elapsed().as_millis());

    let sqlite_path = config
        .database_url
        .strip_prefix("sqlite://")
        .or_else(|| config.database_url.strip_prefix("sqlite:"))
        .unwrap_or(&config.database_url);
    let sqlite_path = sqlite_path.replace('/', std::path::MAIN_SEPARATOR_STR);
    eprintln!("[db] sqlite filesystem path={}", sqlite_path);

    let db = match Database::new(&config.database_url).await {
        Ok(db) => db,
        Err(e) => {
            eprintln!("[startup-error] database initialization failed: {e:#}");
            std::process::exit(1);
        }
    };
    if let Err(e) = db.run_migrations().await {
        eprintln!("[startup-error] database migrations failed: {e:#}");
        std::process::exit(1);
    }
    eprintln!("[startup] database ready ({} ms)", STARTUP_BEGIN.get().unwrap().elapsed().as_millis());

    let asset_repo = Arc::new(database::repositories::SqliteAssetRepository::new(
        Arc::new(db.pool.clone()),
    ));
    let quote_repo = Arc::new(database::repositories::SqliteQuoteRepository::new(
        Arc::new(db.pool.clone()),
    ));
    let candle_repo = Arc::new(database::repositories::SqliteCandleRepository::new(
        Arc::new(db.pool.clone()),
    ));
    let portfolio_repo = Arc::new(database::repositories::SqlitePortfolioRepository::new(
        Arc::new(db.pool.clone()),
    ));
    let transaction_repo = Arc::new(database::repositories::SqliteTransactionRepository::new(
        Arc::new(db.pool.clone()),
    ));
    let watchlist_repo = Arc::new(database::repositories::SqliteWatchlistRepository::new(
        Arc::new(db.pool.clone()),
    ));

    // Create provider router
    let eodhd_configured = config.eodhd_api_key.is_some();
    let router = ProviderRouter::new(
        coingecko.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        coincap.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        finnhub.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        twelve_data.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        massive.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        eodhd.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        eodhd_configured,
    );

    // Create unified cache
    let market_cache = Arc::new(MarketDbCache::new(Arc::new(db.pool.clone())));

    // Cold-start: hydrate cache from SQLite (required before serving cached
    // quotes). Metadata repair is deferred to the background catalog task.
    market_cache.hydrate_from_sqlite().await;

    // Create provider manager
    let provider_manager = ProviderManager::new(router, market_cache.clone());
    let provider_manager_arc = Arc::new(provider_manager.clone());

    let asset_search_providers: Vec<(
        String,
        Arc<dyn providers::MarketDataProvider + Send + Sync>,
    )> = vec![
        (
            "CoinGecko".to_string(),
            coingecko.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        ),
        (
            "Finnhub".to_string(),
            finnhub.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        ),
        (
            "TwelveData".to_string(),
            twelve_data.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        ),
        (
            "Massive".to_string(),
            massive.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        ),
        (
            "EODHD".to_string(),
            eodhd.clone() as Arc<dyn providers::MarketDataProvider + Send + Sync>,
        ),
    ];

    let asset_search =
        services::asset_search::AssetSearch::new(asset_search_providers, Some(asset_repo.clone()))
            .with_provider_manager(Some(provider_manager_arc.clone()));

    let catalog_sync_service = Arc::new(services::catalog_sync::CatalogSyncService::new(
        provider_manager_arc.router().clone(),
        asset_repo.clone(),
        86400,
    ));

    let discovery_service = Arc::new(services::discovery::DiscoveryService::new(
        provider_manager_arc.router().clone(),
        asset_repo.clone(),
        Some(provider_manager_arc.clone()),
    ));

    let asset_search = asset_search.with_discovery_service(Some(discovery_service.clone()));

    let asset_search_for_init = asset_search.clone();
    let catalog_sync_for_spawn = catalog_sync_service.clone();
    let market_cache_for_bg = market_cache.clone();
    let startup_rid = format!("bg-{:016x}", rand::thread_rng().r#gen::<u64>());
    tokio::spawn(async move {
        crate::trace::set_request_id(startup_rid.clone());
        eprintln!("[RID={}] [startup] background catalog initialization", startup_rid);
        market_cache_for_bg.repair_invalid_metadata_in_sqlite().await;
        let assets = asset_search_for_init.list().await;
        if assets.is_empty() {
            eprintln!("[startup] asset registry empty, initializing catalog...");
            let t0 = std::time::Instant::now();
            let _ = asset_search_for_init.catalog().await;
            eprintln!(
                "[startup] catalog initialization completed in {}ms",
                t0.elapsed().as_millis()
            );
        } else {
            eprintln!(
                "[startup] asset registry already populated ({} assets), skipping initialization",
                assets.len()
            );
        }

        let _ = catalog_sync_for_spawn.sync_all().await;
        eprintln!("[startup] catalog sync completed");

        // Repair any crypto identity corruption from the previous bug where
        // all same-ticker crypto assets were merged into one row.
        let t_repair = std::time::Instant::now();
        match asset_search_for_init.repair_crypto_identity().await {
            Ok(count) => {
                if count > 0 {
                    eprintln!(
                        "[startup] crypto identity repair completed: {} assets repaired in {}ms",
                        count,
                        t_repair.elapsed().as_millis()
                    );
                }
            }
            Err(e) => {
                eprintln!("[startup-warning] crypto identity repair failed: {e:#}");
            }
        }

        // Reconcile any duplicate logical assets (e.g. same ticker with both
        // TwelveData and Finnhub rows) to a single canonical row, preserving
        // all foreign-key references (watchlists, transactions, etc.).
        let t0 = std::time::Instant::now();
        match asset_search_for_init.reconcile_all_duplicates().await {
            Ok(count) => {
                if count > 0 {
                    eprintln!(
                        "[startup] asset identity reconciliation completed: {} logical assets reconciled in {}ms",
                        count,
                        t0.elapsed().as_millis()
                    );
                } else {
                    eprintln!("[startup] no duplicate logical assets found");
                }
            }
            Err(e) => {
                eprintln!("[startup-warning] asset identity reconciliation failed: {e:#}");
            }
        }
    });

    let vault_state = Arc::new(VaultState::new());
    let profile_service = Arc::new(tokio::sync::Mutex::new(ProfileService::new()));
    let avatar_service = Arc::new(AvatarService::new());

    eprintln!("[startup] initializing services ({} ms)", STARTUP_BEGIN.get().unwrap().elapsed().as_millis());

    let quote_service = QuoteService::new(
        Some(quote_repo.clone()),
        MarketCache::new(),
        market_cache.clone(),
        provider_manager.clone(),
    );

    let history_service = HistoryService::new(
        market_cache.clone(),
        Some(candle_repo.clone()),
        Some(provider_manager.clone()),
    );

    let logo_resolver = LogoResolver::new(config.logo_dev_api_key.clone().unwrap_or_default());

    let asset_profile_service =
        AssetProfileService::new(provider_manager.clone(), logo_resolver, asset_repo.clone());

    let market_service = services::market_service::MarketService::new(
        config,
        provider_manager.clone(),
        quote_service.clone(),
        asset_repo.clone(),
        portfolio_repo.clone(),
    )
    .await
    .context("Failed to initialize market service")
    .unwrap_or_else(|e| {
        eprintln!("[startup-error] market service initialization failed: {e:#}");
        std::process::exit(1);
    });

    let portfolio_snapshot_repo = Arc::new(
        database::repositories::SqlitePortfolioSnapshotRepository::new(Arc::new(db.pool.clone())),
    );

    let portfolio_service = services::portfolio_service::PortfolioService::new(
        Arc::new(db.pool.clone()),
        portfolio_repo.clone(),
        asset_repo.clone(),
        quote_repo.clone(),
        Some(quote_service.clone()),
        transaction_repo.clone(),
        portfolio_snapshot_repo.clone(),
        Some(Arc::new(services::fx::FxService::new(
            Arc::new(services::fx::FrankfurterProvider::new()),
            services::fx::FxCacheConfig::default(),
        ).with_historical_fx_repo(Arc::new(
            crate::database::repositories::SqliteHistoricalFxRepository::new(Arc::new(db.pool.clone()))
        )))),
        Some(Arc::new(HistoricalPriceService::new(
            Arc::new(db.pool.clone()),
            Arc::new(provider_manager.router().clone()),
        ))),
    );

    let mut rebuild_job_service = services::rebuild_job_service::RebuildJobService::new(Arc::new(db.pool.clone()));
    rebuild_job_service.set_vault_state(vault_state.clone());
    let rebuild_job_service = Arc::new(rebuild_job_service);

    let mut portfolio_snapshot_service = PortfolioSnapshotService::new(
        Arc::new(portfolio_service.clone()),
        Arc::new(market_service.clone()),
        portfolio_snapshot_repo.clone(),
        Some(rebuild_job_service.clone()),
    );

    portfolio_snapshot_service.set_vault_state(vault_state.clone());

    let _cp_start = std::time::Instant::now();
    match portfolio_service.ensure_canonical_portfolio().await {
        Ok(_) => eprintln!("[startup] canonical portfolio ready ({} ms)", _cp_start.elapsed().as_millis()),
        Err(e) => eprintln!("[startup] canonical portfolio failed ({} ms): {e:#}", _cp_start.elapsed().as_millis()),
    }

    let mut transaction_service = services::transaction_service::TransactionService::new(
        transaction_repo.clone(),
        asset_repo.clone(),
        portfolio_repo.clone(),
        portfolio_snapshot_repo.clone(),
        Some(Arc::new(portfolio_snapshot_service.clone())),
        Some(rebuild_job_service.clone()),
        Arc::new(db.pool.clone()),
    );

    transaction_service.set_vault_state(vault_state.clone());

    let csv_transaction_service = services::csv_transaction_service::CsvTransactionService::new(
        Arc::new(transaction_service.clone()),
        asset_search.clone(),
    );

    let watchlist_service = services::watchlist_service::WatchlistService::new(
        watchlist_repo.clone(),
        asset_repo.clone(),
    );

    let activity_repo = Arc::new(database::repositories::SqliteActivityRepository::new(
        Arc::new(db.pool.clone()),
    ));
    let activity_service = services::activity_service::ActivityService::new(activity_repo);

    let _appstate_start = std::time::Instant::now();
    AppState::new(
        config.clone(),
        market_service,
        portfolio_service,
        portfolio_snapshot_service,
        transaction_service,
        watchlist_service,
        activity_service,
        db,
        vault_state,
        api_token,
        profile_service,
        avatar_service,
        asset_search,
        asset_profile_service,
        quote_service,
        history_service,
        provider_manager,
        market_cache,
        catalog_sync_service,
        csv_transaction_service,
    )
}



