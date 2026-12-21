use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::cache::MarketDbCache;
use crate::config::MarketConfig;
use crate::services::activity_service::ActivityService;
use crate::services::asset_profile_service::AssetProfileService;
use crate::services::asset_search::AssetSearch;
use crate::services::avatar_service::AvatarService;
use crate::services::catalog_sync::CatalogSyncService;
use crate::services::csv_transaction_service::CsvTransactionService;
use crate::services::history_service::HistoryService;
use crate::services::market_service::MarketService;
use crate::services::portfolio_service::PortfolioService;
use crate::services::portfolio_snapshot_service::PortfolioSnapshotService;
use crate::services::profile_service::ProfileService;
use crate::services::provider_manager::ProviderManager;
use crate::services::quote_service::QuoteService;
use crate::services::transaction_service::TransactionService;
use crate::services::watchlist_service::WatchlistService;
use crate::state::vault_state::VaultState;

pub mod vault_state;

#[derive(Debug, Clone)]
pub enum VaultCreationStatus {
    Pending,
    Ready,
    Failed(String),
}

#[derive(Clone)]
pub struct AppState {
    pub config: MarketConfig,
    pub market_service: MarketService,
    pub portfolio_service: PortfolioService,
    pub portfolio_snapshot_service: PortfolioSnapshotService,
    pub transaction_service: TransactionService,
    pub watchlist_service: WatchlistService,
    pub activity_service: ActivityService,
    pub db: Arc<tokio::sync::Mutex<crate::database::connection::Database>>,
    pub vault_state: Arc<VaultState>,
    pub api_token: String,
    pub profile_service: Arc<tokio::sync::Mutex<ProfileService>>,
    pub avatar_service: Arc<AvatarService>,
    pub asset_search: AssetSearch,
    pub asset_profile_service: AssetProfileService,
    pub quote_service: QuoteService,
    pub history_service: HistoryService,
    pub provider_manager: ProviderManager,
    pub market_cache: Arc<MarketDbCache>,
    pub catalog_sync_service: Arc<CatalogSyncService>,
    pub csv_transaction_service: CsvTransactionService,
    pub vault_creation_status:
        Arc<tokio::sync::RwLock<std::collections::HashMap<String, VaultCreationStatus>>>,
    pub restart_required: Arc<AtomicBool>,
}

impl AppState {
    pub fn new(
        config: MarketConfig,
        market_service: MarketService,
        portfolio_service: PortfolioService,
        portfolio_snapshot_service: PortfolioSnapshotService,
        transaction_service: TransactionService,
        watchlist_service: WatchlistService,
        activity_service: ActivityService,
        db: crate::database::connection::Database,
        vault_state: Arc<VaultState>,
        api_token: String,
        profile_service: Arc<tokio::sync::Mutex<ProfileService>>,
        avatar_service: Arc<AvatarService>,
        asset_search: AssetSearch,
        asset_profile_service: AssetProfileService,
        quote_service: QuoteService,
        history_service: HistoryService,
         provider_manager: ProviderManager,
        market_cache: Arc<MarketDbCache>,
        catalog_sync_service: Arc<CatalogSyncService>,
        csv_transaction_service: CsvTransactionService,
    ) -> Self {
        Self {
            config,
            market_service,
            portfolio_service,
            portfolio_snapshot_service,
            transaction_service,
            watchlist_service,
            activity_service,
            db: Arc::new(tokio::sync::Mutex::new(db)),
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
            vault_creation_status: Arc::new(tokio::sync::RwLock::new(
                std::collections::HashMap::new(),
            )),
            restart_required: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn is_restart_required(&self) -> bool {
        self.restart_required.load(Ordering::SeqCst)
    }

    pub fn set_restart_required(&self) {
        self.restart_required.store(true, Ordering::SeqCst);
    }
}
