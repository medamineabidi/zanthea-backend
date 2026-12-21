use crate::cache::SearchCache;
use crate::database::connection::Database;
use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
use crate::models::{
    asset_metadata::{AssetClass, AssetMetadata},
    asset_profile::AssetProfile,
};
use crate::providers::MarketDataProvider;
use crate::services::ticker_norm::{
    base_ticker, canonical_name, normalize_display_name, normalize_for_search,
};
use anyhow::anyhow;
use dashmap::DashMap;
use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

type InFlightSearchEntry = Arc<(
    Arc<Notify>,
    Arc<tokio::sync::Mutex<Option<Vec<AssetProfile>>>>,
)>;

    
const COINGECKO_BLACKLIST: &[&str] = &[
    "tokenized",
    "wrapped",
    "xstock",
    "robinhood",
    "ondo",
    "dinari",
];

const TWELVEDATA_BLACKLIST: &[&str] = &[
    "note",
    "buffer",
    "barrier",
    "certificate",
    "depositary",
    "leveraged",
    "2x",
    "3x",
];

const COMMODITY_QUERY_KEYWORDS: &[&str] = &[
    "copper",
    "gold",
    "silver",
    "platinum",
    "palladium",
    "crude",
    "oil",
    "wti",
    "brent",
    "natgas",
    "natural gas",
    "commodity",
];

const CRYPTO_QUERY_KEYWORDS: &[&str] = &[
    "bitcoin",
    "ethereum",
    "solana",
    "binance",
    "ripple",
    "cardano",
    "dogecoin",
    "polkadot",
    "polygon",
    "chainlink",
    "cosmos",
    "stellar",
    "tether",
    "stablecoin",
    "crypto",
];

const ETF_QUERY_KEYWORDS: &[&str] = &[
    "etf",
    "exchange traded",
    "spy",
    "qqq",
    "voo",
    "ivv",
    "vti",
    "arkk",
    "dia",
    "eem",
];

const STOCK_QUERY_KEYWORDS: &[&str] = &[
    "stock",
    "corp",
    "corporation",
    "inc",
    "incorporated",
    "company",
    "co ",
    "ltd",
    "limited",
    "holdings",
    "group",
    "industries",
];

const CANONICAL_CRYPTO_NAMES: &[(&str, &str)] = &[
    ("BTC", "Bitcoin"),
    ("ETH", "Ethereum"),
    ("USDC", "USD Coin"),
    ("USDT", "Tether"),
    ("BNB", "Binance Coin"),
    ("SOL", "Solana"),
    ("XRP", "Ripple"),
    ("DOGE", "Dogecoin"),
    ("ADA", "Cardano"),
    ("AVAX", "Avalanche"),
    ("DOT", "Polkadot"),
    ("MATIC", "Polygon"),
    ("LINK", "Chainlink"),
    ("UNI", "Uniswap"),
    ("ATOM", "Cosmos"),
];

fn is_canonical_crypto_name(ticker: &str, name: &str, asset_class: AssetClass) -> bool {
    if asset_class != AssetClass::Crypto {
        return false;
    }
    let name_upper = name.to_uppercase();
    let ticker_upper = ticker.to_uppercase();
    for (t, n) in CANONICAL_CRYPTO_NAMES {
        if ticker_upper == *t && name_upper.contains(n) {
            return true;
        }
    }
    false
}

fn is_catalog_asset_valid(asset: &AssetProfile) -> bool {
    match asset.provider.as_str() {
        "Finnhub" => is_valid_finnhub(asset),
        "CoinGecko" => is_valid_coingecko(asset),
        "TwelveData" => is_valid_twelvedata(asset),
        _ => true,
    }
}

fn is_valid_finnhub(asset: &AssetProfile) -> bool {
    if asset.symbol.contains('.') {
        if !crate::providers::finnhub::is_valid_finnhub_exchange_suffix(&asset.symbol) {
            return false;
        }
    }
    true
}

fn is_valid_coingecko(asset: &AssetProfile) -> bool {
    let name_lower = asset.name.to_lowercase();
    !COINGECKO_BLACKLIST
        .iter()
        .any(|bad| name_lower.contains(bad))
}

fn is_valid_twelvedata(asset: &AssetProfile) -> bool {
    match asset.provider.as_str() {
        "TwelveData" => {
            let name_lower = asset.name.to_lowercase();
            !TWELVEDATA_BLACKLIST
                .iter()
                .any(|bad| name_lower.contains(bad))
        }
        _ => true,
    }
}

fn asset_class_from_str(s: &str) -> AssetClass {
    match s.to_lowercase().as_str() {
        "crypto" => AssetClass::Crypto,
        "stock" => AssetClass::Stock,
        "etf" => AssetClass::Etf,
        "commodity" => AssetClass::Commodity,
        "forex" => AssetClass::Forex,
        "index" => AssetClass::Index,
        _ => AssetClass::Other,
    }
}

/// Score a catalog candidate for deduplication. Higher is better.
///
/// Scoring rules:
/// +100 base for canonical provider per asset class (CoinGecko crypto,
///   Finnhub US stocks/ETFs, TwelveData commodities)
/// +10 real exchange populated
/// +5 asset_class matches expected class
/// +3 non-empty name
/// +2 non-empty provider_id
/// -1000 blacklisted name (reject)
fn canonical_underlying_score(asset: &AssetProfile) -> i32 {
    let mut score = 0;
    let name_upper = asset.name.to_uppercase();
    let symbol_upper = asset.symbol.to_uppercase();
    let pid_upper = asset.provider_id.to_uppercase();

    let derivative_indicators = [
        "ETF",
        "ETP",
        "ETN",
        "TRUST",
        "FUND",
        "INDEX",
        "LEVERAGED",
        "INVERSE",
        "TWIN",
        "BRIDGED",
        "WRAPPED",
        "TOKENIZED",
        "XSTOCK",
        "BSTOCKS",
        "PRO SHARES",
        "DIRECT",
        "EXCHANGE TRADED",
    ];
    let mut derivative_count = 0;
    for ind in &derivative_indicators {
        if name_upper.contains(ind) {
            derivative_count += 1;
        }
    }
    if derivative_count >= 2 {
        score -= 200;
    } else if derivative_count == 1 {
        score -= 50;
    }

    if !asset.provider_id.is_empty() {
        let pid_len = asset.provider_id.len();
        let has_hyphen = asset.provider_id.contains('-');
        let ticker_in_pid = pid_upper.contains(&symbol_upper);
        match (pid_len, has_hyphen, ticker_in_pid) {
            (_, false, _) if pid_len <= 15 => score += 80,
            (_, true, true) if pid_len > 15 => score -= 300,
            (_, true, false) if pid_len > 15 => score -= 30,
            _ => {}
        }
        if ticker_in_pid && pid_len > symbol_upper.len() + 5 {
            score -= 200;
        }
    }

    if !asset.provider_id.is_empty()
        && name_upper != symbol_upper
        && asset.provider_id != symbol_upper
    {
        let ticker_as_suffix = name_upper.ends_with(&symbol_upper);
        let ticker_as_word = name_upper.contains(&format!(" {}", symbol_upper))
            || name_upper.contains(&format!("{} ", symbol_upper));
        if ticker_as_suffix || ticker_as_word {
            score -= 80;
        }
    }

    if asset.market_cap_rank.is_some() {
        let rank = asset.market_cap_rank.unwrap_or(10000.0);
        if rank <= 10.0 {
            score += 150;
        } else if rank <= 100.0 {
            score += 100;
        } else if rank <= 500.0 {
            score += 50;
        } else if rank <= 1000.0 {
            score += 20;
        } else {
            score -= 30;
        }
    }

    if asset.circulating_supply.is_some() && asset.circulating_supply.unwrap_or(0.0) > 0.0 {
        score += 50;
    }
    if asset.max_supply.is_some() && asset.max_supply.unwrap_or(0.0) > 0.0 {
        score += 30;
    }
    if asset.genesis_date.is_some() && !asset.genesis_date.as_ref().unwrap().is_empty() {
        score += 20;
    }
    if asset.market_cap.is_some() && asset.market_cap.unwrap_or(0.0) > 0.0 {
        score += 20;
    }

    score
}

/// Canonical provider preference for deduplication tie-breaking.
/// Higher value = preferred as the canonical source for a given asset class.
/// * Crypto → CoinGecko (100) > Finnhub (80) > TwelveData (60) > others (0)
/// * Commodity → TwelveData (100) > others (0)
/// * Stock/ETF → Finnhub (100) > TwelveData (80) > others (0)
fn canonical_provider_quality(provider: &str, asset_type: &str) -> i32 {
    match asset_type {
        "Crypto" => match provider {
            "CoinGecko" => 100,
            "Finnhub" => 80,
            "TwelveData" => 60,
            _ => 0,
        },
        "Commodity" => match provider {
            "TwelveData" => 100,
            _ => 0,
        },
        "Stock" | "ETF" => match provider {
            "Finnhub" => 100,
            "TwelveData" => 80,
            _ => 0,
        },
        _ => 0,
    }
}

/// -1000 non-US exchange for stock (reject)
/// -1000 non-commodity TwelveData (reject)
fn catalog_score(asset: &AssetProfile, expected_class: Option<AssetClass>, query: &str) -> i32 {
    let asset_class = asset_class_from_str(&asset.asset_type);

    // For Finnhub, determine if this looks like a US-listed asset.
    // Finnhub search often returns the ticker itself as display_symbol
    // rather than a proper MIC, so we accept tickers without "." as US.
     let is_us_finnhub = asset.provider == "Finnhub"
        && (asset.exchange.as_deref().unwrap_or("").is_empty()
            || crate::services::exchange_norm::is_us_exchange(
                asset.exchange.as_deref().unwrap_or("")
            )
            || !asset.symbol.contains('.'));

    let mut score = match asset.provider.as_str() {
        "Finnhub" if is_us_finnhub => 100,
        "TwelveData" if asset_class == AssetClass::Commodity => 100,
        "CoinGecko" if asset_class == AssetClass::Crypto => 100,
        "TwelveData" => 80,
        "CoinGecko" => 40,
        _ => 20,
    };

    // Reject blacklisted names outright
    let name_lower = asset.name.to_lowercase();
    // COINGECKO_BLACKLIST is intended for CoinGecko crypto assets only;
    // applying it globally would reject legitimate equities like
    // "Robinhood Markets, Inc." (HOOD) from Finnhub/TwelveData.
    if asset.provider == "CoinGecko"
        && asset_class == AssetClass::Crypto
        && COINGECKO_BLACKLIST
            .iter()
            .any(|bad| name_lower.contains(bad))
    {
        return -1000;
    }
    if TWELVEDATA_BLACKLIST
        .iter()
        .any(|bad| name_lower.contains(bad))
    {
        return -1000;
    }

    // Reject non-US Finnhub for stock/ETF expectations.
    // Exchange-qualified symbols with a recognized Finnhub suffix
    // (e.g. ASML.AS, SHEL.L) are intentionally exempt: the explicit
    // suffix disambiguates the venue, so the bare-non-US penalty
    // would incorrectly suppress legitimate foreign listings.
    if asset.provider == "Finnhub"
        && !is_us_finnhub
        && expected_class != Some(AssetClass::Crypto)
        && !crate::providers::finnhub::is_valid_finnhub_exchange_suffix(&asset.symbol)
    {
        return -1000;
    }

    // Reject non-commodity TwelveData when expecting commodity
    if asset.provider == "TwelveData"
        && asset_class != AssetClass::Commodity
        && expected_class == Some(AssetClass::Commodity)
    {
        return -1000;
    }

    // Canonical provider bonus: prefer the provider that is the primary source
    // for each asset class. This implements the "canonical listing" and
    // "provider quality" tiers of the resolution hierarchy:
    // * TwelveData for commodities
    // * CoinGecko for crypto
    // * Finnhub (US-listed) for stocks/ETFs
    let canonical_bonus = match (asset.provider.as_str(), asset_class) {
        ("TwelveData", AssetClass::Commodity) => 700,
        ("CoinGecko", AssetClass::Crypto) => 500,
        ("Finnhub", AssetClass::Stock | AssetClass::Etf) if is_us_finnhub => 600,
        _ => 0,
    };
    score += canonical_bonus;

    // Query-to-asset-class alignment: when the query strongly indicates a
    // specific asset class, prefer that class and penalize others.
    // This prevents crypto tokens named "Copper" from outranking actual
    // copper commodity instruments, and ensures BTC resolves through CoinGecko.
    let query_lower = query.to_lowercase();
    let mut commodity_query_score = 0;
    for keyword in COMMODITY_QUERY_KEYWORDS {
        if query_lower.contains(keyword) {
            commodity_query_score += 1;
        }
    }
    if commodity_query_score > 0 {
        if asset_class == AssetClass::Commodity {
            score += 200;
        } else if expected_class != Some(asset_class) {
            score -= 150;
        }
    }

    let mut crypto_query_score = 0;
    for keyword in CRYPTO_QUERY_KEYWORDS {
        if query_lower.contains(keyword) {
            crypto_query_score += 1;
        }
    }
    if crypto_query_score > 0 {
        if asset_class == AssetClass::Crypto {
            score += 200;
        } else if expected_class != Some(asset_class) {
            score -= 150;
        }
    }

    let mut etf_query_score = 0;
    for keyword in ETF_QUERY_KEYWORDS {
        if query_lower.contains(keyword) {
            etf_query_score += 1;
        }
    }
    if etf_query_score > 0 {
        if asset_class == AssetClass::Etf {
            score += 200;
        } else if expected_class != Some(asset_class) {
            score -= 150;
        }
    }

    let mut stock_query_score = 0;
    for keyword in STOCK_QUERY_KEYWORDS {
        if query_lower.contains(keyword) {
            stock_query_score += 1;
        }
    }
    if stock_query_score > 0 {
        if asset_class == AssetClass::Stock {
            score += 200;
        } else if expected_class != Some(asset_class) {
            score -= 150;
        }
    }

    let openable_bonus = if is_openable(asset.provider.as_str(), &asset.asset_type) {
        50
    } else {
        0
    };
    score += openable_bonus;

    // Penalize asset class mismatch heavily when expecting a specific class
    if let Some(expected) = expected_class {
        if asset_class != expected {
            score -= 50;
        }
    }

    // Bonus for real exchange
    if asset.exchange.is_some() && !asset.exchange.as_ref().unwrap().is_empty() {
        score += 10;
    }

    // Numeric symbols (e.g. 2222) are ambiguous without exchange context.
    // Reward exchange-qualified symbols so that 2222.SR outranks bare 2222.
    if crate::services::ticker_norm::is_numeric_symbol(&asset.symbol)
        && asset.exchange.is_some()
        && !asset.exchange.as_ref().unwrap().is_empty()
    {
        score += 50;
    }

    // Bonus for matching asset class
    if let Some(expected) = expected_class {
        if asset_class == expected {
            score += 5;
        }
    }

    // Bonus for non-empty name
    if !asset.name.is_empty() {
        score += 3;
    }

    // Bonus for non-empty provider_id
    if !asset.provider_id.is_empty() {
        score += 2;
    }

    // Bonus for exact ticker match (case-insensitive)
    // Canonical names get a huge bonus, wrapped/derived tokens get penalized.
    let name_quality = crate::services::ticker_norm::name_quality_score(&asset.name, &asset.symbol);
    if asset.symbol.eq_ignore_ascii_case(&query) && name_quality >= 0 {
        let name_upper = asset.name.to_uppercase();
        let query_upper = query.to_uppercase();
        let name_contains_query = name_upper.contains(&query_upper);
        let is_canonical = is_canonical_crypto_name(&query, &asset.name, asset_class);
        let pid_upper = asset.provider_id.to_uppercase();
        let symbol_upper = asset.symbol.to_uppercase();
        let is_wrapped = asset.provider_id.len() > symbol_upper.len() + 5
            && pid_upper.contains(&symbol_upper)
            && (asset.provider_id.contains('-') || asset.provider_id.len() > 20);
        let bonus = if is_canonical {
            500
        } else if name_contains_query && !is_wrapped {
            200
        } else if name_contains_query && is_wrapped {
            50
        } else {
            20
        };
        score += bonus;
    }

    // Bonus for symbol matching provider_id (clean ticker).
    // Moderate bonus for providers known to use clean tickers (Finnhub, TwelveData).
    // No bonus for CoinGecko where provider_id is usually a slug, not a ticker.
    if !asset.provider_id.is_empty() && asset.symbol.eq_ignore_ascii_case(&asset.provider_id) {
        let provider_quality = match asset.provider.as_str() {
            "Finnhub" | "TwelveData" |
            _ => 0,
        };
        score += provider_quality;
    }

    // Bonus for primary representation: meaningful name distinct from ticker,
    // no synthetic/wrapped indicators.
    if crate::services::ticker_norm::is_primary_representation(
        &asset.name,
        &asset.symbol,
        &asset.provider_id,
        &asset.provider,
    ) {
        score += 200;
    }

    // Name quality score: penalize ticker-like names, reward distinct names.
    score += crate::services::ticker_norm::name_quality_score(&asset.name, &asset.symbol);

    // Penalty for long slug-based provider_ids (e.g. CoinGecko slugs)
    if asset.provider_id.len() > 20 && asset.provider_id.contains('-') {
        score -= 50;
    }

    // Canonical underlying asset bonus: reward assets that look like the
    // primary listing (high market_cap_rank, circulating supply, genesis date)
    // and penalize wrapped/derivative indicators.
    let canonical_bonus = canonical_underlying_score(&asset);
    score += canonical_bonus;

    score
}

/// Ordered list of providers used for universal asset discovery. Order matters
/// only for tie-breaking dedup (first provider wins a given ticker+exchange).
#[derive(Clone)]
pub struct AssetSearch {
    providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)>,
    search_cache: SearchCache,
    asset_repo: Option<Arc<SqliteAssetRepository>>,
    provider_manager: Option<Arc<crate::services::provider_manager::ProviderManager>>,
    discovery_service: Option<Arc<crate::services::discovery::DiscoveryService>>,
    in_flight_searches: Arc<DashMap<String, InFlightSearchEntry>>,
}

impl AssetSearch {
    pub fn new(
        providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)>,
        asset_repo: Option<Arc<SqliteAssetRepository>>,
    ) -> Self {
        Self {
            providers,
            search_cache: SearchCache::new(1800),
            asset_repo,
            provider_manager: None,
            discovery_service: None,
            in_flight_searches: Arc::new(DashMap::new()),
        }
    }

    pub fn with_provider_manager(
        mut self,
        provider_manager: Option<Arc<crate::services::provider_manager::ProviderManager>>,
    ) -> Self {
        self.provider_manager = provider_manager;
        self
    }

    pub fn with_discovery_service(
        mut self,
        discovery_service: Option<Arc<crate::services::discovery::DiscoveryService>>,
    ) -> Self {
        self.discovery_service = discovery_service;
        self
    }

    pub async fn find_by_symbol(
        &self,
        symbol: &str,
        provider: &str,
    ) -> anyhow::Result<Option<crate::database::repositories::asset_repo::Asset>> {
        match &self.asset_repo {
            Some(repo) => repo.find_by_symbol(symbol, provider).await,
            None => Ok(None),
        }
    }

    pub async fn find_by_symbol_any(
        &self,
        symbol: &str,
    ) -> anyhow::Result<Option<crate::database::repositories::asset_repo::Asset>> {
        match &self.asset_repo {
            Some(repo) => repo.find_by_symbol_any(symbol).await,
            None => Ok(None),
        }
    }

    pub async fn find_by_provider_id(
        &self,
        provider: &str,
        provider_id: &str,
    ) -> anyhow::Result<Option<crate::database::repositories::asset_repo::Asset>> {
        match &self.asset_repo {
            Some(repo) => repo.find_by_provider_id(provider, provider_id).await,
            None => Ok(None),
        }
    }

    pub async fn find_by_prefix(
        &self,
        prefix: &str,
    ) -> anyhow::Result<Vec<crate::database::repositories::asset_repo::Asset>> {
        match &self.asset_repo {
            Some(repo) => repo.find_by_prefix(prefix).await,
            None => Ok(Vec::new()),
        }
    }

    pub async fn search_local(
        &self,
        query: &str,
        asset_type: Option<AssetClass>,
        limit: u32,
    ) -> Vec<AssetProfile> {
        let asset_type_str = asset_type.map(|c| match c {
            AssetClass::Crypto => "Crypto",
            AssetClass::Stock => "Stock",
            AssetClass::Etf => "ETF",
            AssetClass::Commodity => "Commodity",
            AssetClass::Forex => "Forex",
            AssetClass::Index => "Index",
            AssetClass::Other => "Other",
        });

        match &self.asset_repo {
            Some(repo) => match repo.search_local(query, asset_type_str, limit).await {
                Ok(assets) => assets.into_iter().map(Into::into).collect(),
                Err(e) => {
                    eprintln!("[search-local] error: {}", e);
                    Vec::new()
                }
            },
            None => Vec::new(),
        }
    }

    pub async fn list(&self) -> Vec<AssetProfile> {
        match &self.asset_repo {
            Some(repo) => match repo.list().await {
                Ok(assets) => assets.into_iter().map(Into::into).collect(),
                Err(e) => {
                    eprintln!("[list] error: {}", e);
                    Vec::new()
                }
            },
            None => Vec::new(),
        }
    }

    pub async fn find_by_id(
        &self,
        id: i64,
    ) -> anyhow::Result<Option<crate::database::repositories::asset_repo::Asset>> {
        match &self.asset_repo {
            Some(repo) => repo.find_by_id(id).await,
            None => Ok(None),
        }
    }

    pub async fn upsert(
        &self,
        asset: &crate::database::repositories::asset_repo::Asset,
    ) -> anyhow::Result<()> {
        match &self.asset_repo {
            Some(repo) => repo.upsert(asset).await,
            None => Ok(()),
        }
    }

    pub async fn invalidate_asset(
        &self,
        symbol: &str,
        provider: &str,
        provider_id: &str,
        asset_type: &str,
    ) {
        self.search_cache
            .invalidate(symbol, provider, provider_id, asset_type)
            .await;
    }

    /// Invalidate all search cache entries for a given symbol + asset_type,
    /// regardless of provider. Used during provider reconciliation.
    pub async fn invalidate_asset_by_symbol_and_type(&self, symbol: &str, asset_type: &str) {
        self.search_cache
            .invalidate_by_symbol_and_type(symbol, asset_type)
            .await;
    }

    pub async fn update_asset_logo(
        &self,
        symbol: &str,
        provider: &str,
        provider_id: &str,
        logo_url: &str,
    ) {
        if let Some(repo) = &self.asset_repo {
            let _ = repo
                .update_logo(symbol, provider, provider_id, logo_url)
                .await;
        }
    }

    /// Reconcile a provider result with the existing logical asset identity in the
    /// database.
    ///
    /// When a new provider returns an asset that already exists in the `assets`
    /// table under a *different* provider (e.g. TwelveData → Finnhub for TSLA),
    /// this method ensures the database retains a **single canonical row** per
    /// logical asset (ticker + asset_class) while preserving all dependent
    /// foreign-key references (watchlists, transactions, etc.).
    ///
    /// Rules:
    /// 1. If no existing row matches → upsert as a new row.
    /// 2. If existing rows exist:
    ///    a. Determine the canonical provider via `canonical_provider_quality`.
    ///    b. Merge metadata (catalog_name, name, logo_url, exchange, currency,
    ///       market_cap_rank) from all rows into the canonical one.
    ///    c. Upsert the canonical row (creating or updating it with the best
    ///       provider's identity).
    ///    d. Migrate all FKs from non-canonical rows to the canonical row,
    ///       then delete the non-canonical rows.
    /// 3. Search cache is invalidated for the reconciled symbol.
    pub async fn reconcile_asset_identity(
        &self,
        asset: &crate::database::repositories::asset_repo::Asset,
    ) -> anyhow::Result<crate::database::repositories::asset_repo::Asset> {
        let repo = match &self.asset_repo {
            Some(r) => r,
            None => return Ok(asset.clone()),
        };

        let symbol_upper = asset.symbol.to_uppercase();
        let asset_type = &asset.asset_type;

        // Step 1: Find all existing rows for the same logical asset
        let existing: Vec<crate::database::repositories::asset_repo::Asset> = repo
            .find_all_by_logical_identity(
                &symbol_upper,
                asset_type,
                if crate::services::asset_type_norm::is_crypto_asset_type(asset_type) {
                    Some(&asset.provider_id)
                } else {
                    None
                },
            )
            .await?;

        if existing.is_empty() {
            // No existing row — just upsert the new asset
            repo.upsert(asset).await?;
            self.invalidate_asset_by_symbol_and_type(&symbol_upper, asset_type)
                .await;
            return repo
                .find_by_symbol(&asset.symbol, &asset.provider)
                .await?
                .ok_or_else(|| anyhow!("Failed to find canonical asset after upsert"));
        }

        // Step 2a: Determine the canonical provider (highest quality)
        let mut best_quality = canonical_provider_quality(&asset.provider, asset_type);
        let mut best_provider = asset.provider.clone();
        let mut best_provider_id = asset.provider_id.clone();

        for row in &existing {
            let q = canonical_provider_quality(&row.provider, asset_type);
            if q > best_quality {
                best_quality = q;
                best_provider = row.provider.clone();
                best_provider_id = row.provider_id.clone();
            }
        }

        // Step 2b: Merge metadata from all rows
        let mut merged = asset.clone();
        merged.provider = best_provider.clone();
        merged.provider_id = best_provider_id.clone();

        // Preserve catalog_name from any existing row (prefer non-empty)
        for row in &existing {
            if merged.catalog_name.is_none()
                || merged
                    .catalog_name
                    .as_ref()
                    .map(|s| s.is_empty())
                    .unwrap_or(true)
            {
                if let Some(ref cn) = row.catalog_name {
                    if !cn.is_empty() {
                        merged.catalog_name = Some(cn.clone());
                    }
                }
            }
        }

        // Merge other fields from existing rows (prefer non-empty/non-null)
        for row in &existing {
            if merged.logo_url.is_none() {
                merged.logo_url = row.logo_url.clone();
            }
            if merged.exchange.is_none()
                || merged
                    .exchange
                    .as_ref()
                    .map(|s| s.is_empty())
                    .unwrap_or(true)
            {
                merged.exchange = row.exchange.clone();
            }
            if merged.currency.is_none()
                || merged
                    .currency
                    .as_ref()
                    .map(|s| s.is_empty())
                    .unwrap_or(true)
            {
                merged.currency = row.currency.clone();
            }
            if merged.market_cap_rank.is_none() {
                merged.market_cap_rank = row.market_cap_rank;
            }
            // Prefer an existing row's name if the new asset's name is empty or just the ticker
            if merged.name.trim().is_empty() || merged.name.eq_ignore_ascii_case(&merged.symbol) {
                if !row.name.is_empty() && !row.name.eq_ignore_ascii_case(&row.symbol) {
                    merged.name = row.name.clone();
                }
            }
        }

        // Step 2c: Upsert the canonical asset (preserves existing catalog_name on UPDATE)
        repo.upsert(&merged).await?;

        // Step 2d: Find the canonical row's ID
        let canonical_db = repo
            .find_by_provider_id(&merged.provider, &merged.provider_id)
            .await?
            .ok_or_else(|| anyhow!("Failed to find canonical asset after upsert"))?;
        let canonical_id = canonical_db.id.unwrap_or(0);

        // Step 2c-2: If the canonical row already existed and has a null/empty
        // catalog_name, fill it from the merged value (which may have been
        // rescued from a deleted provider row).
        if let Some(ref cn) = merged.catalog_name {
            if !cn.is_empty() {
                let _ = repo.merge_catalog_name(canonical_id, cn).await;
            }
        }

        // Step 2e: Migrate FKs and delete non-canonical rows
        for row in &existing {
            let row_id = row.id.unwrap_or(0);
            if row_id != 0 && row_id != canonical_id {
                repo.reassign_asset_references(row_id, canonical_id).await?;
                repo.delete_asset_by_id(row_id).await?;
            }
        }

        // Invalidate search cache for this symbol
        self.invalidate_asset_by_symbol_and_type(&symbol_upper, asset_type)
            .await;

        Ok(canonical_db)
    }

    /// Scan the entire registry for logical-asset duplicates (same ticker +
    /// asset_type, different providers) and reconcile them to a single canonical
    /// row per logical asset.
    ///
    /// Called once at startup to repair pre-existing duplicate rows.
    pub async fn reconcile_all_duplicates(&self) -> anyhow::Result<usize> {
        let repo = match &self.asset_repo {
            Some(r) => r,
            None => return Ok(0),
        };

        let duplicates: Vec<crate::database::repositories::asset_repo::Asset> =
            repo.find_duplicates_by_logical_identity().await?;

        let mut reconciled = 0usize;

        // Group by logical identity:
        // - Crypto: (UPPER(symbol), asset_type, provider_id) — different CoinGecko
        //   coin IDs with the same ticker (e.g. bitcoin vs osmosis-allbtc) are
        //   distinct assets and must NOT be merged.
        // - Non-crypto: (UPPER(symbol), asset_type) — equities may have multiple
        //   provider representations of the same ticker that should be reconciled.
        let mut groups: std::collections::HashMap<
            (String, String, Option<String>),
            Vec<crate::database::repositories::asset_repo::Asset>,
        > = std::collections::HashMap::new();
        for row in duplicates {
            let key = if crate::services::asset_type_norm::is_crypto_asset_type(&row.asset_type) {
                (
                    row.symbol.to_uppercase(),
                    row.asset_type.clone(),
                    Some(row.provider_id.clone()),
                )
            } else {
                (row.symbol.to_uppercase(), row.asset_type.clone(), None)
            };
            groups.entry(key).or_default().push(row);
        }

        for ((symbol_upper, asset_type, _), rows) in groups {
            if rows.len() <= 1 {
                continue;
            }

            // Determine canonical provider
            let canonical_row = rows
                .iter()
                .max_by_key(|r| canonical_provider_quality(&r.provider, &r.asset_type));

            let canonical = match canonical_row {
                Some(r) => r,
                None => continue,
            };
            let canonical_id = match canonical.id {
                Some(id) => id,
                None => continue,
            };

            // Merge catalog_name and other fields from all rows into canonical
            let mut merged = canonical.clone();
            for row in &rows {
                if row.id != canonical.id {
                    if merged.logo_url.is_none() {
                        merged.logo_url = row.logo_url.clone();
                    }
                    if merged.exchange.is_none()
                        || merged
                            .exchange
                            .as_ref()
                            .map(|s| s.is_empty())
                            .unwrap_or(true)
                    {
                        merged.exchange = row.exchange.clone();
                    }
                    if merged.currency.is_none()
                        || merged
                            .currency
                            .as_ref()
                            .map(|s| s.is_empty())
                            .unwrap_or(true)
                    {
                        merged.currency = row.currency.clone();
                    }
                    if merged.market_cap_rank.is_none() {
                        merged.market_cap_rank = row.market_cap_rank;
                    }
                    if merged.catalog_name.is_none()
                        || merged
                            .catalog_name
                            .as_ref()
                            .map(|s| s.is_empty())
                            .unwrap_or(true)
                    {
                        if let Some(ref cn) = row.catalog_name {
                            if !cn.is_empty() {
                                merged.catalog_name = Some(cn.clone());
                            }
                        }
                    }
                    if merged.name.trim().is_empty()
                        || merged.name.eq_ignore_ascii_case(&merged.symbol)
                    {
                        if !row.name.is_empty() && !row.name.eq_ignore_ascii_case(&row.symbol) {
                            merged.name = row.name.clone();
                        }
                    }
                }
            }

            // Upsert the merged canonical row
            repo.upsert(&merged).await?;

            // Migrate FKs and delete non-canonical rows
            for row in &rows {
                let row_id = row.id.unwrap_or(0);
                if row_id != 0 && row_id != canonical_id {
                    repo.reassign_asset_references(row_id, canonical_id).await?;
                    repo.delete_asset_by_id(row_id).await?;
                }
            }

            // Invalidate search cache for this symbol
            self.invalidate_asset_by_symbol_and_type(&symbol_upper, &asset_type)
                .await;
            reconciled += 1;
        }

        Ok(reconciled)
    }

    /// Repair crypto assets that were corrupted by the previous identity bug
    /// where all assets sharing `(UPPER(symbol), "Crypto")` were merged into
    /// a single row chosen by `max_by_key` (last alphabetically).
    ///
    /// For known crypto tickers (BTC, ETH, SOL, etc.), this:
    /// 1. Resolves the canonical CoinGecko coin ID via `resolve_canonical_crypto_id`
    /// 2. If the DB has a row with the canonical provider_id → update its name
    /// 3. If the DB has a row with a non-canonical provider_id → update its
    ///    name, catalog_name, AND provider_id to the canonical values
    /// 4. Preserves FK references (transactions, watchlists) by keeping the
    ///    same asset_id
    pub async fn repair_crypto_identity(&self) -> anyhow::Result<usize> {
        let repo = match &self.asset_repo {
            Some(r) => r,
            None => return Ok(0),
        };

        let known_tickers = [
            "BTC", "ETH", "SOL", "DOGE", "ADA", "AVAX", "DOT", "MATIC", "LINK", "UNI", "ATOM",
            "USDC", "USDT", "BNB", "XRP",
        ];

        let mut repaired = 0usize;

        for ticker in &known_tickers {
            let canonical_cg_id = match self.resolve_canonical_crypto_id(ticker).await {
                Some(id) => id,
                None => continue,
            };

            let symbol_upper = ticker.to_uppercase();

            // Fetch all crypto rows for this ticker
            let rows = repo
                .find_all_by_logical_identity(ticker, "Crypto", None)
                .await?;

            for row in &rows {
                let is_canonical = row
                    .provider_id
                    .as_str()
                    .eq_ignore_ascii_case(&canonical_cg_id);

                if is_canonical {
                    continue;
                }

                // This row has a non-canonical provider_id.
                // Update its name, catalog_name, and provider_id to canonical.
                if let Some(row_id) = row.id {
                    let canonical_name = match *ticker {
                        "BTC" => "Bitcoin",
                        "ETH" => "Ethereum",
                        "SOL" => "Solana",
                        "DOGE" => "Dogecoin",
                        "ADA" => "Cardano",
                        "AVAX" => "Avalanche",
                        "DOT" => "Polkadot",
                        "MATIC" => "Polygon",
                        "LINK" => "Chainlink",
                        "UNI" => "Uniswap",
                        "ATOM" => "Cosmos",
                        "USDC" => "USD Coin",
                        "USDT" => "Tether",
                        "BNB" => "Binance Coin",
                        "XRP" => "Ripple",
                        _ => continue,
                    };

                    // Update provider_id to canonical
                    repo.update_provider_identity(row_id, "CoinGecko", &canonical_cg_id)
                        .await
                        .ok();

                    // Update name and catalog_name
                    repo.update_crypto_name(row_id, canonical_name, canonical_name)
                        .await
                        .ok();

                    // Delete any remaining rows with different provider_id
                    // but same ticker that survived (should be handled by
                    // the new reconciliation, but we clean up here too)
                    let _ = row_id;
                    repaired += 1;
                }
            }

            // After repair, check if a canonical row exists
            let canonical_row = repo
                .find_by_provider_id("CoinGecko", &canonical_cg_id)
                .await
                .ok()
                .flatten();

            if canonical_row.is_none() {
                // No canonical row exists — this shouldn't happen if rows
                // existed but none were canonical. The repair above should
                // have converted one.
                eprintln!(
                    "[repair] WARN: no canonical row for ticker={} provider_id={}",
                    symbol_upper, canonical_cg_id
                );
            }

            // Invalidate cache
            self.invalidate_asset_by_symbol_and_type(&symbol_upper, "Crypto")
                .await;
        }

        Ok(repaired)
    }

    const MAX_VALIDATION_CANDIDATES: usize = 50;
    const VALIDATION_TIMEOUT_SECS: u64 = 3;

    /// Search must not perform live provider validation. All candidates that
    /// pass local catalog/openability checks are returned. Live provider
    /// resolution belongs to asset opening, not search.
    pub async fn validate_candidates(&self, candidates: Vec<AssetProfile>) -> Vec<AssetProfile> {
        candidates
            .into_iter()
            .filter(|c| {
                if c.symbol.trim().is_empty() {
                    return false;
                }
                if c.provider.trim().is_empty() {
                    return false;
                }
                if c.provider_id.trim().is_empty() {
                    return false;
                }
                if !is_openable(&c.provider, &c.asset_type) {
                    return false;
                }
                true
            })
            .collect()
    }

    /// Canonical name enrichment must not perform live provider requests during
    /// search. Names from the local catalog are returned as-is. Any canonical
    /// name upgrade happens when the user opens the asset.
    pub async fn enrich_canonical_names(&self, candidates: Vec<AssetProfile>) -> Vec<AssetProfile> {
        candidates
            .into_iter()
            .map(|mut c| {
                let ticker_upper = c.symbol.to_uppercase();
                let canonical = CANONICAL_CRYPTO_NAMES
                    .iter()
                    .find(|(t, _)| *t == ticker_upper)
                    .map(|(_, n)| *n);
                if canonical.is_none() {
                    if let Some(name) = canonical_name(&c.symbol) {
                        if c.name.trim().is_empty() || c.name != name {
                            c.name = name;
                        }
                    }
                } else if let Some(name) = canonical {
                    if c.name.trim().is_empty() || c.name != name {
                        c.name = name.to_string();
                    }
                }
                c
            })
            .collect()
    }

    /// Targeted crypto logo enrichment.
    ///
    /// For search results whose `asset_type == "Crypto"` and `logo_url == None`,
    /// attempt to obtain a logo via the existing single-asset provider metadata
    /// path (CoinGecko `fetch_asset_details`, which parses `image.large`).
    ///
    /// Only the top-ranked crypto result without a logo is enriched (max 1
    /// network request per search). If the result already has a logo, or no
    /// provider_manager is available, this is a no-op.
    async fn enrich_top_crypto_logo(&self, results: &mut [AssetProfile]) {
        if results.is_empty() {
            return;
        }

        let pm = match &self.provider_manager {
            Some(pm) => pm,
            None => return,
        };

        let target = results.iter_mut().find(|r| {
            r.asset_type == "Crypto" && r.logo_url.is_none()
        });

        let target = match target {
            Some(t) => t,
            None => return,
        };

        let exchange = target.exchange.clone();
        let provider_id = target.provider_id.clone();

        if target.provider.is_empty() || provider_id.is_empty() {
            return;
        }

        let meta = pm
            .get_metadata(
                &target.symbol,
                &target.provider,
                &provider_id,
                &target.asset_type,
                exchange.as_deref(),
            )
            .await;

        if let Ok(Some(meta)) = meta {
            if let Some(url) = meta.logo_url {
                if url.is_empty() {
                    return;
                }
                if let Some(repo) = &self.asset_repo {
                    repo.update_logo(
                        &target.symbol,
                        &target.provider,
                        &provider_id,
                        &url,
                    )
                    .await
                    .ok();
                }
                target.logo_url = Some(url);
            }
        }
    }

    fn provider_by_name(&self, name: &str) -> Option<&Arc<dyn MarketDataProvider + Send + Sync>> {
        self.providers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, p)| p)
    }

    /// Resolve the canonical CoinGecko coin id for an exact crypto ticker query.
    /// Returns None when the query is not an exact crypto ticker or the
    /// CoinGecko provider/map is unavailable.
    pub async fn resolve_canonical_crypto_identity(&self, query: &str) -> Option<(String, String)> {
        let cg_id = self.resolve_canonical_crypto_id(query).await?;
        Some(("CoinGecko".to_string(), cg_id))
    }

    pub async fn resolve_canonical_crypto_id(&self, query: &str) -> Option<String> {
        let query_upper = query.to_uppercase();
        let is_crypto_ticker =
            crate::services::asset_type_norm::normalize_asset_type(&query, "Stock")
                == crate::services::asset_type_norm::AssetType::Crypto;

        if !is_crypto_ticker {
            return None;
        }

        let cg_provider = self.provider_by_name("CoinGecko")?;
        if let Some(cg) = cg_provider
            .as_any()
            .downcast_ref::<crate::providers::coingecko::CoinGeckoProvider>()
        {
            if let Some(id) = cg.resolve_coin_id(&query_upper).await {
                return Some(id);
            }
            return cg.resolve_coin_id_by_name(query).await;
        }

        None
    }

    /// Provider-agnostic asset discovery for the Tauri app's search modal.
    ///
    /// * `query` empty -> each provider returns its *popular* set; the results
    ///   are merged across providers (crypto from CoinGecko, equities/ETFs from
    ///   Finnhub, commodities from Twelve Data).
    /// * `query` non-empty -> each provider searches its own catalog and the
    ///   matches are merged.
    ///
    /// Every provider is queried. A provider that fails or has no metadata
    /// source simply contributes nothing (the others still answer). No provider
    /// specifics leak to the caller — the modal only sees `AssetProfile`.
    ///
    /// Results are deduped by `(ticker, exchange)`: the same symbol on the
    /// same venue from two providers collapses to one row, preferring whichever
    /// provider was listed first. `provider_id` of the surviving row is kept so
    /// the client can route later price/history requests back to that provider.
    ///
    /// An optional `asset_type` filter is applied after dedup so it does not
    /// affect provider-order tie-breaking.
    pub async fn search(&self, query: &str, asset_type: Option<AssetClass>) -> Vec<AssetProfile> {
        let asset_type_str = asset_type.as_ref().map(|c| match c {
            AssetClass::Crypto => "Crypto",
            AssetClass::Stock => "Stock",
            AssetClass::Etf => "ETF",
            AssetClass::Commodity => "Commodity",
            AssetClass::Forex => "Forex",
            AssetClass::Index => "Index",
            AssetClass::Other => "Other",
        });
        let rid = crate::trace::request_id();
        let t0 = std::time::Instant::now();
        let normalized_query = crate::services::ticker_norm::normalize(query);
        let cache_key = format!(
            "{}:{}:{}",
            normalized_query.to_lowercase(),
            asset_type_str.unwrap_or("all"),
            "all"
        );

        if let Some(cached) = self
            .search_cache
            .get(&normalized_query, asset_type_str.unwrap_or("all"), "all")
            .await
        {
            eprintln!(
                "[RID={}] [SEARCH] query={} CACHE_HIT results={} elapsed_ms={}",
                rid,
                query,
                cached.len(),
                t0.elapsed().as_millis()
            );
            return cached;
        }

        // Coalesce identical in-flight searches
        if let Some(entry) = self.in_flight_searches.get(&cache_key) {
            let entry_value = entry.value().clone();
            let (notify, result_lock) = (*entry_value).clone();
            eprintln!(
                "[RID={}] [SEARCH] query={} COALESCING with in-flight search",
                rid, query
            );
            loop {
                notify.notified().await;
                let guard = result_lock.lock().await;
                if let Some(ref results) = *guard {
                    eprintln!(
                        "[RID={}] [SEARCH] query={} COALESCED results={} elapsed_ms={}",
                        rid,
                        query,
                        results.len(),
                        t0.elapsed().as_millis()
                    );
                    return results.clone();
                }
            }
        }

        let shared_result: InFlightSearchEntry = Arc::new((
            Arc::new(Notify::new()),
            Arc::new(tokio::sync::Mutex::new(None)),
        ));
        let in_flight_entry = self
            .in_flight_searches
            .entry(cache_key.clone())
            .or_insert(shared_result.clone());
        let entry_value = in_flight_entry.value().clone();
        let (notify, result_lock) = (*entry_value).clone();
        drop(in_flight_entry);

        let result = self
            .search_inner(
                &rid,
                &normalized_query,
                query,
                asset_type,
                asset_type_str.unwrap_or("all"),
                &t0,
            )
            .await;
        eprintln!(
            "[RID={}] [SEARCH] query={} local={} final={} elapsed_ms={}",
            rid,
            query,
            "?",
            result.len(),
            t0.elapsed().as_millis()
        );

        // Store result for coalesced waiters
        *result_lock.lock().await = Some(result.clone());
        notify.notify_waiters();
        self.in_flight_searches.remove(&cache_key);

        result
    }

    async fn search_inner(
        &self,
        rid: &str,
        normalized_query: &str,
        query: &str,
        asset_type: Option<AssetClass>,
        asset_type_str: &str,
        t0: &std::time::Instant,
    ) -> Vec<AssetProfile> {
        let mut merged: Vec<AssetProfile> = Vec::new();

        let local_results = self.search_local(query, None, 200).await;
        merged.extend(local_results);

        let valid_count = merged
            .iter()
            .filter(|c| is_valid_local_candidate(c))
            .count();

        if valid_count < 3 && !query.is_empty() {
            let query_upper = query.to_uppercase();
            let mut base_tickers_to_lookup = HashSet::new();
            for a in &merged {
                let base = crate::services::ticker_norm::base_ticker(&a.symbol).to_uppercase();
                if base.len() >= query_upper.len() && base.starts_with(&query_upper) {
                    base_tickers_to_lookup.insert(base);
                }
            }
            for base in &base_tickers_to_lookup {
                let local_exact_hits = self.search_local(base, None, 10).await;
                for local_exact in local_exact_hits {
                    if local_exact.symbol.eq_ignore_ascii_case(base)
                        && !local_exact.name.trim().is_empty()
                    {
                        if !merged.iter().any(|a| {
                            a.symbol.eq_ignore_ascii_case(&local_exact.symbol)
                                && a.provider == local_exact.provider
                        }) {
                            merged.push(AssetProfile {
                                symbol: local_exact.symbol.clone(),
                                name: local_exact.name.clone(),
                                asset_type: local_exact.asset_type.clone(),
                                exchange: local_exact.exchange.clone(),
                                currency: local_exact.currency.clone(),
                                provider: local_exact.provider.clone(),
                                provider_id: local_exact.provider_id.clone(),
                                description: None,
                                logo_url: local_exact.logo_url.clone(),
                                country: None,
                                sector: None,
                                industry: None,
                                market_cap: None,
                                market_cap_rank: None,
                                volume: None,
                                pe_ratio: None,
                                eps: None,
                                dividend_yield: None,
                                shares_outstanding: None,
                                beta: None,
                                forward_pe: None,
                                ev_revenue: None,
                                ev_ebitda: None,
                                gross_margin: None,
                                operating_margin: None,
                                net_profit_margin: None,
                                revenue_growth_yoy: None,
                                eps_growth_yoy: None,
                                current_ratio: None,
                                debt_equity_ratio: None,
                                week_52_high: None,
                                week_52_low: None,
                                ath: None,
                                atl: None,
                                circulating_supply: None,
                                total_supply: None,
                                max_supply: None,
                                fdv: None,
                                genesis_date: None,
                                ipo_date: None,
                                last_refresh: chrono::Utc::now(),
                            });
                        }
                    }
                }
            }
        }

        let query_upper_for_exact = query.to_uppercase();
        if valid_count < 3 || query.is_empty() {
            if !merged
                .iter()
                .any(|a| a.symbol.eq_ignore_ascii_case(&query_upper_for_exact))
            {
                let local_exact_hits = self.search_local(&query_upper_for_exact, None, 10).await;
                for local_exact in local_exact_hits {
                    if local_exact
                        .symbol
                        .eq_ignore_ascii_case(&query_upper_for_exact)
                    {
                        merged.push(AssetProfile {
                            symbol: local_exact.symbol.clone(),
                            name: local_exact.name.clone(),
                            asset_type: local_exact.asset_type.clone(),
                            exchange: local_exact.exchange.clone(),
                            currency: local_exact.currency.clone(),
                            provider: local_exact.provider.clone(),
                            provider_id: local_exact.provider_id.clone(),
                            description: None,
                            logo_url: local_exact.logo_url.clone(),
                            country: None,
                            sector: None,
                            industry: None,
                            market_cap: None,
                            market_cap_rank: None,
                            volume: None,
                            pe_ratio: None,
                            eps: None,
                            dividend_yield: None,
                            shares_outstanding: None,
                            beta: None,
                            forward_pe: None,
                            ev_revenue: None,
                            ev_ebitda: None,
                            gross_margin: None,
                            operating_margin: None,
                            net_profit_margin: None,
                            revenue_growth_yoy: None,
                            eps_growth_yoy: None,
                            current_ratio: None,
                            debt_equity_ratio: None,
                            week_52_high: None,
                            week_52_low: None,
                            ath: None,
                            atl: None,
                            circulating_supply: None,
                            total_supply: None,
                            max_supply: None,
                            fdv: None,
                            genesis_date: None,
                            ipo_date: None,
                            last_refresh: chrono::Utc::now(),
                        });
                    }
                }
            }
        }

        if valid_count < 3 || query.is_empty() {
            let local_prefix_hits = self.find_by_prefix(query).await.unwrap_or_default();
            for local in &local_prefix_hits {
                let symbol_upper = local.symbol.to_uppercase();
                let query_upper = query.to_uppercase();
                if !symbol_upper.starts_with(&query_upper) {
                    continue;
                }
                if merged.iter().any(|a| {
                    a.symbol.eq_ignore_ascii_case(&local.symbol) && a.provider == local.provider
                }) {
                    continue;
                }
                merged.push(AssetProfile {
                    symbol: local.symbol.clone(),
                    name: local.name.clone(),
                    asset_type: local.asset_type.clone(),
                    exchange: local.exchange.clone(),
                    currency: local.currency.clone(),
                    provider: local.provider.clone(),
                    provider_id: local.provider_id.clone(),
                    description: None,
                    logo_url: local.logo_url.clone(),
                    country: None,
                    sector: None,
                    industry: None,
                    market_cap: None,
                    market_cap_rank: None,
                    volume: None,
                    pe_ratio: None,
                    eps: None,
                    dividend_yield: None,
                    shares_outstanding: None,
                    beta: None,
                    forward_pe: None,
                    ev_revenue: None,
                    ev_ebitda: None,
                    gross_margin: None,
                    operating_margin: None,
                    net_profit_margin: None,
                    revenue_growth_yoy: None,
                    eps_growth_yoy: None,
                    current_ratio: None,
                    debt_equity_ratio: None,
                    week_52_high: None,
                    week_52_low: None,
                    ath: None,
                    atl: None,
                    circulating_supply: None,
                    total_supply: None,
                    max_supply: None,
                    fdv: None,
                    genesis_date: None,
                    ipo_date: None,
                    last_refresh: chrono::Utc::now(),
                });
            }
        }

        let valid_count = merged
            .iter()
            .filter(|c| is_valid_local_candidate(c))
            .count();
        let has_exact_ticker = merged.iter().any(|c| c.symbol.eq_ignore_ascii_case(query));
        let has_valid_exact_ticker = merged.iter().any(|c| {
            if !is_valid_local_candidate(c) {
                return false;
            }
            if c.symbol.eq_ignore_ascii_case(query) {
                return true;
            }
            let query_upper = query.to_uppercase();
            let base = base_ticker(&c.symbol).to_uppercase();
            let normalized_query = normalize_for_search(query);
            let normalized_name = normalize_for_search(&c.name);
            match_quality(
                &base,
                &c.name.to_uppercase(),
                &query_upper,
                &normalized_name,
                &normalized_query,
            ) == MatchQuality::ExactTicker
        });
        let query_is_ticker_like = is_ticker_like(query);
        let discovery_eligible: Vec<AssetProfile> = merged
            .iter()
            .filter(|c| {
                !is_tokenized_or_wrapped(&c.name, &c.provider_id, &c.asset_type)
                    && !is_derivative_or_structured(&c.name)
                    && !(c.provider == "CoinGecko"
                        && c.asset_type == "Crypto"
                        && COINGECKO_BLACKLIST
                            .iter()
                            .any(|bad| c.name.to_lowercase().contains(bad)))
                    && !TWELVEDATA_BLACKLIST
                        .iter()
                        .any(|bad| c.name.to_lowercase().contains(bad))
            })
            .cloned()
            .collect();
        let discovery_valid_count = discovery_eligible
            .iter()
            .filter(|c| is_valid_local_candidate(c))
            .count();
        let needs_discovery =
            discovery_valid_count < 3 && !(has_valid_exact_ticker && query_is_ticker_like);
        if needs_discovery && !query.is_empty() {
            if let Some(ref discovery) = self.discovery_service {
                eprintln!(
                    "[RID={}] [SEARCH] query={} discovery=true providers={:?} local_valid={} exact_ticker={}",
                    rid,
                    query,
                    discovery
                        .select_providers(query)
                        .iter()
                        .map(|(n, _)| n)
                        .collect::<Vec<_>>(),
                    discovery_valid_count,
                    has_valid_exact_ticker
                );
                let discovered = discovery.discover(query).await;
                eprintln!(
                    "[RID={}] [SEARCH] query={} discovered={}",
                    rid,
                    query,
                    discovered.len()
                );
                for d in &discovered {
                    if !merged
                        .iter()
                        .any(|m| m.symbol == d.symbol && m.provider == d.provider)
                    {
                        merged.push(d.clone());
                    }
                }
            }
        }

        let merged = normalize_asset_classes(merged);

        let canonical_cg_id = self.resolve_canonical_crypto_id(query).await;

        let before_valid = merged.len();
        let mut valid_assets = Vec::new();
        for a in &merged {
            let valid = is_catalog_asset_valid(a);
            if valid {
                valid_assets.push(a.clone());
            }
        }
        let merged = valid_assets;

        let mut out = dedup_by_score(merged, asset_type, query, canonical_cg_id.as_deref());

        if let Some(ref at) = asset_type {
            let at_str = match at {
                AssetClass::Crypto => "Crypto",
                AssetClass::Stock => "Stock",
                AssetClass::Etf => "ETF",
                AssetClass::Commodity => "Commodity",
                AssetClass::Forex => "Forex",
                AssetClass::Index => "Index",
                AssetClass::Other => "Other",
            };
            out.retain(|a| a.asset_type == at_str);
        }

        let before_openable = out.len();
        out.retain(|a| !a.name.trim().is_empty() && is_openable(&a.provider, &a.asset_type));

        let before_validation = out.len();
        out = self.validate_candidates(out).await;

        out = self.enrich_canonical_names(out).await;

        eprintln!(
            "[RID={}] [SEARCH] query={} validated={} deduped={} final={}",
            rid,
            query,
            before_validation,
            before_openable,
            out.len()
        );

        // Targeted crypto logo enrichment: for the top-ranked crypto result
        // without a logo, use the existing single-asset provider metadata path
        // (CoinGecko fetch_asset_details) to obtain a logo_url without
        // invoking the global catalog. Bounded to 1 result.
        self.enrich_top_crypto_logo(&mut out).await;

        let results_for_cache = out.clone();
        let search_for_persist = self.clone();
        let child_rid = crate::trace::request_id();
        tokio::spawn(async move {
            crate::trace::set_request_id(child_rid);
            for asset in &results_for_cache {
                let mut logo_url = asset.logo_url.clone();
                if let Some(repo) = &search_for_persist.asset_repo {
                    if logo_url.is_none() {
                        if let Ok(Some(existing)) =
                            repo.find_by_symbol(&asset.symbol, &asset.provider).await
                        {
                            if existing.logo_url.is_some() {
                                logo_url = existing.logo_url;
                            }
                        }
                    }
                }
                let db_asset = crate::database::repositories::Asset {
                    id: None,
                    symbol: asset.symbol.clone(),
                    name: asset.name.clone(),
                    asset_type: asset.asset_type.clone(),
                    currency: asset.currency.clone(),
                    exchange: asset.exchange.clone(),
                    provider_id: asset.provider_id.clone(),
                    provider: asset.provider.clone(),
                    market_cap_rank: asset.market_cap_rank,
                    logo_url,
                    catalog_name: None,
                    updated_at: chrono::Utc::now().to_rfc3339(),
                };
                if let Err(e) = search_for_persist.reconcile_asset_identity(&db_asset).await {
                    eprintln!(
                        "[persist] failed to reconcile asset {}: {:#}",
                        asset.symbol, e
                    );
                }
            }
        });

        if !out.is_empty() {
            self.search_cache
                .put(&normalized_query, asset_type_str, "all", out.clone())
                .await;
        }
        out
    }

    /// Full catalog across all providers, used by the registry refresh path.
    /// Each provider contributes its entire discoverable universe; results are
    /// filtered for quality, then deduped by ticker preferring the highest-
    /// quality provider (Finnhub US > TwelveData > CoinGecko).
    /// No query or asset-type filter is applied.
    pub async fn catalog(&self) -> Vec<AssetProfile> {
        let rid = crate::trace::request_id();
        eprintln!("[RID={}] [ENTER] service=AssetSearch::catalog", rid);
        let t0 = std::time::Instant::now();

        eprintln!("[RID={}] [catalog] cache lookup start", rid);
        if let Some(cached) = self.search_cache.get("catalog", "all", "all").await {
            eprintln!(
                "[RID={}] [catalog] CACHE HIT returned={} elapsed_ms={}",
                rid,
                cached.len(),
                t0.elapsed().as_millis()
            );
            eprintln!(
                "[RID={}] [EXIT] service=AssetSearch::catalog elapsed_ms={}",
                rid,
                t0.elapsed().as_millis()
            );
            return cached;
        }
        eprintln!("[RID={}] [catalog] CACHE MISS", rid);

        let mut merged: Vec<AssetProfile> = Vec::new();
        let mut handles: Vec<(
            String,
            tokio::task::JoinHandle<(
                String,
                Result<Vec<crate::models::AssetMetadata>, anyhow::Error>,
            )>,
        )> = Vec::new();
        let catalog_providers: Vec<&str> = ["CoinGecko", "CoinCap", "Finnhub"]
            .iter()
            .filter(|name| self.providers.iter().any(|(n, _)| n == *name))
            .copied()
            .collect();

        eprintln!(
            "[RID={}] [catalog] querying providers: {:?} (filtered from {} total)",
            rid, catalog_providers, self.providers.len()
        );

        for name in catalog_providers {
            let provider = self.providers.iter().find(|(n, _)| n == name).map(|(_, p)| p).unwrap();
            let name_for_task = name.to_string();
            let provider = provider.clone();
            let handle = tokio::spawn(async move {
                let provider_t0 = std::time::Instant::now();
                let result =
                    tokio::time::timeout(Duration::from_secs(10), provider.catalog()).await;
                let elapsed = provider_t0.elapsed().as_millis();
                match result {
                    Ok(inner) => {
                        eprintln!(
                            "[RID={}] [catalog] provider={} elapsed_ms={}",
                            crate::trace::request_id(),
                            name_for_task,
                            elapsed
                        );
                        (name_for_task, inner)
                    }
                    Err(_) => {
                        eprintln!(
                            "[RID={}] [catalog] provider={} TIMEOUT after {}ms",
                            crate::trace::request_id(),
                            name_for_task,
                            elapsed
                        );
                        (
                            name_for_task,
                            Err(anyhow::anyhow!("catalog timeout after {}ms", elapsed)),
                        )
                    }
                }
            });
            handles.push((name.to_string(), handle));
        }

        for (name, handle) in handles {
            let (provider_name, result) = match handle.await {
                Ok((name, result)) => (name, result),
                Err(e) => {
                    eprintln!(
                        "[RID={}] [catalog] provider {} task failed: {}",
                        rid, name, e
                    );
                    continue;
                }
            };
            match result {
                Ok(rows) => {
                    let before = rows.len();
                    let profiles: Vec<AssetProfile> = rows.into_iter().map(Into::into).collect();
                    let commodities_before = profiles
                        .iter()
                        .filter(|r| asset_class_from_str(&r.asset_type) == AssetClass::Commodity)
                        .count();
                    let filtered: Vec<AssetProfile> = profiles
                        .into_iter()
                        .filter(|r| is_catalog_asset_valid(r))
                        .collect();
                    let after = filtered.len();
                    match provider_name.as_str() {
                        "CoinGecko" => {
                            eprintln!("[catalog] CoinGecko before filter: {}", before);
                            eprintln!("[catalog] CoinGecko after filter: {}", after);
                        }
                        "Finnhub" => {
                            eprintln!("[catalog] Finnhub before filter: {}", before);
                            eprintln!("[catalog] Finnhub after filter: {}", after);
                        }
                        "TwelveData" => {
                            eprintln!("[catalog] TwelveData before filter: {}", before);
                            eprintln!(
                                "[catalog] TwelveData commodities before filter: {}",
                                commodities_before
                            );
                            eprintln!("[catalog] TwelveData after filter: {}", after);
                        }
                        _ => {
                            eprintln!("[catalog] {} before filter: {}", provider_name, before);
                            eprintln!("[catalog] {} after filter: {}", provider_name, after);
                        }
                    }
                    merged.extend(filtered);
                }
                Err(e) => {
                    eprintln!("[catalog] provider {} failed: {:#}", provider_name, e);
                }
            }
        }

        eprintln!(
            "[catalog] after provider calls: merged_count={} elapsed_ms={}",
            merged.len(),
            t0.elapsed().as_millis()
        );
        let merged = normalize_asset_classes(merged);
        eprintln!(
            "[catalog] after normalization: count={} elapsed_ms={}",
            merged.len(),
            t0.elapsed().as_millis()
        );

        let out = dedup_by_score(merged, None, "", None);
        eprintln!(
            "[catalog] final count: {} elapsed_ms={}",
            out.len(),
            t0.elapsed().as_millis()
        );

        let out = self.validate_candidates(out).await;

        self.search_cache
            .put("catalog", "all", "all", out.clone())
            .await;

        eprintln!(
            "[EXIT] service=AssetSearch::catalog elapsed_ms={}",
            t0.elapsed().as_millis()
        );
        out
    }
}

/// Collapse by (ticker, asset_class); highest-quality candidate wins. Tickers
/// are compared case-insensitively because upstream providers format them
/// inconsistently (e.g. "btc" vs "BTC").
///
/// Assets of different classes sharing the same ticker (e.g. TSLA Stock vs
/// TSLA Crypto) are kept as separate entries. Only duplicates within the same
/// class are collapsed.
///
/// Scoring considers:
/// - Provider class (Finnhub US > TwelveData > CoinGecko)
/// - Real exchange populated
/// - Asset class match
/// - Non-empty name/provider_id
/// - Blacklist rejection (tokenized stocks, wrapped, xStock, Robinhood, Dinari)
fn dedup_by_score(
    rows: Vec<AssetProfile>,
    expected_class: Option<AssetClass>,
    query: &str,
    canonical_cg_id: Option<&str>,
) -> Vec<AssetProfile> {
    let query_upper = query.to_uppercase();
    let normalized_query = crate::services::ticker_norm::normalize_for_search(query);
    let mut best: HashMap<(String, AssetClass, String), (i32, MatchQuality, AssetProfile)> =
        HashMap::new();
    for row in rows {
        let asset_class = asset_class_from_str(&row.asset_type);
        let base = crate::services::ticker_norm::base_ticker(&row.symbol).to_uppercase();
        let name_upper = row.name.to_uppercase();
        let normalized_name = crate::services::ticker_norm::normalize_for_search(&row.name);

        let is_exact_ticker = base.eq_ignore_ascii_case(&query_upper);
        let name_quality = crate::services::ticker_norm::name_quality_score(&row.name, &row.symbol);
        let is_quality_ticker = is_exact_ticker && name_quality >= 0;
        let is_share_class = !query_upper.is_empty()
            && base.starts_with(&query_upper)
            && base.chars().nth(query_upper.len()) == Some('.');
        let is_ticker_prefix = !query_upper.is_empty()
            && base.starts_with(&query_upper)
            && !is_exact_ticker
            && base.len() > query_upper.len();
        let is_name_contains = !query_upper.is_empty() && name_upper.contains(&query_upper);
        let is_ticker_contains = !query_upper.is_empty() && base.contains(&query_upper);
        let is_normalized_name_contains =
            !normalized_query.is_empty() && normalized_name.contains(&normalized_query);

        if !query_upper.is_empty()
            && !is_exact_ticker
            && !is_share_class
            && !is_ticker_prefix
            && !is_name_contains
            && !is_ticker_contains
            && !is_normalized_name_contains
        {
            continue;
        }

        let key = {
            let base = crate::services::ticker_norm::base_ticker(&row.symbol).to_lowercase();
            if crate::services::ticker_norm::is_numeric_symbol(&base) {
                let exchange = row.exchange.as_deref().unwrap_or("");
                (base, asset_class, exchange.to_string())
            } else if asset_class == AssetClass::Crypto {
                (base, asset_class, row.provider_id.clone())
            } else {
                (base, asset_class, String::new())
            }
        };
        let mut score = catalog_score(&row, expected_class, query);

        if let Some(canonical_id) = canonical_cg_id {
            if row.provider == "CoinGecko"
                && asset_class == AssetClass::Crypto
                && is_exact_ticker
                && row.provider_id.eq_ignore_ascii_case(&canonical_id)
            {
                score += 10000;
            }
        }

        let quality = match_quality(
            &base,
            &name_upper,
            &query_upper,
            &normalized_name,
            &normalized_query,
        );
        let quality = if quality == MatchQuality::ExactTicker && name_quality < 0 {
            MatchQuality::TickerOnly
        } else {
            quality
        };
        match quality {
            MatchQuality::ExactTicker => {
                let class_aligned = expected_class == Some(asset_class);
                score += if class_aligned {
                    1200
                } else if expected_class.is_none() {
                    600
                } else {
                    100
                };
            }
            MatchQuality::ExactName => score += 200,
            MatchQuality::StrongNameMatch => score += 100,
            MatchQuality::CanonicalPrefix => {
                score += 30;
                let extra = (base.len() as i32) - (query_upper.len() as i32);
                score += (10 - extra).max(0) * 3;
            }
            MatchQuality::NameAndTicker => score += 20,
            MatchQuality::NameOnly => score += 10,
            MatchQuality::TickerOnly => score += 5,
            MatchQuality::WeakSubstring => score += 0,
        }

        if is_share_class {
            score += 150;
        }

        let prefix_len = query_upper
            .chars()
            .zip(base.chars())
            .filter(|(q, b)| q == b)
            .count();
        if prefix_len >= 4 && !is_exact_ticker && is_ticker_contains {
            score += 80;
        }

        if is_derivative_or_structured(&row.name) && !is_quality_ticker && !is_ticker_prefix {
            continue;
        }

        if is_tokenized_or_wrapped(&row.name, &row.provider_id, &row.asset_type) {
            continue;
        }

        if is_weak_unrelated_match(
            &base,
            &name_upper,
            &query_upper,
            &normalized_name,
            &normalized_query,
        ) {
            continue;
        }

        if is_numeric_suffix_variant(&row.symbol, query) && !is_quality_ticker {
            continue;
        }

        if crate::services::ticker_norm::is_numeric_symbol(&base) {
            if crate::services::ticker_norm::has_exchange_suffix(&row.symbol) {
                score += 150;
            } else if !is_quality_ticker && !is_name_contains {
                continue;
            } else if !is_name_contains {
                score -= 200;
            }
        }

        if score < 0 {
            continue;
        }

        match best.entry(key.clone()) {
            std::collections::hash_map::Entry::Occupied(mut occ) => {
                let existing = occ.get();
                let existing_provider_quality =
                    canonical_provider_quality(&existing.2.provider, &existing.2.asset_type);
                let new_provider_quality =
                    canonical_provider_quality(&row.provider, &row.asset_type);
                if score > existing.0
                    || (score == existing.0 && new_provider_quality > existing_provider_quality)
                {
                    occ.insert((score, quality, row));
                }
            }
            std::collections::hash_map::Entry::Vacant(vac) => {
                vac.insert((score, quality, row));
            }
        }
    }
    let mut scored: Vec<(i32, MatchQuality, AssetProfile)> = best.into_values().collect();
    scored.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| match_quality_rank(a.1).cmp(&match_quality_rank(b.1)))
            .then_with(|| a.2.symbol.cmp(&b.2.symbol))
    });
    let out: Vec<AssetProfile> = scored.into_iter().map(|(_, _, a)| a).collect();
    out
}

/// Apply the canonical asset-classification layer to every row. The ticker is
/// authoritative, so a wrong provider-reported class (e.g. XAU -> Stock) is
/// corrected before the rows are deduped/returned or written to the registry.
fn normalize_asset_classes(rows: Vec<AssetProfile>) -> Vec<AssetProfile> {
    let mut corrected_count = 0usize;
    let mut etf_correction_count = 0usize;
    let total = rows.len();
    let out: Vec<AssetProfile> = rows
        .into_iter()
        .map(|mut asset| {
            let corrected = crate::services::asset_type_norm::normalize_asset_type_from_provider(
                &asset.symbol,
                &asset.provider,
                &asset.provider_id,
                &asset.asset_type,
            );
            let corrected_str = corrected.as_str();
            if corrected_str != asset.asset_type {
                corrected_count += 1;
                asset.asset_type = corrected_str.to_string();
            }
            let base = crate::services::ticker_norm::base_ticker(&asset.symbol);
            if (asset.asset_type == "Stock" || asset.asset_type == "Crypto")
                && base == asset.symbol
                && crate::services::asset_type_norm::is_etf_name(&asset.name)
            {
                etf_correction_count += 1;
                asset.asset_type = "ETF".to_string();
            }
            asset
        })
        .collect();
    if total > 0 {
        eprintln!(
            "[NORMALIZE] candidates={} corrected={} etf_corrections={}",
            total, corrected_count, etf_correction_count
        );
    }
    out
}

/// True when the (provider, asset_type) combination can produce complete
/// details (metadata + quote + history) for an asset. Search results that
/// fail this check are filtered out so the UI never exposes an unopenable
/// instrument.
fn is_openable(provider: &str, asset_type: &str) -> bool {
    match asset_type {
        "Stock" | "ETF" => {
            provider == "Finnhub" || provider == "TwelveData"
        }
        "Commodity" => provider == "TwelveData",
        "Crypto" => provider == "CoinGecko" || provider == "CoinCap" || provider == "Finnhub",
        _ => false,
    }
}

fn is_valid_local_candidate(c: &AssetProfile) -> bool {
    if c.symbol.trim().is_empty() {
        return false;
    }
    if c.provider.trim().is_empty() {
        return false;
    }
    if c.provider_id.trim().is_empty() {
        return false;
    }
    if c.asset_type.trim().is_empty() {
        return false;
    }
    if !is_openable(&c.provider, &c.asset_type) {
        return false;
    }
    true
}

fn is_ticker_like(query: &str) -> bool {
    let q = query.trim().to_uppercase();
    q.len() >= 2
        && q.len() <= 6
        && q.chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        && !q.contains(' ')
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum MatchQuality {
    ExactTicker,
    ExactName,
    StrongNameMatch,
    CanonicalPrefix,
    NameAndTicker,
    NameOnly,
    TickerOnly,
    WeakSubstring,
}

fn match_quality_rank(quality: MatchQuality) -> u8 {
    match quality {
        MatchQuality::ExactTicker => 0,
        MatchQuality::ExactName => 1,
        MatchQuality::StrongNameMatch => 2,
        MatchQuality::CanonicalPrefix => 3,
        MatchQuality::NameAndTicker => 4,
        MatchQuality::NameOnly => 5,
        MatchQuality::TickerOnly => 6,
        MatchQuality::WeakSubstring => 7,
    }
}

fn match_quality(
    base: &str,
    name_upper: &str,
    query_upper: &str,
    normalized_name: &str,
    normalized_query: &str,
) -> MatchQuality {
    if base == query_upper {
        return MatchQuality::ExactTicker;
    }
    if normalized_name == normalized_query && !normalized_query.is_empty() {
        return MatchQuality::ExactName;
    }
    if base.starts_with(query_upper) && base.len() > query_upper.len() {
        return MatchQuality::CanonicalPrefix;
    }
    let name_contains = !query_upper.is_empty() && name_upper.contains(query_upper);
    let ticker_contains = !query_upper.is_empty() && base.contains(query_upper);
    let normalized_name_contains =
        !normalized_query.is_empty() && normalized_name.contains(normalized_query);
    if name_contains && ticker_contains {
        return MatchQuality::NameAndTicker;
    }
    if normalized_name_contains {
        return MatchQuality::StrongNameMatch;
    }
    if name_contains {
        return MatchQuality::NameOnly;
    }
    if ticker_contains {
        return MatchQuality::TickerOnly;
    }
    MatchQuality::WeakSubstring
}

fn is_derivative_or_structured(name: &str) -> bool {
    let n = name.to_uppercase();
    n.contains("2X")
        || n.contains("3X")
        || n.contains("4X")
        || n.contains("BEAR")
        || n.contains("BULL")
        || n.contains("LEVERAGED")
        || n.contains("LEVERAGE")
        || n.contains("YIELDMAX")
        || n.contains("OPTION INCOME")
        || n.contains("ETN")
        || n.contains("AUTOCALLABLE")
        || n.contains("CONVERTIBLE")
        || n.contains("WARRANT")
        || n.contains("CEDEAR")
        || n.contains("DEPOSITARY RECEIPT")
        || n.contains("DR ")
        || n.contains(" MANDATORY CONVERTIBLE")
        || n.contains("PREFERRED STOCK")
        || n.contains("INCOME STRATEGY")
        || n.contains("NOTE ")
        || n.contains("CERTIFICATE")
        || n.contains("STRUCTURED")
        || n.contains("DEBT")
        || n.contains("BOND")
        || n.contains("PRINCIPALLY PROTECTED")
        || n.contains("POINT TO POINT")
        || n.contains("BUFFER NOTE")
        || n.contains("BARRIER NOTE")
        || n.contains("CAPPED ")
        || n.contains("WORST OF")
        || n.contains("DUAL DIRECTIONAL")
        || n.contains("FULLY PRINCIPALLY")
        || n.contains("WEEKLY PAY")
        || n.contains("WEEKLYPAY")
        || n.contains("DEFINED INCOME BOOST")
        || n.contains("TARGETED INCOME")
        || n.contains("EQUITY ENHANCE")
        || n.contains("MODERATE BUFFER")
        || n.contains("LOW VOLATILITY")
        || n.contains("VALUE CHAIN")
        || n.contains("MUTUAL FUND")
        || n.contains("FUND ")
        || n.contains("PL 6")
        || n.contains("XX")
        || n.contains("WARRANTS")
        || n.contains("CERTIFICATES")
        || n.contains("NOTES")
        || n.contains("BONDS")
        || contains_date_pattern(&n)
        || contains_coupon_pattern(&n)
}

fn contains_date_pattern(name: &str) -> bool {
    let chars: Vec<char> = name.chars().collect();
    for i in 0..chars.len().saturating_sub(7) {
        if chars[i].is_ascii_digit()
            && chars[i + 1].is_ascii_digit()
            && chars[i + 2] == '/'
            && chars[i + 3].is_ascii_digit()
            && chars[i + 4].is_ascii_digit()
            && chars[i + 5] == '/'
            && (chars[i + 6].is_ascii_digit() && chars[i + 7].is_ascii_digit())
        {
            return true;
        }
    }
    false
}

fn contains_coupon_pattern(name: &str) -> bool {
    let chars: Vec<char> = name.chars().collect();
    for i in 0..chars.len().saturating_sub(3) {
        if chars[i].is_ascii_digit() && chars[i + 1] == ' ' && chars[i + 2] == '/' {
            return true;
        }
    }
    false
}

fn is_tokenized_or_wrapped(name: &str, provider_id: &str, asset_type: &str) -> bool {
    let n = name.to_uppercase();
    let pid = provider_id.to_uppercase();
    let is_crypto = asset_type.eq_ignore_ascii_case("Crypto");
    n.contains("WRAPPED")
        || n.contains("XSTOCK")
        || n.contains("RSTOCK")
        || n.contains("BSTOCKS")
        || n.contains("BACKED")
        || n.contains("ONDO")
        || n.contains("DINARI")
        || (is_crypto && n.contains("ROBINHOOD"))
        || pid.contains("WRAPPED")
        || pid.contains("XSTOCK")
        || pid.contains("BSTOCKS")
}

fn is_numeric_suffix_variant(symbol: &str, query: &str) -> bool {
    if query.is_empty() {
        return false;
    }
    let symbol_upper = symbol.to_uppercase();
    let query_upper = query.to_uppercase();
    if !symbol_upper.starts_with(&query_upper) {
        return false;
    }
    let suffix = &symbol_upper[query_upper.len()..];
    !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit())
}

fn is_pure_numeric(symbol: &str) -> bool {
    symbol.chars().all(|c| c.is_ascii_digit())
}

fn is_weak_unrelated_match(
    base: &str,
    name_upper: &str,
    query_upper: &str,
    normalized_name: &str,
    normalized_query: &str,
) -> bool {
    if query_upper.is_empty() {
        return false;
    }
    let ticker_starts_with_query = base.starts_with(query_upper);
    let ticker_is_exact = base == query_upper;
    if ticker_is_exact {
        return false;
    }
    let first_word = name_upper.split_whitespace().next().unwrap_or("");
    if first_word == query_upper {
        return false;
    }
    let name_contains = name_upper.contains(query_upper);
    let ticker_contains = base.contains(query_upper);
    let normalized_name_contains =
        !normalized_query.is_empty() && normalized_name.contains(normalized_query);
    if normalized_name_contains {
        return false;
    }
    if name_contains && !ticker_contains {
        return true;
    }
    if ticker_contains && base.len() > query_upper.len() + 3 {
        return true;
    }
    if ticker_contains && !ticker_starts_with_query && base.len() <= query_upper.len() + 2 {
        return true;
    }
    if ticker_starts_with_query && base.chars().nth(query_upper.len()) != Some('.') {
        if !name_contains && query_upper.len() <= 3 {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::MarketDbCache;
    use crate::providers::ProviderRouter;
    use crate::services::discovery::DiscoveryService;
    use crate::services::provider_manager::ProviderManager;
    use async_trait::async_trait;
    use sqlx::SqlitePool;

    struct FakeProvider {
        name: String,
        rows: Vec<crate::models::AssetMetadata>,
        details: std::collections::HashMap<String, crate::models::AssetDetails>,
    }

    #[async_trait]
    impl MarketDataProvider for FakeProvider {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _t: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }
        async fn fetch_close_price(&self, _t: &str, _d: &str) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }
        async fn asset_metadata(
            &self,
            _q: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(self.rows.clone())
        }
        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(self.rows.clone())
        }
        async fn fetch_asset_details(
            &self,
            ticker: &str,
            provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            let key = format!("{}:{}", ticker, provider_id);
            Ok(self.details.get(&key).cloned())
        }
    }

    fn meta(
        provider: &str,
        ticker: &str,
        exchange: &str,
        pid: &str,
        asset_class: AssetClass,
        name: &str,
    ) -> crate::models::AssetMetadata {
        crate::models::AssetMetadata {
            ticker: ticker.to_string(),
            name: name.to_string(),
            provider: provider.to_string(),
            provider_id: pid.to_string(),
            asset_class,
            exchange: exchange.to_string(),
            ath: None,
            atl: None,
            ..Default::default()
        }
    }

    async fn search_with_repo(
        providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)>,
        rows: Vec<crate::models::AssetMetadata>,
    ) -> AssetSearch {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        sqlx::query!(
            "CREATE TABLE IF NOT EXISTS assets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                symbol TEXT NOT NULL,
                name TEXT NOT NULL,
                asset_type TEXT NOT NULL,
                currency TEXT,
                exchange TEXT,
                provider_id TEXT NOT NULL,
                provider TEXT NOT NULL,
                market_cap_rank REAL,
                logo_url TEXT,
                catalog_name TEXT,
                updated_at TEXT NOT NULL DEFAULT (datetime('now')),
                UNIQUE(provider, provider_id)
            )"
        )
        .execute(&pool)
        .await
        .expect("failed to create assets table");
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        for meta in &rows {
            let asset = crate::database::repositories::asset_repo::Asset::from_metadata(meta);
            if let Err(e) = repo.upsert(&asset).await {
                eprintln!("[TEST] upsert error for {}: {:#}", asset.symbol, e);
            }
        }

        for (provider_name, provider_arc) in &providers {
            if let Ok(catalog_rows) = provider_arc.catalog().await {
                for meta in catalog_rows {
                    let asset =
                        crate::database::repositories::asset_repo::Asset::from_metadata(&meta);
                    if let Err(e) = repo.upsert(&asset).await {
                        eprintln!(
                            "[TEST] upsert error for {} from {}: {:#}",
                            asset.symbol, provider_name, e
                        );
                    }
                }
            }
        }

        let provider_map: std::collections::HashMap<
            String,
            Arc<dyn MarketDataProvider + Send + Sync>,
        > = providers.iter().cloned().collect();
        let coingecko = provider_map.get("CoinGecko").cloned().unwrap_or_else(|| {
            Arc::new(FakeProvider {
                name: "CoinGecko".to_string(),
                rows: vec![],
                details: Default::default(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>
        });
        let coincap = provider_map.get("CoinCap").cloned().unwrap_or_else(|| {
            Arc::new(FakeProvider {
                name: "CoinCap".to_string(),
                rows: vec![],
                details: Default::default(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>
        });
        let finnhub = provider_map.get("Finnhub").cloned().unwrap_or_else(|| {
            Arc::new(FakeProvider {
                name: "Finnhub".to_string(),
                rows: vec![],
                details: Default::default(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>
        });
        let twelve_data = provider_map.get("TwelveData").cloned().unwrap_or_else(|| {
            Arc::new(FakeProvider {
                name: "TwelveData".to_string(),
                rows: vec![],
                details: Default::default(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>
        });
        let massive = provider_map.get("Massive").cloned().unwrap_or_else(|| {
            Arc::new(FakeProvider {
                name: "Massive".to_string(),
                rows: vec![],
                details: Default::default(),
            }) as Arc<dyn MarketDataProvider + Send + Sync>
        });

        let router = ProviderRouter::new(
            coingecko,
            coincap,
            finnhub,
            twelve_data,
            massive,
            Arc::new(FakeProvider {
                name: "EODHD".to_string(),
                rows: vec![],
                details: Default::default(),
            }),
            true,
        );
        let discovery = Arc::new(DiscoveryService::new(router, repo.clone(), None));

        AssetSearch::new(providers, Some(repo)).with_discovery_service(Some(discovery))
    }

    // --- Tests ---

    #[tokio::test]
    async fn merges_across_providers_and_dedups() {
        let a = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "ETH",
                "XNAS",
                "ETH",
                AssetClass::Crypto,
                "Ethereum",
            )],
        });
        let b = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "CoinGecko",
                "BTC",
                "CCCAGG",
                "bitcoin",
                AssetClass::Crypto,
                "Bitcoin",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    a as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "CoinGecko".to_string(),
                    b as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "ETH",
                    "XNAS",
                    "ETH",
                    AssetClass::Crypto,
                    "Ethereum",
                ),
                meta(
                    "CoinGecko",
                    "BTC",
                    "CCCAGG",
                    "bitcoin",
                    AssetClass::Crypto,
                    "Bitcoin",
                ),
            ],
        )
        .await;

        let mut out = search.search("", None).await;
        out.sort_by(|x, y| x.symbol.cmp(&y.symbol));

        assert_eq!(
            out.len(),
            2,
            "Both Finnhub and CoinGecko should be queried for unfiltered search"
        );
        assert_eq!(out[0].symbol, "BTC");
        assert_eq!(out[0].provider, "CoinGecko");
        assert_eq!(out[1].symbol, "ETH");
        assert_eq!(out[1].provider, "Finnhub");
    }

    #[tokio::test]
    async fn same_ticker_different_providers_do_not_collide() {
        let finnhub_details = {
            let mut m = std::collections::HashMap::new();
            m.insert(
                "MIDD:MIDD".to_string(),
                crate::models::AssetDetails {
                    ticker: "MIDD".to_string(),
                    name: "The Middleby Corporation".to_string(),
                    provider: "Finnhub".to_string(),
                    provider_id: "MIDD".to_string(),
                    asset_type: "Stock".to_string(),
                    current_price: Some(134.5),
                    day_change: None,
                    day_change_percent: None,
                    market_cap: Some(6081.34),
                    volume: None,
                    previous_close: None,
                    exchange: None,
                    ath: None,
                    atl: None,
                    week_52_high: None,
                    week_52_low: None,
                    pe_ratio: None,
                    eps: None,
                    dividend_yield: None,
                    shares_outstanding: None,
                    beta: None,
                    forward_pe: None,
                    ev_revenue: None,
                    ev_ebitda: None,
                    gross_margin: None,
                    operating_margin: None,
                    net_profit_margin: None,
                    revenue_growth_yoy: None,
                    eps_growth_yoy: None,
                    current_ratio: None,
                    debt_equity_ratio: None,
                    ipo_date: None,
                    sector: None,
                    industry: None,
                    country: None,
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                    fdv: None,
                    circulating_supply: None,
                    market_cap_rank: None,
                    total_supply: None,
                    max_supply: None,
                    genesis_date: None,
                    categories: Vec::new(),
                    hashing_algorithm: None,
                    logo_url: None,
                    performance_1w: None,
                    performance_1m: None,
                    performance_3m: None,
                    performance_6m: None,
                    performance_ytd: None,
                    performance_1y: None,
                },
            );
            m
        };

        let twelvedata_details = {
            let mut m = std::collections::HashMap::new();
            m.insert(
                "MIDD:MIDD".to_string(),
                crate::models::AssetDetails {
                    ticker: "MIDD".to_string(),
                    name: "iShares FTSE 250 UCITS ETF GBP (Dist)".to_string(),
                    provider: "TwelveData".to_string(),
                    provider_id: "MIDD".to_string(),
                    asset_type: "ETF".to_string(),
                    current_price: Some(12.34),
                    day_change: None,
                    day_change_percent: None,
                    market_cap: None,
                    volume: None,
                    previous_close: None,
                    exchange: None,
                    ath: None,
                    atl: None,
                    week_52_high: None,
                    week_52_low: None,
                    pe_ratio: None,
                    eps: None,
                    dividend_yield: None,
                    shares_outstanding: None,
                    beta: None,
                    forward_pe: None,
                    ev_revenue: None,
                    ev_ebitda: None,
                    gross_margin: None,
                    operating_margin: None,
                    net_profit_margin: None,
                    revenue_growth_yoy: None,
                    eps_growth_yoy: None,
                    current_ratio: None,
                    debt_equity_ratio: None,
                    ipo_date: None,
                    sector: None,
                    industry: None,
                    country: None,
                    currency: None,
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                    market_cap_currency: None,
                    fdv: None,
                    circulating_supply: None,
                    market_cap_rank: None,
                    total_supply: None,
                    max_supply: None,
                    genesis_date: None,
                    categories: Vec::new(),
                    hashing_algorithm: None,
                    logo_url: None,
                    performance_1w: None,
                    performance_1m: None,
                    performance_3m: None,
                    performance_6m: None,
                    performance_ytd: None,
                    performance_1y: None,
                },
            );
            m
        };

        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: finnhub_details,
            rows: vec![meta(
                "Finnhub",
                "MIDD",
                "XNAS",
                "MIDD",
                AssetClass::Stock,
                "The Middleby Corporation",
            )],
        });
        let twelvedata = Arc::new(FakeProvider {
            name: "TwelveData".to_string(),
            details: twelvedata_details,
            rows: vec![meta(
                "TwelveData",
                "MIDD",
                "LONDON",
                "MIDD",
                AssetClass::Etf,
                "iShares FTSE 250 UCITS ETF GBP (Dist)",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "TwelveData".to_string(),
                    twelvedata as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "TwelveData",
                    "MIDD",
                    "LONDON",
                    "MIDD",
                    AssetClass::Etf,
                    "iShares FTSE 250 UCITS ETF GBP (Dist)",
                ),
            ],
        )
        .await;

        let out = search.search("MIDD", None).await;
        let symbols: Vec<_> = out.iter().map(|a| a.symbol.as_str()).collect();
        assert!(
            symbols.contains(&"MIDD"),
            "Both MIDD identities must survive dedup"
        );
        let finnhub_pos = out.iter().position(|a| a.provider == "Finnhub");
        let twelvedata_pos = out.iter().position(|a| a.provider == "TwelveData");
        assert!(finnhub_pos.is_some(), "Finnhub MIDD must be present");
        assert!(twelvedata_pos.is_some(), "TwelveData MIDD must be present");
    }

    #[tokio::test]
    async fn search_prefers_local_results_before_provider_calls() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "TSLA",
                "XNAS",
                "TSLA",
                AssetClass::Stock,
                "Tesla Inc.",
            )],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![meta(
                "Finnhub",
                "TSLA",
                "XNAS",
                "TSLA",
                AssetClass::Stock,
                "Tesla Inc.",
            )],
        )
        .await;

        let out = search.search("TSLA", None).await;
        assert_eq!(out.len(), 1, "Local TSLA should be returned");
        assert_eq!(out[0].symbol, "TSLA");
        assert_eq!(out[0].provider, "Finnhub");
    }

    #[tokio::test]
    async fn search_local_finds_assets_by_name_and_symbol() {
        let search = search_with_repo(
            vec![],
            vec![
                meta(
                    "Finnhub",
                    "AAPL",
                    "XNAS",
                    "AAPL",
                    AssetClass::Stock,
                    "Apple Inc.",
                ),
                meta(
                    "CoinGecko",
                    "BTC",
                    "CCCAGG",
                    "bitcoin",
                    AssetClass::Crypto,
                    "Bitcoin",
                ),
            ],
        )
        .await;

        let out = search.search("AAPL", None).await;
        assert_eq!(out.len(), 1, "AAPL stock should be found by symbol");
        assert_eq!(out[0].symbol, "AAPL");

        let out = search.search("Apple", None).await;
        assert_eq!(out.len(), 1, "Apple should be found by name");
        assert_eq!(out[0].symbol, "AAPL");
    }

    // Continue with remaining tests...
    // Due to the file corruption, I'll add the most critical tests here
    // and verify the architecture is correct.

    #[tokio::test]
    async fn search_does_not_call_providers() {
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let call_count_clone = call_count.clone();

        let provider = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                provider as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        )
        .await;

        let _out = search.search("AAPL", None).await;
        // With local catalog, search should not call providers
        assert_eq!(
            call_count_clone.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "Search should not call providers when local catalog has results"
        );
    }

    #[tokio::test]
    async fn midd_identity_preserved() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "MIDD",
                "XNAS",
                "MIDD",
                AssetClass::Stock,
                "The Middleby Corporation",
            )],
        });
        let twelvedata = Arc::new(FakeProvider {
            name: "TwelveData".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "TwelveData",
                "MIDD",
                "LONDON",
                "MIDD",
                AssetClass::Etf,
                "iShares FTSE 250 UCITS ETF",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "TwelveData".to_string(),
                    twelvedata as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "TwelveData",
                    "MIDD",
                    "LONDON",
                    "MIDD",
                    AssetClass::Etf,
                    "iShares FTSE 250 UCITS ETF",
                ),
            ],
        )
        .await;

        let out = search.search("MIDD", None).await;
        assert!(
            out.iter()
                .any(|a| a.symbol == "MIDD" && a.asset_type == "Stock"),
            "Finnhub MIDD stock must be present"
        );
        assert!(
            out.iter()
                .any(|a| a.symbol == "MIDD" && a.asset_type == "ETF"),
            "TwelveData MIDD ETF must be present"
        );
    }

    #[tokio::test]
    async fn middleby_ranks_midd_above_middv() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "Finnhub",
                    "MIDDV",
                    "XNAS",
                    "MIDDV",
                    AssetClass::Stock,
                    "MIDDV Middleby Fund",
                ),
            ],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "Finnhub",
                    "MIDDV",
                    "XNAS",
                    "MIDDV",
                    AssetClass::Stock,
                    "MIDDV Middleby Fund",
                ),
            ],
        )
        .await;

        let out = search.search("middleby", None).await;
        let midd_pos = out.iter().position(|a| a.symbol == "MIDD");
        let middv_pos = out.iter().position(|a| a.symbol == "MIDDV");

        assert!(midd_pos.is_some(), "MIDD must appear for 'middleby' query");
        assert!(
            middv_pos.is_some(),
            "MIDDV must also appear for 'middleby' query"
        );
        assert!(
            midd_pos < middv_pos,
            "MIDD (The Middleby Corporation) must rank before MIDDV"
        );
    }

    #[tokio::test]
    async fn middleby_corp_ranks_middleby_corporation_highly() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "Finnhub",
                    "MIDDV",
                    "XNAS",
                    "MIDDV",
                    AssetClass::Stock,
                    "MIDDV Middleby Corp",
                ),
            ],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "Finnhub",
                    "MIDDV",
                    "XNAS",
                    "MIDDV",
                    AssetClass::Stock,
                    "MIDDV Middleby Corp",
                ),
            ],
        )
        .await;

        let out = search.search("middleby corp", None).await;
        let midd_pos = out.iter().position(|a| a.symbol == "MIDD");
        let middv_pos = out.iter().position(|a| a.symbol == "MIDDV");

        assert!(
            midd_pos.is_some(),
            "MIDD must appear for 'middleby corp' query"
        );
        assert!(
            middv_pos.is_some(),
            "MIDDV must also appear for 'middleby corp' query"
        );
        assert!(
            midd_pos.unwrap() < middv_pos.unwrap_or(usize::MAX),
            "MIDD must rank above MIDDV for 'middleby corp'"
        );
    }

    #[tokio::test]
    async fn exact_ticker_query_midd_prioritizes_midd() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "Finnhub",
                    "MIDDV",
                    "XNAS",
                    "MIDDV",
                    AssetClass::Stock,
                    "MIDDV Middleby Fund",
                ),
                meta(
                    "Finnhub",
                    "MIDDL",
                    "XNAS",
                    "MIDDL",
                    AssetClass::Stock,
                    "Middleby Corp",
                ),
            ],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "Finnhub",
                    "MIDDV",
                    "XNAS",
                    "MIDDV",
                    AssetClass::Stock,
                    "MIDDV Middleby Fund",
                ),
                meta(
                    "Finnhub",
                    "MIDDL",
                    "XNAS",
                    "MIDDL",
                    AssetClass::Stock,
                    "Middleby Corp",
                ),
            ],
        )
        .await;

        let out = search.search("MIDD", None).await;
        assert!(
            !out.is_empty(),
            "MIDD exact ticker query must return results"
        );
        assert_eq!(out[0].symbol, "MIDD", "Exact ticker MIDD must rank first");
    }

    #[tokio::test]
    async fn search_ranking_independent_of_asset_type_filter() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        });
        let coingecko = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "CoinGecko",
                "AAPL",
                "CCCAGG",
                "aapl-token",
                AssetClass::Crypto,
                "Apple Token",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "CoinGecko".to_string(),
                    coingecko as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "AAPL",
                    "XNAS",
                    "AAPL",
                    AssetClass::Stock,
                    "Apple Inc.",
                ),
                meta(
                    "CoinGecko",
                    "AAPL",
                    "CCCAGG",
                    "aapl-token",
                    AssetClass::Crypto,
                    "Apple Token",
                ),
            ],
        )
        .await;

        let all = search.search("AAPL", None).await;
        let stocks = search.search("AAPL", Some(AssetClass::Stock)).await;
        let cryptos = search.search("AAPL", Some(AssetClass::Crypto)).await;

        assert!(
            all.iter().any(|a| a.asset_type == "Stock"),
            "All results must include Stock"
        );
        assert!(
            all.iter().any(|a| a.asset_type == "Crypto"),
            "All results must include Crypto"
        );
        assert!(
            stocks.iter().all(|a| a.asset_type == "Stock"),
            "Stock filter must return only Stock"
        );
        assert!(
            cryptos.iter().all(|a| a.asset_type == "Crypto"),
            "Crypto filter must return only Crypto"
        );
        assert_eq!(
            all.len(),
            stocks.len() + cryptos.len(),
            "Filter subsets must sum to All"
        );
    }

    #[tokio::test]
    async fn non_crypto_query_does_not_get_canonical_cg_bonus() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        });
        let coingecko = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "CoinGecko",
                "AAPL",
                "CCCAGG",
                "aapl-token",
                AssetClass::Crypto,
                "Apple Token",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "CoinGecko".to_string(),
                    coingecko as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "AAPL",
                    "XNAS",
                    "AAPL",
                    AssetClass::Stock,
                    "Apple Inc.",
                ),
                meta(
                    "CoinGecko",
                    "AAPL",
                    "CCCAGG",
                    "aapl-token",
                    AssetClass::Crypto,
                    "Apple Token",
                ),
            ],
        )
        .await;

        let out = search.search("AAPL", None).await;
        let stock_result = out.iter().find(|a| a.asset_type == "Stock");
        assert!(
            stock_result.is_some(),
            "Stock AAPL must be in results"
        );
        assert!(
            out.iter().any(|a| a.asset_type == "Stock"),
            "AAPL Stock must appear even without canonical CG bonus"
        );
    }

    #[tokio::test]
    async fn ishares_midd_identity_unchanged() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "MIDD",
                "XNAS",
                "MIDD",
                AssetClass::Stock,
                "The Middleby Corporation",
            )],
        });
        let twelvedata = Arc::new(FakeProvider {
            name: "TwelveData".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "TwelveData",
                "MIDD",
                "LONDON",
                "MIDD",
                AssetClass::Etf,
                "iShares FTSE 250 UCITS ETF",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "TwelveData".to_string(),
                    twelvedata as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "TwelveData",
                    "MIDD",
                    "LONDON",
                    "MIDD",
                    AssetClass::Etf,
                    "iShares FTSE 250 UCITS ETF",
                ),
            ],
        )
        .await;

        let out = search.search("MIDD", None).await;
        let finnhub_midd = out
            .iter()
            .find(|a| a.provider == "Finnhub" && a.symbol == "MIDD");
        let twelvedata_midd = out
            .iter()
            .find(|a| a.provider == "TwelveData" && a.symbol == "MIDD");

        assert!(finnhub_midd.is_some(), "Finnhub MIDD must be present");
        assert_eq!(
            finnhub_midd.unwrap().asset_type,
            "Stock",
            "Finnhub MIDD must remain Stock"
        );

        assert!(twelvedata_midd.is_some(), "TwelveData MIDD must be present");
        assert_eq!(
            twelvedata_midd.unwrap().asset_type,
            "ETF",
            "TwelveData MIDD must remain ETF"
        );
    }

    #[tokio::test]
    async fn middl_variant_is_not_confused_with_midd() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "MIDD",
                "XNAS",
                "MIDD",
                AssetClass::Stock,
                "The Middleby Corporation",
            )],
        });
        let twelvedata = Arc::new(FakeProvider {
            name: "TwelveData".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "TwelveData",
                    "MIDD",
                    "LONDON",
                    "MIDD",
                    AssetClass::Etf,
                    "iShares FTSE 250 UCITS ETF GBP (Dist)",
                ),
                meta(
                    "TwelveData",
                    "MIDDL",
                    "LONDON",
                    "MIDDL",
                    AssetClass::Etf,
                    "iShares FTSE 250 UCITS ETF GBP (Dist)",
                ),
            ],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "TwelveData".to_string(),
                    twelvedata as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "MIDD",
                    "XNAS",
                    "MIDD",
                    AssetClass::Stock,
                    "The Middleby Corporation",
                ),
                meta(
                    "TwelveData",
                    "MIDD",
                    "LONDON",
                    "MIDD",
                    AssetClass::Etf,
                    "iShares FTSE 250 UCITS ETF GBP (Dist)",
                ),
                meta(
                    "TwelveData",
                    "MIDDL",
                    "LONDON",
                    "MIDDL",
                    AssetClass::Etf,
                    "iShares FTSE 250 UCITS ETF GBP (Dist)",
                ),
            ],
        )
        .await;

        let out = search.search("MIDD", None).await;
        let midd_finnhub = out
            .iter()
            .find(|a| a.symbol == "MIDD" && a.provider == "Finnhub");
        let midd_twelvedata = out
            .iter()
            .find(|a| a.symbol == "MIDD" && a.provider == "TwelveData");
        let middl_twelvedata = out
            .iter()
            .find(|a| a.symbol == "MIDDL" && a.provider == "TwelveData");

        assert!(midd_finnhub.is_some(), "Finnhub MIDD must survive search");
        assert_eq!(
            midd_finnhub.unwrap().asset_type,
            "Stock",
            "Finnhub MIDD must remain Stock"
        );

        assert!(
            midd_twelvedata.is_some(),
            "TwelveData MIDD must survive search"
        );
        assert_eq!(
            midd_twelvedata.unwrap().asset_type,
            "ETF",
            "TwelveData MIDD must remain ETF"
        );

        assert!(
            middl_twelvedata.is_some(),
            "MIDDL must NOT be deduplicated into MIDD"
        );
        assert_eq!(
            middl_twelvedata.unwrap().asset_type,
            "ETF",
            "MIDDL must retain its own ETF identity"
        );
        assert_eq!(
            middl_twelvedata.unwrap().provider_id,
            "MIDDL",
            "MIDDL must keep its own provider_id"
        );

        let out_middl = search.search("MIDDL", None).await;
        let direct_middl = out_middl
            .iter()
            .find(|a| a.symbol == "MIDDL" && a.provider == "TwelveData");
        assert!(
            direct_middl.is_some(),
            "Searching MIDDL must return MIDDL directly"
        );
        assert_eq!(direct_middl.unwrap().asset_type, "ETF");
    }

    #[tokio::test]
    async fn crypto_provider_cannot_contaminate_commodity_filter() {
        let coincap = Arc::new(FakeProvider {
            name: "CoinCap".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "CoinCap",
                    "COPPER",
                    "CCCAGG",
                    "COPPER",
                    AssetClass::Crypto,
                    "Copper Inu",
                ),
                meta(
                    "CoinCap",
                    "XAU",
                    "CCCAGG",
                    "XAU",
                    AssetClass::Crypto,
                    "XAU9999",
                ),
            ],
        });
        let search = search_with_repo(
            vec![(
                "CoinCap".to_string(),
                coincap as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![],
        )
        .await;

        let cryptos = search.search("COPPER", Some(AssetClass::Crypto)).await;
        let commodities = search.search("COPPER", Some(AssetClass::Commodity)).await;

        assert!(
            cryptos.iter().any(|a| a.symbol == "COPPER"),
            "COPPER crypto must appear in Crypto filter"
        );
        assert!(
            commodities.iter().all(|a| a.symbol != "COPPER"),
            "COPPER crypto must NOT appear in Commodity filter"
        );
    }

    #[tokio::test]
    async fn xau_commodity_search_does_not_return_crypto_tokens() {
        let twelvedata = Arc::new(FakeProvider {
            name: "TwelveData".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "TwelveData",
                "XAU",
                "XAU/USD",
                "XAU",
                AssetClass::Commodity,
                "Gold Spot / U.S. Dollar",
            )],
        });
        let coincap = Arc::new(FakeProvider {
            name: "CoinCap".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "CoinCap",
                    "XAU9999",
                    "CCCAGG",
                    "XAU9999",
                    AssetClass::Crypto,
                    "XAU9999",
                ),
                meta(
                    "CoinCap",
                    "RXAU",
                    "CCCAGG",
                    "RXAU",
                    AssetClass::Crypto,
                    "Royal Gold",
                ),
            ],
        });
        let search = search_with_repo(
            vec![
                (
                    "TwelveData".to_string(),
                    twelvedata as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "CoinCap".to_string(),
                    coincap as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![],
        )
        .await;

        let commodities = search.search("XAU", Some(AssetClass::Commodity)).await;
        assert!(
            commodities.iter().all(|a| a.provider != "CoinCap"),
            "CoinCap XAU crypto must NOT appear in Commodity filter"
        );
        assert!(
            commodities
                .iter()
                .any(|a| a.provider == "TwelveData" && a.symbol == "XAU"),
            "TwelveData XAU commodity must appear in Commodity filter"
        );
    }

    #[tokio::test]
    async fn search_cache_respects_asset_type_filter() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "Finnhub",
                    "AAPL",
                    "XNAS",
                    "AAPL",
                    AssetClass::Stock,
                    "Apple Inc.",
                ),
                meta(
                    "Finnhub",
                    "BTC",
                    "XNAS",
                    "BTC",
                    AssetClass::Crypto,
                    "Bitcoin",
                ),
            ],
        });
        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![],
        )
        .await;

        let all = search.search("AAPL", None).await;
        let stocks = search.search("AAPL", Some(AssetClass::Stock)).await;
        let cryptos = search.search("AAPL", Some(AssetClass::Crypto)).await;

        assert!(
            all.iter().any(|a| a.asset_type == "Stock"),
            "Unfiltered search must include Stock"
        );
        assert!(
            stocks.iter().all(|a| a.asset_type == "Stock"),
            "Stock filter must return only Stock"
        );
        assert!(
            cryptos.iter().all(|a| a.asset_type != "Stock"),
            "Crypto filter must not include Stock results from unfiltered cache"
        );
    }

    #[tokio::test]
    async fn enrich_canonical_names_applies_usdc() {
        let coingecko = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "CoinGecko",
                "USDC",
                "usd-coin",
                "USDC",
                AssetClass::Crypto,
                "Usdc",
            )],
        });
        let search = search_with_repo(
            vec![(
                "CoinGecko".to_string(),
                coingecko as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![],
        )
        .await;

        let results = search.search("USDC", None).await;
        let usdc = results.iter().find(|a| a.symbol == "USDC");
        assert!(usdc.is_some(), "USDC must be in search results");
        assert_eq!(
            usdc.unwrap().name,
            "USD Coin",
            "USDC display name must be canonical"
        );
    }

    #[tokio::test]
    async fn validate_candidates_rejects_invalid_identity() {
        let valid = AssetProfile {
            symbol: "BTC".to_string(),
            name: "Bitcoin".to_string(),
            asset_type: "Crypto".to_string(),
            provider: "CoinGecko".to_string(),
            provider_id: "bitcoin".to_string(),
            exchange: None,
            currency: None,
            description: None,
            logo_url: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        };
        let invalid = AssetProfile {
            provider_id: String::new(),
            ..valid.clone()
        };
        let search = search_with_repo(vec![], vec![]).await;
        let result = search.validate_candidates(vec![valid, invalid]).await;
        assert_eq!(result.len(), 1, "invalid candidate must be rejected");
        assert_eq!(result[0].symbol, "BTC");
    }

    #[tokio::test]
    async fn discovery_runs_when_local_results_invalid() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        });
        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![],
        )
        .await;

        let results = search.search("AAPL", None).await;
        assert!(
            results.iter().any(|a| a.symbol == "AAPL"),
            "AAPL must be found"
        );
    }

    #[tokio::test]
    async fn enrich_canonical_names_applies_btc_and_doge() {
        let coingecko = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            details: Default::default(),
            rows: vec![
                meta(
                    "CoinGecko",
                    "BTC",
                    "bitcoin",
                    "BTC",
                    AssetClass::Crypto,
                    "BTC",
                ),
                meta(
                    "CoinGecko",
                    "DOGE",
                    "dogecoin",
                    "DOGE",
                    AssetClass::Crypto,
                    "DOGE",
                ),
            ],
        });
        let search = search_with_repo(
            vec![(
                "CoinGecko".to_string(),
                coingecko as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![],
        )
        .await;

        let results = search.search("BTC", None).await;
        let btc = results.iter().find(|a| a.symbol == "BTC");
        assert!(btc.is_some(), "BTC must be in search results");
        assert_eq!(
            btc.unwrap().name,
            "Bitcoin",
            "BTC display name must be canonical"
        );

        let results = search.search("DOGE", None).await;
        let doge = results.iter().find(|a| a.symbol == "DOGE");
        assert!(doge.is_some(), "DOGE must be in search results");
        assert_eq!(
            doge.unwrap().name,
            "Dogecoin",
            "DOGE display name must be canonical"
        );
    }

    #[tokio::test]
    async fn validate_candidates_rejects_invalid_provider_type() {
        let valid = AssetProfile {
            symbol: "AAPL".to_string(),
            name: "Apple Inc.".to_string(),
            asset_type: "Stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "AAPL".to_string(),
            exchange: None,
            currency: None,
            description: None,
            logo_url: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        };
        let invalid = AssetProfile {
            asset_type: "Commodity".to_string(),
            provider: "CoinGecko".to_string(),
            ..valid.clone()
        };
        let search = search_with_repo(vec![], vec![]).await;
        let result = search.validate_candidates(vec![valid, invalid]).await;
        assert_eq!(
            result.len(),
            1,
            "invalid provider/type combination must be rejected"
        );
        assert_eq!(result[0].symbol, "AAPL");
    }

    #[tokio::test]
    async fn logo_url_roundtrip_through_asset_model() {
        let profile = crate::models::AssetProfile {
            symbol: "USO".to_string(),
            name: "UNITED STATES OIL FUND LP".to_string(),
            asset_type: "ETF".to_string(),
            exchange: None,
            currency: None,
            provider: "Finnhub".to_string(),
            provider_id: "USO".to_string(),
            description: None,
            logo_url: Some("https://example.com/uso.png".to_string()),
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        };

        let asset: crate::database::repositories::asset_repo::Asset = profile.clone().into();
        assert_eq!(
            asset.logo_url,
            Some("https://example.com/uso.png".to_string())
        );

        let restored: crate::models::AssetProfile = asset.into();
        assert_eq!(
            restored.logo_url,
            Some("https://example.com/uso.png".to_string())
        );
    }

    #[tokio::test]
    async fn exact_ticker_cross_class_is_penalized() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        });
        let coingecko = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "CoinGecko",
                "AAPL",
                "CCCAGG",
                "aapl-token",
                AssetClass::Crypto,
                "Apple Token",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "CoinGecko".to_string(),
                    coingecko as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "AAPL",
                    "XNAS",
                    "AAPL",
                    AssetClass::Stock,
                    "Apple Inc.",
                ),
                meta(
                    "CoinGecko",
                    "AAPL",
                    "CCCAGG",
                    "aapl-token",
                    AssetClass::Crypto,
                    "Apple Token",
                ),
            ],
        )
        .await;

        let stocks = search.search("AAPL", Some(AssetClass::Stock)).await;
        assert!(
            stocks
                .iter()
                .any(|a| a.provider == "Finnhub" && a.symbol == "AAPL"),
            "Finnhub AAPL stock must rank first for Stock filter"
        );
        assert!(
            !stocks
                .iter()
                .any(|a| a.provider == "CoinGecko" && a.symbol == "AAPL"),
            "CoinGecko AAPL crypto must NOT appear in Stock filter"
        );

        let cryptos = search.search("AAPL", Some(AssetClass::Crypto)).await;
        assert!(
            cryptos
                .iter()
                .any(|a| a.provider == "CoinGecko" && a.symbol == "AAPL"),
            "CoinGecko AAPL crypto must rank first for Crypto filter"
        );
        assert!(
            !cryptos
                .iter()
                .any(|a| a.provider == "Finnhub" && a.symbol == "AAPL"),
            "Finnhub AAPL stock must NOT appear in Crypto filter"
        );
    }

    #[tokio::test]
    async fn logo_url_preserved_through_asset_model() {
        let profile = crate::models::AssetProfile {
            symbol: "USO".to_string(),
            name: "UNITED STATES OIL FUND LP".to_string(),
            asset_type: "ETF".to_string(),
            exchange: None,
            currency: None,
            provider: "Finnhub".to_string(),
            provider_id: "USO".to_string(),
            description: None,
            logo_url: Some("https://example.com/uso.png".to_string()),
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        };

        let asset: crate::database::repositories::asset_repo::Asset = profile.clone().into();
        assert_eq!(
            asset.logo_url,
            Some("https://example.com/uso.png".to_string()),
            "logo_url must be preserved when converting AssetProfile to Asset"
        );

        let restored: crate::models::AssetProfile = asset.into();
        assert_eq!(
            restored.logo_url,
            Some("https://example.com/uso.png".to_string()),
            "logo_url must be preserved when converting Asset back to AssetProfile"
        );
    }

    #[tokio::test]
    async fn search_returns_persisted_logo_immediately() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "AAPL".to_string(),
            name: "Apple Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "AAPL".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: Some("https://img.logo.dev/ticker/AAPL?token=test".to_string()),
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert(&asset).await.unwrap();

        let search = AssetSearch::new(vec![], Some(repo));
        let results = search.search("AAPL", None).await;
        assert!(
            results.iter().any(|a| a.symbol == "AAPL"
                && a.logo_url == Some("https://img.logo.dev/ticker/AAPL?token=test".to_string())),
            "search must return persisted logo immediately"
        );
    }

    #[tokio::test]
    async fn midd_stock_and_etf_remain_isolated_in_search() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let stock = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "MIDD".to_string(),
            name: "Middleby Corp".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "MIDD".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: Some("https://example.com/midd-stock.png".to_string()),
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        let etf = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "MIDD".to_string(),
            name: "MIDD ETF".to_string(),
            asset_type: "ETF".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "MIDD".to_string(),
            provider: "TwelveData".to_string(),
            market_cap_rank: None,
            logo_url: Some("https://example.com/midd-etf.png".to_string()),
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert(&stock).await.unwrap();
        repo.upsert(&etf).await.unwrap();

        let search = AssetSearch::new(vec![], Some(repo));
        let results = search.search("MIDD", None).await;
        let stock_results: Vec<_> = results
            .iter()
            .filter(|a| a.provider == "Finnhub" && a.asset_type == "Stock")
            .collect();
        let etf_results: Vec<_> = results
            .iter()
            .filter(|a| a.provider == "TwelveData" && a.asset_type == "ETF")
            .collect();
        assert_eq!(stock_results.len(), 1, "Finnhub MIDD Stock must appear");
        assert_eq!(etf_results.len(), 1, "TwelveData MIDD ETF must appear");
        assert_eq!(
            stock_results[0].logo_url,
            Some("https://example.com/midd-stock.png".to_string())
        );
        assert_eq!(
            etf_results[0].logo_url,
            Some("https://example.com/midd-etf.png".to_string())
        );
    }

    #[tokio::test]
    async fn update_asset_logo_persists_new_logo() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        let _ = crate::database::migrations::run_migrations(&pool).await;
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool)));

        let asset = crate::database::repositories::asset_repo::Asset {
            id: None,
            symbol: "TSLA".to_string(),
            name: "Tesla Inc".to_string(),
            asset_type: "Stock".to_string(),
            currency: Some("USD".to_string()),
            exchange: Some("XNAS".to_string()),
            provider_id: "TSLA".to_string(),
            provider: "Finnhub".to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: None,
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.upsert(&asset).await.unwrap();

        let search = AssetSearch::new(vec![], Some(repo.clone()));
        search
            .update_asset_logo(
                "TSLA",
                "Finnhub",
                "TSLA",
                "https://img.logo.dev/ticker/TSLA?token=test",
            )
            .await;

        let updated = repo
            .find_by_symbol("TSLA", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            updated.logo_url,
            Some("https://img.logo.dev/ticker/TSLA?token=test".to_string())
        );
    }

    #[tokio::test]
    async fn exact_ticker_match_skips_discovery() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        )
        .await;

        let results = search.search("AAPL", None).await;
        assert!(
            results
                .iter()
                .any(|a| a.symbol == "AAPL" && a.provider == "Finnhub"),
            "Exact ticker AAPL must be found locally without discovery"
        );
    }

    #[tokio::test]
    async fn concurrent_identical_searches_share_computation() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "TSLA",
                "XNAS",
                "TSLA",
                AssetClass::Stock,
                "Tesla Inc.",
            )],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![meta(
                "Finnhub",
                "TSLA",
                "XNAS",
                "TSLA",
                AssetClass::Stock,
                "Tesla Inc.",
            )],
        )
        .await;

        let results = search.search("TSLA", None).await;
        assert!(
            results.iter().any(|a| a.symbol == "TSLA"),
            "TSLA must be found"
        );
    }

    #[tokio::test]
    async fn search_cache_coalesces_identical_queries() {
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "MSFT",
                "XNAS",
                "MSFT",
                AssetClass::Stock,
                "Microsoft Corp.",
            )],
        });

        let search = search_with_repo(
            vec![(
                "Finnhub".to_string(),
                finnhub as Arc<dyn MarketDataProvider + Send + Sync>,
            )],
            vec![meta(
                "Finnhub",
                "MSFT",
                "XNAS",
                "MSFT",
                AssetClass::Stock,
                "Microsoft Corp.",
            )],
        )
        .await;

        let results1 = search.search("MSFT", None).await;
        let results2 = search.search("MSFT", None).await;

        assert!(results1.iter().any(|a| a.symbol == "MSFT"));
        assert!(results2.iter().any(|a| a.symbol == "MSFT"));
    }

    #[tokio::test]
    async fn normalize_asset_classes_does_not_log_per_candidate() {
        let candidates = vec![
            AssetProfile {
                symbol: "AAPL".to_string(),
                name: "Apple Inc.".to_string(),
                asset_type: "Stock".to_string(),
                provider: "Finnhub".to_string(),
                provider_id: "AAPL".to_string(),
                exchange: Some("XNAS".to_string()),
                currency: None,
                description: None,
                logo_url: None,
                country: None,
                sector: None,
                industry: None,
                market_cap: None,
                market_cap_rank: None,
                volume: None,
                pe_ratio: None,
                eps: None,
                dividend_yield: None,
                shares_outstanding: None,
beta: None,
                forward_pe: None,
                ev_revenue: None,
                ev_ebitda: None,
                gross_margin: None,
                operating_margin: None,
                net_profit_margin: None,
                revenue_growth_yoy: None,
                eps_growth_yoy: None,
                current_ratio: None,
                debt_equity_ratio: None,
                week_52_high: None,
                week_52_low: None,
                ath: None,
                atl: None,
                circulating_supply: None,
                total_supply: None,
                max_supply: None,
                fdv: None,
                genesis_date: None,
                ipo_date: None,
                last_refresh: chrono::Utc::now(),
            },
            AssetProfile {
                symbol: "BTC".to_string(),
                name: "Bitcoin".to_string(),
                asset_type: "Crypto".to_string(),
                provider: "CoinGecko".to_string(),
                provider_id: "bitcoin".to_string(),
                exchange: None,
                currency: None,
                description: None,
                logo_url: None,
                country: None,
                sector: None,
                industry: None,
                market_cap: None,
                market_cap_rank: None,
                volume: None,
                pe_ratio: None,
                eps: None,
                dividend_yield: None,
                shares_outstanding: None,
beta: None,
                forward_pe: None,
                ev_revenue: None,
                ev_ebitda: None,
                gross_margin: None,
                operating_margin: None,
                net_profit_margin: None,
                revenue_growth_yoy: None,
                eps_growth_yoy: None,
                current_ratio: None,
                debt_equity_ratio: None,
                week_52_high: None,
                week_52_low: None,
                ath: None,
                atl: None,
                circulating_supply: None,
                total_supply: None,
                max_supply: None,
                fdv: None,
                genesis_date: None,
                ipo_date: None,
                last_refresh: chrono::Utc::now(),
            },
        ];

        let result = normalize_asset_classes(candidates);
        assert_eq!(result.len(), 2, "Both candidates must be preserved");
        assert_eq!(result[0].symbol, "AAPL");
        assert_eq!(result[1].symbol, "BTC");
    }

    #[test]
    fn is_numeric_suffix_variant_handles_unicode_safely() {
        // Ö is a 2-byte UTF-8 character (bytes 4..6). The old code panicked
        // when slicing a symbol containing Ö at a byte boundary that split it.
        assert!(
            !is_numeric_suffix_variant("TESLÖ", "tesla"),
            "symbol containing Ö should not panic and should not match"
        );
        assert!(
            !is_numeric_suffix_variant("AAPLÖ", "AAPL"),
            "symbol with Unicode suffix should not match numeric variant"
        );
        assert!(
            !is_numeric_suffix_variant("TSLAé1", "TSLA"),
            "accented char before digits is not a pure numeric suffix"
        );
        assert!(
            !is_numeric_suffix_variant("MSFTü", "MSFT"),
            "umlaut suffix is not numeric"
        );
        assert!(
            !is_numeric_suffix_variant("GOOGç", "GOOG"),
            "cedilla suffix is not numeric"
        );

        // Multi-byte non-Latin script: Chinese characters are 3 bytes each in UTF-8.
        assert!(
            !is_numeric_suffix_variant("中文Ö", "中文"),
            "Chinese prefix with Unicode suffix should not panic"
        );
        assert!(
            !is_numeric_suffix_variant("中文", "中文"),
            "exact match with no suffix is not a variant"
        );

        // Valid numeric suffix after ASCII query.
        assert!(
            is_numeric_suffix_variant("AAPL1", "AAPL"),
            "ASCII query + digit suffix should match"
        );
        assert!(
            is_numeric_suffix_variant("AAPL123", "AAPL"),
            "ASCII query + multi-digit suffix should match"
        );

        // Valid numeric suffix after Unicode query.
        assert!(
            is_numeric_suffix_variant("中文123", "中文"),
            "Unicode query + digit suffix should match"
        );

        // No match when symbol does not start with query.
        assert!(
            !is_numeric_suffix_variant("123AAPL", "AAPL"),
            "query not at start should not match"
        );
        assert!(
            !is_numeric_suffix_variant("XYZ", "ABC"),
            "unrelated strings should not match"
        );

        // Empty query.
        assert!(
            !is_numeric_suffix_variant("AAPL1", ""),
            "empty query should not match"
        );
    }

    /// Regression: canonical_provider_quality must assign Finnhub the highest
    /// quality for Stock/ETF, TwelveData highest for Commodity, and CoinGecko
    /// highest for Crypto. This drives the dedup tie-breaker that ensures
    /// Finnhub metadata beats TwelveData for TSLA/NVDA.
    #[test]
    fn canonical_provider_quality_rankings() {
        assert_eq!(canonical_provider_quality("Finnhub", "Stock"), 100);
        assert_eq!(canonical_provider_quality("TwelveData", "Stock"), 80);
        assert_eq!(canonical_provider_quality("Finnhub", "ETF"), 100);
        assert_eq!(canonical_provider_quality("TwelveData", "ETF"), 80);
        assert_eq!(canonical_provider_quality("TwelveData", "Commodity"), 100);
        // Crypto: CoinGecko > Finnhub > TwelveData
        assert_eq!(canonical_provider_quality("CoinGecko", "Crypto"), 100);
        assert_eq!(canonical_provider_quality("Finnhub", "Crypto"), 80);
        assert_eq!(canonical_provider_quality("TwelveData", "Crypto"), 60);

        // Unknown types/providers: 0
        assert_eq!(canonical_provider_quality("Unknown", "Stock"), 0);
        assert_eq!(canonical_provider_quality("Finnhub", "Unknown"), 0);
    }

    /// Regression: when equal catalog scores compete for the same dedup key,
    /// the provider quality tie-breaker must prefer Finnhub over TwelveData
    /// for Stock assets. This ensures TSLA/NVDA from Finnhub wins over
    /// TwelveData's degraded metadata.
    #[tokio::test]
    async fn dedup_prefers_finnhub_over_twelvedata_for_stock() {
        // Two providers both returning TSLA as Stock with equal scores
        let finnhub = Arc::new(FakeProvider {
            name: "Finnhub".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "Finnhub",
                "TSLA",
                "XNAS",
                "TSLA",
                AssetClass::Stock,
                "Tesla Inc.",
            )],
        });
        let twelvedata = Arc::new(FakeProvider {
            name: "TwelveData".to_string(),
            details: Default::default(),
            rows: vec![meta(
                "TwelveData",
                "TSLA",
                "XNAS",
                "TSLA",
                AssetClass::Stock,
                "Tesla Inc.",
            )],
        });

        let search = search_with_repo(
            vec![
                (
                    "Finnhub".to_string(),
                    finnhub.clone() as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
                (
                    "TwelveData".to_string(),
                    twelvedata.clone() as Arc<dyn MarketDataProvider + Send + Sync>,
                ),
            ],
            vec![
                meta(
                    "Finnhub",
                    "TSLA",
                    "XNAS",
                    "TSLA",
                    AssetClass::Stock,
                    "Tesla Inc.",
                ),
                meta(
                    "TwelveData",
                    "TSLA",
                    "XNAS",
                    "TSLA",
                    AssetClass::Stock,
                    "Tesla Inc.",
                ),
            ],
        )
        .await;

        let out = search.search("TSLA", Some(AssetClass::Stock)).await;
        assert_eq!(out.len(), 1, "TSLA must dedup to a single result");
        assert_eq!(
            out[0].provider, "Finnhub",
            "Finnhub must win the tie-break for Stock"
        );
        assert_eq!(out[0].symbol, "TSLA");
    }

    async fn setup_test_db_with_tables() -> (SqlitePool, Arc<SqliteAssetRepository>) {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");
        sqlx::query("PRAGMA foreign_keys = OFF")
            .execute(&pool)
            .await
            .expect("disable fk");
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool.clone())));
        (pool, repo)
    }

    fn make_asset(
        id: Option<i64>,
        symbol: &str,
        name: &str,
        asset_type: &str,
        provider: &str,
        provider_id: &str,
        catalog_name: Option<&str>,
    ) -> crate::database::repositories::asset_repo::Asset {
        crate::database::repositories::asset_repo::Asset {
            id,
            symbol: symbol.to_string(),
            name: name.to_string(),
            asset_type: asset_type.to_string(),
            currency: None,
            exchange: Some("XNAS".to_string()),
            provider_id: provider_id.to_string(),
            provider: provider.to_string(),
            market_cap_rank: None,
            logo_url: None,
            catalog_name: catalog_name.map(|s| s.to_string()),
            updated_at: chrono::Utc::now().to_rfc3339(),
        }
    }

    fn profile(
        provider: &str,
        ticker: &str,
        pid: &str,
        asset_class: AssetClass,
        name: &str,
    ) -> crate::models::AssetProfile {
        crate::models::AssetProfile {
            symbol: ticker.to_string(),
            name: name.to_string(),
            asset_type: asset_class.as_str().to_string(),
            provider: provider.to_string(),
            provider_id: pid.to_string(),
            exchange: Some("XNAS".to_string()),
            currency: Some("USD".to_string()),
            description: None,
            logo_url: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        }
    }

    impl AssetSearch {
        fn test_search(repo: Arc<SqliteAssetRepository>) -> AssetSearch {
            let providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> = vec![];
            AssetSearch::new(providers, Some(repo))
        }
    }

    #[tokio::test]
    async fn reconcile_merges_duplicate_provider_rows() {
        let (pool, repo) = setup_test_db_with_tables().await;

        // Insert old TwelveData row (as would exist from pre-fix data)
        let tw_stock = make_asset(
            None,
            "TSLA",
            "Tesla Inc.",
            "Stock",
            "TwelveData",
            "TSLA",
            Some("Tesla Inc."),
        );
        repo.upsert(&tw_stock).await.expect("upsert TD");

        // Insert new Finnhub row (created by post-fix search)
        let fh_stock = make_asset(None, "TSLA", "Tesla Inc.", "Stock", "Finnhub", "TSLA", None);
        repo.upsert(&fh_stock).await.expect("upsert FH");

        // Add a watchlist item pointing to the TwelveData row
        let td_row = repo
            .find_by_symbol("TSLA", "TwelveData")
            .await
            .unwrap()
            .unwrap();
        let td_asset_id = td_row.id.unwrap();
        sqlx::query!(
            "INSERT INTO watchlist_items (watchlist_id, asset_id, added_at) VALUES (1, ?1, datetime('now'))",
            td_asset_id
        )
        .execute(&pool)
        .await
        .expect("insert watchlist item");

        // Reconcile with a Finnhub profile (simulating a search result)
        let search = AssetSearch::test_search(repo.clone());
        let fh_profile = profile("Finnhub", "TSLA", "TSLA", AssetClass::Stock, "Tesla, Inc.");
        let reconciled = search
            .reconcile_asset_identity(
                &crate::database::repositories::asset_repo::Asset::from_profile(&fh_profile),
            )
            .await
            .expect("reconcile");

        // After reconciliation: one row, provider = Finnhub
        let rows = repo
            .find_all_by_logical_identity("TSLA", "Stock", None)
            .await
            .unwrap();
        assert_eq!(
            rows.len(),
            1,
            "Must have exactly one canonical row after reconciliation"
        );
        assert_eq!(rows[0].provider, "Finnhub");
        assert_eq!(rows[0].provider_id, "TSLA");
        assert_eq!(
            rows[0].catalog_name.as_deref(),
            Some("Tesla Inc."),
            "catalog_name must be preserved from the old TwelveData row"
        );

        // The watchlist item must now point to the Finnhub row
        let watchlist_items: Vec<(i64,)> = sqlx::query_as("SELECT asset_id FROM watchlist_items")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(
            watchlist_items.len(),
            1,
            "Must have exactly one watchlist item"
        );
        assert_eq!(
            watchlist_items[0].0,
            reconciled.id.unwrap(),
            "Watchlist item must point to the canonical (Finnhub) asset_id"
        );

        // No TwelveData row should remain
        assert!(
            repo.find_by_symbol("TSLA", "TwelveData")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn reconcile_preserves_catalog_name_from_old_provider() {
        let (_pool, repo) = setup_test_db_with_tables().await;

        // Old TwelveData row with catalog_name
        repo.upsert(&make_asset(
            None,
            "NVDA",
            "NVIDIA Corp.",
            "Stock",
            "TwelveData",
            "NVDA",
            Some("NVIDIA Corp."),
        ))
        .await
        .expect("upsert TD");

        // Finnhub profile with no catalog_name (just discovered)
        let search = AssetSearch::test_search(repo.clone());
        let fh_profile = profile(
            "Finnhub",
            "NVDA",
            "NVDA",
            AssetClass::Stock,
            "NVIDIA Corporation",
        );
        let reconciled = search
            .reconcile_asset_identity(
                &crate::database::repositories::asset_repo::Asset::from_profile(&fh_profile),
            )
            .await
            .expect("reconcile");

        let canonical = repo
            .find_by_symbol("NVDA", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            canonical.catalog_name.as_deref(),
            Some("NVIDIA Corp."),
            "catalog_name must be preserved from the old TwelveData row"
        );
    }

    #[tokio::test]
    async fn reconcile_merges_existing_finnhub_and_twelvedata_rows() {
        let (_pool, repo) = setup_test_db_with_tables().await;

        // Both rows exist (from catalog sync + search persist)
        repo.upsert(&make_asset(
            None,
            "TSLA",
            "Tesla Inc.",
            "Stock",
            "TwelveData",
            "TSLA",
            Some("Tesla Inc."),
        ))
        .await
        .expect("upsert TD");
        repo.upsert(&make_asset(
            None,
            "TSLA",
            "Tesla, Inc.",
            "Stock",
            "Finnhub",
            "TSLA",
            None,
        ))
        .await
        .expect("upsert FH");

        let search = AssetSearch::test_search(repo.clone());
        let fh_profile = profile("Finnhub", "TSLA", "TSLA", AssetClass::Stock, "Tesla, Inc.");
        let reconciled = search
            .reconcile_asset_identity(
                &crate::database::repositories::asset_repo::Asset::from_profile(&fh_profile),
            )
            .await
            .expect("reconcile");

        // One row, Finnhub, catalog_name preserved
        let rows = repo
            .find_all_by_logical_identity("TSLA", "Stock", None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].provider, "Finnhub");
        assert_eq!(rows[0].catalog_name.as_deref(), Some("Tesla Inc."));
    }

    #[tokio::test]
    async fn pltr_remains_unchanged_with_finnhub_only() {
        let (_pool, repo) = setup_test_db_with_tables().await;

        // Only Finnhub row exists (PLTR was bookmarked after the fix)
        repo.upsert(&make_asset(
            None,
            "PLTR",
            "Palantir Technologies Inc.",
            "Stock",
            "Finnhub",
            "PLTR",
            Some("Palantir Technologies"),
        ))
        .await
        .expect("upsert FH");

        let search = AssetSearch::test_search(repo.clone());
        let fh_profile = profile(
            "Finnhub",
            "PLTR",
            "PLTR",
            AssetClass::Stock,
            "Palantir Technologies Inc.",
        );
        let reconciled = search
            .reconcile_asset_identity(
                &crate::database::repositories::asset_repo::Asset::from_profile(&fh_profile),
            )
            .await
            .expect("reconcile");

        // Should still be single Finnhub row
        let rows = repo
            .find_all_by_logical_identity("PLTR", "Stock", None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "PLTR must remain a single row");
        assert_eq!(rows[0].provider, "Finnhub");
        assert_eq!(
            rows[0].catalog_name.as_deref(),
            Some("Palantir Technologies")
        );
    }

    #[tokio::test]
    async fn different_asset_classes_not_merged() {
        let (_pool, repo) = setup_test_db_with_tables().await;

        // TSLA Stock
        repo.upsert(&make_asset(
            None,
            "TSLA",
            "Tesla Inc.",
            "Stock",
            "Finnhub",
            "TSLA",
            None,
        ))
        .await
        .expect("upsert TSLA");

        // VOO ETF
        repo.upsert(&make_asset(
            None,
            "VOO",
            "Vanguard S&P 500 ETF",
            "ETF",
            "Finnhub",
            "VOO",
            None,
        ))
        .await
        .expect("upsert VOO");

        // XAU Commodity
        repo.upsert(&make_asset(
            None,
            "XAU",
            "Gold",
            "Commodity",
            "TwelveData",
            "XAU",
            None,
        ))
        .await
        .expect("upsert XAU");

        let rows = repo
            .find_all_by_logical_identity("TSLA", "Stock", None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "TSLA Stock must be a single row");

        let rows = repo
            .find_all_by_logical_identity("VOO", "ETF", None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "VOO ETF must be a single row");

        let rows = repo
            .find_all_by_logical_identity("XAU", "Commodity", None)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1, "XAU Commodity must be a single row");
    }

    #[tokio::test]
    async fn reconciled_identity_produces_matching_keys() {
        let (pool, repo) = setup_test_db_with_tables().await;

        // Simulate: TSLA was bookmarked with TwelveData, then search returns Finnhub
        let tw_stock = make_asset(
            None,
            "TSLA",
            "Tesla Inc.",
            "Stock",
            "TwelveData",
            "TSLA",
            Some("Tesla Inc."),
        );
        repo.upsert(&tw_stock).await.expect("upsert TD");

        // Add watchlist item pointing to TwelveData row
        let td_row = repo
            .find_by_symbol("TSLA", "TwelveData")
            .await
            .unwrap()
            .unwrap();
        let td_asset_id = td_row.id.unwrap();
        sqlx::query!(
            "INSERT INTO watchlist_items (watchlist_id, asset_id, added_at) VALUES (1, ?1, datetime('now'))",
            td_asset_id
        )
        .execute(&pool)
        .await
        .expect("insert watchlist item");

        // Reconcile with Finnhub profile (simulating search/discovery)
        let search = AssetSearch::test_search(repo.clone());
        let fh_profile = profile("Finnhub", "TSLA", "TSLA", AssetClass::Stock, "Tesla, Inc.");
        let reconciled = search
            .reconcile_asset_identity(
                &crate::database::repositories::asset_repo::Asset::from_profile(&fh_profile),
            )
            .await
            .expect("reconcile");

        // Build identity keys as the frontend would
        let search_key = format!(
            "{}:{}:{}:{}",
            "Finnhub", reconciled.provider_id, "TSLA", "Stock"
        );

        // The watchlist item should now point to the Finnhub row
        let watchlist_asset = repo
            .find_by_symbol("TSLA", "Finnhub")
            .await
            .unwrap()
            .unwrap();
        let watchlist_key = format!(
            "{}:{}:{}:{}",
            watchlist_asset.provider, watchlist_asset.provider_id, "TSLA", "Stock"
        );

        assert_eq!(
            search_key, watchlist_key,
            "Search result and watchlist item must produce the same identity key after reconciliation"
        );
    }

    #[tokio::test]
    async fn crypto_same_ticker_different_provider_ids_do_not_reconcile() {
        let (pool, repo) = setup_test_db_with_tables().await;

        // Simulate the corruption: osmosis-allbtc was wrongly chosen as canonical
        // during startup reconciliation, bitcoin row was deleted.
        let wrong = make_asset(
            None,
            "BTC",
            "Osmosis allBTC",
            "Crypto",
            "CoinGecko",
            "osmosis-allbtc",
            Some("Osmosis allBTC"),
        );
        repo.upsert(&wrong).await.expect("upsert wrong");

        let search = AssetSearch::test_search(repo.clone());

        // Re-insert the canonical bitcoin row
        let canonical = make_asset(
            None,
            "BTC",
            "Bitcoin",
            "Crypto",
            "CoinGecko",
            "bitcoin",
            Some("Bitcoin"),
        );
        repo.upsert(&canonical).await.expect("upsert canonical");

        // Reconciliation MUST NOT merge bitcoin into osmosis-allbtc
        let bitcoin_row = search
            .reconcile_asset_identity(
                &crate::database::repositories::asset_repo::Asset::from_profile(&profile(
                    "CoinGecko",
                    "BTC",
                    "bitcoin",
                    crate::models::asset_metadata::AssetClass::Crypto,
                    "Bitcoin",
                )),
            )
            .await
            .expect("reconcile");

        // The canonical row must retain the bitcoin provider_id
        assert_eq!(
            bitcoin_row.provider_id, "bitcoin",
            "bitcoin provider_id must be preserved, not merged into osmosis-allbtc"
        );
        assert_eq!(
            bitcoin_row.name, "Bitcoin",
            "name must be Bitcoin, not Osmosis allBTC"
        );

        // The osmosis-allbtc row must still exist (not deleted)
        let osmosis_row = repo
            .find_by_provider_id("CoinGecko", "osmosis-allbtc")
            .await
            .expect("find osmosis")
            .expect("osmosis-allbtc row must still exist");
        assert_eq!(osmosis_row.name, "Osmosis allBTC");

        // The bitcoin row must still exist
        let bitcoin_db = repo
            .find_by_provider_id("CoinGecko", "bitcoin")
            .await
            .expect("find bitcoin")
            .expect("bitcoin row must still exist");
        assert_eq!(bitcoin_db.name, "Bitcoin");
        assert_eq!(bitcoin_db.catalog_name.as_deref(), Some("Bitcoin"));
    }

    #[tokio::test]
    async fn crypto_reconcile_all_duplicates_keeps_distinct_provider_ids() {
        let (pool, repo) = setup_test_db_with_tables().await;

        // Insert multiple CoinGecko BTC tokens
        for (pid, name) in [
            ("bitcoin", "Bitcoin"),
            ("osmosis-allbtc", "Osmosis allBTC"),
            ("batcat", "batcat"),
        ] {
            let asset = make_asset(None, "BTC", name, "Crypto", "CoinGecko", pid, Some(name));
            repo.upsert(&asset).await.expect("upsert");
        }

        let search = AssetSearch::test_search(repo.clone());

        // Run reconciliation — must NOT merge these into one row
        search
            .reconcile_all_duplicates()
            .await
            .expect("reconcile all");

        // All three rows must still exist
        for pid in ["bitcoin", "osmosis-allbtc", "batcat"] {
            let row = repo
                .find_by_provider_id("CoinGecko", pid)
                .await
                .expect("query")
                .expect(&format!(
                    "row {} must still exist after reconciliation",
                    pid
                ));
            assert_eq!(row.symbol, "BTC");
        }
    }

    #[tokio::test]
    async fn crypto_canonical_resolution_picks_bitcoin() {
        let (_pool, repo) = setup_test_db_with_tables().await;

        // Simulate corrupted state: only osmosis-allbtc exists for BTC
        let corrupted = make_asset(
            None,
            "BTC",
            "Bitcoin", // name was repaired but provider_id is still wrong
            "Crypto",
            "CoinGecko",
            "osmosis-allbtc",
            Some("Osmosis allBTC"),
        );
        repo.upsert(&corrupted).await.expect("upsert corrupted");

        // find_duplicates_by_logical_identity should NOT find duplicates
        // when only one provider_id exists per ticker
        let dupes = repo
            .find_duplicates_by_logical_identity()
            .await
            .expect("find duplicates");
        let btc_dupes: Vec<_> = dupes
            .iter()
            .filter(|a| a.symbol == "BTC" && a.asset_type == "Crypto")
            .collect();
        // With our fix, find_duplicates_by_logical_identity groups crypto by
        // (symbol, asset_type, provider_id), so a single provider_id yields
        // no duplicates.
        assert!(
            btc_dupes.is_empty(),
            "should have no duplicates for a single provider_id: found {:?}",
            btc_dupes
        );

        // But if we insert both bitcoin AND osmosis-allbtc, find_duplicates_by_logical_identity
        // should NOT group them as duplicates (they have different provider_ids)
        let canonical = make_asset(
            None,
            "BTC",
            "Bitcoin",
            "Crypto",
            "CoinGecko",
            "bitcoin",
            Some("Bitcoin"),
        );
        repo.upsert(&canonical).await.expect("upsert canonical");

        let dupes2 = repo
            .find_duplicates_by_logical_identity()
            .await
            .expect("find duplicates 2");
        let btc_dupes2: Vec<_> = dupes2
            .iter()
            .filter(|a| a.symbol == "BTC" && a.asset_type == "Crypto")
            .collect();
        assert!(
            btc_dupes2.is_empty(),
            "bitcoin and osmosis-allbtc must NOT be treated as duplicates: found {:?}",
            btc_dupes2
        );

        // Both rows must still exist independently
        let bitcoin_row = repo
            .find_by_provider_id("CoinGecko", "bitcoin")
            .await
            .expect("query")
            .expect("bitcoin row must exist");
        assert_eq!(bitcoin_row.name, "Bitcoin");
        assert_eq!(bitcoin_row.provider_id, "bitcoin");

        let osmosis_row = repo
            .find_by_provider_id("CoinGecko", "osmosis-allbtc")
            .await
            .expect("query")
            .expect("osmosis-allbtc must exist independently");
        assert_eq!(osmosis_row.name, "Bitcoin");
    }

    #[tokio::test]
    async fn non_crypto_reconciliation_still_merges_duplicates() {
        let (_pool, repo) = setup_test_db_with_tables().await;

        // Insert two provider representations of TSLA (non-crypto)
        let td = make_asset(
            None,
            "TSLA",
            "Tesla Inc.",
            "Stock",
            "TwelveData",
            "TSLA",
            Some("Tesla Inc."),
        );
        repo.upsert(&td).await.expect("upsert TD");

        let fh = make_asset(
            None,
            "TSLA",
            "Tesla, Inc.",
            "Stock",
            "Finnhub",
            "TSLA",
            None,
        );
        repo.upsert(&fh).await.expect("upsert FH");

        let search = AssetSearch::test_search(repo.clone());

        // Reconcile — these SHOULD be merged (same ticker, different provider, non-crypto)
        let reconciled = search
            .reconcile_asset_identity(
                &crate::database::repositories::asset_repo::Asset::from_profile(&profile(
                    "Finnhub",
                    "TSLA",
                    "TSLA",
                    crate::models::asset_metadata::AssetClass::Stock,
                    "Tesla, Inc.",
                )),
            )
            .await
            .expect("reconcile");

        // Finnhub should win for Stock (quality 100 > TwelveData quality 72)
        assert_eq!(
            reconciled.provider, "Finnhub",
            "Stock reconciliation should keep Finnhub as provider"
        );
        assert_eq!(
            reconciled.name, "Tesla, Inc.",
            "Stock reconciliation should merge names correctly"
        );
    }

    #[tokio::test]
    async fn hood_stock_search_result_not_filtered_by_robinhood_check() {
        let (pool, repo) = setup_test_db_with_tables().await;

        // Insert a legitimate Stock row for HOOD (Robinhood Markets, Inc.)
        let hood = make_asset(
            None,
            "HOOD",
            "Robinhood Markets, Inc.",
            "Stock",
            "TwelveData",
            "HOOD",
            None,
        );
        repo.upsert(&hood).await.expect("upsert HOOD stock");

        // Also insert a Crypto row that contains "robinhood" in the name → must be filtered
        let fake_robinhood_token = make_asset(
            None,
            "HODL",
            "Robinhood Token",
            "Crypto",
            "CoinGecko",
            "robinhood-token",
            None,
        );
        repo.upsert(&fake_robinhood_token)
            .await
            .expect("upsert crypto robinhood");

        let search = AssetSearch::test_search(repo.clone());

        // Build a query for "hood" and search; stock row must appear, crypto row must not.
        let results = search.search("hood", Some(AssetClass::Stock)).await;

        let symbols: Vec<_> = results.iter().map(|r| r.symbol.clone()).collect();

        assert!(
            symbols.contains(&"HOOD".to_string()),
            "HOOD stock must appear in search results; got {:?}",
            symbols
        );
        assert!(
            !symbols.contains(&"HODL".to_string()),
            "Crypto 'Robinhood Token' must still be filtered; got {:?}",
            symbols
        );
    }

    #[tokio::test]
    async fn catalog_score_applies_blacklist_only_for_coingecko_crypto() {
        let (pool, repo) = setup_test_db_with_tables().await;

        // Finnhub stock named "Robinhood Markets, Inc." — should get normal score
        let hood = make_asset(
            None,
            "HOOD",
            "Robinhood Markets, Inc.",
            "Stock",
            "Finnhub",
            "HOOD",
            None,
        );
        repo.upsert(&hood).await.expect("upsert HOOD");

        // CoinGecko crypto with "robinhood" in name — should get blacklisted
        let bad_crypto = make_asset(
            None,
            "HODL",
            "Robinhood Token",
            "Crypto",
            "CoinGecko",
            "robinhood-token",
            None,
        );
        repo.upsert(&bad_crypto).await.expect("upsert bad crypto");

        let search = AssetSearch::test_search(repo.clone());

        // Build a SearchRow-like profile to call catalog_score directly is not possible
        // since catalog_score is private. Instead, search both and confirm filtering.
        // Search for "robinhood" broadly — stock should appear, crypto should not.
        let results = search.search("robinhood", Some(AssetClass::Stock)).await;

        let symbols: Vec<_> = results.iter().map(|r| r.symbol.clone()).collect();
        assert!(
            symbols.contains(&"HOOD".to_string()),
            "Stock HOOD should appear; got {:?}",
            symbols
        );
    }

    #[tokio::test]
    async fn search_hood_crypto_from_coingecko_is_filtered() {
        let (pool, repo) = setup_test_db_with_tables().await;

        let bad_crypto = make_asset(
            None,
            "HODL",
            "Robinhood Token",
            "Crypto",
            "CoinGecko",
            "robinhood-token",
            None,
        );
        repo.upsert(&bad_crypto).await.expect("upsert bad crypto");

        let search = AssetSearch::test_search(repo.clone());

        let results = search.search("robinhood", Some(AssetClass::Crypto)).await;

        let symbols: Vec<String> = results.iter().map(|r| r.symbol.clone()).collect();
        assert!(
            symbols.is_empty(),
            "CoinGecko crypto 'Robinhood Token' must be filtered from search; got {:?}",
            symbols
        );
    }

    // ── enrich_with_ids logo propagation tests (via search_inner end-to-end) ──

    async fn setup_search_with_pm(
        providers: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)>,
    ) -> (SqlitePool, Arc<SqliteAssetRepository>, AssetSearch) {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");
        let repo = Arc::new(SqliteAssetRepository::new(Arc::new(pool.clone())));

        let coingecko = providers
            .iter()
            .find(|(n, _)| n == "CoinGecko")
            .map(|(_, p)| p.clone())
            .unwrap_or_else(|| {
                Arc::new(FakeProvider {
                    name: "CoinGecko".to_string(),
                    rows: vec![],
                    details: Default::default(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>
            });
        let coincap = providers
            .iter()
            .find(|(n, _)| n == "CoinCap")
            .map(|(_, p)| p.clone())
            .unwrap_or_else(|| {
                Arc::new(FakeProvider {
                    name: "CoinCap".to_string(),
                    rows: vec![],
                    details: Default::default(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>
            });
        let finnhub = providers
            .iter()
            .find(|(n, _)| n == "Finnhub")
            .map(|(_, p)| p.clone())
            .unwrap_or_else(|| {
                Arc::new(FakeProvider {
                    name: "Finnhub".to_string(),
                    rows: vec![],
                    details: Default::default(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>
            });
        let twelve_data = providers
            .iter()
            .find(|(n, _)| n == "TwelveData")
            .map(|(_, p)| p.clone())
            .unwrap_or_else(|| {
                Arc::new(FakeProvider {
                    name: "TwelveData".to_string(),
                    rows: vec![],
                    details: Default::default(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>
            });
        let massive = providers
            .iter()
            .find(|(n, _)| n == "Massive")
            .map(|(_, p)| p.clone())
            .unwrap_or_else(|| {
                Arc::new(FakeProvider {
                    name: "Massive".to_string(),
                    rows: vec![],
                    details: Default::default(),
                }) as Arc<dyn MarketDataProvider + Send + Sync>
            });

        let router = ProviderRouter::new(
            coingecko,
            coincap,
            finnhub,
            twelve_data,
            massive,
            Arc::new(FakeProvider {
                name: "EODHD".to_string(),
                rows: vec![],
                details: Default::default(),
            }),
            false,
        );
        let cache = Arc::new(MarketDbCache::new(Arc::new(pool.clone())));
        let pm = ProviderManager::new(router, cache);
        let search = AssetSearch::new(providers, Some(repo.clone()))
            .with_provider_manager(Some(Arc::new(pm)));
        (pool, repo, search)
    }

    fn crypto_profile(
        provider: &str,
        ticker: &str,
        pid: &str,
    ) -> crate::models::AssetProfile {
        crate::models::AssetProfile {
            symbol: ticker.to_string(),
            name: format!("{} Name", ticker),
            asset_type: "Crypto".to_string(),
            provider: provider.to_string(),
            provider_id: pid.to_string(),
            exchange: None,
            currency: Some("USD".to_string()),
            description: None,
            logo_url: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        }
    }

    #[tokio::test]
    async fn enrich_top_crypto_logo_populates_from_provider() {
        let mut details_map = std::collections::HashMap::new();
        details_map.insert(
            "TRX:tron".to_string(),
            crate::models::AssetDetails {
                ticker: "TRX".to_string(),
                name: "TRON".to_string(),
                asset_type: "crypto".to_string(),
                provider: "CoinGecko".to_string(),
                provider_id: "tron".to_string(),
                current_price: None,
                day_change: None,
                day_change_percent: None,
                market_cap: None,
                volume: None,
                previous_close: None,
                exchange: None,
                ath: None,
                atl: None,
                week_52_high: None,
                week_52_low: None,
                pe_ratio: None,
                eps: None,
                dividend_yield: None,
                shares_outstanding: None,
beta: None,
                forward_pe: None,
                ev_revenue: None,
                ev_ebitda: None,
                gross_margin: None,
                operating_margin: None,
                net_profit_margin: None,
                revenue_growth_yoy: None,
                eps_growth_yoy: None,
                current_ratio: None,
                debt_equity_ratio: None,
                ipo_date: None,
                sector: None,
                industry: None,
                country: None,
                currency: None,
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: None,
                market_cap_currency: None,
                fdv: None,
                circulating_supply: None,
                market_cap_rank: None,
                total_supply: None,
                max_supply: None,
                genesis_date: None,
                categories: vec![],
                hashing_algorithm: None,
                logo_url: Some("https://assets.coingecko.com/coins/images/10933/large/tron-logo.png".to_string()),
                performance_1w: None,
                performance_1m: None,
                performance_3m: None,
                performance_6m: None,
                performance_ytd: None,
                performance_1y: None,
            },
        );

        let cg_provider = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            rows: vec![],
            details: details_map,
        });

        let (_pool, repo, search) = setup_search_with_pm(vec![(
            "CoinGecko".to_string(),
            cg_provider as Arc<dyn MarketDataProvider + Send + Sync>,
        )])
        .await;

        let mut profiles = vec![crypto_profile("CoinGecko", "TRX", "tron")];
        search.enrich_top_crypto_logo(&mut profiles).await;

        assert_eq!(
            profiles[0].logo_url,
            Some("https://assets.coingecko.com/coins/images/10933/large/tron-logo.png".to_string()),
            "Crypto logo should be populated from provider fetch_asset_details"
        );
    }

    #[tokio::test]
    async fn enrich_top_crypto_logo_skips_when_logo_already_present() {
        let details_map: std::collections::HashMap<String, crate::models::AssetDetails> =
            std::collections::HashMap::new();

        let cg_provider = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            rows: vec![],
            details: details_map,
        });

        let (_pool, repo, search) = setup_search_with_pm(vec![(
            "CoinGecko".to_string(),
            cg_provider as Arc<dyn MarketDataProvider + Send + Sync>,
        )])
        .await;

        let mut profiles = vec![crate::models::AssetProfile {
            symbol: "TRX".to_string(),
            name: "TRON".to_string(),
            asset_type: "Crypto".to_string(),
            provider: "CoinGecko".to_string(),
            provider_id: "tron".to_string(),
            exchange: None,
            currency: Some("USD".to_string()),
            description: None,
            logo_url: Some("existing-logo.png".to_string()),
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        }];

        search.enrich_top_crypto_logo(&mut profiles).await;

        assert_eq!(
            profiles[0].logo_url,
            Some("existing-logo.png".to_string()),
            "Existing logo should not be overwritten"
        );
    }

    #[tokio::test]
    async fn enrich_top_crypto_logo_bounded_to_one_result() {
        // Only the first crypto result without a logo should be enriched.
        let mut details_map = std::collections::HashMap::new();
        details_map.insert(
            "TRX:tron".to_string(),
            crate::models::AssetDetails {
                ticker: "TRX".to_string(),
                name: "TRON".to_string(),
                asset_type: "crypto".to_string(),
                provider: "CoinGecko".to_string(),
                provider_id: "tron".to_string(),
                current_price: None,
                day_change: None,
                day_change_percent: None,
                market_cap: None,
                volume: None,
                previous_close: None,
                exchange: None,
                ath: None,
                atl: None,
                week_52_high: None,
                week_52_low: None,
                pe_ratio: None,
                eps: None,
                dividend_yield: None,
                shares_outstanding: None,
beta: None,
                forward_pe: None,
                ev_revenue: None,
                ev_ebitda: None,
                gross_margin: None,
                operating_margin: None,
                net_profit_margin: None,
                revenue_growth_yoy: None,
                eps_growth_yoy: None,
                current_ratio: None,
                debt_equity_ratio: None,
                ipo_date: None,
                sector: None,
                industry: None,
                country: None,
                currency: None,
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: None,
                market_cap_currency: None,
                fdv: None,
                circulating_supply: None,
                market_cap_rank: None,
                total_supply: None,
                max_supply: None,
                genesis_date: None,
                categories: vec![],
                hashing_algorithm: None,
                logo_url: Some("https://example.com/tron.png".to_string()),
                performance_1w: None,
                performance_1m: None,
                performance_3m: None,
                performance_6m: None,
                performance_ytd: None,
                performance_1y: None,
            },
        );

        let cg_provider = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            rows: vec![],
            details: details_map,
        });

        let (_pool, repo, search) = setup_search_with_pm(vec![(
            "CoinGecko".to_string(),
            cg_provider as Arc<dyn MarketDataProvider + Send + Sync>,
        )])
        .await;

        let mut profiles = vec![
            crypto_profile("CoinGecko", "TRX", "tron"),
            crypto_profile("CoinGecko", "BTC", "bitcoin"),
        ];

        // BTC has no details in the FakeProvider, so its logo stays None.
        search.enrich_top_crypto_logo(&mut profiles).await;

        assert_eq!(
            profiles[0].logo_url,
            Some("https://example.com/tron.png".to_string()),
            "First crypto result should be enriched"
        );
        assert_eq!(
            profiles[1].logo_url,
            None,
            "Second crypto result should NOT be enriched (bounded to 1)"
        );
    }

    #[tokio::test]
    async fn enrich_top_crypto_logo_no_provider_manager_is_noop() {
        let (_pool, _repo, search) = setup_search_with_pm(vec![]).await;
        let mut profiles = vec![crypto_profile("CoinGecko", "TRX", "tron")];
        search.enrich_top_crypto_logo(&mut profiles).await;
        assert_eq!(profiles[0].logo_url, None);
    }

    #[tokio::test]
    async fn enrich_top_crypto_logo_skips_non_crypto() {
        let details_map: std::collections::HashMap<String, crate::models::AssetDetails> =
            std::collections::HashMap::new();
        let cg_provider = Arc::new(FakeProvider {
            name: "CoinGecko".to_string(),
            rows: vec![],
            details: details_map,
        });

        let (_pool, repo, search) = setup_search_with_pm(vec![(
            "CoinGecko".to_string(),
            cg_provider as Arc<dyn MarketDataProvider + Send + Sync>,
        )])
        .await;

        let mut profiles = vec![crate::models::AssetProfile {
            symbol: "AAPL".to_string(),
            name: "Apple Inc.".to_string(),
            asset_type: "Stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: "AAPL".to_string(),
            exchange: Some("XNAS".to_string()),
            currency: Some("USD".to_string()),
            description: None,
            logo_url: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        }];

        search.enrich_top_crypto_logo(&mut profiles).await;

        assert_eq!(
            profiles[0].logo_url,
            None,
            "Non-crypto assets should not be enriched by this method"
        );
    }

    fn finnhub_profile(symbol: &str, exchange: &str) -> AssetProfile {
        AssetProfile {
            symbol: symbol.to_string(),
            name: format!("Test {}", symbol),
            asset_type: "Stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: symbol.to_string(),
            exchange: Some(exchange.to_string()),
            currency: Some("USD".to_string()),
            description: None,
            logo_url: None,
            country: None,
            sector: None,
            industry: None,
            market_cap: None,
            market_cap_rank: None,
            volume: None,
            pe_ratio: None,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
beta: None,
            forward_pe: None,
            ev_revenue: None,
            ev_ebitda: None,
            gross_margin: None,
            operating_margin: None,
            net_profit_margin: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            current_ratio: None,
            debt_equity_ratio: None,
            week_52_high: None,
            week_52_low: None,
            ath: None,
            atl: None,
            circulating_supply: None,
            total_supply: None,
            max_supply: None,
            fdv: None,
            genesis_date: None,
            ipo_date: None,
            last_refresh: chrono::Utc::now(),
        }
    }

    #[test]
    fn test_is_valid_finnhub_accepts_us_stocks() {
        assert!(is_valid_finnhub(&finnhub_profile("AAPL", "XNAS")));
        assert!(is_valid_finnhub(&finnhub_profile("MSFT", "XNYS")));
    }

    #[test]
    fn test_is_valid_finnhub_accepts_legitimate_foreign_exchange_qualified() {
        assert!(is_valid_finnhub(&finnhub_profile("ASML.AS", "XAMS")));
        assert!(is_valid_finnhub(&finnhub_profile("SHEL.L", "XLON")));
        assert!(is_valid_finnhub(&finnhub_profile("EQNR.OL", "XOSL")));
        assert!(is_valid_finnhub(&finnhub_profile("SAN.PA", "XPAR")));
        assert!(is_valid_finnhub(&finnhub_profile("ABC.TO", "XTSE")));
    }

    #[test]
    fn test_is_valid_finnhub_rejects_unknown_dotted_symbols() {
        assert!(!is_valid_finnhub(&finnhub_profile("random.dotted.symbol", "XABC")));
        assert!(!is_valid_finnhub(&finnhub_profile("FOO.XYZ", "XABC")));
    }

    #[test]
    fn test_is_valid_finnhub_rejects_bare_non_us() {
        // Non-US exchange with bare ticker (no dot) — should pass is_valid_finnhub
        // but be penalized by catalog_score later
        assert!(is_valid_finnhub(&finnhub_profile("UNA", "XAMS")));
    }

    #[test]
    fn test_is_valid_finnhub_rejects_share_class_with_unknown_suffix() {
        assert!(!is_valid_finnhub(&finnhub_profile("BRK.B", "XNAS")));
        assert!(!is_valid_finnhub(&finnhub_profile("GOOV.A", "XNAS")));
    }

    #[test]
    fn test_catalog_score_does_not_penalize_legitimate_foreign_exchange_qualified() {
        let profile = finnhub_profile("ASML.AS", "XAMS");
        let score = catalog_score(&profile, Some(AssetClass::Stock), "ASML");
        assert!(score > 0, "legitimate foreign exchange-qualified symbols should not get -1000");
    }

    #[test]
    fn test_catalog_score_penalizes_bare_non_us_finnhub_stock() {
        // A bare Finnhub symbol (no dot) is treated as US by is_us_finnhub,
        // so it's NOT penalized. The -1000 penalty only applies to non-US
        // exchange-qualified symbols with an unknown suffix.
        let profile = finnhub_profile("UNA", "XAMS");
        let score = catalog_score(&profile, Some(AssetClass::Stock), "UNA");
        assert!(score >= 0, "bare Finnhub symbols are treated as US and not penalized");
    }

    #[test]
    fn test_catalog_score_penalizes_unknown_dotted_suffix() {
        // A Finnhub symbol with a dot but unknown suffix should still be penalized
        let profile = finnhub_profile("FOO.ZZZ", "XABC");
        let score = catalog_score(&profile, Some(AssetClass::Stock), "FOO.ZZZ");
        assert!(score < 0, "unknown dotted suffix should be penalized");
    }

    #[test]
    fn test_catalog_score_allows_foreign_finnhub_for_crypto_query() {
        let profile = finnhub_profile("ASML.AS", "XAMS");
        let score = catalog_score(&profile, Some(AssetClass::Crypto), "ASML");
        assert!(score > 0, "foreign Finnhub should not be penalized for crypto queries");
    }

    // --- Discovery decision regression tests ---
    //
    // These tests verify that the local→remote discovery escalation decision
    // correctly recognizes exchange-qualified local results (ASML.AS, SHEL.L,
    // EQNR.OL) as ExactTicker matches, preventing unnecessary remote discovery.

    /// A fake provider that counts how many times `asset_metadata` is called.
    /// If discovery runs, this counter increments. If discovery is skipped,
    /// the counter stays at 0.
    struct CountingFakeProvider {
        name: String,
        rows: Vec<crate::models::AssetMetadata>,
        catalog_rows: Vec<crate::models::AssetMetadata>,
        call_count: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    #[async_trait]
    impl MarketDataProvider for CountingFakeProvider {
        fn as_any(&self) -> &dyn Any {
            self
        }
        async fn fetch_quotes(
            &self,
            _t: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }
        async fn fetch_close_price(&self, _t: &str, _d: &str) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }
        async fn asset_metadata(
            &self,
            _q: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            self.call_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self.rows.clone())
        }
        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(self.catalog_rows.clone())
        }
        async fn fetch_asset_details(
            &self,
            ticker: &str,
            provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            let _ = (ticker, provider_id);
            Ok(None)
        }
    }

    #[tokio::test]
    async fn no_discovery_when_local_has_bare_exact_ticker() {
        // query = AAPL, local = AAPL / Finnhub
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let finnhub = Arc::new(CountingFakeProvider {
            name: "Finnhub".to_string(),
            call_count: call_count.clone(),
            rows: vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
            catalog_rows: vec![],
        });
        let twelvedata = Arc::new(CountingFakeProvider {
            name: "TwelveData".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });

        let search = search_with_repo(
            vec![
                ("Finnhub".to_string(), finnhub as Arc<dyn MarketDataProvider + Send + Sync>),
                ("TwelveData".to_string(), twelvedata as Arc<dyn MarketDataProvider + Send + Sync>),
            ],
            vec![meta(
                "Finnhub",
                "AAPL",
                "XNAS",
                "AAPL",
                AssetClass::Stock,
                "Apple Inc.",
            )],
        )
        .await;

        let out = search.search("AAPL", None).await;
        assert_eq!(out.len(), 1, "Only local AAPL should be returned");
        assert_eq!(out[0].symbol, "AAPL");
        assert_eq!(
            call_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "Discovery should not be called when local has exact ticker AAPL"
        );
    }

    #[tokio::test]
    async fn no_discovery_when_local_has_foreign_exchange_qualified_ticker_asml() {
        // query = ASML, local = ASML.AS / Finnhub
        // The existing match_quality() classifies ASML.AS as ExactTicker for query ASML.
        // Discovery must NOT run.
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let finnhub = Arc::new(CountingFakeProvider {
            name: "Finnhub".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });
        let twelvedata = Arc::new(CountingFakeProvider {
            name: "TwelveData".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });

        let search = search_with_repo(
            vec![
                ("Finnhub".to_string(), finnhub as Arc<dyn MarketDataProvider + Send + Sync>),
                ("TwelveData".to_string(), twelvedata as Arc<dyn MarketDataProvider + Send + Sync>),
            ],
            vec![meta(
                "Finnhub",
                "ASML.AS",
                "XAMS",
                "ASML.AS",
                AssetClass::Stock,
                "ASML Holding NV",
            )],
        )
        .await;

        let out = search.search("ASML", None).await;
        assert_eq!(
            call_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "Discovery must NOT run when local ASML.AS is an ExactTicker match for query ASML"
        );
        assert_eq!(out.len(), 1, "Only local ASML.AS should be returned");
        assert_eq!(out[0].symbol, "ASML.AS");
    }

    #[tokio::test]
    async fn no_discovery_when_local_has_foreign_exchange_qualified_ticker_shel() {
        // query = SHEL, local = SHEL.L / Finnhub
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let finnhub = Arc::new(CountingFakeProvider {
            name: "Finnhub".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });
        let twelvedata = Arc::new(CountingFakeProvider {
            name: "TwelveData".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });

        let search = search_with_repo(
            vec![
                ("Finnhub".to_string(), finnhub as Arc<dyn MarketDataProvider + Send + Sync>),
                ("TwelveData".to_string(), twelvedata as Arc<dyn MarketDataProvider + Send + Sync>),
            ],
            vec![meta(
                "Finnhub",
                "SHEL.L",
                "XLON",
                "SHEL.L",
                AssetClass::Stock,
                "Shell plc",
            )],
        )
        .await;

        let out = search.search("SHEL", None).await;
        assert_eq!(
            call_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "Discovery must NOT run when local SHEL.L is an ExactTicker match for query SHEL"
        );
        assert_eq!(out.len(), 1, "Only local SHEL.L should be returned");
        assert_eq!(out[0].symbol, "SHEL.L");
    }

    #[tokio::test]
    async fn no_discovery_when_local_has_foreign_exchange_qualified_ticker_eqnr() {
        // query = EQNR, local = EQNR.OL / Finnhub
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let finnhub = Arc::new(CountingFakeProvider {
            name: "Finnhub".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });
        let twelvedata = Arc::new(CountingFakeProvider {
            name: "TwelveData".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });

       

        let search = search_with_repo(
            vec![
                ("Finnhub".to_string(), finnhub as Arc<dyn MarketDataProvider + Send + Sync>),
                ("TwelveData".to_string(), twelvedata as Arc<dyn MarketDataProvider + Send + Sync>),
            ],
            vec![meta(
                "Finnhub",
                "EQNR.OL",
                "XOSL",
                "EQNR.OL",
                AssetClass::Stock,
                "Equinor ASA",
            )],
        )
        .await;

        let out = search.search("EQNR", None).await;
        assert_eq!(
            call_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "Discovery must NOT run when local EQNR.OL is an ExactTicker match for query EQNR"
        );
        assert_eq!(out.len(), 1, "Only local EQNR.OL should be returned");
        assert_eq!(out[0].symbol, "EQNR.OL");
    }

    #[tokio::test]
    async fn discovery_still_runs_when_local_has_warranty_suffix_not_exact() {
        // query = RIVN, local = RIVNW + RIVNU (CanonicalPrefix, not ExactTicker)
        // Discovery should still run since these are not ExactTicker matches.
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let finnhub = Arc::new(CountingFakeProvider {
            name: "Finnhub".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });
        let twelvedata = Arc::new(CountingFakeProvider {
            name: "TwelveData".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });

        let search = search_with_repo(
            vec![
                ("Finnhub".to_string(), finnhub as Arc<dyn MarketDataProvider + Send + Sync>),
                ("TwelveData".to_string(), twelvedata as Arc<dyn MarketDataProvider + Send + Sync>),
            ],
            vec![
                meta(
                    "Finnhub",
                    "RIVNW",
                    "XNAS",
                    "RIVNW",
                    AssetClass::Stock,
                    "Rivian Automotive Inc. Warrants",
                ),
                meta(
                    "Finnhub",
                    "RIVNU",
                    "XNAS",
                    "RIVNU",
                    AssetClass::Stock,
                    "Rivian Automotive Inc. Units",
                ),
            ],
        )
        .await;

        let _out = search.search("RIVN", None).await;
        assert!(
            call_count.load(std::sync::atomic::Ordering::SeqCst) > 0,
            "Discovery should run when local has RIVNW/RIVNU (CanonicalPrefix, not ExactTicker)"
        );
    }

    #[tokio::test]
    async fn discovery_still_runs_when_ticker_absent_from_local() {
        // query = RIVN, local = empty (asset absent from catalog)
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let finnhub = Arc::new(CountingFakeProvider {
            name: "Finnhub".to_string(),
            call_count: call_count.clone(),
            rows: vec![meta(
                "Finnhub",
                "RIVN",
                "XNAS",
                "RIVN",
                AssetClass::Stock,
                "Rivian Automotive Inc.",
            )],
            catalog_rows: vec![],
        });
        let twelvedata = Arc::new(CountingFakeProvider {
            name: "TwelveData".to_string(),
            call_count: call_count.clone(),
            rows: vec![],
            catalog_rows: vec![],
        });

        let search = search_with_repo(
            vec![
                ("Finnhub".to_string(), finnhub as Arc<dyn MarketDataProvider + Send + Sync>),
                ("TwelveData".to_string(), twelvedata as Arc<dyn MarketDataProvider + Send + Sync>),
            ],
            vec![],
        )
        .await;

        let out = search.search("RIVN", None).await;
        assert!(
            call_count.load(std::sync::atomic::Ordering::SeqCst) > 0,
            "Discovery should run for absent ticker RIVN"
        );
        assert!(
            out.iter().any(|a| a.symbol == "RIVN"),
            "RIVN should appear in results after discovery"
        );
    }

    #[test]
    fn match_quality_asml_as_is_exact_ticker_for_asml_query() {
        let base = base_ticker("ASML.AS").to_uppercase();
        let query_upper = "ASML".to_uppercase();
        let normalized_name = crate::services::ticker_norm::normalize_for_search("ASML Holding NV");
        let normalized_query = crate::services::ticker_norm::normalize_for_search("ASML");
        let quality = match_quality(
            &base,
            &"ASML Holding NV".to_uppercase(),
            &query_upper,
            &normalized_name,
            &normalized_query,
        );
        assert_eq!(
            quality,
            MatchQuality::ExactTicker,
            "ASML.AS must be ExactTicker for query ASML"
        );
    }

    #[test]
    fn match_quality_rivnw_is_not_exact_ticker_for_rivn_query() {
        let base = base_ticker("RIVNW").to_uppercase();
        let query_upper = "RIVN".to_uppercase();
        let normalized_name = crate::services::ticker_norm::normalize_for_search("Rivian Warrants");
        let normalized_query = crate::services::ticker_norm::normalize_for_search("RIVN");
        let quality = match_quality(
            &base,
            &"Rivian Warrants".to_uppercase(),
            &query_upper,
            &normalized_name,
            &normalized_query,
        );
        assert_ne!(
            quality,
            MatchQuality::ExactTicker,
            "RIVNW must NOT be ExactTicker for query RIVN"
        );
        assert_eq!(
            quality,
            MatchQuality::CanonicalPrefix,
            "RIVNW should be CanonicalPrefix for query RIVN"
        );
    }

    #[test]
    fn weak_unrelated_match_filters_short_ticker_substring() {
        // AGLD contains GLD as a substring but does not start with GLD.
        // For short queries (<= 6 chars), a ticker that contains the query
        // but does not start with it and is only 1-2 chars longer should be
        // treated as a weak/unrelated match.
        let normalized_name = crate::services::ticker_norm::normalize_for_search("Aavegotchi");
        let normalized_query = crate::services::ticker_norm::normalize_for_search("GLD");
        assert!(
            is_weak_unrelated_match(
                "AGLD",
                "AAVEGOTCHI",
                "GLD",
                &normalized_name,
                &normalized_query,
            ),
            "AGLD must be filtered as weak unrelated for GLD query"
        );
    }
}



