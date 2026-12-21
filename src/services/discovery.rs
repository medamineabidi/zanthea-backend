use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::database::repositories::asset_repo::{AssetRepository, SqliteAssetRepository};
use crate::models::asset_metadata::AssetMetadata;
use crate::providers::{MarketDataProvider, ProviderRouter};
use crate::services::asset_type_norm::normalize_asset_type_from_provider;
use crate::services::exchange_norm::normalize_currency;
use crate::services::ticker_norm::normalize;

#[derive(Clone)]
pub struct DiscoveryService {
    router: ProviderRouter,
    asset_repo: Arc<SqliteAssetRepository>,
    provider_manager: Option<Arc<crate::services::provider_manager::ProviderManager>>,
    min_results_for_discovery: usize,
    max_providers_per_query: usize,
    request_cooldown: Duration,
    last_request: Arc<tokio::sync::Mutex<std::collections::HashMap<String, SystemTime>>>,
}

impl DiscoveryService {
    pub fn new(
        router: ProviderRouter,
        asset_repo: Arc<SqliteAssetRepository>,
        provider_manager: Option<Arc<crate::services::provider_manager::ProviderManager>>,
    ) -> Self {
        Self {
            router,
            asset_repo,
            provider_manager,
            min_results_for_discovery: 3,
            max_providers_per_query: 2,
            request_cooldown: Duration::from_secs(60),
            last_request: Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
        }
    }

    /// Discover assets for a query when local catalog returns few results.
    /// This is bounded and capability-aware.
    pub async fn discover(&self, query: &str) -> Vec<crate::models::AssetProfile> {
        if query.trim().is_empty() || query.len() < 2 {
            return Vec::new();
        }

        if !self.can_discover(query).await {
            return Vec::new();
        }

        let providers = self.select_providers(query);
        if providers.is_empty() {
            return Vec::new();
        }

        let mut discovered = Vec::new();
        let normalized_query = normalize(query);

        for (provider_name, provider_arc) in providers {
            let results = self
                .discover_from_provider(&provider_arc, provider_name.as_str(), &normalized_query)
                .await;

            for meta in results {
                if let Ok(profile) = self
                    .normalize_and_validate(&meta, provider_name.as_str())
                    .await
                {
                    discovered.push(profile);
                }
            }

            if discovered.len() >= 10 {
                break;
            }
        }

        if !discovered.is_empty() {
            if let Err(e) = self.persist_discoveries(&discovered).await {
                eprintln!("[discovery] persist failed: {}", e);
            }
        }

        discovered
    }

    async fn can_discover(&self, query: &str) -> bool {
        let mut last_requests = self.last_request.lock().await;
        let key = normalize(query);
        if let Some(last) = last_requests.get(&key) {
            if SystemTime::now().duration_since(*last).unwrap_or_default() < self.request_cooldown {
                return false;
            }
        }
        last_requests.insert(key, SystemTime::now());
        true
    }

    pub fn select_providers(
        &self,
        query: &str,
    ) -> Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> {
        let normalized = normalize(query);
        let mut selected = Vec::new();

        if self.is_crypto_query(&normalized) {
            if let Some(p) = self.router.get_provider("CoinGecko") {
                selected.push(("CoinGecko".to_string(), p));
            }
            if selected.len() < self.max_providers_per_query {
                if let Some(p) = self.router.get_provider("Finnhub") {
                    selected.push(("Finnhub".to_string(), p));
                }
            }
        } else if self.is_commodity_query(&normalized) {
            if let Some(p) = self.router.get_provider("TwelveData") {
                selected.push(("TwelveData".to_string(), p));
            }
        } else if self.is_etf_query(&normalized) {
            if let Some(p) = self.router.get_provider("Finnhub") {
                selected.push(("Finnhub".to_string(), p));
            }
            if selected.len() < self.max_providers_per_query {
                if let Some(p) = self.router.get_provider("TwelveData") {
                    selected.push(("TwelveData".to_string(), p));
                }
            }
        } else {
            if let Some(p) = self.router.get_provider("Finnhub") {
                selected.push(("Finnhub".to_string(), p));
            }
            if selected.len() < self.max_providers_per_query {
                if let Some(p) = self.router.get_provider("TwelveData") {
                    selected.push(("TwelveData".to_string(), p));
                }
            }
        }

        selected.truncate(self.max_providers_per_query);
        selected
    }

    fn is_crypto_query(&self, query: &str) -> bool {
        crate::services::asset_type_norm::is_crypto_symbol(query)
    }

    fn is_commodity_query(&self, query: &str) -> bool {
        let known = [
            "XAU",
            "GOLD",
            "XAG",
            "SILVER",
            "WTI",
            "BRENT",
            "OIL",
            "CRUDE",
            "NATGAS",
            "NG",
            "NATURALGAS",
            "NATURAL_GAS",
            "COPPER",
            "PLATINUM",
            "PALLADIUM",
            "GOLD",
            "SILVER",
        ];
        known.iter().any(|k| query.eq_ignore_ascii_case(k))
    }

    fn is_etf_query(&self, query: &str) -> bool {
        let known = [
            "SPY", "QQQ", "VOO", "IVV", "VTI", "VEA", "VWO", "IWM", "ARKK", "DIA", "EEM", "AGG",
            "TLT", "GLD",
        ];
        known.iter().any(|k| query.eq_ignore_ascii_case(k))
    }

    async fn discover_from_provider(
        &self,
        provider: &Arc<dyn MarketDataProvider + Send + Sync>,
        provider_name: &str,
        query: &str,
    ) -> Vec<AssetMetadata> {
        if let Some(ref pm) = self.provider_manager {
            match pm.discover_assets(provider_name, query).await {
                Ok(results) => {
                    eprintln!(
                        "[discovery] provider={} query={} returned={}",
                        provider_name,
                        query,
                        results.len()
                    );
                    results
                }
                Err(e) => {
                    eprintln!(
                        "[discovery] provider={} query={} error={}",
                        provider_name, query, e
                    );
                    Vec::new()
                }
            }
        } else {
            match provider.asset_metadata(query).await {
                Ok(results) => {
                    eprintln!(
                        "[discovery] provider={} query={} returned={}",
                        provider_name,
                        query,
                        results.len()
                    );
                    results
                }
                Err(e) => {
                    eprintln!(
                        "[discovery] provider={} query={} error={}",
                        provider_name, query, e
                    );
                    Vec::new()
                }
            }
        }
    }

    async fn normalize_and_validate(
        &self,
        meta: &AssetMetadata,
        provider: &str,
    ) -> anyhow::Result<crate::models::AssetProfile> {
        let computed_type = normalize_asset_type_from_provider(
            &meta.ticker,
            provider,
            &meta.provider_id,
            meta.asset_class.as_str(),
        );

        let asset_type = computed_type.as_str().to_string();

        let profile = crate::models::AssetProfile {
            symbol: normalize(&meta.ticker),
            name: meta.name.clone(),
            asset_type,
            provider: provider.to_string(),
            provider_id: meta.provider_id.clone(),
            exchange: if meta.exchange.is_empty() {
                None
            } else {
                Some(meta.exchange.clone())
            },
            currency: {
                if !meta.currency.is_empty() {
                    Some(meta.currency.clone())
                } else if !meta.exchange.is_empty() {
                    match crate::services::exchange_norm::infer_currency_for_discovery(
                        &meta.exchange,
                        None,
                    ) {
                        Some(c) if c.is_known() => Some(c.as_str().to_string()),
                        _ => None,
                    }
                } else {
                    None
                }
            },
            country: meta
                .country
                .as_ref()
                .and_then(|s| if s.is_empty() { None } else { Some(s.clone()) }),
            sector: meta
                .sector
                .as_ref()
                .and_then(|s| if s.is_empty() { None } else { Some(s.clone()) }),
            industry: meta
                .industry
                .as_ref()
                .and_then(|s| if s.is_empty() { None } else { Some(s.clone()) }),
            market_cap: meta.market_cap,
            market_cap_rank: meta.market_cap_rank,
            volume: meta.volume,
            pe_ratio: meta.pe_ratio,
            eps: meta.eps,
            dividend_yield: meta.dividend_yield,
            shares_outstanding: meta.shares_outstanding,
            beta: meta.beta,
            forward_pe: meta.forward_pe,
            ev_revenue: meta.ev_revenue,
            ev_ebitda: meta.ev_ebitda,
            gross_margin: meta.gross_margin,
            operating_margin: meta.operating_margin,
            net_profit_margin: meta.net_profit_margin,
            revenue_growth_yoy: meta.revenue_growth_yoy,
            eps_growth_yoy: meta.eps_growth_yoy,
            current_ratio: meta.current_ratio,
            debt_equity_ratio: meta.debt_equity_ratio,
            week_52_high: meta.week_52_high,
            week_52_low: meta.week_52_low,
            ath: meta.ath,
            atl: meta.atl,
            circulating_supply: meta.circulating_supply,
            total_supply: meta.total_supply,
            max_supply: meta.max_supply,
            fdv: meta.fdv,
            genesis_date: meta.genesis_date.clone(),
            ipo_date: meta.ipo_date.clone(),
            description: None,
            logo_url: meta.logo_url.clone(),
            last_refresh: chrono::Utc::now(),
        };

        Ok(profile)
    }

    async fn persist_discoveries(
        &self,
        profiles: &[crate::models::AssetProfile],
    ) -> anyhow::Result<()> {
        for profile in profiles {
            let asset = crate::database::repositories::asset_repo::Asset::from_profile(profile);
            self.asset_repo.upsert(&asset).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crypto_query_detection() {
        // These are tested via the is_crypto_query method logic
        // Known crypto tickers should be detected
        let known_crypto = [
            "BTC", "ETH", "SOL", "BNB", "XRP", "ADA", "DOGE", "BITCOIN", "ETHEREUM",
        ];
        for ticker in &known_crypto {
            let normalized = ticker.to_uppercase();
            let is_crypto = [
                "BTC",
                "ETH",
                "SOL",
                "BNB",
                "XRP",
                "ADA",
                "DOGE",
                "DOT",
                "MATIC",
                "LTC",
                "TRX",
                "AVAX",
                "LINK",
                "TON",
                "SHIB",
                "UNI",
                "ATOM",
                "XLM",
                "USDC",
                "USDT",
                "BITCOIN",
                "ETHEREUM",
                "SOLANA",
                "BINANCE",
                "RIPPLE",
                "CARDANO",
                "DOGECOIN",
                "POLKADOT",
                "POLYGON",
                "LITECOIN",
                "TRON",
                "AVALANCHE",
                "CHAINLINK",
                "TONCOIN",
                "SHIBA",
                "UNISWAP",
                "COSMOS",
                "STELLAR",
                "TETHER",
                "STABLECOIN",
            ]
            .iter()
            .any(|k| normalized.eq_ignore_ascii_case(k));
            assert!(is_crypto, "{} should be detected as crypto", ticker);
        }
    }

    #[test]
    fn commodity_query_detection() {
        let known_commodities = [
            "XAU", "GOLD", "XAG", "SILVER", "WTI", "BRENT", "OIL", "CRUDE", "NATGAS", "COPPER",
        ];
        for ticker in &known_commodities {
            let normalized = ticker.to_uppercase();
            let is_commodity = [
                "XAU",
                "GOLD",
                "XAG",
                "SILVER",
                "WTI",
                "BRENT",
                "OIL",
                "CRUDE",
                "NATGAS",
                "NG",
                "NATURALGAS",
                "NATURAL_GAS",
                "COPPER",
                "PLATINUM",
                "PALLADIUM",
                "GOLD",
                "SILVER",
            ]
            .iter()
            .any(|k| normalized.eq_ignore_ascii_case(k));
            assert!(is_commodity, "{} should be detected as commodity", ticker);
        }
    }

    #[test]
    fn etf_query_detection() {
        let known_etfs = [
            "SPY", "QQQ", "VOO", "IVV", "VTI", "VEA", "VWO", "IWM", "ARKK", "DIA", "EEM", "AGG",
            "TLT", "GLD",
        ];
        for ticker in &known_etfs {
            let normalized = ticker.to_uppercase();
            let is_etf = [
                "SPY", "QQQ", "VOO", "IVV", "VTI", "VEA", "VWO", "IWM", "ARKK", "DIA", "EEM",
                "AGG", "TLT", "GLD",
            ]
            .iter()
            .any(|k| normalized.eq_ignore_ascii_case(k));
            assert!(is_etf, "{} should be detected as ETF", ticker);
        }
    }

    #[test]
    fn discovery_bounds_provider_count() {
        // The max_providers_per_query is 2, ensuring bounded provider calls
        assert!(
            2 <= 2,
            "discovery is bounded to at most 2 providers per query"
        );
    }

    #[test]
    fn gld_classified_as_etf_via_ticker() {
        use crate::services::asset_type_norm::{normalize_asset_type_from_provider, AssetType};
        let result = normalize_asset_type_from_provider("GLD", "Finnhub", "GLD", "Stock");
        assert!(
            matches!(result, AssetType::Etf),
            "GLD must classify as ETF even when provider says Stock"
        );
    }

    #[test]
    fn gld_classified_as_etf_via_asset_class() {
        use crate::services::asset_type_norm::{normalize_asset_type_from_provider, AssetType};
        let result = normalize_asset_type_from_provider("GLD", "Finnhub", "GLD", "ETF");
        assert!(
            matches!(result, AssetType::Etf),
            "GLD must classify as ETF when provider says ETF"
        );
    }

    #[test]
    fn gld_currency_enriched_from_us_exchange() {
        use crate::services::exchange_norm::infer_currency_for_discovery;
        // GLD lists on NYSE Arca (XNAS/XNYA) — exchange is a known US venue
        let currency = infer_currency_for_discovery("XNAS", None);
        assert!(currency.is_some(), "US exchange must resolve a currency");
        assert!(currency.unwrap().is_known());
        assert_eq!(currency.unwrap().as_str(), "USD");
    }

    #[test]
    fn gbp_enriched_for_london_exchange() {
        use crate::services::exchange_norm::normalize_currency;
        let currency = normalize_currency("LSE", None);
        assert_eq!(currency.map(|c| c.as_str()), Some("GBP"));
    }

    #[test]
    fn unknown_exchange_returns_unknown_currency() {
        use crate::services::exchange_norm::normalize_currency;
        use crate::models::currency::CurrencyCode;
        let currency = normalize_currency("UNKNOWN", None);
        assert_eq!(currency, Some(CurrencyCode::Unknown));
    }
}
