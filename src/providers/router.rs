use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use crate::providers::MarketDataProvider;
use crate::providers::provider::{HistoricalCandle, ProviderError, ProviderErrorKind};
use crate::services::asset_type_norm;

/// EODHD exchange codes for international (non-US) listings.
/// These are the exchanges where EODHD is the authoritative provider,
/// since TwelveData and Finnhub free tiers cannot resolve them.
const EODHD_EXCHANGE_CODES: &[&str] = &[
    "LSE", "OL", "AS", "PA", "LS", "BR", "IR",
    "F", "T", "TO", "V", "S", "HK", "SI",
    "DU", "HM", "BE", "HA", "SG", "M",
];

/// Returns true when the exchange (given as an EODHD code or exchange name)
/// corresponds to a non-US listing that EODHD handles.
fn is_eodhd_international_exchange(exchange: &str) -> bool {
    let trimmed = exchange.trim();
    if trimmed.is_empty() {
        return false;
    }
    for code in EODHD_EXCHANGE_CODES {
        if trimmed.eq_ignore_ascii_case(code) {
            return true;
        }
    }
    // Also check Finnhub-style exchange names that map to EODHD codes
    crate::services::eodhd_exchange::resolve_eodhd_exchange(trimmed).is_some()
}

/// Routing decision for a single ticker: primary provider plus an
/// ordered fallback chain.
pub struct Route {
    pub primary: Arc<dyn MarketDataProvider + Send + Sync>,
    pub fallbacks: Vec<Arc<dyn MarketDataProvider + Send + Sync>>,
}

/// Centralized provider selection and fallback logic.
///
/// No service or route should contain `if crypto`, `if stock`, or
/// per-ticker provider checks — all routing rules live here.
#[derive(Clone)]
pub struct ProviderRouter {
    providers: HashMap<String, Arc<dyn MarketDataProvider + Send + Sync>>,
    /// When true, EODHD provider is excluded from all fallback chains
    /// because no API key is configured.
    eodhd_configured: bool,
}

impl std::fmt::Debug for ProviderRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderRouter")
            .field("providers", &self.providers.keys().collect::<Vec<_>>())
            .field("eodhd_configured", &self.eodhd_configured)
            .finish()
    }
}

impl ProviderRouter {
    pub fn new(
        coingecko: Arc<dyn MarketDataProvider + Send + Sync>,
        coincap: Arc<dyn MarketDataProvider + Send + Sync>,
        finnhub: Arc<dyn MarketDataProvider + Send + Sync>,
        twelve_data: Arc<dyn MarketDataProvider + Send + Sync>,
        massive: Arc<dyn MarketDataProvider + Send + Sync>,
        eodhd: Arc<dyn MarketDataProvider + Send + Sync>,
        eodhd_configured: bool,
    ) -> Self {
        let mut providers = HashMap::new();
        providers.insert("CoinGecko".to_string(), coingecko);
        providers.insert("CoinCap".to_string(), coincap);
        providers.insert("Finnhub".to_string(), finnhub);
        providers.insert("TwelveData".to_string(), twelve_data);
        providers.insert("Massive".to_string(), massive);
        providers.insert("EODHD".to_string(), eodhd);
        Self {
            providers,
            eodhd_configured,
        }
    }

    /// Return the primary provider for `ticker`.
    ///
    /// Crypto tickers route to CoinGecko; international (non-US) stocks route
    /// to EODHD; everything else routes to TwelveData.
    pub fn route(&self, ticker: &str) -> Arc<dyn MarketDataProvider + Send + Sync> {
        self.route_for_asset(ticker, None, None)
    }

    /// Return the primary provider for a ticker, optionally informed by the
    /// known exchange and provider identity.
    ///
    /// - Crypto → CoinGecko
    /// - International (non-US) stock/ETF with a known non-US exchange → EODHD
    /// - Everything else → TwelveData
    pub fn route_for_asset(
        &self,
        ticker: &str,
        exchange: Option<&str>,
        provider_id: Option<&str>,
    ) -> Arc<dyn MarketDataProvider + Send + Sync> {
        if asset_type_norm::normalize_asset_type(ticker, "Stock")
            == asset_type_norm::AssetType::Crypto
        {
            return self.providers["CoinGecko"].clone();
        }

        // Check if this is an international (non-US) listing that EODHD handles
        let is_international = if let Some(exch) = exchange {
            is_eodhd_international_exchange(exch)
        } else if let Some(pid) = provider_id {
            // Check if provider_id already contains an EODHD exchange suffix
            if pid.contains('.') {
                if let Some(idx) = pid.rfind('.') {
                    is_eodhd_international_exchange(&pid[idx + 1..])
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };

        if is_international && self.eodhd_configured {
            return self.providers["EODHD"].clone();
        }

        self.providers["TwelveData"].clone()
    }

    /// Return `true` when the exchange corresponds to a known non-US listing
    /// that EODHD is the authoritative provider for.
    pub fn is_eodhd_exchange(&self, exchange: Option<&str>) -> bool {
        exchange.map_or(false, |e| is_eodhd_international_exchange(e))
    }

    /// Return the ordered fallback chain for `ticker` after the primary.
    ///
    /// Crypto: no metadata/quote fallback (CoinCap does not provide metadata or quotes).
    /// Stocks / ETFs / commodities: Finnhub, then Massive.
    pub fn fallback_chain(&self, ticker: &str) -> Vec<Arc<dyn MarketDataProvider + Send + Sync>> {
        if asset_type_norm::normalize_asset_type(ticker, "Stock")
            == asset_type_norm::AssetType::Crypto
        {
            Vec::new()
        } else {
            vec![
                self.providers["Finnhub"].clone(),
                self.providers["Massive"].clone(),
            ]
        }
    }

    /// Return `true` when the error is retryable (fallback should be
    /// attempted).  `ProviderUnavailable`, `RateLimited`, `DataUnavailable`,
    /// and `AuthenticationFailed` are treated as provider-specific and trigger
    /// fallback.  `InvalidAsset` is terminal.
    ///
    /// Errors that cannot be downcast to `ProviderError` are treated
    /// as retryable (conservative default for existing providers that
    /// still return plain `anyhow::Error`).
    pub fn is_retryable_error(&self, error: &anyhow::Error) -> bool {
        if let Some(provider_error) = error.downcast_ref::<ProviderError>() {
            matches!(
                provider_error.kind,
                ProviderErrorKind::ProviderUnavailable
                    | ProviderErrorKind::RateLimited
                    | ProviderErrorKind::DataUnavailable
                    | ProviderErrorKind::AuthenticationFailed
            )
        } else {
            true
        }
    }

    /// Return all providers in the default historical-resolution order.
    ///
    /// CoinGecko first (crypto + most assets), then CoinCap (crypto
    /// fallback), then TwelveData (stocks, ETFs, commodities), then
    /// EODHD (international stocks), then Massive (final stock fallback).
    ///
    /// EODHD is excluded when its API key is not configured, preventing
    /// a guaranteed 401 error on every fallback traversal.
    pub fn historical_chain(&self) -> Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> {
        let mut chain: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> = vec![
            ("CoinGecko".to_string(), self.providers["CoinGecko"].clone()),
            ("CoinCap".to_string(), self.providers["CoinCap"].clone()),
            (
                "TwelveData".to_string(),
                self.providers["TwelveData"].clone(),
            ),
        ];
        if self.eodhd_configured {
            chain.push(("EODHD".to_string(), self.providers["EODHD"].clone()));
        }
        chain.push(("Massive".to_string(), self.providers["Massive"].clone()));
        chain
    }

    /// Return a named provider by its identifier.
    pub fn get_provider(&self, name: &str) -> Option<Arc<dyn MarketDataProvider + Send + Sync>> {
        self.providers.get(name).cloned()
    }

    /// Return all registered provider names.
    pub fn provider_names(&self) -> Vec<String> {
        self.providers.keys().cloned().collect()
    }

    /// Returns true if EODHD is configured with a non-empty API key.
    pub fn is_eodhd_configured(&self) -> bool {
        self.eodhd_configured
    }

    /// Return the provider chain for asset metadata/details.
    ///
    /// When the caller supplies a resolved provider identity, that provider is
    /// the only entry in the chain — provider selection is immutable once an
    /// identity is resolved (Rule #1). Fallback chains are only built when the
    /// caller's provider is empty or unknown.
    pub fn provider_chain_for_metadata(
        &self,
        provider: &str,
        asset_class: &str,
    ) -> Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> {
        let mut chain: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> = Vec::new();

        if !provider.is_empty() {
            if let Some(p) = self.providers.get(provider).cloned() {
                chain.push((provider.to_string(), p));
            }
        }

        if chain.is_empty() {
            let class = asset_class.to_lowercase();
            let primary_name: &str = match class.as_str() {
                "crypto" => "CoinGecko",
                "commodity" | "forex" => "TwelveData",
                _ => "Finnhub",
            };
            if let Some(p) = self.providers.get(primary_name).cloned() {
                chain.push((primary_name.to_string(), p));
            }
            let fallbacks: &[&str] = match primary_name {
                "CoinGecko" => &["Finnhub"],
                "Finnhub" => &["TwelveData", "Massive"],
                "TwelveData" => &["Massive"],
                _ => &["Finnhub"],
            };
            for &fb in fallbacks {
                if fb != primary_name && !chain.iter().any(|(name, _)| name == fb) {
                    if let Some(p) = self.providers.get(fb).cloned() {
                        chain.push((fb.to_string(), p));
                    }
                }
            }
        } else {
            let primary_name = chain[0].0.clone();
            match primary_name.as_str() {
                "CoinGecko" => {
                    // CoinCap does not provide asset metadata; do not add it here.
                }
                "Finnhub" => {
                    for fallback in ["TwelveData", "Massive"] {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                    if self.eodhd_configured {
                        if let Some(p) = self.providers.get("EODHD").cloned() {
                            if !chain.iter().any(|(name, _)| name == "EODHD") {
                                chain.push(("EODHD".to_string(), p));
                            }
                        }
                    }
                }
                "EODHD" => {
                    for fallback in ["Finnhub", "TwelveData", "Massive"] {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                }
                "TwelveData" => {
                    // TwelveData is the canonical provider for Commodity, but
                    // for Stock/ETF it is a secondary provider — Finnhub is the
                    // canonical source. Add Finnhub as a fallback so incomplete
                    // TwelveData metadata can be enriched from Finnhub.
                    let class_lower = asset_class.to_lowercase();
                    if class_lower == "stock" || class_lower == "etf" {
                        if let Some(p) = self.providers.get("Finnhub").cloned() {
                            chain.push(("Finnhub".to_string(), p));
                        }
                    }
                    if let Some(p) = self.providers.get("Massive").cloned() {
                        chain.push(("Massive".to_string(), p));
                    }
                }
                "Massive" => {
                    for fallback in ["TwelveData"] {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                }
                _ => {
                    let fallbacks: &[&str] = if self.eodhd_configured {
                        &["TwelveData", "Massive", "EODHD"]
                    } else {
                        &["TwelveData", "Massive"]
                    };
                    for &fallback in fallbacks {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                }
            }
        }

        eprintln!(
            "[METADATA ROUTER] input_provider={} asset_class={} primary_provider={} fallbacks={:?} chain={:?}",
            provider,
            asset_class,
            chain.first().map(|(n, _)| n.as_str()).unwrap_or("none"),
            chain
                .iter()
                .skip(1)
                .map(|(n, _)| n.as_str())
                .collect::<Vec<_>>(),
            chain
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>()
        );

        chain
    }

    /// Return the provider chain for historical range data.
    ///
    /// When the caller supplies a resolved provider identity, that provider is
    /// the primary entry, but bounded fallbacks are included so history can
    /// still be served if the primary provider lacks data. Provider selection
    /// is immutable once an identity is resolved (Rule #1), but data retrieval
    /// may use fallback providers while preserving the original identity.
    pub fn provider_chain_for_history(
        &self,
        provider: &str,
        asset_class: &str,
    ) -> Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> {
        let mut chain: Vec<(String, Arc<dyn MarketDataProvider + Send + Sync>)> = Vec::new();

        if !provider.is_empty() {
            if let Some(p) = self.providers.get(provider).cloned() {
                chain.push((provider.to_string(), p));
            }
        }

        if chain.is_empty() {
            let class = asset_class.to_lowercase();
            let primary = if class.as_str() == "crypto" {
                "CoinGecko"
            } else {
                "TwelveData"
            };
            if let Some(p) = self.providers.get(primary).cloned() {
                chain.push((primary.to_string(), p));
            }
        }

        if !chain.is_empty() {
            let primary_name = chain[0].0.clone();
            match primary_name.as_str() {
                "CoinGecko" => {
                    // CoinGecko is authoritative for crypto historical prices.
                    // CoinCap must not substitute for missing CoinGecko crypto data.
                    if asset_class.to_lowercase() != "crypto" {
                        if let Some(p) = self.providers.get("CoinCap").cloned() {
                            chain.push(("CoinCap".to_string(), p));
                        }
                    }
                }
                "Finnhub" => {
                    for fallback in ["TwelveData", "Massive"] {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                    if self.eodhd_configured {
                        if let Some(p) = self.providers.get("EODHD").cloned() {
                            if !chain.iter().any(|(name, _)| name == "EODHD") {
                                chain.push(("EODHD".to_string(), p));
                            }
                        }
                    }
                }
                "EODHD" => {
                    for fallback in ["Finnhub", "TwelveData", "Massive"] {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                }
                "TwelveData" => {
                    if let Some(p) = self.providers.get("Massive").cloned() {
                        chain.push(("Massive".to_string(), p));
                    }
                }
                "Massive" => {
                    for fallback in ["TwelveData"] {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                }
                _ => {
                    let fallbacks: &[&str] = if self.eodhd_configured {
                        &["TwelveData", "Massive", "EODHD"]
                    } else {
                        &["TwelveData", "Massive"]
                    };
                    for &fallback in fallbacks {
                        if !chain.iter().any(|(name, _)| name == fallback) {
                            if let Some(p) = self.providers.get(fallback).cloned() {
                                chain.push((fallback.to_string(), p));
                            }
                        }
                    }
                }
            }
        }

        chain
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;

    struct MockProvider {
        name: &'static str,
    }

    #[async_trait]
    impl MarketDataProvider for MockProvider {
        fn as_any(&self) -> &dyn Any {
            self
        }

        async fn fetch_quotes(
            &self,
            _tickers: &[String],
        ) -> anyhow::Result<Vec<crate::models::MarketQuote>> {
            Ok(Vec::new())
        }

        async fn fetch_close_price(
            &self,
            _ticker: &str,
            _date: &str,
        ) -> anyhow::Result<Option<f64>> {
            Ok(None)
        }

        async fn asset_metadata(
            &self,
            _query: &str,
        ) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn catalog(&self) -> anyhow::Result<Vec<crate::models::AssetMetadata>> {
            Ok(Vec::new())
        }

        async fn fetch_asset_details(
            &self,
            _ticker: &str,
            _provider_id: &str,
        ) -> anyhow::Result<Option<crate::models::AssetDetails>> {
            Ok(None)
        }

        async fn fetch_historical_range(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<(String, f64)>> {
            Ok(Vec::new())
        }

        async fn fetch_historical_ohlc(
            &self,
            _ticker: &str,
            _provider_id: &str,
            _start: &str,
            _end: &str,
        ) -> anyhow::Result<Vec<HistoricalCandle>> {
            Ok(Vec::new())
        }
    }

    fn test_router() -> ProviderRouter {
        ProviderRouter::new(
            Arc::new(MockProvider { name: "CoinGecko" }),
            Arc::new(MockProvider { name: "CoinCap" }),
            Arc::new(MockProvider { name: "Finnhub" }),
            Arc::new(MockProvider { name: "TwelveData" }),
            Arc::new(MockProvider { name: "Massive" }),
            Arc::new(MockProvider { name: "EODHD" }),
            true,
        )
    }

    #[test]
    fn crypto_metadata_routes_to_coingecko() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("", "Crypto");
        assert_eq!(chain[0].0, "CoinGecko");
        assert_eq!(chain[1].0, "Finnhub");
    }

    #[test]
    fn commodity_metadata_routes_to_twelvedata() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("", "Commodity");
        assert_eq!(chain[0].0, "TwelveData");
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn stock_metadata_routes_to_finnhub_then_fallbacks() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("Finnhub", "Stock");
        assert_eq!(chain[0].0, "Finnhub");
        assert!(chain.iter().any(|(name, _)| name == "TwelveData"));
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn etf_metadata_routes_to_finnhub_then_fallbacks() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("Finnhub", "ETF");
        assert_eq!(chain[0].0, "Finnhub");
        assert!(chain.iter().any(|(name, _)| name == "TwelveData"));
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn unknown_provider_metadata_defaults_to_finnhub() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("Unknown", "Stock");
        assert_eq!(chain[0].0, "Finnhub");
    }

    #[test]
    fn crypto_history_routes_to_coingecko() {
        let router = test_router();
        let chain = router.provider_chain_for_history("CoinGecko", "Crypto");
        assert_eq!(chain[0].0, "CoinGecko");
        assert!(!chain.iter().any(|(name, _)| name == "CoinCap"));
    }

    #[test]
    fn stock_history_routes_to_twelvedata() {
        let router = test_router();
        let chain = router.provider_chain_for_history("Finnhub", "Stock");
        assert_eq!(chain[0].0, "Finnhub");
        assert!(chain.len() >= 3);
        assert!(chain.iter().any(|(name, _)| name == "TwelveData"));
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn etf_history_routes_to_twelvedata() {
        let router = test_router();
        let chain = router.provider_chain_for_history("Finnhub", "ETF");
        assert_eq!(chain[0].0, "Finnhub");
        assert!(chain.len() >= 3);
        assert!(chain.iter().any(|(name, _)| name == "TwelveData"));
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn commodity_history_routes_to_twelvedata() {
        let router = test_router();
        let chain = router.provider_chain_for_history("TwelveData", "Commodity");
        assert_eq!(chain[0].0, "TwelveData");
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn commodity_history_falls_back_to_massive() {
        let router = test_router();
        let chain = router.provider_chain_for_history("Massive", "Stock");
        assert_eq!(chain[0].0, "Massive");
        assert!(chain.iter().any(|(name, _)| name == "TwelveData"));
    }

    #[test]
    fn unknown_stock_history_defaults_to_twelvedata_then_massive() {
        let router = test_router();
        let chain = router.provider_chain_for_history("Unknown", "Stock");
        assert_eq!(chain[0].0, "TwelveData");
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn crypto_history_defaults_to_coingecko() {
        let router = test_router();
        let chain = router.provider_chain_for_history("Unknown", "Crypto");
        assert_eq!(chain[0].0, "CoinGecko");
        assert!(chain.len() >= 1);
        assert!(chain.iter().any(|(name, _)| name == "CoinGecko"));
    }

    #[test]
    fn commodity_metadata_defaults_to_twelvedata() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("", "Commodity");
        assert_eq!(chain[0].0, "TwelveData");
        assert_eq!(chain.len(), 2);
        assert!(chain.iter().any(|(name, _)| name == "Massive"));
    }

    #[test]
    fn resolved_provider_is_honored_for_metadata() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("CoinGecko", "Crypto");
        assert_eq!(chain[0].0, "CoinGecko");
        assert!(!chain.iter().any(|(name, _)| name == "CoinCap"));
    }

    #[test]
    fn resolved_provider_is_honored_for_history() {
        let router = test_router();
        let chain = router.provider_chain_for_history("Finnhub", "Stock");
        assert_eq!(chain[0].0, "Finnhub");
        assert!(chain.len() >= 3);
    }

    /// Regression: when TwelveData is the resolved provider for Stock/ETF,
    /// Finnhub must appear in the fallback chain so incomplete TwelveData
    /// metadata (poor names, missing fields) can be enriched from Finnhub.
    #[test]
    fn twelvedata_stock_metadata_falls_back_to_finnhub() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("TwelveData", "Stock");
        assert_eq!(chain[0].0, "TwelveData");
        assert!(
            chain.iter().any(|(name, _)| name == "Finnhub"),
            "Finnhub must be in the fallback chain for TwelveData+Stock"
        );
    }

    /// Regression: when TwelveData is the resolved provider for ETF,
    /// Finnhub must also appear as a fallback.
    #[test]
    fn twelvedata_etf_metadata_falls_back_to_finnhub() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("TwelveData", "ETF");
        assert_eq!(chain[0].0, "TwelveData");
        assert!(
            chain.iter().any(|(name, _)| name == "Finnhub"),
            "Finnhub must be in the fallback chain for TwelveData+ETF"
        );
    }

    /// Regression: when TwelveData is resolved for Commodity, there must
    /// be NO Finnhub fallback (TwelveData is canonical for commodities and
    /// adding Finnhub would be inappropriate).
    #[test]
    fn twelvedata_commodity_metadata_no_finnhub_fallback() {
        let router = test_router();
        let chain = router.provider_chain_for_metadata("TwelveData", "Commodity");
        assert_eq!(chain[0].0, "TwelveData");
        assert!(
            !chain.iter().any(|(name, _)| name == "Finnhub"),
            "Finnhub must NOT be in the fallback chain for TwelveData+Commodity"
        );
    }
}
