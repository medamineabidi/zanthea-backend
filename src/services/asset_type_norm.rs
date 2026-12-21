//! Canonical asset-classification normalization layer.
//!
//! A single source of truth for resolving an asset's type from a ticker and the
//! (possibly wrong) type reported by an upstream provider. Hard commodity
//! symbols (XAU, XAG, WTI, BRENT, NATGAS, ...) always classify as Commodity,
//! crypto symbols as Crypto, known ETFs as ETF, and anything else defaults to
//! Stock.
//!
//! This layer is applied at every routing boundary — details routing, history
//! routing, registry insertion, and registry reads — so a stale or wrong
//! provider result (e.g. TwelveData labelling `XAU` as `Stock`, or CoinGecko
//! labelling silver `AG` as `Stock`) can never drive routing or reach the
//! SQLite registry.

/// Returns true if the given asset type string represents a Crypto asset.
/// Used by the reconciliation layer to apply provider-specific identity
/// semantics for crypto (where tickers are shared across many unrelated tokens).
pub fn is_crypto_asset_type(asset_type: &str) -> bool {
    asset_type.eq_ignore_ascii_case("Crypto")
}

/// Canonical asset classes used by routing and registry storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssetType {
    Crypto,
    Stock,
    Etf,
    Commodity,
}

impl AssetType {
    /// Canonical string form matching the frontend vocabulary (capitalized),
    /// e.g. "Crypto", "Stock", "ETF", "Commodity". Routing compares this value
    /// case-insensitively so capitalization is purely a display/contract concern.
    pub fn as_str(&self) -> &'static str {
        match self {
            AssetType::Crypto => "Crypto",
            AssetType::Stock => "Stock",
            AssetType::Etf => "ETF",
            AssetType::Commodity => "Commodity",
        }
    }
}

/// Hard commodity tickers/aliases that must ALWAYS classify as Commodity,
/// regardless of what any upstream provider reports. These take precedence over
/// the ETF/Stock fallbacks so commodity-backed symbols can never be misrouted.
const HARD_COMMODITY_TICKERS: &[&str] = &[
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
];

/// Substrings that, when present in a CoinGecko `provider_id` (coin id),
/// identify a commodity even if the provider mislabels it as Stock.
const COMMODITY_PROVIDER_ID_HINTS: &[&str] = &[
    "gold",
    "silver",
    "xau",
    "xag",
    "platinum",
    "palladium",
    "copper",
    "crude",
    "wti",
    "brent",
    "oil",
    "natgas",
    "natural-gas",
    "naturalgas",
    "commodity",
];

/// Crypto tickers and canonical names (the common ones; anything that looks
/// like a known coin). Both tickers (BTC) and canonical names (Bitcoin) are
/// recognized so that searches for either resolve to the same CoinGecko asset.
const CRYPTO_TICKERS: &[&str] = &[
    "BTC", "ETH", "SOL", "BNB", "XRP", "ADA", "DOGE", "DOT", "MATIC", "LTC",
    "TRX", "AVAX", "LINK", "TON", "SHIB", "UNI", "ATOM", "XLM", "USDC", "USDT",
    "BITCOIN", "ETHEREUM", "SOLANA", "BINANCE", "RIPPLE", "CARDANO", "DOGECOIN",
    "POLKADOT", "POLYGON", "LITECOIN", "TRON", "AVALANCHE", "CHAINLINK",
    "TONCOIN", "SHIBA", "UNISWAP", "COSMOS", "STELLAR", "TETHER",
];

/// True when the ticker (e.g. "BTC") or canonical name (e.g. "Bitcoin") is a
/// recognized crypto symbol. Uses the same combined list as the discovery
/// service so classification is consistent across the application.
pub fn is_crypto_symbol(s: &str) -> bool {
    let upper = s.trim().to_uppercase();
    CRYPTO_TICKERS.iter().any(|t| *t == upper)
}

/// Providers that exclusively serve crypto markets. Matched case-insensitively
/// against the canonical provider name. These override a mislabeled `Stock` raw
/// type so BTC/ETH on CoinGecko stay Crypto.
const CRYPTO_PROVIDERS: &[&str] = &["coingecko", "coincap"];

/// Known ETF tickers.
pub const KNOWN_ETFS: &[&str] = &[
    "SPY", "QQQ", "VOO", "IVV", "VTI", "VEA", "VWO", "IWM", "ARKK", "DIA", "EEM", "AGG", "TLT",
    "USO",
    "GLD", "SLV", "GDX",
];

/// Normalize an asset type from the canonical ticker and the (possibly wrong)
/// provider-reported type.
///
/// Rules (ticker is authoritative for hard classes):
/// * Hard commodities (XAU/XAG/WTI/BRENT/NATGAS/...) -> Commodity
/// * Known crypto tickers -> Crypto
/// * Known ETF tickers -> ETF
/// * Everything else defaults to Stock
pub fn normalize_asset_type(ticker: &str, provider_asset_type: &str) -> AssetType {
    normalize_asset_type_from_provider(ticker, "", "", provider_asset_type)
}

/// Same as [`normalize_asset_type`] but also considers provider context so that
/// provider-specific identifiers can correct a mislabeled asset. For example a
/// CoinGecko coin id `silver-2` must classify as Commodity even when the
/// upstream `asset_type` says `Stock`.
///
/// Classification priority (strongest evidence first):
/// 1. Crypto provider context — on CoinGecko/CoinCap, a `Stock` raw type falls
///    through to crypto-ticker heuristics + raw type, so crypto tokens like
///    BTC/ETH stay Crypto and commodity-tickers like "XAU" default to Crypto.
/// 2. Commodity provider hints — e.g. CoinGecko `silver-2` -> Commodity.
/// 3. Hard commodity tickers — XAU, XAG, WTI, BRENT, NATGAS, ... from
///    non-crypto providers.
/// 4. Registry classification — known crypto tickers / known ETF tickers.
/// 5. Raw asset_type       — only trusted when it names a recognized class and
///    no stronger signal above contradicts it.
/// 6. Stock fallback       — everything else defaults to Stock.
pub fn normalize_asset_type_from_provider(
    ticker: &str,
    provider: &str,
    provider_id: &str,
    provider_asset_type: &str,
) -> AssetType {
    let t = crate::services::ticker_norm::normalize(ticker);
    let provider_lower = provider.trim().to_lowercase();
    let raw_lower = provider_asset_type.trim().to_lowercase();
    let is_crypto_provider =
        !provider_lower.is_empty() && CRYPTO_PROVIDERS.contains(&provider_lower.as_str());

    if is_crypto_provider {
        if raw_lower == "commodity" || raw_lower == "forex" {
            return AssetType::Crypto;
        }
        if raw_lower == "stock" && is_commodity_by_provider(provider, provider_id) {
            return AssetType::Commodity;
        }
        if is_crypto_symbol(&t) {
            return AssetType::Crypto;
        }
        if KNOWN_ETFS.contains(&t.as_str()) {
            return AssetType::Etf;
        }
        return match raw_lower.as_str() {
            "crypto" => AssetType::Crypto,
            "etf" => AssetType::Etf,
            "stock" => AssetType::Stock,
            _ => AssetType::Crypto,
        };
    }

    if is_crypto_symbol(&t) {
        return AssetType::Crypto;
    }
    if KNOWN_ETFS.contains(&t.as_str()) {
        return AssetType::Etf;
    }

    if HARD_COMMODITY_TICKERS.contains(&t.as_str()) {
        return AssetType::Commodity;
    }

    if is_commodity_by_provider(provider, provider_id) {
        return AssetType::Commodity;
    }

    match raw_lower.as_str() {
        "crypto" => AssetType::Crypto,
        "etf" => AssetType::Etf,
        "commodity" | "forex" => AssetType::Commodity,
        _ => AssetType::Stock,
    }
}

    /// True when the provider context identifies a commodity even if the ticker is
    /// ambiguous (e.g. CoinGecko `AG` with coin id `silver-2`).
    fn is_commodity_by_provider(provider: &str, provider_id: &str) -> bool {
    let p = provider.trim().to_lowercase();
    if p != "coingecko" {
        return false;
    }
    let pid = provider_id.trim().to_lowercase();
    if pid.is_empty() {
        return false;
    }
    COMMODITY_PROVIDER_ID_HINTS.iter().any(|h| pid.contains(h))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xau_is_commodity_even_when_provider_says_stock() {
        assert_eq!(normalize_asset_type("XAU", "Stock"), AssetType::Commodity);
    }

    #[test]
    fn natgas_is_commodity_even_when_provider_says_stock() {
        assert_eq!(
            normalize_asset_type("NATGAS", "Stock"),
            AssetType::Commodity
        );
        assert_eq!(normalize_asset_type("NG", "Stock"), AssetType::Commodity);
        assert_eq!(
            normalize_asset_type("NATURAL_GAS", "Stock"),
            AssetType::Commodity
        );
        assert_eq!(
            normalize_asset_type("COPPER", "Stock"),
            AssetType::Commodity
        );
    }

    #[test]
    fn commodity_aliases_all_classify_as_commodity() {
        for sym in [
            "XAU", "GOLD", "XAG", "SILVER", "WTI", "BRENT", "OIL", "CRUDE",
        ] {
            assert_eq!(
                normalize_asset_type(sym, "Stock"),
                AssetType::Commodity,
                "{} must be Commodity",
                sym
            );
        }
    }

    #[test]
    fn coingecko_silver_provider_id_is_commodity() {
        assert_eq!(
            normalize_asset_type_from_provider("AG", "CoinGecko", "silver-2", "Stock"),
            AssetType::Commodity
        );
    }

    #[test]
    fn coingecko_non_commodity_stays_stock() {
        // A normal CoinGecko equity-looking id still defaults to Stock.
        assert_eq!(
            normalize_asset_type_from_provider("ACME", "CoinGecko", "acme-corp", "Stock"),
            AssetType::Stock
        );
    }

    #[test]
    fn hard_commodities_always_commodity() {
        assert_eq!(normalize_asset_type("XAG", "Stock"), AssetType::Commodity);
        assert_eq!(normalize_asset_type("WTI", "Stock"), AssetType::Commodity);
        assert_eq!(normalize_asset_type("BRENT", "Stock"), AssetType::Commodity);
    }

    #[test]
    fn crypto_symbols_classify_as_crypto() {
        assert_eq!(normalize_asset_type("BTC", "Stock"), AssetType::Crypto);
        assert_eq!(normalize_asset_type("ETH", "Stock"), AssetType::Crypto);
        assert_eq!(normalize_asset_type("SOL", "Stock"), AssetType::Crypto);
    }

    #[test]
    fn crypto_names_classify_as_crypto() {
        assert_eq!(
            normalize_asset_type("BITCOIN", "Stock"),
            AssetType::Crypto
        );
        assert_eq!(
            normalize_asset_type("ETHEREUM", "Stock"),
            AssetType::Crypto
        );
        assert_eq!(
            normalize_asset_type("Bitcoin", "Stock"),
            AssetType::Crypto
        );
        assert_eq!(
            normalize_asset_type("Ethereum", "Stock"),
            AssetType::Crypto
        );
    }

    #[test]
    fn btc_and_bitcoin_resolve_to_same_crypto_type() {
        assert_eq!(
            normalize_asset_type("BTC", "Stock"),
            normalize_asset_type("BITCOIN", "Stock")
        );
        assert_eq!(
            normalize_asset_type("BTC", "Stock"),
            AssetType::Crypto
        );
    }

    #[test]
    fn is_crypto_symbol_recognizes_tickers_and_names() {
        assert!(is_crypto_symbol("BTC"));
        assert!(is_crypto_symbol("bitcoin"));
        assert!(is_crypto_symbol("Bitcoin"));
        assert!(is_crypto_symbol("ETH"));
        assert!(is_crypto_symbol("ETHEREUM"));
        assert!(!is_crypto_symbol("GOOGL"));
        assert!(!is_crypto_symbol("AAPL"));
    }

    #[test]
    fn btc_on_coingecko_is_crypto_even_when_raw_says_stock() {
        assert_eq!(
            normalize_asset_type_from_provider("BTC", "CoinGecko", "bitcoin", "Stock"),
            AssetType::Crypto
        );
        assert_eq!(
            normalize_asset_type_from_provider("BTC", "coingecko", "bitcoin", "Stock"),
            AssetType::Crypto
        );
    }

    #[test]
    fn eth_on_coingecko_is_crypto_even_when_raw_says_stock() {
        assert_eq!(
            normalize_asset_type_from_provider("ETH", "CoinGecko", "ethereum", "Stock"),
            AssetType::Crypto
        );
    }

    #[test]
    fn coincap_asset_is_crypto_even_when_raw_says_stock() {
        assert_eq!(
            normalize_asset_type_from_provider("BTC", "CoinCap", "bitcoin", "Stock"),
            AssetType::Crypto
        );
        assert_eq!(
            normalize_asset_type_from_provider("XRP", "coincap", "xrp", "Stock"),
            AssetType::Crypto
        );
    }

    #[test]
    fn known_etfs_classify_as_etf() {
        assert_eq!(normalize_asset_type("SPY", "Stock"), AssetType::Etf);
        assert_eq!(normalize_asset_type("QQQ", "Stock"), AssetType::Etf);
        assert_eq!(normalize_asset_type("VOO", "Stock"), AssetType::Etf);
        assert_eq!(normalize_asset_type("IVV", "Stock"), AssetType::Etf);
        assert_eq!(normalize_asset_type("USO", "Stock"), AssetType::Etf);
    }

    #[test]
    fn msft_remains_stock() {
        assert_eq!(normalize_asset_type("MSFT", "Stock"), AssetType::Stock);
    }

    #[test]
    fn spy_remains_etf() {
        assert_eq!(normalize_asset_type("SPY", "Stock"), AssetType::Etf);
        assert_eq!(normalize_asset_type("QQQ", "Stock"), AssetType::Etf);
    }

    #[test]
    fn unknown_defaults_to_stock() {
        assert_eq!(normalize_asset_type("AAPL", "Stock"), AssetType::Stock);
        assert_eq!(normalize_asset_type("AAPL", ""), AssetType::Stock);
        assert_eq!(normalize_asset_type("AAPL", "weird"), AssetType::Stock);
    }

    #[test]
    fn ticker_case_is_normalized() {
        assert_eq!(normalize_asset_type("xau", "Stock"), AssetType::Commodity);
        assert_eq!(normalize_asset_type("Btc", "Stock"), AssetType::Crypto);
    }

    #[test]
    fn coingecko_xau9999_cannot_become_commodity() {
        assert_eq!(
            normalize_asset_type_from_provider("XAU9999", "CoinGecko", "xau9999", "Commodity"),
            AssetType::Crypto
        );
    }

    #[test]
    fn coingecko_copper_token_cannot_become_commodity() {
        assert_eq!(
            normalize_asset_type_from_provider("COPPER", "CoinGecko", "copper", "Commodity"),
            AssetType::Crypto
        );
    }

    #[test]
    fn coincap_cccagg_instruments_are_crypto() {
        assert_eq!(
            normalize_asset_type_from_provider("XAU", "CoinCap", "xau", "Commodity"),
            AssetType::Crypto
        );
        assert_eq!(
            normalize_asset_type_from_provider("COOKWARE", "CoinCap", "cookware", "Commodity"),
            AssetType::Crypto
        );
    }

    #[test]
    fn twelvedata_real_commodities_remain_commodity() {
        assert_eq!(
            normalize_asset_type_from_provider("XAU", "TwelveData", "XAU", "Commodity"),
            AssetType::Commodity
        );
        assert_eq!(
            normalize_asset_type_from_provider("WTI", "TwelveData", "WTI", "Commodity"),
            AssetType::Commodity
        );
    }

 
    #[test]
    fn gld_normalizes_to_etf_even_when_provider_says_stock() {
        assert_eq!(
            normalize_asset_type_from_provider("GLD", "Finnhub", "GLD", "Stock"),
            AssetType::Etf
        );
        assert_eq!(
            normalize_asset_type_from_provider("gld", "", "GLD", "Stock"),
            AssetType::Etf
        );
        assert_eq!(
            normalize_asset_type_from_provider("GLD", "Finnhub", "GLD", ""),
            AssetType::Etf
        );
    }

    #[test]
    fn slv_gdx_normalize_to_etf() {
        assert_eq!(
            normalize_asset_type_from_provider("SLV", "Finnhub", "SLV", "Stock"),
            AssetType::Etf
        );
        assert_eq!(
            normalize_asset_type_from_provider("GDX", "Finnhub", "GDX", "Stock"),
            AssetType::Etf
        );
    }

    #[test]
    fn etf_type_string_preserved_as_etf() {
        // When Finnhub's asset_metadata maps type "ETP" to AssetClass::Etf,
        // the conversion to AssetProfile yields asset_type = "ETF".
        // normalize_asset_type_from_provider must preserve this as Etf.
        assert_eq!(
            normalize_asset_type_from_provider("DGRO", "Finnhub", "DGRO", "ETF"),
            AssetType::Etf,
            "ETF type string must normalize to Etf"
        );
        assert_eq!(
            normalize_asset_type_from_provider("ESGU", "Finnhub", "ESGU", "ETF"),
            AssetType::Etf
        );
        assert_eq!(
            normalize_asset_type_from_provider("AGGM", "Finnhub", "AGGM", "ETF"),
            AssetType::Etf
        );
    }

    #[test]
    fn common_stock_type_string_normalizes_to_stock() {
        // Finnhub returns "Common Stock" for equities. In discovery, this maps
        // to AssetClass::Other, which becomes asset_type "Other".
        // normalize_asset_type_from_provider maps "Other" to Stock.
        assert_eq!(
            normalize_asset_type_from_provider("AAPL", "Finnhub", "AAPL", "Other"),
            AssetType::Stock
        );
    }
}

/// True when the asset name clearly identifies the instrument as an ETF.
/// This is a conservative fallback for providers that misclassify ETFs as Stock.
pub fn is_etf_name(name: &str) -> bool {
    let upper = name.to_uppercase();
    upper.contains(" ETF")
        || upper.contains("EXCHANGE TRADED FUND")
        || upper.contains(" ETF)")
        || upper.starts_with("ETF ")
}

#[test]
fn etf_name_detection() {
    assert!(is_etf_name("iShares FTSE 250 UCITS ETF GBP (Dist)"));
    assert!(is_etf_name("SPDR S&P 500 ETF Trust"));
    assert!(is_etf_name("Exchange Traded Fund"));
    assert!(!is_etf_name("Apple Inc."));
    assert!(!is_etf_name("Microsoft Corp."));
    assert!(!is_etf_name("Alphabet Inc. Class A"));
}

#[test]
fn etf_name_detection_representative_etfs() {
    assert!(
        is_etf_name("iShares Core USD Growth ETF"),
        "DGRO name must be detected as ETF"
    );
    assert!(
        is_etf_name("iShares MSCI USA ESG Select ETF"),
        "ESGU name must be detected as ETF"
    );
    assert!(
        is_etf_name("iShares Core € Govt Bond UCITS ETF"),
        "AGGM name must be detected as ETF"
    );
    assert!(
        !is_etf_name("iShares Core USD Growth"),
        "name without explicit ETF marker must not be detected"
    );
}

#[test]
fn normalize_etf_name_correction_for_unrecognized_ticker() {
    // DGRO, ESGU, AGGM are not in KNOWN_ETFS, so with empty type hint
    // the normalizer defaults to Stock. The is_etf_name heuristic on the
    // provider-returned name provides the correction at the caller site.
    assert_eq!(
        normalize_asset_type_from_provider("DGRO", "Finnhub", "DGRO", ""),
        AssetType::Stock,
        "DGRO must default to Stock from normalizer alone"
    );
    assert_eq!(
        normalize_asset_type_from_provider("ESGU", "Finnhub", "ESGU", ""),
        AssetType::Stock,
        "ESGU must default to Stock from normalizer alone"
    );
    assert_eq!(
        normalize_asset_type_from_provider("AGGM", "Finnhub", "AGGM", ""),
        AssetType::Stock,
        "AGGM must default to Stock from normalizer alone"
    );
    // The correction happens at the caller (provider_manager) using is_etf_name:
    assert!(is_etf_name("iShares Core USD Growth ETF"));
    assert!(is_etf_name("iShares MSCI USA ESG Select ETF"));
    assert!(is_etf_name("iShares Core € Govt Bond UCITS ETF"));
    assert!(!is_etf_name("Apple Inc."));
}
