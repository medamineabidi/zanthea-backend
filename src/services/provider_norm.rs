//! Canonical provider-name normalization.
//!
//! Providers are identified by a fixed set of canonical names
//! ("CoinGecko", "Finnhub", "TwelveData"). The frontend may
//! send these in any case (e.g. "coingecko"), so every routing entry point
//! must normalize the incoming `provider` string to its canonical form before
//! matching. The canonical literals are the single source of truth used both
//! here and wherever a provider name is emitted as returned metadata.

/// Normalize a provider identifier to its canonical, case-insensitive form.
///
/// Returns `None` for an unrecognized/empty provider (when no `asset_type`
/// hint is available to infer one).
pub fn normalize_provider(provider: &str) -> Option<&'static str> {
    match provider.trim().to_lowercase().as_str() {
        "coingecko" => Some("CoinGecko"),
        "finnhub" => Some("Finnhub"),
        "twelvedata" => Some("TwelveData"),        "eodhd" => Some("EODHD"),
        _ => None,
    }
}
