//! Canonical commodity symbol normalization.
//!
//! Twelve Data represents commodities with a `/USD` suffix (e.g. `XAU/USD`),
//! while Alpha Vantage and the rest of the app use the bare symbol (e.g.
//! `XAU`). This module provides the bidirectional mapping so that:
//!
//! * Outbound metadata (search, catalog) uses the canonical form.
//! * Inbound API calls to Twelve Data use the provider-specific form.

/// True when the symbol (in any form) represents a known commodity.
/// This includes both Twelve Data's `/USD` pairs and the canonical bare symbols.
pub fn is_commodity_symbol(symbol: &str) -> bool {
    matches!(
        symbol,
        "XAU/USD"
            | "XAG/USD"
            | "WTI/USD"
            | "BRENT/USD"
            | "NATGAS/USD"
            | "XAU"
            | "XAG"
            | "WTI"
            | "BRENT"
            | "NATGAS"
            | "GOLD"
            | "SILVER"
            | "OIL"
            | "CRUDE"
            | "NATURALGAS"
            | "NATURAL_GAS"
            | "NG"
            | "COPPER"
    )
}

/// Map a Twelve Data commodity symbol to the app's canonical internal form.
///
/// Returns the input unchanged when it is not a recognized commodity pair.
pub fn canonicalize(symbol: &str) -> &str {
    match symbol {
        "XAU/USD" => "XAU",
        "XAG/USD" => "XAG",
        "WTI/USD" => "WTI",
        "BRENT/USD" => "BRENT",
        "NATGAS/USD" => "NATGAS",
        _ => symbol,
    }
}

/// Map a canonical commodity symbol back to the Twelve Data API format.
///
/// Returns the input unchanged when it is not a recognized canonical symbol.
pub fn to_twelvedata(symbol: &str) -> &str {
    match symbol {
        "XAU" => "XAU/USD",
        "XAG" => "XAG/USD",
        "WTI" => "WTI/USD",
        "BRENT" => "BRENT/USD",
        "NATGAS" => "NATGAS/USD",
        _ => symbol,
    }
}

/// Infer the quote currency from a Twelve Data commodity symbol.
///
/// Twelve Data returns commodity instruments as FX pairs (e.g. `XAU/USD`,
/// `WTI/USD`). When the API omits the `currency` field in a quote response,
/// this function extracts the quote currency from the `/CUR` suffix.
///
/// Returns `Some(CurrencyCode::USD)` for any recognized `/USD` pair, or
/// `None` when the symbol is not a known commodity pair.
pub fn currency_for_twelvedata_symbol(symbol: &str) -> Option<crate::models::currency::CurrencyCode> {
    if is_commodity_symbol(symbol) && symbol.ends_with("/USD") {
        return Some(crate::models::currency::CurrencyCode::USD);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::currency::CurrencyCode;

    #[test]
    fn maps_twelvedata_symbols_to_canonical() {
        assert_eq!(canonicalize("XAU/USD"), "XAU");
        assert_eq!(canonicalize("XAG/USD"), "XAG");
        assert_eq!(canonicalize("WTI/USD"), "WTI");
        assert_eq!(canonicalize("BRENT/USD"), "BRENT");
        assert_eq!(canonicalize("NATGAS/USD"), "NATGAS");
    }

    #[test]
    fn leaves_non_commodity_symbols_unchanged() {
        assert_eq!(canonicalize("AAPL"), "AAPL");
        assert_eq!(canonicalize("BTC"), "BTC");
        assert_eq!(canonicalize("EUR/USD"), "EUR/USD");
    }

    #[test]
    fn is_commodity_symbol_recognizes_twelvedata_pairs() {
        assert!(is_commodity_symbol("XAU/USD"));
        assert!(is_commodity_symbol("XAG/USD"));
        assert!(is_commodity_symbol("WTI/USD"));
        assert!(is_commodity_symbol("BRENT/USD"));
        assert!(is_commodity_symbol("NATGAS/USD"));
    }

    #[test]
    fn is_commodity_symbol_recognizes_canonical_symbols() {
        assert!(is_commodity_symbol("XAU"));
        assert!(is_commodity_symbol("XAG"));
        assert!(is_commodity_symbol("WTI"));
        assert!(is_commodity_symbol("BRENT"));
        assert!(is_commodity_symbol("NATGAS"));
        assert!(is_commodity_symbol("GOLD"));
        assert!(is_commodity_symbol("SILVER"));
        assert!(is_commodity_symbol("OIL"));
        assert!(is_commodity_symbol("CRUDE"));
        assert!(is_commodity_symbol("NATURALGAS"));
        assert!(is_commodity_symbol("NATURAL_GAS"));
        assert!(is_commodity_symbol("NG"));
        assert!(is_commodity_symbol("COPPER"));
    }

    #[test]
    fn is_commodity_symbol_rejects_non_commodities() {
        assert!(!is_commodity_symbol("AAPL"));
        assert!(!is_commodity_symbol("BTC"));
        assert!(!is_commodity_symbol("EUR/USD"));
        assert!(!is_commodity_symbol("SPY"));
        assert!(!is_commodity_symbol("MSFT"));
    }

    #[test]
    fn round_trips_both_directions() {
        for &twelve in &["XAU/USD", "XAG/USD", "WTI/USD", "BRENT/USD", "NATGAS/USD"] {
            let canonical = canonicalize(twelve);
            assert_eq!(to_twelvedata(canonical), twelve);
        }
    }

    #[test]
    fn currency_for_twelvedata_symbol_infers_usd_for_commodity_pairs() {
        assert_eq!(currency_for_twelvedata_symbol("XAU/USD"), Some(CurrencyCode::USD));
        assert_eq!(currency_for_twelvedata_symbol("XAG/USD"), Some(CurrencyCode::USD));
        assert_eq!(currency_for_twelvedata_symbol("WTI/USD"), Some(CurrencyCode::USD));
        assert_eq!(currency_for_twelvedata_symbol("BRENT/USD"), Some(CurrencyCode::USD));
        assert_eq!(currency_for_twelvedata_symbol("NATGAS/USD"), Some(CurrencyCode::USD));
    }

    #[test]
    fn currency_for_twelvedata_symbol_returns_none_for_non_commodities() {
        assert_eq!(currency_for_twelvedata_symbol("AAPL"), None);
        assert_eq!(currency_for_twelvedata_symbol("EUR/USD"), None);
        assert_eq!(currency_for_twelvedata_symbol("BTC"), None);
        assert_eq!(currency_for_twelvedata_symbol("XAU"), None);
    }
}
