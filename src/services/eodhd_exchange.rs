//! Exchange-code mapping for EODHD provider.
//!
//! EODHD uses its own short exchange codes (e.g. "LSE", "OL", "XAMS", "US"),
//! distinct from both MIC codes ("XLON", "XOSL", "XAMS") and the exchange
//! *names* returned by Finnhub ("LONDON STOCK EXCHANGE", "OSLO BORS ASA").
//!
//! This module translates Finnhub-style exchange names (the canonical names
//! persisted in the DB and returned by Finnhub's `profile2.exchange` field)
//! into EODHD exchange codes so that an asset resolved through Finnhub metadata
//! can be quoted by EODHD deterministically via the `CODE.EXCHANGE` format.

use crate::models::currency::CurrencyCode;

/// Mapping from Finnhub-style exchange name to EODHD exchange code.
///
/// The keys match the exchange names stored in the DB (Finnhub `profile2.exchange`)
/// and used throughout `exchange_norm.rs`. The values are the EODHD exchange
/// suffixes that append to a ticker to form the `CODE.EXCHANGE` symbol.
pub const EODHD_EXCHANGE_MAP: &[(&str, &str)] = &[
    ("LONDON STOCK EXCHANGE", "LSE"),
    ("LSE", "LSE"),
    ("XLON", "LSE"),
    ("OSLO BORS ASA", "OL"),
    ("OSLO BORSE", "OL"),
    ("XOSL", "OL"),
    ("EURONEXT AMSTERDAM", "AS"),
    ("XAMS", "AS"),
    ("EURONEXT PARIS", "PA"),
    ("PARIS", "PA"),
    ("EURONEXT LISBON", "LS"),
    ("EURONEXT BRUSSELS", "BR"),
    ("EURONEXT DUBLIN", "IR"),
    ("FRANKFURT", "F"),
    ("XETRA", "F"),
    ("XETR", "F"),
    ("DEUTSCHE BOERSE", "F"),
    ("TOKYO STOCK EXCHANGE", "T"),
    ("TSX", "TO"),
    ("TSX VENTURE", "V"),
    ("SYDNEY", "S"),
    ("HONG KONG", "HK"),
    ("SINGAPORE", "SI"),
    ("DUSSELDORF", "DU"),
    ("HAMBURG", "HM"),
    ("BERLIN", "BE"),
    ("HANNOVER", "HA"),
    ("STUTTGART", "SG"),
    ("MUNICH", "M"),
    ("XNAS", "US"),
    ("NASDAQ", "US"),
    ("XNYS", "US"),
    ("NYSE", "US"),
    ("AMEX", "US"),
    ("XASE", "US"),
];

/// Mapping from EODHD exchange code to its native currency.
pub const EODHD_EXCHANGE_CURRENCY: &[(&str, CurrencyCode)] = &[
    ("LSE", CurrencyCode::GBP),
    ("OL", CurrencyCode::NOK),
    ("AS", CurrencyCode::EUR),
    ("PA", CurrencyCode::EUR),
    ("F", CurrencyCode::EUR),
    ("T", CurrencyCode::JPY),
    ("TO", CurrencyCode::CAD),
    ("S", CurrencyCode::AUD),
    ("HK", CurrencyCode::HKD),
    ("SI", CurrencyCode::SGD),
    ("DU", CurrencyCode::EUR),
    ("HM", CurrencyCode::EUR),
    ("BE", CurrencyCode::EUR),
    ("HA", CurrencyCode::EUR),
    ("SG", CurrencyCode::EUR),
    ("M", CurrencyCode::EUR),
    ("US", CurrencyCode::USD),
];

/// Resolve a Finnhub-style exchange name to an EODHD exchange code.
///
/// Returns `None` when the exchange is not recognized by EODHD mapping.
/// The comparison is case-insensitive.
pub fn resolve_eodhd_exchange(exchange: &str) -> Option<&'static str> {
    let exchange_trimmed = exchange.trim();
    if exchange_trimmed.is_empty() {
        return None;
    }
    for (finnhub_name, eodhd_code) in EODHD_EXCHANGE_MAP {
        if exchange_trimmed.eq_ignore_ascii_case(finnhub_name) {
            return Some(eodhd_code);
        }
    }
    None
}

/// Return the native currency for an EODHD exchange code.
///
/// Returns `None` when the exchange code is unknown.
pub fn currency_for_eodhd_exchange(exchange_code: &str) -> Option<CurrencyCode> {
    for (code, currency) in EODHD_EXCHANGE_CURRENCY {
        if exchange_code.eq_ignore_ascii_case(code) {
            return Some(*currency);
        }
    }
    None
}

/// Build the EODHD `CODE.EXCHANGE` symbol from a bare ticker and a
/// Finnhub-style exchange name.
///
/// If the exchange is not recognized, returns `None` (caller falls back to
/// bare `CODE` or the provider_id if it already contains a dot).
pub fn build_eodhd_symbol(ticker: &str, exchange: &str) -> Option<String> {
    let code = resolve_eodhd_exchange(exchange)?;
    let cleaned = ticker.trim();
    if cleaned.is_empty() {
        return None;
    }
    if cleaned.contains('.') {
        return Some(cleaned.to_string());
    }
    Some(format!("{}.{}", cleaned, code))
}

/// Determine the money unit for an EODHD exchange code.
///
/// EODHD returns prices in the **major unit** for all exchanges EXCEPT
/// LSE, where prices are quoted in **pence (GBX = minor unit)** per the
/// AGENTS.md feasibility test.
pub fn money_unit_for_eodhd_exchange(
    exchange_code: &str,
) -> crate::models::money_value::MoneyUnit {
    if exchange_code.eq_ignore_ascii_case("LSE") {
        crate::models::money_value::MoneyUnit::Minor
    } else {
        crate::models::money_value::MoneyUnit::Standard
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_london_stock_exchange() {
        assert_eq!(resolve_eodhd_exchange("LONDON STOCK EXCHANGE"), Some("LSE"));
    }

    #[test]
    fn resolves_oslo_bors() {
        assert_eq!(resolve_eodhd_exchange("OSLO BORS ASA"), Some("OL"));
    }

    #[test]
    fn resolves_euronext_amsterdam() {
        assert_eq!(resolve_eodhd_exchange("EURONEXT AMSTERDAM"), Some("AS"));
    }

    #[test]
    fn resolves_mic_xnas_to_us() {
        assert_eq!(resolve_eodhd_exchange("XNAS"), Some("US"));
    }

    #[test]
    fn resolves_xylon_to_lse() {
        assert_eq!(resolve_eodhd_exchange("XLON"), Some("LSE"));
    }

    #[test]
    fn resolves_case_insensitive() {
        assert_eq!(resolve_eodhd_exchange("london stock exchange"), Some("LSE"));
        assert_eq!(resolve_eodhd_exchange("Oslo Bors Asa"), Some("OL"));
    }

    #[test]
    fn unknown_exchange_returns_none() {
        assert_eq!(resolve_eodhd_exchange("UNKNOWN EXCHANGE"), None);
        assert_eq!(resolve_eodhd_exchange(""), None);
    }

    #[test]
    fn currency_for_lse_is_gbp() {
        assert_eq!(currency_for_eodhd_exchange("LSE"), Some(CurrencyCode::GBP));
    }

    #[test]
    fn currency_for_ol_is_nok() {
        assert_eq!(currency_for_eodhd_exchange("OL"), Some(CurrencyCode::NOK));
    }

    #[test]
    fn currency_for_as_is_eur() {
        assert_eq!(currency_for_eodhd_exchange("AS"), Some(CurrencyCode::EUR));
    }

    #[test]
    fn currency_for_us_is_usd() {
        assert_eq!(currency_for_eodhd_exchange("US"), Some(CurrencyCode::USD));
    }

    #[test]
    fn build_symbol_lse() {
        assert_eq!(build_eodhd_symbol("SHEL", "LONDON STOCK EXCHANGE"), Some("SHEL.LSE".to_string()));
    }

    #[test]
    fn build_symbol_oslo() {
        assert_eq!(build_eodhd_symbol("EQNR", "OSLO BORS ASA"), Some("EQNR.OL".to_string()));
    }

    #[test]
    fn build_symbol_amsterdam() {
        assert_eq!(build_eodhd_symbol("ASML", "EURONEXT AMSTERDAM"), Some("ASML.AS".to_string()));
    }

    #[test]
    fn build_symbol_us() {
        assert_eq!(build_eodhd_symbol("AAPL", "XNAS"), Some("AAPL.US".to_string()));
    }

    #[test]
    fn build_symbol_already_qualified() {
        assert_eq!(build_eodhd_symbol("SHEL.LSE", "LSE"), Some("SHEL.LSE".to_string()));
    }

    #[test]
    fn build_symbol_unknown_exchange() {
        assert_eq!(build_eodhd_symbol("SHEL", "UNKNOWN"), None);
    }

    #[test]
    fn lse_money_unit_is_minor() {
        assert_eq!(money_unit_for_eodhd_exchange("LSE"), crate::models::money_value::MoneyUnit::Minor);
    }

    #[test]
    fn ol_money_unit_is_standard() {
        assert_eq!(money_unit_for_eodhd_exchange("OL"), crate::models::money_value::MoneyUnit::Standard);
    }

    #[test]
    fn us_money_unit_is_standard() {
        assert_eq!(money_unit_for_eodhd_exchange("US"), crate::models::money_value::MoneyUnit::Standard);
    }
}
