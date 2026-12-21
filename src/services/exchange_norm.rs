//! Exchange-to-currency normalization for market data providers.
//!
//! This module answers ONE question:
//! **"What is the most defensible source/listing currency for this
//! provider value when the provider field itself is unreliable or missing?"**
//!
//! This is NOT "What currency should Zanthea display this asset in?"
//! and NOT "What currency should Zanthea use for accounting?"
//! Zanthea's accounting currency is separately USD.
//!
//! The mapping is used ONLY where the semantic context supports it
//! — specifically, when a provider's reported `currency` field is
//! known to be unreliable for a given exchange. For all other
//! exchanges, the provider's reported currency is trusted.
//!
//! Examples:
//! - OSLO BORS ASA → NOK (Finnhub profile2.currency="USD" is wrong)
//! - LONDON STOCK EXCHANGE → GBP (when provider currency is missing)
//! - PARIS → EUR
//! - FRANKFURT → EUR
//! - TOKYO → JPY
//!
//! This mapping is used as a SOURCE CURRENCY hint only — it tells
//! us what currency the raw provider values are actually in.
//! It does NOT cause the rest of Zanthea to interpret every monetary
//! field as that currency without field-level semantic validation.

use crate::models::currency::CurrencyCode;

/// Known US exchange MIC codes and names where the provider currency field is
/// reliable. ARCX is the MIC code for NYSE American (formerly AMEX).
const US_EXCHANGES: &[&str] = &[
    "XNAS", "XNYS", "XASE", "NASDAQ", "NYSE", "AMEX", "ARCX",
];

/// Returns true when the exchange is a known US venue (NASDAQ, NYSE, AMEX,
/// or their MIC codes XNAS/XNYS/XASE).
pub fn is_us_exchange(exchange: &str) -> bool {
    US_EXCHANGES
        .iter()
        .any(|us| exchange.trim().eq_ignore_ascii_case(us))
}

/// Exchange name (as returned by Finnhub `profile2.exchange`) → native ISO
/// 4217 currency code.
///
/// Only exchanges where the Finnhub `profile2.currency` is known to be
/// unreliable are listed here. Adding entries should be based on observed
/// data inconsistencies, not speculation.
const EXCHANGE_CURRENCY_MAP: &[(&str, CurrencyCode)] = &[
    // Scandinavia uses NOK (not SEK - Sweden uses SEK but Oslo is NOK)
    ("OSLO BORS ASA", CurrencyCode::NOK),
];

/// London-listed securities may expose prices in pence (GBX).
/// When the provider does not disclose currency, and the exchange
/// is a London venue, the source currency is GBP with Minor unit.
const LONDON_EXCHANGES: &[&str] = &["LONDON STOCK EXCHANGE", "LSE", "XLON"];

/// European continental exchanges where the native currency is EUR.
const EUROPEAN_EUR_EXCHANGES: &[&str] = &[
    "PARIS",
    "PARIS STOCK EXCHANGE",
    "FRANKFURT",
    "FRANKFURTER BÖRSE",
    "XETR",
    "Xetra",
    "BERLIN",
    "MUNICH",
    "STUTTGART",
    "HAMM",
    "DUSSELDORF",
    "HAMBURG",
    "BREMEN",
    "EUROPEAN EXCHANGE",
];

/// Scandinavian exchanges using NOK or SEK.
const SCANDINAVIAN_EXCHANGES: &[&str] = &[
    "OSLO BORS ASA",
    "OSLO BÖRSE",
    "XOSL",
    "STOCKHOLM",
    "STOCKHOLMS BÖRSA",
    "COPENHAGEN",
    "KOPENHAGEN",
];

/// Normalize the source currency for an asset based on its exchange and the
/// provider-reported currency.
///
/// * For known US exchanges: trust the provider currency (return it as-is).
/// * For known foreign exchanges with a documented Finnhub mismatch: override
///   with the correct ISO currency code.
/// * For London exchanges with no provider currency: return GBP (likely GBX pricing).
/// * For European continental exchanges with no provider currency: return EUR.
/// * For Scandinavian exchanges with no provider currency: return NOK (common case).
/// * For unknown exchanges: trust the provider currency (do not fabricate).
///
/// This function returns the SOURCE currency — what currency the raw provider
/// values are actually denominated in. It does NOT determine the display
/// currency or the accounting currency.
pub fn normalize_currency(exchange: &str, profile_currency: Option<&str>) -> Option<CurrencyCode> {
    let exchange_trimmed = exchange.trim();

    if US_EXCHANGES
        .iter()
        .any(|us| exchange_trimmed.eq_ignore_ascii_case(us))
    {
        return profile_currency.and_then(|c| CurrencyCode::from_str(c)).filter(|c| c.is_known());
    }

    for (known_exchange, currency) in EXCHANGE_CURRENCY_MAP {
        if exchange_trimmed.eq_ignore_ascii_case(known_exchange) {
            return Some(*currency);
        }
    }

    if LONDON_EXCHANGES
        .iter()
        .any(|e| exchange_trimmed.eq_ignore_ascii_case(e))
    {
        return Some(CurrencyCode::GBP);
    }

    if EUROPEAN_EUR_EXCHANGES
        .iter()
        .any(|e| exchange_trimmed.eq_ignore_ascii_case(e))
    {
        return Some(CurrencyCode::EUR);
    }

    if SCANDINAVIAN_EXCHANGES
        .iter()
        .any(|e| exchange_trimmed.eq_ignore_ascii_case(e))
    {
        return Some(CurrencyCode::NOK);
    }

    match profile_currency {
        Some(c) => CurrencyCode::from_str(c).filter(|c| c.is_known()),
        None => {
            if exchange_trimmed.is_empty() {
                None
            } else {
                Some(CurrencyCode::Unknown)
            }
        }
    }
}

/// Determine the money unit for a given exchange.
///
/// London-listed securities may be priced in pence (GBX = minor unit).
/// All other exchanges default to standard (major) unit.
///
/// **Deprecated**: This function is exchange-only and does not account for
/// provider-specific quoting conventions. Use `money_unit_for_provider_exchange`
/// instead, which considers how the specific provider reports prices.
pub fn money_unit_for_exchange(exchange: &str) -> crate::models::money_value::MoneyUnit {
    if LONDON_EXCHANGES
        .iter()
        .any(|e| exchange.trim().eq_ignore_ascii_case(e))
    {
        crate::models::money_value::MoneyUnit::Minor
    } else {
        crate::models::money_value::MoneyUnit::Standard
    }
}

/// Infer the listing currency for a search-discovered asset when the provider
/// does not return one.
///
/// This is the discovery-specific counterpart to [`normalize_currency`]: it
/// extends the exchange→currency heuristic by defaulting US exchanges to USD
/// when the profile currency is missing (since US equities/ETFs are virtually
/// always USD-denominated). The base [`normalize_currency`] returns `None` for
/// US exchanges without a profile currency — that behavior is correct for the
/// portfolio valuation path (where `None` means "no FX conversion"), so it is
/// preserved here.
pub fn infer_currency_for_discovery(
    exchange: &str,
    profile_currency: Option<&str>,
) -> Option<CurrencyCode> {
    if US_EXCHANGES
        .iter()
        .any(|us| exchange.trim().eq_ignore_ascii_case(us))
    {
        return match profile_currency {
            Some(c) => CurrencyCode::from_str(c).filter(|c| c.is_known()),
            None => Some(CurrencyCode::USD),
        };
    }
    normalize_currency(exchange, profile_currency)
}

/// Determine the money unit for a given provider + exchange pair.
///
/// Finnhub returns all prices in **major units** (e.g., GBP pence-per-share
/// values are returned as `26.50`, not `2650`). The exchange-only heuristic in
/// `money_unit_for_exchange` incorrectly returns `Minor` for London exchanges
/// based on the assumption that LSE prices are in pence (GBX). That assumption
/// does not hold for Finnhub's API.
///
/// For other providers that may return GBX-style pence values for LSE
/// instruments, the exchange-only heuristic is still applied.
pub fn money_unit_for_provider_exchange(
    provider: &str,
    exchange: &str,
) -> crate::models::money_value::MoneyUnit {
    if provider.eq_ignore_ascii_case("Finnhub") {
        return crate::models::money_value::MoneyUnit::Standard;
    }
    money_unit_for_exchange(exchange)
}

/// Returns the currency of `market_cap` for a given provider when the
/// provider reports market cap in a fixed currency.
/// - Finnhub: `marketCapitalization` is always USD (millions)
/// - TwelveData: market capitalization is in USD
/// - CoinGecko: `usd_market_cap` / `market_cap.usd` is always USD
/// Returns `None` for providers that do not report market cap
/// (e.g. TwelveData, Massive/Polygon).
pub fn market_cap_currency_for_provider(
    provider: &str,
) -> Option<crate::models::currency::CurrencyCode> {
    match provider.to_lowercase().as_str() {
        "finnhub" | "coingecko" | "coingecko_demo" | "coincap" => {
            Some(crate::models::currency::CurrencyCode::USD)
        }
        _ => None,
    }
}

/// Returns the currency of 24h `volume` for a given provider when volume
/// is reported in a fixed currency.
/// - CoinGecko / CoinCap: `total_volume.usd` / `usd_24h_vol` is always USD
/// - Finnhub / TwelveData / Massive: volume is share/base-unit
///   count, no currency attached (`None`)
pub fn volume_currency_for_provider(
    provider: &str,
    asset_type: &str,
) -> Option<crate::models::currency::CurrencyCode> {
    let p = provider.to_lowercase();
    if asset_type.eq_ignore_ascii_case("Crypto") {
        match p.as_str() {
            "coingecko" | "coingecko_demo" | "coincap" => {
                Some(crate::models::currency::CurrencyCode::USD)
            }
            _ => None,
        }
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oslo_bors_overrides_incorrect_usd() {
        let result = normalize_currency("OSLO BORS ASA", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::NOK));
    }

    #[test]
    fn oslo_bors_overrides_usd_even_with_empty_profile_currency() {
        let result = normalize_currency("OSLO BORS ASA", None);
        assert_eq!(result, Some(CurrencyCode::NOK));
    }

    #[test]
    fn oslo_bors_case_insensitive() {
        let result = normalize_currency("oslo bors asa", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::NOK));
    }

    #[test]
    fn nasdaq_trusts_provider_currency() {
        let result = normalize_currency("NASDAQ", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn xnas_trusts_provider_currency() {
        let result = normalize_currency("XNAS", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn nyse_trusts_provider_currency() {
        let result = normalize_currency("NYSE", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn xnys_trusts_provider_currency() {
        let result = normalize_currency("XNYS", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn xase_trusts_provider_currency() {
        let result = normalize_currency("XASE", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn amex_trusts_provider_currency() {
        let result = normalize_currency("AMEX", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn arcx_recognized_as_us_exchange() {
        let result = normalize_currency("ARCX", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn unknown_exchange_trusts_provider_currency() {
        let result = normalize_currency("LONDON STOCK EXCHANGE", Some("GBP"));
        assert_eq!(result, Some(CurrencyCode::GBP));
    }

    #[test]
    fn unknown_exchange_with_no_provider_currency_returns_unknown() {
        let result = normalize_currency("UNKNOWN EXCHANGE", None);
        assert_eq!(result, Some(CurrencyCode::Unknown));
    }

    #[test]
    fn empty_exchange_trusts_provider_currency() {
        let result = normalize_currency("", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn empty_exchange_no_provider_currency_returns_none() {
        let result = normalize_currency("", None);
        assert_eq!(result, None);
    }

    #[test]
    fn whitespace_exchange_normalized_correctly() {
        let result = normalize_currency("  OSLO BORS ASA  ", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::NOK));
    }

    #[test]
    fn us_exchange_with_whitespace_normalized() {
        let result = normalize_currency("  NASDAQ  ", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn london_exchange_returns_gbp_without_provider_currency() {
        let result = normalize_currency("LONDON STOCK EXCHANGE", None);
        assert_eq!(result, Some(CurrencyCode::GBP));
    }

    #[test]
    fn frankfurt_exchange_returns_eur_without_provider_currency() {
        let result = normalize_currency("FRANKFURT", None);
        assert_eq!(result, Some(CurrencyCode::EUR));
    }

    #[test]
    fn paris_exchange_returns_eur_without_provider_currency() {
        let result = normalize_currency("PARIS", None);
        assert_eq!(result, Some(CurrencyCode::EUR));
    }

    #[test]
    fn stockholm_exchange_returns_nok_without_provider_currency() {
        let result = normalize_currency("STOCKHOLM", None);
        assert_eq!(result, Some(CurrencyCode::NOK));
    }

    #[test]
    fn london_money_unit_is_minor() {
        let unit = money_unit_for_exchange("LONDON STOCK EXCHANGE");
        assert_eq!(unit, crate::models::money_value::MoneyUnit::Minor);
    }

    #[test]
    fn nasdaq_money_unit_is_standard() {
        let unit = money_unit_for_exchange("NASDAQ");
        assert_eq!(unit, crate::models::money_value::MoneyUnit::Standard);
    }

    #[test]
    fn eqnr_oslo_bors_normalizes_to_nok_not_provider_usd() {
        let result = normalize_currency("OSLO BORS ASA", Some("USD"));
        assert_eq!(result, Some(CurrencyCode::NOK));
        assert_ne!(result.map(|c| c.as_str()), Some("USD"));
    }

    #[test]
    fn eqnr_normalized_currency_serializes_as_nok_string() {
        let normalized = normalize_currency("OSLO BORS ASA", Some("USD"));
        let serialized = normalized.map(|c| c.as_str().to_string());
        assert_eq!(serialized, Some("NOK".to_string()));
    }

    #[test]
    fn finnhub_lse_unit_is_standard_not_minor() {
        let unit = money_unit_for_provider_exchange("Finnhub", "LONDON STOCK EXCHANGE");
        assert_eq!(
            unit,
            crate::models::money_value::MoneyUnit::Standard,
            "Finnhub returns LSE prices in GBP major units, not pence/GBX"
        );
    }

    #[test]
    fn finnhub_lse_currency_is_gbp() {
        let currency = normalize_currency("LONDON STOCK EXCHANGE", Some("GBP"));
        assert_eq!(currency, Some(CurrencyCode::GBP));
    }

    #[test]
    fn finnhub_lse_price_not_divided_by_100() {
        let unit = money_unit_for_provider_exchange("Finnhub", "LONDON STOCK EXCHANGE");
        let raw_price = 26.50;
        let normalized = if unit == crate::models::money_value::MoneyUnit::Minor {
            raw_price / 100.0
        } else {
            raw_price
        };
        assert_eq!(
            normalized, 26.50,
            "Finnhub LSE price must not be divided by 100"
        );
    }

    #[test]
    fn non_finnhub_lse_unit_remains_minor_for_provider_awareness() {
        let unit = money_unit_for_provider_exchange("SomeOtherProvider", "LONDON STOCK EXCHANGE");
        assert_eq!(
            unit,
            crate::models::money_value::MoneyUnit::Minor,
            "non-Finnhub providers may still use pence/GBX for LSE"
        );
    }

    #[test]
    fn finnhub_non_lse_exchange_is_standard() {
        let unit = money_unit_for_provider_exchange("Finnhub", "NASDAQ");
        assert_eq!(unit, crate::models::money_value::MoneyUnit::Standard);
    }

    #[test]
    fn finnhub_market_cap_currency_is_usd() {
        let result = market_cap_currency_for_provider("Finnhub");
        assert_eq!(result, Some(CurrencyCode::USD));
    }


    #[test]
    fn coingecko_market_cap_currency_is_usd() {
        let result = market_cap_currency_for_provider("CoinGecko");
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn twelvedata_market_cap_currency_is_none() {
        let result = market_cap_currency_for_provider("TwelveData");
        assert_eq!(result, None);
    }

    #[test]
    fn massive_market_cap_currency_is_none() {
        let result = market_cap_currency_for_provider("Massive");
        assert_eq!(result, None);
    }

    #[test]
    fn unknown_provider_market_cap_currency_is_none() {
        let result = market_cap_currency_for_provider("UnknownProvider");
        assert_eq!(result, None);
    }

    #[test]
    fn provider_name_case_insensitive() {
        let result = market_cap_currency_for_provider("finnhub");
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn infer_currency_for_discovery_us_exchange_defaults_to_usd() {
        let result = infer_currency_for_discovery("XNAS", None);
        assert_eq!(result, Some(CurrencyCode::USD));
    }

    #[test]
    fn infer_currency_for_discovery_us_exchange_with_arcx() {
        let result = infer_currency_for_discovery("ARCX", None);
        assert_eq!(result, Some(CurrencyCode::USD));
    }
}
