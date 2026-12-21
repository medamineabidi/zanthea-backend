use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

/// Current market quote for a single asset.
///
/// Monetary fields in this struct share the same source currency
/// and unit (see `currency` and `unit` fields). This is guaranteed
/// by the provider contract:
/// - Finnhub `/quote`: all OHLC fields are in the exchange's native currency
/// - CoinGecko `/simple/price?vs_currency=usd`: all values are USD
/// - TwelveData `/quote`: all values are in the symbol's native currency
/// - TwelveData `/quote`: values are in USD
/// - Massive/Polygon: all values are in USD
///
/// `volume_24h` has provider-dependent semantics:
/// - TwelveData, Finnhub, Massive/Polygon: share/base-unit count (NOT monetary)
/// - CoinGecko: USD monetary volume
/// `volume_currency` distinguishes these — `Some(USD)` for CoinGecko,
/// `None` for share-volume providers.
///
/// `market_cap` also has provider-dependent currency semantics:
/// - Finnhub: market cap in USD (per API docs)
/// - CoinGecko: market cap in USD (`usd_market_cap` field)
/// - TwelveData: no market cap
/// - Massive/Polygon: no market cap
/// `market_cap_currency` carries this explicitly — `Some(USD)` when
/// the provider reports market cap in USD, `None` when unavailable.
/// It does NOT inherit `currency` (instrument/listing currency),
/// because a stock priced in EUR (e.g. ASML) can still have a USD
/// market cap.
///
/// When `currency` is `None`, the provider did not disclose the
/// currency. Consumers must NOT assume USD in that case.
#[derive(Debug, Clone, Serialize)]
pub struct MarketQuote {
    pub ticker: String,
    /// Provider identity for routing context. The provider that supplied
    /// this quote. When a fallback chain resolves to a different provider
    /// than the one requested, this field carries the actual winning
    /// provider, not the requested one.
    pub provider: String,
    /// Provider-specific id that the winning provider used to resolve
    /// this quote. Round-trip verbatim; never parsed or assumed.
    pub provider_id: String,
    pub current_price: f64,
    pub previous_close: Option<f64>,
    pub market_cap: Option<f64>,
    pub volume_24h: Option<f64>,
    pub change_percent_24h: Option<f64>,
    pub retrieved_at: DateTime<Utc>,
    /// Source/listing currency for all monetary fields in this quote.
    ///
    /// `None` when the provider does not disclose the currency.
    /// Never silently assumed to be USD.
    pub currency: Option<CurrencyCode>,
    /// Unit for all monetary fields in this quote.
    ///
    /// Defaults to `Standard` when the provider returns prices
    /// in the major unit. `Minor` for values expressed in
    /// subunits (e.g., pence).
    pub unit: MoneyUnit,
    /// Currency of `volume_24h` when volume is monetary (e.g. USD for
    /// CoinGecko). `None` when volume is a share/base-unit count and
    /// carries no currency (TwelveData, Finnhub, Massive).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_currency: Option<CurrencyCode>,
    /// Currency of `market_cap` when the provider reports it.
    /// - CoinGecko: `Some(USD)` — `usd_market_cap` field is always USD
    /// - Finnhub: `Some(USD)` — `profile.marketCapitalization` is USD (millions)
    /// - TwelveData: `Some(USD)` — `overview.MarketCapitalization` is USD
    /// - TwelveData, Massive: `None` — no market cap provided
    /// This is distinct from `currency` (instrument/listing currency);
    /// a EUR stock can have a USD market cap.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_currency: Option<CurrencyCode>,
}
