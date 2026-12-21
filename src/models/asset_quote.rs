use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

/// Current live price data for a single asset.
///
/// Contains ONLY values that change frequently. No metadata, no history.
/// Cached in memory with a short TTL (seconds). Persisted in SQLite for
/// Render-mode fallback.
///
/// `day_change` is computed as `current_price - previous_close` and is
/// stored here (not computed on every read) because it is part of the
/// canonical live quote contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Quote {
    /// Asset symbol.
    pub symbol: String,
    /// Provider identity for routing context.
    pub provider: String,
    /// Provider-specific id for routing context.
    pub provider_id: String,

    /// Latest traded price.
    pub current_price: f64,
    /// Previous session closing price.
    /// `None` when the provider does not supply it.
    pub previous_close: Option<f64>,
    /// Absolute change from previous close: `current_price - previous_close`.
    /// `None` when `previous_close` is `None`.
    pub day_change: Option<f64>,
    /// Percentage change from previous close.
    /// `None` when unavailable.
    pub day_change_percent: Option<f64>,
    /// 24-hour trading volume (base units or USD, provider-dependent).
    /// `None` when unavailable.
    pub volume: Option<f64>,

    /// UTC timestamp when this quote was retrieved.
    pub timestamp: DateTime<Utc>,

    /// Source/listing currency for all monetary fields in this quote.
    /// `None` when the provider does not disclose the currency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub currency: Option<CurrencyCode>,
    /// Unit for all monetary fields in this quote.
    pub unit: MoneyUnit,
    /// Currency of `volume` when volume is monetary (e.g. USD for
    /// CoinGecko). `None` when volume is a share/base-unit count
    /// (TwelveData, Finnhub, Massive/Polygon).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_currency: Option<CurrencyCode>,
    /// Currency of `market_cap` when the provider reports it.
    /// - CoinGecko: `Some(USD)`
    /// - Finnhub: `Some(USD)` — `marketCapitalization` is USD (millions)
    /// - TwelveData: `Some(USD)` — `MarketCapitalization` is USD
    /// - TwelveData, Massive: `None` — no market cap
    /// Distinct from `currency` (instrument/listing currency).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_currency: Option<CurrencyCode>,
}
