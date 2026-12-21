use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

/// Historical OHLC data for a single asset over a date range.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceHistory {
    /// Asset symbol.
    pub symbol: String,
    /// Provider identity.
    pub provider: String,
    /// Provider-specific id.
    pub provider_id: String,
    /// Ordered candles from oldest to newest.
    pub candles: Vec<HistoricalCandle>,
    /// Source currency for all candle OHLC values.
    ///
    /// `None` when the provider does not disclose the currency.
    pub currency: Option<CurrencyCode>,
    /// Unit for all candle OHLC values.
    pub unit: MoneyUnit,
}

/// One OHLC candle.
///
/// `timestamp` is a `YYYY-MM-DD` date string. Providers that only return
/// a close price set `open = high = low = close` and `volume = None`.
///
/// All OHLC fields share the same source currency/unit (see
/// `PriceHistory.currency` and `PriceHistory.unit`). Individual
/// candle fields do NOT carry their own currency — that would be
/// redundant since a single candle series is always denominated
/// in one currency.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoricalCandle {
    /// Date in YYYY-MM-DD format.
    pub timestamp: String,
    /// Opening price.
    pub open: f64,
    /// Highest price.
    pub high: f64,
    /// Lowest price.
    pub low: f64,
    /// Closing price.
    pub close: f64,
    /// Trading volume.
    /// `None` when the provider does not supply volume.
    pub volume: Option<f64>,
}
