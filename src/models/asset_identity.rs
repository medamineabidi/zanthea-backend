use serde::{Deserialize, Serialize};

/// Stable identity for an asset across the backend.
///
/// This is the only place where the four-tuple `(symbol, provider, provider_id,
/// asset_type)` lives as a single value. Every layer that needs to identify an
/// asset should carry an `AssetIdentity` instead of four independent strings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct AssetIdentity {
    /// Human-facing symbol, e.g. "BTC", "AAPL", "XAU".
    pub symbol: String,
    /// Provider name, e.g. "CoinGecko", "Finnhub", "TwelveData".
    pub provider: String,
    /// Opaque provider-specific id (CoinGecko coin id, Finnhub symbol, etc.).
    /// Round-trip verbatim; never parsed or assumed.
    pub provider_id: String,
    /// Canonical asset class string: "Crypto", "Stock", "ETF",
    /// "Commodity", "Forex", "Index", "Other".
    pub asset_type: String,
    /// Known exchange/listing for this asset (e.g. "LONDON STOCK EXCHANGE",
    /// "OSLO BORS ASA", "XNAS"). Used for deterministic Finnhub symbol
    /// resolution. `None` or empty means unknown — the provider falls back
    /// to candidate probing.
    pub exchange: Option<String>,
}

impl AssetIdentity {
    pub fn new(
        symbol: impl Into<String>,
        provider: impl Into<String>,
        provider_id: impl Into<String>,
        asset_type: impl Into<String>,
    ) -> Self {
        Self {
            symbol: symbol.into(),
            provider: provider.into(),
            provider_id: provider_id.into(),
            asset_type: asset_type.into(),
            exchange: None,
        }
    }

    pub fn with_exchange(mut self, exchange: impl Into<String>) -> Self {
        self.exchange = Some(exchange.into());
        self
    }
}
