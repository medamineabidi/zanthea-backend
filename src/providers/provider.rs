use crate::models::{AssetMetadata, MarketQuote, asset_details::AssetDetails};
use std::any::Any;
use std::fmt;

/// One historical OHLC candle returned by a provider.
#[derive(Debug, Clone)]
pub struct HistoricalCandle {
    pub date: String,
    pub close: f64,
    pub high: f64,
    pub low: f64,
    pub volume: Option<f64>,
}

/// Classification of provider errors used by the fallback router to decide
/// whether a failed provider call should be retried with the next provider
/// in the chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderErrorKind {
    /// The provider is temporarily unreachable or returned a 5xx / 429.
    ProviderUnavailable,
    /// The provider rate-limited the request.
    RateLimited,
    /// The provider could not supply the requested data.
    DataUnavailable,
    /// The asset is not supported by this provider.
    InvalidAsset,
    /// Authentication credentials are missing or invalid.
    AuthenticationFailed,
}

/// Typed error returned by providers to enable fallback classification.
#[derive(Debug)]
pub struct ProviderError {
    pub kind: ProviderErrorKind,
    pub message: String,
}

impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}: {}", self.kind, self.message)
    }
}

impl std::error::Error for ProviderError {}

#[async_trait::async_trait]
pub trait MarketDataProvider: Send + Sync {
    /// Return a reference to `self` as `&dyn Any` so callers can downcast
    /// to concrete provider types (e.g. CoinGeckoProvider) when they need
    /// provider-specific capabilities like the canonical symbol→id map.
    fn as_any(&self) -> &dyn Any;

    /// Current prices for the given tickers. Returns one `MarketQuote` per
    /// resolvable ticker; unresolved tickers are simply absent.
    async fn fetch_quotes(&self, tickers: &[String]) -> anyhow::Result<Vec<MarketQuote>>;

    /// Fetch the closing price for `ticker` on a specific UTC calendar day
    /// (`date` is `YYYY-MM-DD`). Returns `Ok(None)` when the provider cannot
    /// supply a historical close for that asset/date (caller decides how to
    /// surface the missing data). Real close prices only — never synthetic.
    async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>>;

    /// Provider-neutral asset discovery / metadata.
    ///
    /// * `query` is empty  -> return a provider-defined set of *popular*
    ///   assets (the default catalog for an empty search box).
    /// * `query` is non-empty -> return assets whose symbol or name matches.
    ///
    /// Implementations must NOT hit this path for live pricing or history, and
    /// must NEVER fabricate rows. A provider that has no metadata source
    /// returns an empty `Vec` (the resolver then tries the next provider).
    ///
    /// This is the single entry point the Tauri app uses for asset search;
    /// it does not need to know which provider will answer.
    async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        let _ = query;
        Ok(Vec::new())
    }

    /// Return the full catalog of assets this provider can discover. Used by
    /// the registry refresh path to build a comprehensive local cache.
    ///
    /// The default implementation falls back to `asset_metadata("")` (the
    /// popular set). Providers that can enumerate their entire universe
    /// should override this.
    async fn catalog(&self) -> anyhow::Result<Vec<AssetMetadata>> {
        self.asset_metadata("").await
    }

    /// Fetch rich asset details for a single known asset. The caller supplies
    /// the `provider_id` (and `ticker` for display) and the provider returns
    /// as many detail fields as it can source. Unavailable fields are `None`
    /// — implementations must NEVER fabricate values.
    async fn fetch_asset_details(
        &self,
        ticker: &str,
        provider_id: &str,
    ) -> anyhow::Result<Option<AssetDetails>> {
        let _ = ticker;
        let _ = provider_id;
        Ok(None)
    }

    /// Fetch historical closing prices for a range of dates for the given
    /// `provider_id`. Returns a vector of `(date, close)` pairs in ascending
    /// date order. Providers that cannot supply range history return an empty
    /// vec (never fabricate data).
    async fn fetch_historical_range(
        &self,
        ticker: &str,
        provider_id: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<(String, f64)>> {
        let _ = ticker;
        let _ = provider_id;
        let _ = start;
        let _ = end;
        Ok(Vec::new())
    }

    /// Fetch historical OHLC candles for a range of dates. The default
    /// implementation derives candles from `fetch_historical_range` by setting
    /// `high = low = close`. Providers that expose true high/low should
    /// override this.
    async fn fetch_historical_ohlc(
        &self,
        ticker: &str,
        provider_id: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<HistoricalCandle>> {
        let closes = self
            .fetch_historical_range(ticker, provider_id, start, end)
            .await?;
        Ok(closes
            .into_iter()
            .map(|(date, close)| HistoricalCandle {
                date,
                close,
                high: close,
                low: close,
                volume: None,
            })
            .collect())
    }
}
