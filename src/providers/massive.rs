use crate::config::MarketConfig;
use crate::models::{
    AssetMetadata, MarketQuote, asset_details::AssetDetails, asset_metadata::AssetClass,
};
use crate::providers::provider::{ProviderError, ProviderErrorKind};
use crate::providers::{MarketDataProvider, provider::HistoricalCandle};
use anyhow::Context;
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use reqwest::Client;
use serde::Deserialize;
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Massive provider — historical market data via Polygon.io-compatible API.
///
/// Exposes the same capabilities as the other providers:
/// * `asset_metadata` — symbol search for discovery
/// * `fetch_quotes` — current prices
/// * `fetch_historical_ohlc` — historical daily candles
/// * `fetch_close_price` — historical daily close for a specific date
#[derive(Clone)]
pub struct MassiveProvider {
    client: Client,
    api_key: Option<String>,
    base_url: String,
    request_counter: Arc<AtomicU64>,
}

impl MassiveProvider {
    pub fn new(config: &MarketConfig) -> Self {
        let base_url = std::env::var("MASSIVE_BASE_URL")
            .unwrap_or_else(|_| "https://api.polygon.io/v2".to_string());
        Self {
            client: Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(15))
                .build()
                .expect("Failed to build Massive HTTP client"),
            api_key: if config.massive_api_key.is_empty() {
                None
            } else {
                Some(config.massive_api_key.clone())
            },
            base_url,
            request_counter: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn request_count(&self) -> u64 {
        self.request_counter.load(Ordering::SeqCst)
    }

    /// Provider-neutral asset metadata via Massive search.
    ///
    /// * empty `query` -> returns empty (no popular set).
    /// * non-empty `query` -> returns matching US equities.
    ///
    /// `provider_id` is the Massive ticker symbol, round-tripped by the
    /// client for price/history.
    pub async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        eprintln!("[market-provider] provider=Massive query={}", query);
        let q = query.trim();
        if q.is_empty() {
            return Ok(Vec::new());
        }

        let Some(key) = &self.api_key else {
            return Ok(Vec::new());
        };

        let url = format!(
            "{}/reference/symbols?symbol={}&limit=50&apiKey={}",
            self.base_url, q, key
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Massive symbol search failed for query {}: {}", q, e);
                return Ok(Vec::new());
            }
        };

        if !response.status().is_success() {
            return Ok(Vec::new());
        }

        let body: MassiveSearchResponse = match response.json().await {
            Ok(b) => b,
            Err(_) => return Ok(Vec::new()),
        };

        let mut out = Vec::new();
        for item in body.results.into_iter().take(50) {
            let ticker = item.symbol.trim().to_uppercase();
            if ticker.is_empty() {
                continue;
            }
            out.push(AssetMetadata {
                ticker: ticker.clone(),
                name: item.name.unwrap_or_default(),
                provider: "Massive".to_string(),
                provider_id: ticker.clone(),
                asset_class: AssetClass::Stock,
                exchange: item.exchange.unwrap_or_default(),
                ath: None,
                atl: None,
                ..Default::default()
            });
        }
        Ok(out)
    }
}

#[async_trait]
impl MarketDataProvider for MassiveProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn fetch_quotes(&self, tickers: &[String]) -> anyhow::Result<Vec<MarketQuote>> {
        eprintln!("[market-provider] provider=Massive tickers={:?}", tickers);
        let mut quotes = Vec::new();
        for ticker in tickers {
            let Some(key) = &self.api_key else {
                continue;
            };

            let req_id = self.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
            eprintln!(
                "[MASSIVE HTTP] request_id={} symbol={} endpoint=/v2/aggs/ticker/{} operation=fetch_quotes timestamp={}",
                req_id,
                ticker,
                ticker,
                chrono::Utc::now().to_rfc3339()
            );

            let url = format!(
                "{}/aggs/ticker/{}/prev?adjusted=true&apiKey={}",
                self.base_url, ticker, key
            );

            let response = match self.client.get(&url).send().await {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("Massive quote request failed for {}: {}", ticker, e);
                    continue;
                }
            };

            let status = response.status();
            if !status.is_success() {
                if status == 401 || status == 403 {
                    eprintln!(
                        "[PROVIDER_RATE_LIMIT] provider=Massive reason=authentication_failed status={} symbol={}",
                        status, ticker
                    );
                    continue;
                }
                if status == 429 {
                    eprintln!(
                        "[PROVIDER_RATE_LIMIT] provider=Massive reason=rate_limited status={} symbol={}",
                        status, ticker
                    );
                    continue;
                }
                eprintln!("Massive quote returned status {} for {}", status, ticker);
                continue;
            }

            let body: MassiveAggResponse = match response.json().await {
                Ok(b) => b,
                Err(_) => continue,
            };

            if body.status != "OK" || body.results.is_empty() {
                continue;
            }

            let agg = &body.results[0];
            if agg.close > 0.0 {
                quotes.push(MarketQuote {
                    ticker: ticker.clone(),
                    provider: "Massive".to_string(),
                    provider_id: ticker.clone(),
                    current_price: agg.close,
                    previous_close: None,
                    market_cap: None,
                    market_cap_currency: None,
                    volume_24h: Some(agg.volume),
                    change_percent_24h: None,
                    retrieved_at: Utc::now(),
                    currency: Some(crate::models::currency::CurrencyCode::USD),
                    unit: crate::models::money_value::MoneyUnit::Standard,
                    volume_currency: None,
                });
            }
        }
        Ok(quotes)
    }

    async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
        let Some(key) = &self.api_key else {
            return Ok(None);
        };

        let req_id = self.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
        eprintln!(
            "[MASSIVE HTTP] request_id={} symbol={} endpoint=/v2/aggs/ticker/{} operation=fetch_close_price date={} timestamp={}",
            req_id,
            ticker,
            ticker,
            date,
            chrono::Utc::now().to_rfc3339()
        );

        let url = format!(
            "{}/aggs/ticker/{}/range/1/day/{}/{}?adjusted=true&apiKey={}",
            self.base_url, ticker, date, date, key
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Massive close_price request failed for {}: {}", ticker, e);
                return Ok(None);
            }
        };

        let status = response.status();
        if !status.is_success() {
            if status == 401 || status == 403 {
                eprintln!(
                    "[PROVIDER_RATE_LIMIT] provider=Massive reason=authentication_failed status={} symbol={}",
                    status, ticker
                );
                return Err(anyhow::anyhow!(ProviderError {
                    kind: ProviderErrorKind::AuthenticationFailed,
                    message: format!("Massive authentication failed for {}: {}", ticker, status),
                }));
            }
            if status == 429 {
                eprintln!(
                    "[PROVIDER_RATE_LIMIT] provider=Massive reason=rate_limited status={} symbol={}",
                    status, ticker
                );
                return Err(anyhow::anyhow!(ProviderError {
                    kind: ProviderErrorKind::RateLimited,
                    message: format!("Massive rate limited for {}", ticker),
                }));
            }
            return Err(anyhow::anyhow!(ProviderError {
                kind: ProviderErrorKind::ProviderUnavailable,
                message: format!("Massive returned {} for {}", status, ticker),
            }));
        }

        let body: MassiveAggResponse = match response.json().await {
            Ok(b) => b,
            Err(_) => return Ok(None),
        };

        for agg in body.results {
            if agg.close > 0.0 {
                return Ok(Some(agg.close));
            }
        }

        Ok(None)
    }

    async fn fetch_historical_ohlc(
        &self,
        ticker: &str,
        symbol: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<HistoricalCandle>> {
        let Some(key) = &self.api_key else {
            return Err(anyhow::anyhow!(
                "Massive API key not configured for {}",
                symbol
            ));
        };

        let req_id = self.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
        eprintln!(
            "[MASSIVE HTTP] request_id={} symbol={} endpoint=/v2/aggs/ticker/{} operation=fetch_historical_ohlc start={} end={} timestamp={}",
            req_id,
            symbol,
            symbol,
            start,
            end,
            chrono::Utc::now().to_rfc3339()
        );

        let url = format!(
            "{}/aggs/ticker/{}/range/1/day/{}/{}?adjusted=true&apiKey={}",
            self.base_url, symbol, start, end, key
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Massive network error for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        let status = response.status();
        let raw_body = match response.text().await {
            Ok(b) => b,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Massive body read failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        if !status.is_success() {
            if status == 401 || status == 403 {
                eprintln!(
                    "[massive] symbol={} authentication failed (status={})",
                    symbol, status
                );
                return Err(anyhow::anyhow!(ProviderError {
                    kind: ProviderErrorKind::AuthenticationFailed,
                    message: format!("Massive authentication failed for {}: {}", symbol, status),
                }));
            }
            if status == 429 {
                eprintln!(
                    "[massive] symbol={} rate limited (status={})",
                    symbol, status
                );
                return Err(anyhow::anyhow!(ProviderError {
                    kind: ProviderErrorKind::RateLimited,
                    message: format!("Massive rate limited for {}", symbol),
                }));
            }
            return Err(anyhow::anyhow!(
                "Massive returned {} for {}: {}",
                status,
                symbol,
                raw_body
            ));
        }

        let body: MassiveAggResponse = match serde_json::from_str(&raw_body) {
            Ok(b) => b,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Massive JSON parse failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        if body.status != "OK" && body.status != "DELAYED" {
            return Err(anyhow::anyhow!(
                "Massive API error for {}: {}",
                symbol,
                raw_body
            ));
        }

        if body.results.is_empty() {
            eprintln!(
                "[history][massive] empty results for {} ({} to {})",
                symbol, start, end
            );
            return Err(anyhow::anyhow!(
                "Massive returned no data for {} ({} to {})",
                symbol,
                start,
                end
            ));
        }

        let mut result = Vec::new();
        for agg in body.results {
            let timestamp_ms = agg.timestamp;
            let date = Utc
                .timestamp_opt(
                    timestamp_ms / 1000,
                    ((timestamp_ms % 1000) * 1_000_000) as u32,
                )
                .single()
                .map(|dt| dt.format("%Y-%m-%d").to_string())
                .unwrap_or_default();

            if date.is_empty() {
                continue;
            }

            if agg.close > 0.0 {
                result.push(HistoricalCandle {
                    date,
                    close: agg.close,
                    high: agg.high,
                    low: agg.low,
                    volume: Some(agg.volume),
                });
            }
        }

        result.sort_by(|a, b| a.date.cmp(&b.date));
        eprintln!(
            "[history][massive] resolved {} points for {}",
            result.len(),
            symbol
        );
        Ok(result)
    }

    async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        self.asset_metadata(query).await
    }

    async fn catalog(&self) -> anyhow::Result<Vec<AssetMetadata>> {
        Ok(Vec::new())
    }

    async fn fetch_asset_details(
        &self,
        _ticker: &str,
        _symbol: &str,
    ) -> anyhow::Result<Option<AssetDetails>> {
        let _ = _ticker;
        let _ = _symbol;
        Ok(None)
    }

    async fn fetch_historical_range(
        &self,
        ticker: &str,
        symbol: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<(String, f64)>> {
        let candles = self
            .fetch_historical_ohlc(ticker, symbol, start, end)
            .await?;
        Ok(candles.into_iter().map(|c| (c.date, c.close)).collect())
    }
}

#[derive(Debug, Deserialize)]
struct MassiveAggResponse {
    #[serde(default)]
    ticker: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    results: Vec<MassiveAgg>,
}

#[derive(Debug, Deserialize, Clone)]
struct MassiveAgg {
    #[serde(default, rename = "v")]
    volume: f64,
    #[serde(default, rename = "o")]
    open: f64,
    #[serde(default, rename = "h")]
    high: f64,
    #[serde(default, rename = "l")]
    low: f64,
    #[serde(default, rename = "c")]
    close: f64,
    #[serde(default, rename = "t")]
    timestamp: i64,
}

#[derive(Debug, Deserialize)]
struct MassiveSearchResult {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    exchange: Option<String>,
}

#[derive(Debug, Deserialize)]
struct MassiveSearchResponse {
    #[serde(default)]
    results: Vec<MassiveSearchResult>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_massive_agg_response() {
        let json = r#"{
            "ticker": "AAPL",
            "status": "OK",
            "results": [
                {
                    "v": 12345678,
                    "o": 150.0,
                    "h": 152.0,
                    "l": 149.0,
                    "c": 151.0,
                    "t": 1609459200000
                }
            ]
        }"#;

        let body: MassiveAggResponse = serde_json::from_str(json).unwrap();
        assert_eq!(body.ticker, "AAPL");
        assert_eq!(body.status, "OK");
        assert_eq!(body.results.len(), 1);
        let agg = &body.results[0];
        assert_eq!(agg.volume, 12345678.0);
        assert_eq!(agg.open, 150.0);
        assert_eq!(agg.high, 152.0);
        assert_eq!(agg.low, 149.0);
        assert_eq!(agg.close, 151.0);
        assert_eq!(agg.timestamp, 1609459200000);
    }

    #[test]
    fn parse_massive_error_response() {
        let json = r#"{
            "status": "ERROR",
            "error": "Unknown ticker"
        }"#;

        let body: MassiveAggResponse = serde_json::from_str(json).unwrap();
        assert_eq!(body.status, "ERROR");
        assert_eq!(body.results.len(), 0);
    }

    #[test]
    fn parse_massive_empty_results() {
        let json = r#"{
            "ticker": "AAPL",
            "status": "OK",
            "results": []
        }"#;

        let body: MassiveAggResponse = serde_json::from_str(json).unwrap();
        assert_eq!(body.status, "OK");
        assert!(body.results.is_empty());
    }
}
