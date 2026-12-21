use crate::config::MarketConfig;
use crate::models::{
    AssetMetadata, MarketQuote, asset_details::AssetDetails, asset_metadata::AssetClass,
};
use crate::providers::{MarketDataProvider, provider::HistoricalCandle};
use anyhow::Context;
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use reqwest::Client;
use serde::Deserialize;
use serde::de::{Deserializer, Error as _};
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Deserialize a Twelve Data OHLC/volume field.
///
/// Twelve Data returns numeric fields as JSON *strings* (e.g.
/// `{"close":"391.059998"}`), and may omit them or send `null` for volume.
/// This accepts all of: a real `f64`, a numeric *string*, `null`/missing.
/// Any other shape (e.g. a non-numeric string like `"N/A"`) yields `None`
/// rather than failing the whole response — callers decide how to react.
fn deserialize_opt_f64<'de, D>(deserializer: D) -> Result<Option<f64>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Raw {
        Num(f64),
        Str(String),
        Null,
    }

    match Raw::deserialize(deserializer)? {
        Raw::Num(n) => Ok(Some(n)),
        Raw::Str(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(trimmed.parse::<f64>().ok())
            }
        }
        Raw::Null => Ok(None),
    }
}

/// True when a Twelve Data response body indicates the symbol is unsupported on
/// the current (free) plan rather than a real failure. These symbols
/// (e.g. XAG, NATGAS, BRENT on the Basic plan) return a 200 with an `error`
/// JSON body such as "This symbol is available starting with the Grow or
/// Venture plan" or "symbol invalid". Callers treat this as an unsupported
/// provider for this symbol and return graceful empty data instead of erroring
/// or retrying.
fn is_unsupported_symbol_body(body: &str) -> bool {
    let b = body.trim_start();
    if !(b.starts_with('{') && b.contains("\"error\"")) {
        return false;
    }
    let lower = b.to_lowercase();
    lower.contains("grow or venture plan")
        || lower.contains("available starting with the")
        || lower.contains("symbol invalid")
        || lower.contains("symbol is not supported")
}

#[cfg(test)]
mod plan_limitation_tests {
    use super::is_unsupported_symbol_body;

    #[test]
    fn detects_pro_or_venture_plan_limitation() {
        let body = r#"{"status":"error","code":404,"message":"This symbol is available starting with the Pro or Venture plan."}"#;
        assert!(
            is_unsupported_symbol_body(body),
            "plan limitation must be detected"
        );
    }

    #[test]
    fn detects_grow_or_venture_plan_limitation() {
        let body =
            r#"{"error":"symbol not available on current plan - upgrade to Grow or Venture plan"}"#;
        assert!(
            is_unsupported_symbol_body(body),
            "grow/venture plan message must be detected"
        );
    }

    #[test]
    fn rejects_valid_symbol_responses() {
        let body = r#"{"status":"ok","symbol":"AAPL","price":150.0}"#;
        assert!(
            !is_unsupported_symbol_body(body),
            "valid response must not be flagged"
        );
    }
}
///
/// This layer exposes the three capabilities the Tauri app needs:
/// * `asset_metadata` — symbol search (`/symbol_search`) for discovery
/// * `fetch_quotes` — current prices
/// * `fetch_close_price` — historical daily closes
///
/// Only `asset_metadata` is implemented here; the live price/history paths
/// are left as explicit no-ops (returning nothing / `None`) so they fail
/// closed rather than fabricating data. They are wired in only when the
/// pricing pipeline is extended to route commodities through Twelve Data.
#[derive(Clone)]
pub struct TwelveDataProvider {
    client: Client,
    api_key: Option<String>,
    base_url: String,
    request_counter: Arc<AtomicU64>,
}

impl TwelveDataProvider {
    pub fn new(config: &MarketConfig) -> Self {
        let base_url = std::env::var("TWELVE_DATA_BASE_URL")
            .unwrap_or_else(|_| "https://api.twelvedata.com".to_string());
        Self {
            client: Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(15))
                .build()
                .expect("Failed to build TwelveData HTTP client"),
            api_key: if config.twelve_data_api_key.is_empty() {
                None
            } else {
                Some(config.twelve_data_api_key.clone())
            },
            base_url,
            request_counter: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn request_count(&self) -> u64 {
        self.request_counter.load(Ordering::SeqCst)
    }

    /// Provider-neutral asset metadata via Twelve Data `/symbol_search`.
    ///
    /// * empty `query` -> a small set of popular commodities/indices.
    /// * non-empty `query` -> symbol/name search.
    ///
    /// `provider_id` is the Twelve Data `symbol` (e.g. "XAU/USD"),
    /// round-tripped by the client for price/history.
    pub async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        eprintln!("[market-provider] provider=TwelveData query={}", query);
        let q = query.trim();
        if q.is_empty() {
            return Ok(Self::popular_commodities());
        }

        let Some(key) = &self.api_key else {
            return Ok(Vec::new());
        };
        let url = format!(
            "{}/symbol_search?symbol={}&outputsize=50&apikey={}",
            self.base_url, q, key
        );
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("Twelve Data symbol_search failed for query {}", q))?;
        if !response.status().is_success() {
            return Ok(Vec::new());
        }
        let body: TwelveDataSearchResponse = match response.json().await {
            Ok(b) => b,
            Err(_) => return Ok(Vec::new()),
        };

        let mut out = Vec::new();
        for r in body.data.into_iter().take(50) {
            let raw_symbol = r.symbol.trim();
            let is_commodity = crate::services::commodity_norm::is_commodity_symbol(raw_symbol);
            let asset_class = if is_commodity {
                AssetClass::Commodity
            } else {
                match r.r#type.as_str() {
                    "ETF" => AssetClass::Etf,
                    "Commodity" => AssetClass::Commodity,
                    "Index" => AssetClass::Index,
                    _ => AssetClass::Stock,
                }
            };
            let ticker = if is_commodity || asset_class == AssetClass::Commodity {
                crate::services::commodity_norm::canonicalize(raw_symbol).to_string()
            } else {
                let ticker = raw_symbol.to_uppercase();
                if ticker.contains(".CC") || ticker.contains("-USD") || ticker.contains('/') {
                    continue;
                }
                ticker
            };
            out.push(AssetMetadata {
                ticker: ticker.clone(),
                name: r.instrument_name.unwrap_or_default(),
                provider: "TwelveData".to_string(),
                provider_id: ticker,
                asset_class,
                exchange: r.exchange.clone(),
                ath: None,
                atl: None,
                ..Default::default()
            });
        }
        Ok(out)
    }

    fn popular_commodities() -> Vec<AssetMetadata> {
        let seeds = [
            ("XAU/USD", "Gold Spot / U.S. Dollar"),
            ("XAG/USD", "Silver Spot / U.S. Dollar"),
            ("WTI/USD", "Crude Oil WTI"),
            ("BRENT/USD", "Crude Oil Brent"),
            ("NATGAS/USD", "Natural Gas"),
            ("US10Y/USD", "U.S. 10-Year Treasury Yield"),
            ("EUR/USD", "Euro / U.S. Dollar"),
        ];
        seeds
            .into_iter()
            .map(|(sym, name)| {
                let canonical = crate::services::commodity_norm::canonicalize(sym).to_string();
                AssetMetadata {
                    ticker: canonical.clone(),
                    name: name.to_string(),
                    provider: "TwelveData".to_string(),
                    provider_id: canonical,
                    asset_class: AssetClass::Commodity,
                    exchange: String::new(),
                    ath: None,
                    atl: None,
                    ..Default::default()
                }
            })
            .collect()
    }

    /// Look up a company/instrument name from Twelve Data's /symbol_search endpoint.
    /// Returns the first matching `instrument_name` for non-commodity tickers.
    pub async fn lookup_symbol_name(&self, symbol: &str, api_key: &str) -> Option<String> {
        let url = format!(
            "{}/symbol_search?symbol={}&outputsize=5&apikey={}",
            self.base_url, symbol, api_key
        );
        let response = match self.client.get(&url).send().await {
            Ok(r) if r.status().is_success() => r,
            _ => return None,
        };
        let body = match response.text().await {
            Ok(b) => b,
            Err(_) => return None,
        };
        let search_resp: TwelveDataSearchResponse = match serde_json::from_str(&body) {
            Ok(s) => s,
            Err(_) => return None,
        };
        for r in search_resp.data {
            if r.instrument_name.is_some() {
                return r.instrument_name;
            }
        }
        None
    }
}

#[derive(Debug, Deserialize)]
struct TwelveDataSearchItem {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    instrument_name: Option<String>,
    #[serde(default, rename = "type")]
    r#type: String,
    #[serde(default, rename = "exchange")]
    exchange: String,
}

#[derive(Debug, Deserialize)]
struct TwelveDataSearchResponse {
    #[serde(default)]
    data: Vec<TwelveDataSearchItem>,
}

#[derive(Debug, Deserialize)]
struct TwelveDataQuoteResponse {
    #[serde(default)]
    symbol: String,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    close: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    change: Option<f64>,
    #[serde(
        default,
        rename = "percent_change",
        deserialize_with = "deserialize_opt_f64"
    )]
    percent_change: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    previous_close: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    volume: Option<f64>,
    #[serde(default)]
    currency: String,
}

impl TwelveDataQuoteResponse {
    /// Day change percent as reported by Twelve Data (`percent_change`).
    fn day_change_percent(&self) -> Option<f64> {
        self.percent_change
    }
}

#[derive(Debug, Deserialize, Default)]
struct TwelveDataStatsResponse {
    #[serde(default)]
    symbol: String,
    #[serde(
        default,
        rename = "all_time_high",
        deserialize_with = "deserialize_opt_f64"
    )]
    all_time_high: Option<f64>,
    #[serde(
        default,
        rename = "all_time_low",
        deserialize_with = "deserialize_opt_f64"
    )]
    all_time_low: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct TwelveDataTimeSeriesItem {
    #[serde(default)]
    datetime: String,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    open: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    high: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    low: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    close: Option<f64>,
    #[serde(default, deserialize_with = "deserialize_opt_f64")]
    volume: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct TwelveDataTimeSeriesResponse {
    #[serde(default)]
    values: Vec<TwelveDataTimeSeriesItem>,
}

#[async_trait]
impl MarketDataProvider for TwelveDataProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn fetch_quotes(&self, tickers: &[String]) -> anyhow::Result<Vec<MarketQuote>> {
        eprintln!(
            "[market-provider] provider=TwelveData tickers={:?}",
            tickers
        );
        for t in tickers {
            eprintln!(
                "[provider-request] provider=TwelveData symbol={} provider_id={}",
                t, t
            );
        }
        let mut quotes = Vec::new();
        for ticker in tickers {
            let Some(key) = &self.api_key else {
                continue;
            };
            let td_symbol = crate::services::commodity_norm::to_twelvedata(ticker);
            if td_symbol != ticker {
                eprintln!(
                    "[commodity] fetch_close_price input={} provider_symbol={}",
                    ticker, td_symbol
                );
            }
            if td_symbol != ticker {
                eprintln!(
                    "[commodity] fetch_quotes input={} provider_symbol={}",
                    ticker, td_symbol
                );
            }
            eprintln!(
                "[twelvedata-debug] request symbol={} key_length={}",
                ticker,
                key.len()
            );
            let req_id = self.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
            eprintln!(
                "[TWELVEDATA HTTP] request_id={} symbol={} endpoint=/quote operation=fetch_quotes caller=fetch_quotes provider_id={} timestamp={}",
                req_id,
                ticker,
                ticker,
                chrono::Utc::now().to_rfc3339()
            );
            let url = format!(
                "{}/quote?symbol={}&apikey={}",
                self.base_url, td_symbol, key
            );
            let response = match self.client.get(&url).send().await {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("TwelveData quote request failed for {}: {}", ticker, e);
                    continue;
                }
            };
            if !response.status().is_success() {
                continue;
            }
            let quote: TwelveDataQuoteResponse = match response.json().await {
                Ok(q) => q,
                Err(_) => continue,
            };
            if let Some(close) = quote.close {
                let previous_close = quote.previous_close;
                let change = quote.change;
                let denominator = previous_close.unwrap_or(1.0);
                let change_percent = if denominator != 0.0 {
                    Some((change.unwrap_or(0.0) / denominator) * 100.0)
                } else {
                    quote.percent_change
                };
                quotes.push(MarketQuote {
                    ticker: ticker.clone(),
                    provider: "TwelveData".to_string(),
                    provider_id: crate::services::commodity_norm::canonicalize(&td_symbol).to_string(),
                    current_price: close,
                    previous_close,
                    market_cap: None,
                    market_cap_currency: None,
                    volume_24h: quote.volume,
                    change_percent_24h: change_percent,
                    retrieved_at: Utc::now(),
                    currency: if quote.currency.is_empty() {
                        crate::services::commodity_norm::currency_for_twelvedata_symbol(
                            &ticker,
                        )
                    } else {
                        crate::services::exchange_norm::normalize_currency(
                            "",
                            Some(&quote.currency),
                        )
                    },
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
        eprintln!(
            "[twelvedata-debug] request symbol={} key_length={}",
            ticker,
            key.len()
        );

        let td_symbol = crate::services::commodity_norm::to_twelvedata(ticker);
        let naive = match chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d") {
            Ok(d) => d,
            Err(_) => return Ok(None),
        };

        let day_start = chrono::Utc.from_utc_datetime(&naive.and_hms_opt(0, 0, 0).unwrap());
        let start = day_start.format("%Y-%m-%d").to_string();
        let end = (day_start + chrono::Duration::days(1))
            .format("%Y-%m-%d")
            .to_string();

        let url = format!(
            "{}/time_series?symbol={}&interval=1day&start_date={}&end_date={}&apikey={}",
            self.base_url, td_symbol, start, end, key
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                eprintln!(
                    "TwelveData time_series request failed for {}: {}",
                    ticker, e
                );
                return Ok(None);
            }
        };

        if !response.status().is_success() {
            return Ok(None);
        }

        let body: TwelveDataTimeSeriesResponse = match response.json().await {
            Ok(b) => b,
            Err(_) => return Ok(None),
        };

        for item in body.values {
            if item.datetime == date {
                if let Some(close) = item.close {
                    if close > 0.0 {
                        return Ok(Some(close));
                    }
                }
                break;
            }
        }

        Ok(None)
    }

    async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        self.asset_metadata(query).await
    }

    async fn catalog(&self) -> anyhow::Result<Vec<AssetMetadata>> {
        let Some(key) = &self.api_key else {
            return Ok(Self::popular_commodities());
        };
        eprintln!(
            "[twelvedata-debug] request symbol={} key_length={}",
            "catalog",
            key.len()
        );
        let queries = [
            "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P", "Q",
            "R", "S", "T", "U", "V", "W", "X", "Y", "Z", "0", "1", "2", "3", "4", "5", "6", "7",
            "8", "9",
        ];
        let mut all_items: Vec<TwelveDataSearchItem> = Vec::new();
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();

        let futures = queries.iter().map(|q| {
            let url = format!(
                "{}/symbol_search?symbol={}&outputsize=5000&apikey={}",
                self.base_url, q, key
            );
            async move {
                let response = match self.client.get(&url).send().await {
                    Ok(r) => r,
                    Err(e) => {
                        eprintln!("[catalog] TwelveData query '{}' failed: {}", q, e);
                        return Vec::new();
                    }
                };
                if !response.status().is_success() {
                    eprintln!(
                        "[catalog] TwelveData query '{}' returned status {}",
                        q,
                        response.status()
                    );
                    return Vec::new();
                }
                let body: TwelveDataSearchResponse = match response.json().await {
                    Ok(b) => b,
                    Err(e) => {
                        eprintln!("[catalog] TwelveData query '{}' parse failed: {}", q, e);
                        return Vec::new();
                    }
                };
                eprintln!(
                    "[catalog] TwelveData query '{}' returned {} items",
                    q,
                    body.data.len()
                );
                body.data
            }
        });

        let results = futures_util::future::join_all(futures).await;
        for data in results {
            for item in data {
                let key = item.symbol.to_lowercase();
                if seen.insert(key) {
                    all_items.push(item);
                }
            }
        }

        if all_items.is_empty() {
            eprintln!("[catalog] TwelveData all queries empty, falling back to popular set");
            return Ok(Self::popular_commodities());
        }

        let mut out = Vec::with_capacity(all_items.len());
        for r in all_items {
            let asset_class = match r.r#type.as_str() {
                "ETF" => AssetClass::Etf,
                "Commodity" => AssetClass::Commodity,
                "Index" => AssetClass::Index,
                _ => AssetClass::Stock,
            };
            let canonical_ticker = crate::services::commodity_norm::canonicalize(&r.symbol);
            if canonical_ticker != r.symbol {
                eprintln!(
                    "[commodity] catalog input={} normalized={} provider_symbol={}",
                    r.symbol, canonical_ticker, r.symbol
                );
            }
            out.push(AssetMetadata {
                ticker: canonical_ticker.to_string(),
                name: r.instrument_name.unwrap_or_default(),
                provider: "TwelveData".to_string(),
                provider_id: canonical_ticker.to_string(),
                asset_class,
                exchange: String::new(),
                ath: None,
                atl: None,
                ..Default::default()
            });
        }
        Ok(out)
    }

    async fn fetch_asset_details(
        &self,
        ticker: &str,
        symbol: &str,
    ) -> anyhow::Result<Option<AssetDetails>> {
        eprintln!(
            "[market-provider] provider=TwelveData provider_id={} ticker={}",
            symbol, ticker
        );
        eprintln!(
            "[provider-request] provider=TwelveData symbol={} provider_id={}",
            ticker, symbol
        );
        let Some(key) = &self.api_key else {
            return Ok(None);
        };
        eprintln!(
            "[twelvedata-debug] request symbol={} key_length={}",
            symbol,
            key.len()
        );

        let td_symbol = crate::services::commodity_norm::to_twelvedata(symbol);
        if td_symbol != symbol {
            eprintln!(
                "[commodity] fetch_asset_details input={} provider_symbol={}",
                symbol, td_symbol
            );
        }
        let quote_url = format!(
            "{}/quote?symbol={}&apikey={}",
            self.base_url, td_symbol, key
        );
        let stats_url = format!(
            "{}/stats?symbol={}&apikey={}",
            self.base_url, td_symbol, key
        );

        // /quote is REQUIRED: a successful quote is enough to build details.
        let req_id = self.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
        eprintln!(
            "[TWELVEDATA HTTP] request_id={} symbol={} endpoint=/quote operation=asset_details caller=fetch_asset_details provider_id={} timestamp={}",
            req_id,
            td_symbol,
            symbol,
            chrono::Utc::now().to_rfc3339()
        );
        let quote_response = match self.client.get(&quote_url).send().await {
            Ok(r) if r.status().is_success() => r,
            Ok(r) => {
                let status = r.status().as_u16();
                let body = r.text().await.unwrap_or_default();
                eprintln!(
                    "[twelvedata-details-response] status={} body={}",
                    status, body
                );
                return Ok(None);
            }
            _ => return Ok(None),
        };
        let quote_body = match quote_response.text().await {
            Ok(b) => b,
            Err(_) => return Ok(None),
        };

        eprintln!(
            "[twelvedata-details-response] status=200 body={}",
            quote_body
        );

        let quote: TwelveDataQuoteResponse = match serde_json::from_str(&quote_body) {
            Ok(q) => q,
            Err(e) => {
                eprintln!("[twelvedata-details-response] quote parse failed: {:#}", e);
                return Ok(None);
            }
        };

        // Build the details from the quote immediately. We do NOT fail if /stats
        // is unavailable (the /stats endpoint returns 404 on many plans) — that
        // only means ATH/ATL enrichment is skipped.
        let mut details = match parse_twelvedata_asset_details(ticker, &td_symbol, &quote) {
            Some(d) => d,
            None => return Ok(None),
        };
        details.provider_id = symbol.to_string();

        // For non-commodity tickers, TwelveData's /quote does not return a company
        // name — it only returns price data. Try to enrich the name from the
        // /symbol_search endpoint so users see "Tesla Inc." instead of "TSLA".
        if !crate::services::commodity_norm::is_commodity_symbol(&td_symbol) {
            if let Some(name) = self.lookup_symbol_name(&td_symbol, key).await {
                if !name.is_empty() && name.to_uppercase() != details.name.to_uppercase() {
                    details.name = name;
                }
            }
        }

        // /stats is OPTIONAL: enrich with ATH/ATL when it succeeds, otherwise
        // keep the quote-built details and just log the failure.
        let stats_req_id = self.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
        eprintln!(
            "[TWELVEDATA HTTP] request_id={} symbol={} endpoint=/stats operation=asset_details caller=fetch_asset_details provider_id={} timestamp={}",
            stats_req_id,
            td_symbol,
            symbol,
            chrono::Utc::now().to_rfc3339()
        );
        match self.client.get(&stats_url).send().await {
            Ok(r) if r.status().is_success() => {
                if let Ok(body) = r.text().await {
                    if let Ok(stats) = serde_json::from_str::<TwelveDataStatsResponse>(&body) {
                        details.ath = stats.all_time_high;
                        details.atl = stats.all_time_low;
                    }
                }
            }
            Ok(r) => {
                let status = r.status().as_u16();
                let _ = r.text().await;
                eprintln!(
                    "[twelvedata-stats] symbol={} status={} reason=stats endpoint unavailable continuing_with_quote_only=true",
                    td_symbol, status
                );
            }
            Err(e) => {
                eprintln!(
                    "[twelvedata-stats] symbol={} status=0 reason=network error: {:#} continuing_with_quote_only=true",
                    td_symbol, e
                );
            }
        }

        Ok(Some(details))
    }

    async fn fetch_historical_range(
        &self,
        _ticker: &str,
        symbol: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<(String, f64)>> {
        eprintln!(
            "[history][twelvedata] ticker={:?} symbol={:?} start={:?} end={:?}",
            _ticker, symbol, start, end
        );
        let Some(key) = &self.api_key else {
            return Err(anyhow::anyhow!(
                "TwelveData API key not configured for {}",
                symbol
            ));
        };
        eprintln!(
            "[twelvedata-debug] request symbol={} key_length={}",
            symbol,
            key.len()
        );

        let td_symbol = crate::services::commodity_norm::to_twelvedata(symbol);
        if td_symbol != symbol {
            eprintln!(
                "[commodity] fetch_historical_range input={} provider_symbol={}",
                symbol, td_symbol
            );
        }

        // Provider fetch window: if the requested window has collapsed to a
        // single day (e.g. 1D where weekend normalization maps both ends to the
        // same Friday), TwelveData's /time_series returns "No data is available
        // on the specified dates". Widen the end forward by a few calendar days
        // so a daily series still contains the previous trading session. This
        // only adjusts the outbound provider request — the user-selected
        // timeframe and all normalization upstream are preserved.
        let provider_end = widen_collapsed_window(start, end);

        let url = format!(
            "{}/time_series?symbol={}&interval=1day&start_date={}&end_date={}&apikey={}",
            self.base_url, td_symbol, start, provider_end, key
        );

        eprintln!(
            "[td-final-request]\nsymbol={}\nprovider_start={}\nprovider_end={}\nurl={}/time_series?symbol={}&interval=1day&start_date={}&end_date={}&apikey=<redacted>",
            td_symbol, start, provider_end, self.base_url, td_symbol, start, provider_end
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "TwelveData time_series network error for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        let status = response.status();
        let rate_limit_headers = response
            .headers()
            .iter()
            .filter(|(name, _)| {
                name.as_str().to_lowercase().contains("ratelimit")
                    || name.as_str().to_lowercase().contains("retry")
            })
            .map(|(name, value)| format!("{}={}", name, value.to_str().unwrap_or("<unreadable>")))
            .collect::<Vec<_>>()
            .join("; ");
        eprintln!(
            "[twelvedata-debug] status={} rate_limit_headers={}",
            status, rate_limit_headers
        );

        let raw_body = match response.text().await {
            Ok(b) => b,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "TwelveData time_series body read failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        eprintln!("[td-final-response]\nstatus={}\nbody={}", status, raw_body);

        eprintln!("[twelvedata-debug] body={}", raw_body);

        if !status.is_success() {
            if is_unsupported_symbol_body(&raw_body) {
                eprintln!(
                    "[twelvedata] symbol={} unsupported on current plan (graceful empty, status={})",
                    symbol, status
                );
                return Ok(Vec::new());
            }
            return Err(anyhow::anyhow!(
                "TwelveData time_series returned {} for {}: {}",
                status,
                symbol,
                raw_body
            ));
        }

        if raw_body.is_empty() {
            return Err(anyhow::anyhow!(
                "TwelveData time_series returned empty body for {}",
                symbol
            ));
        }

        if raw_body.trim_start().starts_with('{') && raw_body.contains("\"error\"") {
            if is_unsupported_symbol_body(&raw_body) {
                eprintln!(
                    "[twelvedata] symbol={} unsupported on current plan (graceful empty)",
                    symbol
                );
                return Ok(Vec::new());
            }
            return Err(anyhow::anyhow!(
                "TwelveData rejected historical request: {}",
                raw_body
            ));
        }

        let body: TwelveDataTimeSeriesResponse = match serde_json::from_str(&raw_body) {
            Ok(b) => b,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "TwelveData time_series JSON parse failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        if body.values.is_empty() {
            return Err(anyhow::anyhow!(
                "TwelveData time_series empty for {} ({} to {})",
                symbol,
                start,
                end
            ));
        }

        let mut result = Vec::new();
        for item in body.values {
            if let Some(close) = item.close {
                if close > 0.0 {
                    result.push((item.datetime, close));
                }
            }
        }

        result.sort_by(|a, b| a.0.cmp(&b.0));
        eprintln!(
            "[history][twelvedata] resolved {} points for {}",
            result.len(),
            symbol
        );
        Ok(result)
    }

    async fn fetch_historical_ohlc(
        &self,
        _ticker: &str,
        symbol: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<HistoricalCandle>> {
        let Some(key) = &self.api_key else {
            return Err(anyhow::anyhow!(
                "TwelveData API key not configured for {}",
                symbol
            ));
        };

        let td_symbol = crate::services::commodity_norm::to_twelvedata(symbol);
        let provider_end = widen_collapsed_window(start, end);

        let url = format!(
            "{}/time_series?symbol={}&interval=1day&start_date={}&end_date={}&apikey={}",
            self.base_url, td_symbol, start, provider_end, key
        );

        eprintln!(
            "[td-ohlc-request] symbol={} start={} end={} url={}/time_series?symbol={}&interval=1day&start_date={}&end_date={}&apikey=<redacted>",
            td_symbol, start, provider_end, self.base_url, td_symbol, start, provider_end
        );

        let req_id = self.request_counter.fetch_add(1, Ordering::SeqCst) + 1;
        eprintln!(
            "[TWELVEDATA HTTP] request_id={} symbol={} endpoint=/time_series operation=fetch_historical_ohlc caller=fetch_historical_ohlc provider_id={} start={} end={} timestamp={}",
            req_id,
            td_symbol,
            symbol,
            start,
            provider_end,
            chrono::Utc::now().to_rfc3339()
        );
        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "TwelveData time_series network error for {}: {}",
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
                    "TwelveData time_series body read failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        eprintln!(
            "[td-ohlc-response] symbol={} status={} body={}",
            symbol, status, raw_body
        );

        if !status.is_success() {
            if is_unsupported_symbol_body(&raw_body) {
                eprintln!(
                    "[twelvedata] symbol={} unsupported on current plan (graceful empty, status={})",
                    symbol, status
                );
                return Ok(Vec::new());
            }
            return Err(anyhow::anyhow!(
                "TwelveData time_series returned {} for {}: {}",
                status,
                symbol,
                raw_body
            ));
        }

        if raw_body.is_empty() {
            return Ok(Vec::new());
        }

        if raw_body.trim_start().starts_with('{') && raw_body.contains("\"error\"") {
            if is_unsupported_symbol_body(&raw_body) {
                eprintln!(
                    "[twelvedata] symbol={} unsupported on current plan (graceful empty)",
                    symbol
                );
                return Ok(Vec::new());
            }
            return Err(anyhow::anyhow!(
                "TwelveData rejected historical request: {}",
                raw_body
            ));
        }

        let body: TwelveDataTimeSeriesResponse = match serde_json::from_str(&raw_body) {
            Ok(b) => b,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "TwelveData time_series JSON parse failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        let mut result = Vec::new();
        for item in body.values {
            let close = item.close.unwrap_or(0.0);
            let high = item.high.unwrap_or(close);
            let low = item.low.unwrap_or(close);
            if close > 0.0 {
                result.push(HistoricalCandle {
                    date: item.datetime,
                    close,
                    high,
                    low,
                    volume: item.volume,
                });
            }
        }

        result.sort_by(|a, b| a.date.cmp(&b.date));
        eprintln!(
            "[history][twelvedata-ohlc] resolved {} candles for {}",
            result.len(),
            symbol
        );
        if let (Some(first), Some(last)) = (result.first(), result.last()) {
            eprintln!("first={} last={}", first.date, last.date);
        }
        Ok(result)
    }
}

/// Build an [`AssetDetails`] from a Twelve Data quote response.
///
/// Pure (no I/O) so it can be unit-tested against sample bodies.
/// Returns `None` only when the quote carries no usable price/change data.
/// The asset name is derived from the Twelve Data symbol for known commodities
/// (e.g. `XAU/USD` -> "Gold"); for all other tickers the symbol itself is used
/// and the canonical provider name is resolved later by the normalization layer.
/// ATH/ATL are left `None` here; they are enriched later from the optional `/stats` call.
fn parse_twelvedata_asset_details(
    ticker: &str,
    td_symbol: &str,
    quote: &TwelveDataQuoteResponse,
) -> Option<AssetDetails> {
    if quote.close.is_none() && quote.change.is_none() && quote.day_change_percent().is_none() {
        return None;
    }

    let previous_close = quote.previous_close;
    let change = quote.change;
    let change_percent = quote
        .day_change_percent()
        .or_else(|| {
            previous_close
                .filter(|pc| *pc != 0.0)
                .map(|pc| (change.unwrap_or(0.0) / pc) * 100.0)
        })
        .or(quote.percent_change);

    let asset_type = if crate::services::commodity_norm::is_commodity_symbol(td_symbol) {
        crate::services::asset_type_norm::AssetType::Commodity
            .as_str()
            .to_string()
    } else {
        crate::services::asset_type_norm::normalize_asset_type(ticker, "")
            .as_str()
            .to_string()
    };

     Some(AssetDetails {
        ticker: ticker.to_string(),
        name: commodity_display_name(td_symbol),
        asset_type,
        provider: "TwelveData".to_string(),
        provider_id: td_symbol.to_string(),
        current_price: quote.close,
        day_change: change,
        day_change_percent: change_percent,
        market_cap: None,
        market_cap_currency: None,
        volume: quote.volume,
        previous_close: previous_close,
        exchange: None,
        ath: None,
        atl: None,
        pe_ratio: None,
        eps: None,
        dividend_yield: None,
        shares_outstanding: None,
        beta: None,
        forward_pe: None,
        ev_revenue: None,
        ev_ebitda: None,
        gross_margin: None,
        operating_margin: None,
        net_profit_margin: None,
        revenue_growth_yoy: None,
        eps_growth_yoy: None,
        current_ratio: None,
        debt_equity_ratio: None,
        performance_1w: None,
        performance_1m: None,
        performance_3m: None,
        performance_6m: None,
        performance_ytd: None,
        performance_1y: None,
        week_52_high: None,
        week_52_low: None,
        ipo_date: None,
        sector: None,
        industry: None,
        country: None,
        currency: if quote.currency.is_empty() {
            crate::services::commodity_norm::currency_for_twelvedata_symbol(td_symbol)
        } else {
            crate::services::exchange_norm::normalize_currency("", Some(&quote.currency))
        },
        unit: crate::models::money_value::MoneyUnit::Standard,
        volume_currency: None,
        fdv: None,
        circulating_supply: None,
        market_cap_rank: None,
        total_supply: None,
        max_supply: None,
        genesis_date: None,
        categories: Vec::new(),
        hashing_algorithm: None,
        logo_url: None,
    })
}

/// Human-friendly display name for a Twelve Data commodity symbol.
///
/// `XAU/USD` -> "Gold", `XAG/USD` -> "Silver", `WTI/USD` -> "WTI Crude Oil",
/// etc. Falls back to the raw symbol when unknown.
fn commodity_display_name(td_symbol: &str) -> String {
    match td_symbol.to_uppercase().as_str() {
        "XAU/USD" => "Gold",
        "XAG/USD" => "Silver",
        "WTI/USD" => "WTI Crude Oil",
        "BRENT/USD" => "Brent Crude Oil",
        "NATGAS/USD" => "Natural Gas",
        "COPPER/USD" => "Copper",
        other => other,
    }
    .to_string()
}

/// If the provider request window has collapsed to a single day (start == end
/// after weekend normalization), push the end forward by a few calendar days so
/// a daily time series still contains the previous trading session. Returns the
/// adjusted end date (YYYY-MM-DD); unchanged when the window is already wide.
fn widen_collapsed_window(start: &str, end: &str) -> String {
    let Ok(start_date) = chrono::NaiveDate::parse_from_str(start, "%Y-%m-%d") else {
        return end.to_string();
    };
    let Ok(end_date) = chrono::NaiveDate::parse_from_str(end, "%Y-%m-%d") else {
        return end.to_string();
    };
    if end_date > start_date {
        return end.to_string();
    }
    // Collapsed window: extend end by 3 calendar days so the daily series
    // includes the last session (Fri -> Mon/Tue).
    (end_date + chrono::Duration::days(3))
        .format("%Y-%m-%d")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MarketConfig;
    use crate::models::CurrencyCode;
    use crate::providers::provider::HistoricalCandle;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_config() -> MarketConfig {
        MarketConfig {
            finnhub_api_key: "test".to_string(),
                        twelve_data_api_key: "test-key".to_string(),
            massive_api_key: "test-massive".to_string(),
            coingecko_api_key: None,
            coincap_api_key: None,
            eodhd_api_key: None,
            logo_dev_api_key: None,
            database_url: "sqlite::memory:".to_string(),
        }
    }

    #[tokio::test]
    async fn twelvedata_invalid_response_returns_error() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/time_series"))
            .respond_with(
                ResponseTemplate::new(200).set_body_string("{\"error\": \"rate limit exceeded\"}"),
            )
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let result = provider
            .fetch_historical_range("TSLA", "TSLA", "2026-07-10", "2026-07-19")
            .await;

        assert!(
            result.is_err(),
            "invalid response should return Err, not panic"
        );
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("rejected historical request"),
            "error should mention rejected historical request: {}",
            err_msg
        );
    }

    #[tokio::test]
    async fn twelvedata_empty_body_returns_error() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/time_series"))
            .respond_with(ResponseTemplate::new(200).set_body_string(""))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let result = provider
            .fetch_historical_range("TSLA", "TSLA", "2026-07-10", "2026-07-19")
            .await;

        assert!(result.is_err(), "empty body should return Err, not panic");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("empty body"),
            "error should mention empty body: {}",
            err_msg
        );
    }

    /// Regression test for the string-typed OHLC bug.
    ///
    /// Twelve Data returns numeric fields as JSON *strings*
    /// (e.g. `{"close":"391.059998"}`). The previous `Option<f64>` schema
    /// failed with `invalid type: string "391.059998", expected f64`. This
    /// test feeds the EXACT TSLA time_series shape (string `close`, mixed
    /// numeric/string/empty volume) and asserts the points are parsed into
    /// real `f64` values.
    #[tokio::test]
    async fn twelvedata_historical_parses_string_close_like_tsla() {
        let mock_server = MockServer::start().await;

        // Exact TSLA-shaped response: string close, string + empty volume.
        let body = r#"{
            "meta": { "symbol": "TSLA" },
            "values": [
                { "datetime": "2026-07-18", "open": "395.10", "high": "396.20", "low": "390.00", "close": "391.059998", "volume": "102400000" },
                { "datetime": "2026-07-17", "open": "392.00", "high": "394.50", "low": "389.10", "close": "393.120010", "volume": "" },
                { "datetime": "2026-07-16", "open": "388.00", "high": "391.00", "low": "387.00", "close": "390.500000", "volume": null }
            ],
            "status": "ok"
        }"#;

        Mock::given(method("GET"))
            .and(path("/time_series"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let result = provider
            .fetch_historical_range("TSLA", "TSLA", "2026-07-10", "2026-07-19")
            .await;

        let points = result.expect("string-typed TSLA response must parse without error");
        assert_eq!(points.len(), 3, "all three daily closes should be parsed");
        // Confirm the string close was converted to a real f64, not dropped.
        let closes: Vec<f64> = points.iter().map(|(_, c)| *c).collect();
        assert!(
            closes.contains(&391.059998),
            "string close 391.059998 must parse to f64"
        );
        assert!(
            closes.contains(&393.12001),
            "second string close must parse to f64"
        );
        assert!(
            closes.contains(&390.5),
            "third string close must parse to f64"
        );
    }

    /// Regression test #7: the Twelve Data commodity details parser must accept
    /// an XAU/USD quote response and produce AssetDetails with price, name,
    /// change and change_pct. Twelve Data returns numeric fields as strings.
    /// ATH/ATL are `None` here (enriched separately from the optional /stats).
    #[test]
    fn twelvedata_commodity_details_parser_accepts_xau_usd() {
        let quote_body = r#"{
            "symbol": "XAU/USD",
            "name": "Gold Spot / U.S. Dollar",
            "close": "2412.30",
            "change": "8.45",
            "percent_change": "0.3516",
            "previous_close": "2403.85",
            "volume": ""
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();

        let details = parse_twelvedata_asset_details("XAU", "XAU/USD", &quote)
            .expect("XAU/USD quote must yield AssetDetails");

        assert_eq!(
            details.name, "Gold",
            "XAU/USD must map to display name Gold"
        );
        assert_eq!(
            details.asset_type, "Commodity",
            "XAU/USD must classify as Commodity"
        );
        assert_eq!(details.provider, "TwelveData");
        assert_eq!(details.provider_id, "XAU/USD");
        assert_eq!(details.current_price, Some(2412.30), "price must parse");
        assert_eq!(details.day_change, Some(8.45), "change must parse");
        assert_eq!(
            details.day_change_percent,
            Some(0.3516),
            "change_pct must parse from percent_change"
        );
        assert_eq!(details.ath, None, "ATH is enriched from optional /stats");
        assert_eq!(details.atl, None, "ATL is enriched from optional /stats");
    }

    /// When TwelveData omits the `currency` field for a commodity FX pair (e.g.
    /// `XAU/USD`), the currency must be inferred as `USD` from the `/USD` suffix.
    #[test]
    fn twelvedata_commodity_currency_inferred_from_pair_notation() {
        let quote_body = r#"{
            "symbol": "XAU/USD",
            "name": "Gold Spot / U.S. Dollar",
            "close": "2412.30",
            "change": "8.45",
            "percent_change": "0.3516",
            "previous_close": "2403.85",
            "volume": ""
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("XAU", "XAU/USD", &quote)
            .expect("XAU/USD quote must yield AssetDetails");

        assert_eq!(
            details.currency,
            Some(CurrencyCode::USD),
            "commodity /USD pair must infer USD currency when field is absent"
        );
    }

    /// When TwelveData omits the `currency` field for a non-commodity symbol
    /// (e.g. a stock like TSLA), the currency must remain `None` — inference
    /// only applies to known commodity FX pairs.
    #[test]
    fn twelvedata_non_commodity_missing_currency_stays_none() {
        let quote_body = r#"{
            "symbol": "TSLA",
            "close": "250.00",
            "change": "5.00",
            "percent_change": "2.05",
            "previous_close": "245.00",
            "volume": "50000000"
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("TSLA", "TSLA", &quote)
            .expect("TSLA quote without currency must still yield AssetDetails");

        assert_eq!(
            details.currency, None,
            "non-commodity symbol without currency must yield None"
        );
    }

    /// The parser must reject a Twelve Data error body (no usable fields).
    #[test]
    fn twelvedata_commodity_details_parser_rejects_error_body() {
        let quote_body = r#"{ "status": "error", "code": 404, "message": "symbol not found" }"#;
        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        assert!(
            parse_twelvedata_asset_details("XAU", "XAU/USD", &quote).is_none(),
            "error body with no price/change must yield no details"
        );
    }

    /// TwelveData's /quote response includes a `currency` field describing the
    /// instrument's denomination currency. When present, it must be preserved
    /// on AssetDetails.currency.
    #[test]
    fn twelvedata_quote_currency_eur_preserved_in_details() {
        let quote_body = r#"{
            "symbol": "ASML",
            "currency": "EUR",
            "close": "1698.30",
            "change": "10.94",
            "percent_change": "0.6485",
            "previous_close": "1687.36",
            "volume": "4500000"
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("ASML", "ASML", &quote)
            .expect("ASML quote with currency must yield AssetDetails");

        assert_eq!(
            details.currency,
            Some(CurrencyCode::EUR),
            "TwelveData explicit EUR currency must be preserved"
        );
        assert_eq!(details.current_price, Some(1698.30));
        assert_eq!(details.day_change, Some(10.94));
        assert_eq!(details.day_change_percent, Some(0.6485));
    }

    /// TwelveData may return a currency for any instrument.
    #[test]
    fn twelvedata_quote_currency_nok_preserved_in_details() {
        let quote_body = r#"{
            "symbol": "EQNR",
            "currency": "NOK",
            "close": "366.40",
            "change": "-4.40",
            "percent_change": "-1.19",
            "previous_close": "370.80",
            "volume": "12000000"
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("EQNR", "EQNR", &quote)
            .expect("EQNR quote with currency must yield AssetDetails");

        assert_eq!(
            details.currency,
            Some(CurrencyCode::NOK),
            "TwelveData explicit NOK currency must be preserved"
        );
    }

    /// When TwelveData does not return a currency field, the existing fallback
    /// behavior (currency = None) must remain intact.
    #[test]
    fn twelvedata_quote_missing_currency_yields_none() {
        let quote_body = r#"{
            "symbol": "TSLA",
            "close": "250.00",
            "change": "5.00",
            "percent_change": "2.05",
            "previous_close": "245.00",
            "volume": "50000000"
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("TSLA", "TSLA", &quote)
            .expect("TSLA quote without currency must still yield AssetDetails");

        assert_eq!(
            details.currency, None,
            "missing currency must yield None (existing fallback behavior)"
        );
    }

    /// Regression: a successful /quote must yield AssetDetails even when /stats
    /// returns 404 (the /stats endpoint is unavailable on many plans). The
    /// quote-only details keep price/change/change_pct; ATH/ATL stay None.
    #[tokio::test]
    async fn details_succeed_with_quote_when_stats_404() {
        let mock_server = MockServer::start().await;

        let quote_body = r#"{
            "symbol": "XAU/USD",
            "name": "Gold Spot / U.S. Dollar",
            "close": "2412.30",
            "change": "8.45",
            "percent_change": "0.3516",
            "previous_close": "2403.85",
            "volume": "12345"
        }"#;

        Mock::given(method("GET"))
            .and(path("/quote"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        // /stats returns the live "404 page not found" HTML body.
        Mock::given(method("GET"))
            .and(path("/stats"))
            .respond_with(ResponseTemplate::new(404).set_body_string("404 page not found"))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let details = provider
            .fetch_asset_details("XAU", "XAU/USD")
            .await
            .expect("quote-only details must not be discarded by a /stats 404")
            .expect("XAU/USD with a valid quote must produce details");

        assert_eq!(details.ticker, "XAU");
        assert_eq!(details.provider, "TwelveData");
        assert_eq!(details.current_price, Some(2412.30));
        assert_eq!(details.day_change, Some(8.45));
        assert_eq!(details.day_change_percent, Some(0.3516));
        assert_eq!(details.ath, None, "ATH stays None when /stats unavailable");
        assert_eq!(details.atl, None, "ATL stays None when /stats unavailable");
    }

    /// Regression: widen_collapsed_window must extend a single-day window
    /// by 3 calendar days so TwelveData's /time_series returns the previous
    /// trading session.
    #[test]
    fn widen_collapsed_window_extends_equal_dates() {
        assert_eq!(
            super::widen_collapsed_window("2026-07-17", "2026-07-17"),
            "2026-07-20"
        );
    }

    /// Regression: widen_collapsed_window must preserve windows that are
    /// already wide enough (end > start). It does NOT re-normalize dates.
    #[test]
    fn widen_collapsed_window_preserves_wide_windows() {
        assert_eq!(
            super::widen_collapsed_window("2026-07-17", "2026-07-20"),
            "2026-07-20"
        );
        assert_eq!(
            super::widen_collapsed_window("2026-07-15", "2026-07-19"),
            "2026-07-19"
        );
    }

    /// Regression: a 1D request where start==end after normalization must
    /// be widened so TwelveData returns data (instead of "No data is
    /// available on the specified dates").
    #[tokio::test]
    async fn twelvedata_widens_collapsed_1d_window() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/time_series"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{
                "meta": { "symbol": "MSFT" },
                "values": [
                    { "datetime": "2026-07-17", "open": "1", "high": "1", "low": "1", "close": "100.0", "volume": "1000" }
                ],
                "status": "ok"
            }"#))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let result = provider
            .fetch_historical_range("MSFT", "MSFT", "2026-07-17", "2026-07-17")
            .await;

        assert!(
            result.is_ok(),
            "widened 1D window must succeed: {:?}",
            result.err()
        );
        let points = result.unwrap();
        assert_eq!(
            points.len(),
            1,
            "widened window must return the Friday candle"
        );
    }

    /// Regression: a non-collapsed window must NOT be widened.
    #[tokio::test]
    async fn twelvedata_does_not_widen_non_collapsed_window() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/time_series"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{
                "meta": { "symbol": "MSFT" },
                "values": [
                    { "datetime": "2026-07-17", "open": "1", "high": "1", "low": "1", "close": "100.0", "volume": "1000" }
                ],
                "status": "ok"
            }"#))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let result = provider
            .fetch_historical_range("MSFT", "MSFT", "2026-07-17", "2026-07-19")
            .await;

        assert!(
            result.is_ok(),
            "non-collapsed window must succeed: {:?}",
            result.err()
        );
    }

    /// Regression: fetch_historical_ohlc must parse high/low from the
    /// /time_series response so ATH/ATL can be computed client-side.
    #[tokio::test]
    async fn twelvedata_ohlc_parses_high_low() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/time_series"))
            .respond_with(ResponseTemplate::new(200).set_body_string(r#"{
                "meta": { "symbol": "AAPL" },
                "values": [
                    { "datetime": "2026-07-15", "open": "100", "high": "110", "low": "95", "close": "105", "volume": "1000" },
                    { "datetime": "2026-07-16", "open": "105", "high": "115", "low": "102", "close": "108", "volume": "1200" },
                    { "datetime": "2026-07-17", "open": "108", "high": "112", "low": "107", "close": "110", "volume": "900" }
                ],
                "status": "ok"
            }"#))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let candles = provider
            .fetch_historical_ohlc("AAPL", "AAPL", "2026-07-15", "2026-07-17")
            .await
            .expect("ohlc fetch must succeed");

        assert_eq!(candles.len(), 3);
        assert_eq!(candles[0].high, 110.0);
        assert_eq!(candles[0].low, 95.0);
        assert_eq!(candles[1].high, 115.0);
        assert_eq!(candles[2].low, 107.0);

        let ath = candles
            .iter()
            .map(|c| c.high)
            .max_by(|a, b| a.partial_cmp(b).unwrap());
        let atl = candles
            .iter()
            .map(|c| c.low)
            .min_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(ath, Some(115.0));
        assert_eq!(atl, Some(95.0));
    }

    /// Regression: when /time_series returns missing high/low, they must
    /// fall back to close rather than producing NaN.
    #[tokio::test]
    async fn twelvedata_ohlc_falls_back_to_close() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/time_series"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{
                "meta": { "symbol": "AAPL" },
                "values": [
                    { "datetime": "2026-07-15", "close": "100" }
                ],
                "status": "ok"
            }"#,
            ))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let candles = provider
            .fetch_historical_ohlc("AAPL", "AAPL", "2026-07-15", "2026-07-15")
            .await
            .expect("ohlc fetch must succeed");

        assert_eq!(candles.len(), 1);
        assert_eq!(candles[0].high, 100.0);
        assert_eq!(candles[0].low, 100.0);
        assert_eq!(candles[0].close, 100.0);
    }

    /// Regression: TSLA must NOT be classified as Commodity.
    /// Previously `parse_twelvedata_asset_details` hardcoded `asset_type: "commodity"`
    /// for all tickers. This test ensures a stock ticker like TSLA is classified as Stock.
    #[test]
    fn twelvedata_tsla_not_commodity() {
        let quote_body = r#"{
            "symbol": "TSLA",
            "close": "250.50",
            "change": "5.20",
            "percent_change": "2.12",
            "previous_close": "245.30",
            "volume": "50000000"
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("TSLA", "TSLA", &quote)
            .expect("TSLA quote must yield AssetDetails");

        assert_eq!(
            details.asset_type, "Stock",
            "TSLA must be Stock, not Commodity"
        );
        assert_eq!(details.ticker, "TSLA");
        assert_eq!(details.provider, "TwelveData");
        assert_eq!(details.current_price, Some(250.50));
    }

    /// Regression: NVDA must NOT be classified as Commodity.
    #[test]
    fn twelvedata_nvda_not_commodity() {
        let quote_body = r#"{
            "symbol": "NVDA",
            "close": "880.10",
            "change": "-3.40",
            "percent_change": "-0.38",
            "previous_close": "883.50",
            "volume": "45000000"
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("NVDA", "NVDA", &quote)
            .expect("NVDA quote must yield AssetDetails");

        assert_eq!(
            details.asset_type, "Stock",
            "NVDA must be Stock, not Commodity"
        );
    }

    /// Regression: VOO must be classified as ETF (known ETF ticker).
    #[test]
    fn twelvedata_voo_classified_as_etf() {
        let quote_body = r#"{
            "symbol": "VOO",
            "close": "490.25",
            "change": "1.10",
            "percent_change": "0.225",
            "previous_close": "489.15",
            "volume": "3000000"
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("VOO", "VOO", &quote)
            .expect("VOO quote must yield AssetDetails");

        assert_eq!(details.asset_type, "ETF", "VOO must be ETF");
    }

    /// Regression: actual commodities must still classify correctly after
    /// removing the hardcoded "commodity" classification.
    #[test]
    fn twelvedata_genuine_commodity_still_commodity() {
        let quote_body = r#"{
            "symbol": "XAU/USD",
            "close": "2412.30",
            "change": "8.45",
            "percent_change": "0.3516",
            "previous_close": "2403.85",
            "volume": ""
        }"#;

        let quote: TwelveDataQuoteResponse = serde_json::from_str(quote_body).unwrap();
        let details = parse_twelvedata_asset_details("XAU", "XAU/USD", &quote)
            .expect("XAU/USD quote must yield AssetDetails");

        assert_eq!(
            details.asset_type, "Commodity",
            "XAU/USD must remain Commodity"
        );
        assert_eq!(
            details.name, "Gold",
            "XAU/USD must map to Gold display name"
        );
    }

    /// Regression: the `asset_metadata` search results must preserve exchange
    /// information from the TwelveData /symbol_search response.
    #[tokio::test]
    async fn twelvedata_symbol_search_preserves_exchange() {
        let mock_server = MockServer::start().await;

        let search_body = r#"{
            "data": [
                {
                    "symbol": "TSLA",
                    "instrument_name": "Tesla Inc.",
                    "type": "Stock",
                    "exchange": "XNAS"
                },
                {
                    "symbol": "NVDA",
                    "instrument_name": "NVIDIA Corporation",
                    "type": "Stock",
                    "exchange": "XNAS"
                }
            ]
        }"#;

        Mock::given(method("GET"))
            .and(path("/symbol_search"))
            .respond_with(ResponseTemplate::new(200).set_body_string(search_body))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let results = provider
            .asset_metadata("TSLA")
            .await
            .expect("asset_metadata must succeed");
        assert_eq!(results.len(), 2);

        let tsla = results
            .iter()
            .find(|r| r.ticker == "TSLA")
            .expect("TSLA must be in results");
        assert_eq!(
            tsla.exchange, "XNAS",
            "TSLA exchange must be preserved from symbol_search"
        );
        assert_eq!(tsla.name, "Tesla Inc.");
        assert_eq!(tsla.asset_class, AssetClass::Stock);

        let nvda = results
            .iter()
            .find(|r| r.ticker == "NVDA")
            .expect("NVDA must be in results");
        assert_eq!(
            nvda.exchange, "XNAS",
            "NVDA exchange must be preserved from symbol_search"
        );
        assert_eq!(nvda.name, "NVIDIA Corporation");
    }

    /// TwelveData /quote includes a `currency` field. Verify it flows through
    /// to MarketQuote.currency.
    #[tokio::test]
    async fn twelvedata_quote_currency_propagates_to_market_quote() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/quote"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{
                    "symbol": "ASML",
                    "currency": "EUR",
                    "close": "1698.30",
                    "change": "10.94",
                    "percent_change": "0.6485",
                    "previous_close": "1687.36",
                    "volume": "4500000"
                }"#,
            ))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let quotes = provider
            .fetch_quotes(&["ASML".to_string()])
            .await
            .expect("fetch_quotes must succeed");

        assert_eq!(quotes.len(), 1, "must return one quote for ASML");
        assert_eq!(
            quotes[0].currency,
            Some(CurrencyCode::EUR),
            "TwelveData explicit EUR must propagate to MarketQuote.currency"
        );
        assert_eq!(quotes[0].current_price, 1698.30);
    }

    /// When TwelveData /quote omits currency, MarketQuote.currency must be None
    /// (existing fallback behavior).
    #[tokio::test]
    async fn twelvedata_quote_missing_currency_yields_none_in_market_quote() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/quote"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{
                    "symbol": "TSLA",
                    "close": "250.00",
                    "change": "5.00",
                    "percent_change": "2.05",
                    "previous_close": "245.00",
                    "volume": "50000000"
                }"#,
            ))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let quotes = provider
            .fetch_quotes(&["TSLA".to_string()])
            .await
            .expect("fetch_quotes must succeed");

        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].currency, None, "missing currency must yield None");
    }

    /// TwelveData /quote returns `volume` as share count (base units), NOT
    /// monetary volume. `volume_currency` must be None so consumers do not
    /// format share counts as currency.
    #[tokio::test]
    async fn twelvedata_volume_is_share_count_not_monetary() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/quote"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{
                    "symbol": "ASML",
                    "currency": "EUR",
                    "close": "1698.30",
                    "change": "10.94",
                    "percent_change": "0.6485",
                    "previous_close": "1687.36",
                    "volume": "4500000"
                }"#,
            ))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let quotes = provider
            .fetch_quotes(&["ASML".to_string()])
            .await
            .expect("fetch_quotes must succeed");

        assert_eq!(quotes.len(), 1, "must return one quote for ASML");
        assert_eq!(
            quotes[0].volume_currency, None,
            "TwelveData volume must not be tagged as monetary"
        );
    }

    /// TwelveData receives API-level symbols like XAU/USD, but the application
    /// identity must use the canonical symbol XAU. Verify canonicalization
    /// of provider_id so cache keys stay consistent.
    #[tokio::test]
    async fn twelvedata_commodity_provider_id_is_canonicalized() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/quote"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{
                    "symbol": "XAU/USD",
                    "currency": "USD",
                    "close": "2000.00",
                    "change": "10.00",
                    "percent_change": "0.5",
                    "previous_close": "1990.00",
                    "volume": "1000"
                }"#,
            ))
            .mount(&mock_server)
            .await;

        let provider = TwelveDataProvider {
            client: Client::new(),
            api_key: Some("test-key".to_string()),
            base_url: mock_server.uri(),
            request_counter: Arc::new(AtomicU64::new(0)),
        };

        let quotes = provider
            .fetch_quotes(&["XAU".to_string()])
            .await
            .expect("fetch_quotes must succeed for XAU");

        assert_eq!(quotes.len(), 1, "must return one quote for XAU");
        assert_eq!(
            quotes[0].provider_id, "XAU",
            "provider_id must be canonical (XAU), not TwelveData format (XAU/USD)"
        );
        assert_eq!(quotes[0].ticker, "XAU");
    }
}
