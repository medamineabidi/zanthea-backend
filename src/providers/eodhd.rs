use crate::config::MarketConfig;
use crate::models::{
    AssetMetadata, MarketQuote, asset_details::AssetDetails,
    currency::CurrencyCode,
};
use crate::providers::{MarketDataProvider, provider::HistoricalCandle};
use crate::services::eodhd_exchange;
use anyhow::Context;
use async_trait::async_trait;
use chrono::Utc;
use reqwest::Client;
use serde::Deserialize;
use std::any::Any;

/// EODHD (EOD Historical Data) provider.
///
/// API docs: https://eodhd.com/api/
///
/// Endpoint summary:
/// - Real-time quotes: `GET /api/real-time/{symbol}` — requires exchange-qualified symbol
/// - Historical EOD:    `GET /api/eod/{symbol}`      — daily OHLCV
/// - Fundamentals:      `GET /api/fundamentals/{symbol}` — **free tier returns 403**
///
/// Free tier: 20 calls/day. Real-time quotes and EOD history work for all
/// exchange-qualified symbols (e.g. `SHEL.LSE`, `EQNR.OL`, `ASML.AS`, `AAPL.US`).
/// Fundamentals require a paid plan.
#[derive(Clone)]
pub struct EodhdProvider {
    client: Client,
    api_key: Option<String>,
    base_url: String,
}

impl EodhdProvider {
    pub fn new(config: &MarketConfig) -> Self {
        Self {
            client: Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(15))
                .build()
                .expect("Failed to build EODHD HTTP client"),
            api_key: config.eodhd_api_key.clone(),
            base_url: "https://eodhd.com/api".to_string(),
        }
    }

    /// Returns true when the EODHD API key is present and non-empty.
    pub fn is_configured(&self) -> bool {
        self.api_key
            .as_ref()
            .map(|k| !k.trim().is_empty())
            .unwrap_or(false)
    }

    /// Extract the exchange code suffix from an EODHD `CODE.EXCHANGE` symbol.
    /// Returns the code as-is (e.g. "LSE", "OL", "AS", "US").
    fn exchange_code_from_symbol(symbol: &str) -> Option<&str> {
        let idx = symbol.rfind('.')?;
        Some(&symbol[idx + 1..])
    }

    /// Resolve currency + money unit for an exchange-qualified EODHD symbol.
    fn currency_and_unit_for_symbol(symbol: &str) -> (Option<CurrencyCode>, crate::models::money_value::MoneyUnit) {
        match Self::exchange_code_from_symbol(symbol) {
            Some(code) => {
                let currency = eodhd_exchange::currency_for_eodhd_exchange(code);
                let unit = eodhd_exchange::money_unit_for_eodhd_exchange(code);
                (currency, unit)
            }
            None => (None, crate::models::money_value::MoneyUnit::Standard),
        }
    }

    async fn fetch_real_time(&self, symbol: &str) -> anyhow::Result<Option<EodhdQuoteResponse>> {
        if !self.is_configured() {
            eprintln!(
                "[market-provider] provider=EODHD symbol={} skipped: no API key configured",
                symbol
            );
            return Ok(None);
        }

        let api_key = self.api_key.as_deref().unwrap_or("");
        let url = format!(
            "{}/real-time/{}?api_key={}&fmt=json",
            self.base_url, symbol, api_key
        );
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("EODHD real-time request failed for {}", symbol))?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(anyhow::anyhow!(
                "EODHD real-time returned {} for {}: {}",
                status,
                symbol,
                body
            ));
        }

        match response.json::<EodhdQuoteResponse>().await {
            Ok(q) => Ok(Some(q)),
            Err(_) => Ok(None),
        }
    }

    async fn fetch_eod_history(
        &self,
        symbol: &str,
        start: &str,
        end: &str,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<EodhdEodRow>> {
        if !self.is_configured() {
            eprintln!(
                "[market-provider] provider=EODHD symbol={} skipped: no API key configured",
                symbol
            );
            return Ok(Vec::new());
        }

        let api_key = self.api_key.as_deref().unwrap_or("");
        let mut url = format!(
            "{}/eod/{}?api_key={}&from={}&to={}&fmt=json",
            self.base_url, symbol, api_key, start, end
        );
        if let Some(n) = limit {
            url.push_str(&format!("&limit={}", n));
        }

        let response = self
            .client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("EODHD EOD request failed for {}", symbol))?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(anyhow::anyhow!(
                "EODHD EOD returned {} for {}: {}",
                status,
                symbol,
                body
            ));
        }

        match response.json::<Vec<EodhdEodRow>>().await {
            Ok(rows) => Ok(rows),
            Err(_) => Ok(Vec::new()),
        }
    }
}

/// Real-time quote response from EODHD `/api/real-time/CODE.EXCHANGE`.
#[derive(Debug, Clone, Deserialize)]
struct EodhdQuoteResponse {
    #[serde(rename = "code")]
    symbol: String,
    #[serde(rename = "exchange")]
    exchange: Option<String>,
    #[serde(rename = "name")]
    name: Option<String>,
    #[serde(rename = "open")]
    open: Option<f64>,
    #[serde(rename = "high")]
    high: Option<f64>,
    #[serde(rename = "low")]
    low: Option<f64>,
    #[serde(rename = "close")]
    close: Option<f64>,
    #[serde(rename = "previousClose")]
    previous_close: Option<f64>,
    #[serde(rename = "change")]
    change: Option<f64>,
    #[serde(rename = "change_p")]
    change_percent: Option<f64>,
    #[serde(rename = "volume")]
    volume: Option<f64>,
    #[serde(rename = "timestamp")]
    timestamp: Option<i64>,
    #[serde(rename = "currency")]
    currency: Option<String>,
    #[serde(rename = "adjustedClose")]
    adjusted_close: Option<f64>,
    #[serde(rename = "marketCapitalization")]
    market_cap: Option<f64>,
    #[serde(rename = "type")]
    r#type: Option<String>,
    #[serde(rename = "sector")]
    sector: Option<String>,
    #[serde(rename = "industry")]
    industry: Option<String>,
    #[serde(default, rename = "52WeekHigh")]
    week_52_high: Option<f64>,
    #[serde(default, rename = "52WeekLow")]
    week_52_low: Option<f64>,
    #[serde(default, rename = "peRatio")]
    pe_ratio: Option<f64>,
    #[serde(default, rename = "beta")]
    beta: Option<f64>,
}

/// A single EOD row from `/api/eod/CODE.EXCHANGE`.
#[derive(Debug, Clone, Deserialize)]
struct EodhdEodRow {
    #[serde(rename = "date")]
    date: String,
    #[serde(rename = "open")]
    open: Option<f64>,
    #[serde(rename = "high")]
    high: Option<f64>,
    #[serde(rename = "low")]
    low: Option<f64>,
    #[serde(rename = "close")]
    close: Option<f64>,
    #[serde(rename = "volume")]
    volume: Option<f64>,
    #[serde(rename = "adjusted_close")]
    adjusted_close: Option<f64>,
}

#[async_trait]
impl MarketDataProvider for EodhdProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn fetch_quotes(&self, tickers: &[String]) -> anyhow::Result<Vec<MarketQuote>> {
        eprintln!("[market-provider] provider=EODHD tickers={:?}", tickers);

        let mut quotes = Vec::new();

        for ticker in tickers {
            // EODHD requires exchange-qualified symbols (CODE.EXCHANGE).
            // The ProviderManager resolves the symbol before calling fetch_quotes
            // using the known exchange, so `ticker` here should already be qualified.
            let symbol = ticker;

            match self.fetch_real_time(symbol).await {
                Ok(Some(quote)) => {
                    let close = quote.close.unwrap_or(0.0);
                    if close <= 0.0 {
                        continue;
                    }

                    let (currency, unit) = Self::currency_and_unit_for_symbol(symbol);

                    let market_quote = MarketQuote {
                        ticker: ticker.clone(),
                        provider: "EODHD".to_string(),
                        provider_id: symbol.clone(),
                        current_price: close,
                        previous_close: quote.previous_close,
                        market_cap: quote.market_cap,
                        market_cap_currency: quote
                            .market_cap
                            .map(|_| CurrencyCode::USD),
                        volume_24h: quote.volume,
                        change_percent_24h: quote.change_percent,
                        retrieved_at: Utc::now(),
                        currency,
                        unit,
                        volume_currency: None,
                    };

                    quotes.push(market_quote);
                }
                Ok(None) => {
                    eprintln!(
                        "[market-provider] provider=EODHD ticker={} no quote returned",
                        ticker
                    );
                }
                Err(e) => {
                    eprintln!(
                        "[market-provider] provider=EODHD ticker={} error={}",
                        ticker, e
                    );
                }
            }
        }

        Ok(quotes)
    }

    async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
        let rows = self
            .fetch_eod_history(ticker, date, date, Some(1))
            .await?;
        Ok(rows
            .into_iter()
            .next()
            .and_then(|r| r.close)
            .filter(|c| *c > 0.0))
    }

    async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        // EODHD is used as a quote/history provider for already-resolved identities,
        // not for discovery. The search API requires authentication and has limited
        // discoverability on the free tier.
        eprintln!(
            "[market-provider] provider=EODHD asset_metadata query={} (no-op on free tier)",
            query
        );
        Ok(Vec::new())
    }

    async fn catalog(&self) -> anyhow::Result<Vec<AssetMetadata>> {
        Ok(Vec::new())
    }

    async fn fetch_asset_details(
        &self,
        ticker: &str,
        provider_id: &str,
    ) -> anyhow::Result<Option<AssetDetails>> {
        // Use the exchange-qualified symbol: prefer provider_id if it already
        // contains a dot, otherwise use ticker.
        let symbol = if provider_id.contains('.') {
            provider_id.to_string()
        } else if ticker.contains('.') {
            ticker.to_string()
        } else {
            provider_id.to_string()
        };

        match self.fetch_real_time(&symbol).await {
            Ok(Some(quote)) => {
                let (currency, unit) = Self::currency_and_unit_for_symbol(&symbol);

                let details = AssetDetails {
                    ticker: ticker.to_string(),
                    name: quote.name.unwrap_or_default(),
                    asset_type: "stock".to_string(),
                    provider: "EODHD".to_string(),
                    provider_id: provider_id.to_string(),
                    current_price: quote.close,
                    day_change: quote.change,
                    day_change_percent: quote.change_percent,
                    market_cap: quote.market_cap,
                    volume: quote.volume,
                    previous_close: quote.previous_close,
                    exchange: Self::exchange_code_from_symbol(&symbol).map(|c| c.to_string()),
                    ath: quote.week_52_high,
                    atl: quote.week_52_low,
                    week_52_high: quote.week_52_high,
                    week_52_low: quote.week_52_low,
             pe_ratio: quote.pe_ratio,
            eps: None,
            dividend_yield: None,
            shares_outstanding: None,
            beta: quote.beta,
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
            ipo_date: None,
                    sector: quote.sector,
                    industry: quote.industry,
                    country: None,
                    currency,
                    unit,
                    volume_currency: None,
                    market_cap_currency: if quote.market_cap.is_some() {
                        Some(CurrencyCode::USD)
                    } else {
                        None
                    },
                    fdv: None,
                    circulating_supply: None,
                    market_cap_rank: None,
                    total_supply: None,
                    max_supply: None,
                    genesis_date: None,
                    categories: Vec::new(),
                    hashing_algorithm: None,
                    logo_url: None,
                };
                Ok(Some(details))
            }
            Ok(None) => Ok(None),
            Err(e) => Err(e),
        }
    }

    async fn fetch_historical_range(
        &self,
        ticker: &str,
        provider_id: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<(String, f64)>> {
        let symbol = if provider_id.contains('.') {
            provider_id.to_string()
        } else if ticker.contains('.') {
            ticker.to_string()
        } else {
            provider_id.to_string()
        };

        let rows = self.fetch_eod_history(&symbol, start, end, None).await?;
        let mut result: Vec<(String, f64)> = Vec::new();
        for row in rows {
            if let Some(close) = row.close {
                if close > 0.0 {
                    result.push((row.date, close));
                }
            }
        }
        result.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(result)
    }

    async fn fetch_historical_ohlc(
        &self,
        ticker: &str,
        provider_id: &str,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<HistoricalCandle>> {
        let symbol = if provider_id.contains('.') {
            provider_id.to_string()
        } else if ticker.contains('.') {
            ticker.to_string()
        } else {
            provider_id.to_string()
        };

        let rows = self.fetch_eod_history(&symbol, start, end, None).await?;
        let mut result: Vec<HistoricalCandle> = Vec::new();
        for row in rows {
            let close = row.close.unwrap_or(0.0);
            if close > 0.0 {
                result.push(HistoricalCandle {
                    date: row.date,
                    close,
                    high: row.high.unwrap_or(close),
                    low: row.low.unwrap_or(close),
                    volume: row.volume,
                });
            }
        }
        result.sort_by(|a, b| a.date.cmp(&b.date));
        eprintln!(
            "[history][eodhd-ohlc] resolved {} candles for {}",
            result.len(),
            symbol
        );
        Ok(result)
    }
}
