use crate::config::MarketConfig;
use crate::models::{
    AssetMetadata, MarketQuote, asset_details::AssetDetails, asset_metadata::AssetClass,
    currency::CurrencyCode,
};
use crate::providers::{MarketDataProvider, provider::HistoricalCandle};
use anyhow::Context;
use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use reqwest::Client;
use serde::Deserialize;
use std::any::Any;

#[derive(Clone)]
pub struct FinnhubProvider {
    client: Client,
    api_key: String,
    base_url: String,
}

impl FinnhubProvider {
    pub fn new(config: &MarketConfig) -> Self {
        Self {
            client: Client::builder()
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(15))
                .build()
                .expect("Failed to build Finnhub HTTP client"),
            api_key: config.finnhub_api_key.clone(),
            base_url: "https://finnhub.io".to_string(),
        }
    }

    /// Provider-neutral asset metadata for the Tauri search/discovery UI.
    ///
    /// * empty `query` -> a small set of well-known US equities/ETFs so the
    ///   empty search box is never blank.
    /// * non-empty `query` -> Finnhub `/search` (symbol/name match).
    ///
    /// `provider_id` is the Finnhub `symbol` string, round-tripped by the
    /// client for price/history. This is metadata only.
    pub async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        eprintln!("[market-provider] provider=Finnhub query={}", query);
        let q = query.trim();
        if q.is_empty() {
            return Ok(Self::popular_stocks());
        }

        let url = format!(
            "{}/api/v1/search?q={}&token={}",
            self.base_url, q, self.api_key
        );
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .with_context(|| format!("Finnhub search request failed for query {}", q))?;
        if !response.status().is_success() {
            return Ok(Vec::new());
        }
        let body: FinnhubSearchResponse = match response.json().await {
            Ok(b) => b,
            Err(_) => return Ok(Vec::new()),
        };

        let mut out = Vec::new();
        for r in body.result.into_iter().take(50) {
            let asset_class = match r.r#type.as_str() {
                "ETF" | "ETP" => AssetClass::Etf,
                "STOCK" | "ADR" | "CEF" | "INDEX" => AssetClass::Stock,
                "FOREX" => AssetClass::Forex,
                "CRYPTO" => AssetClass::Crypto,
                _ => AssetClass::Other,
            };
            let ticker = r.symbol.trim().to_uppercase();
            if asset_class == AssetClass::Crypto
                && (ticker.contains(".CC") || ticker.contains("-USD") || ticker.contains('/'))
            {
                continue;
            }
            out.push(AssetMetadata {
                ticker: ticker.clone(),
                name: r.description.unwrap_or_default(),
                provider: "Finnhub".to_string(),
                provider_id: ticker,
                asset_class,
                exchange: r
                    .mic
                    .clone()
                    .unwrap_or_else(|| r.display_symbol.unwrap_or_default()),
                ath: None,
                atl: None,
                ..Default::default()
            });
        }
        Ok(out)
    }

    /// Default catalog for an empty search box (no network call).
    fn popular_stocks() -> Vec<AssetMetadata> {
        let seeds = [
            ("AAPL", "Apple Inc.", AssetClass::Stock),
            ("MSFT", "Microsoft Corporation", AssetClass::Stock),
            ("GOOGL", "Alphabet Inc.", AssetClass::Stock),
            ("AMZN", "Amazon.com Inc.", AssetClass::Stock),
            ("NVDA", "NVIDIA Corporation", AssetClass::Stock),
            ("TSLA", "Tesla Inc.", AssetClass::Stock),
            ("SPY", "SPDR S&P 500 ETF Trust", AssetClass::Etf),
            ("GLD", "SPDR Gold Trust", AssetClass::Etf),
            ("QQQ", "Invesco QQQ Trust", AssetClass::Etf),
            ("VTI", "Vanguard Total Stock Market ETF", AssetClass::Etf),
        ];
        seeds
            .into_iter()
            .map(|(sym, name, class)| AssetMetadata {
                ticker: sym.to_string(),
                name: name.to_string(),
                provider: "Finnhub".to_string(),
                provider_id: sym.to_string(),
                asset_class: class,
                exchange: "XNAS".to_string(),
                ath: None,
                atl: None,
                ..Default::default()
            })
            .collect()
    }

    /// Deterministically resolve a Finnhub symbol using the known Zanthea
    /// asset exchange. This is the PRIMARY resolution path — it does NOT
    /// query Finnhub's bare /profile2 for exchange discovery (which is
    /// unreliable for ADRs).
    ///
    /// If the known exchange maps to a non-US Finnhub listing, append the
    /// exchange suffix (e.g. "SHEL" + "LONDON STOCK EXCHANGE" → "SHEL.L").
    /// If the known exchange is a US exchange or empty/unknown, return the
    /// bare symbol.
    fn resolve_symbol_with_exchange(&self, symbol: &str, exchange: Option<&str>) -> String {
        if symbol.contains('.') {
            return symbol.to_string();
        }
        let exchange = match exchange {
            Some(e) if !e.is_empty() => e,
            _ => return symbol.to_string(),
        };
        let resolved = resolve_finnhub_symbol(symbol, exchange);
        if resolved != *symbol {
            eprintln!(
                "[finnhub-resolution] symbol={} exchange={} resolved_symbol={}",
                symbol, exchange, resolved
            );
        } else {
            eprintln!(
                "[finnhub-resolution] symbol={} exchange={} resolved_symbol={} (no suffix — US or unknown exchange)",
                symbol, exchange, resolved
            );
        }
        resolved
    }

    async fn resolve_symbol_for_historical(&self, ticker: &str) -> String {
        if ticker.contains('.') {
            return ticker.to_string();
        }
        // Try each exchange-qualified candidate against the candle endpoint.
        // The first that returns valid candle data is the correct local listing.
        // This avoids the bare /profile2 approach which returns ADR listings
        // for ambiguous tickers like SHEL.
        let candidates = candidate_symbols(ticker);
        for candidate in &candidates {
            let url = format!(
                "{}/api/v1/stock/candle?symbol={}&resolution=D&from=0&to=1&token={}",
                self.base_url, candidate, self.api_key
            );
            if let Ok(r) = self.client.get(&url).send().await {
                if r.status().is_success() {
                    if let Ok(candle) = r.json::<FinnhubCandleResponse>().await {
                        if candle.s == "ok" && !candle.c.is_empty() && candle.c[0] > 0.0 {
                            eprintln!(
                                "[finnhub-resolution] historical bare_symbol={} resolved_symbol={} (candle probe succeeded)",
                                ticker, candidate
                            );
                            return candidate.clone();
                        }
                    }
                }
            }
        }
        // Fallback to bare symbol
        eprintln!(
            "[finnhub-resolution] historical bare_symbol={} resolved_symbol={} (bare fallback)",
            ticker, ticker
        );
        ticker.to_string()
    }
}

#[derive(Debug, Clone, Deserialize)]
struct FinnhubProfileResponse {
    #[serde(default)]
    country: String,
    #[serde(default)]
    currency: String,
    #[serde(default)]
    exchange: String,
    #[serde(default)]
    ipo: String,
    #[serde(default, rename = "marketCapitalization")]
    market_capitalization: Option<f64>,
    #[serde(default)]
    name: String,
    #[serde(default)]
    phone: String,
    #[serde(default, rename = "shareOutstanding")]
    share_outstanding: Option<f64>,
    #[serde(default)]
    ticker: String,
    #[serde(default)]
    weburl: String,
    #[serde(default, rename = "finnhubIndustry")]
    finnhub_industry: String,
}

#[derive(Debug, Default, Deserialize)]
struct FinnhubMetricResponse {
    #[serde(default)]
    beta: Option<f64>,
    #[serde(default, rename = "peTTM")]
    pe_ratio: Option<f64>,
    #[serde(default, rename = "epsTTM")]
    eps: Option<f64>,
    #[serde(default, rename = "currentDividendYieldTTM")]
    dividend_yield: Option<f64>,
    #[serde(default, rename = "52WeekHigh")]
    week_52_high: Option<f64>,
    #[serde(default, rename = "52WeekLow")]
    week_52_low: Option<f64>,
    #[serde(default, rename = "10DayAverageTradingVolume")]
    volume_10day: Option<f64>,
    #[serde(default, rename = "3MonthAverageTradingVolume")]
    volume_30day: Option<f64>,
    #[serde(default, rename = "marketCapitalization")]
    market_cap_usd: Option<f64>,
    #[serde(default, rename = "forwardPE")]
    forward_pe: Option<f64>,
    #[serde(default, rename = "evRevenueTTM")]
    ev_revenue: Option<f64>,
    #[serde(default, rename = "evEbitdaTTM")]
    ev_ebitda: Option<f64>,
    #[serde(default, rename = "grossMarginTTM")]
    gross_margin: Option<f64>,
    #[serde(default, rename = "operatingMarginTTM")]
    operating_margin: Option<f64>,
    #[serde(default, rename = "netProfitMarginTTM")]
    net_profit_margin: Option<f64>,
    #[serde(default, rename = "revenueGrowthTTMYoy")]
    revenue_growth_yoy: Option<f64>,
    #[serde(default, rename = "epsGrowthTTMYoy")]
    eps_growth_yoy: Option<f64>,
    #[serde(default, rename = "currentRatioAnnual")]
    current_ratio: Option<f64>,
    #[serde(default, rename = "totalDebt/totalEquityAnnual")]
    debt_equity_ratio: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct FinnhubMetricWrapper {
    #[serde(default)]
    metric: FinnhubMetricResponse,
}

#[derive(Debug, Deserialize)]
struct FinnhubMetricValue {
    #[serde(default)]
    value: Option<f64>,
    #[serde(default)]
    numberOfYears: Option<u32>,
    #[serde(default)]
    span: String,
}

#[derive(Debug, Deserialize)]
struct FinnhubQuoteResponse {
    c: f64,
    d: f64,
    dp: f64,
    h: f64,
    l: f64,
    o: f64,
    pc: f64,
    t: i64,
    #[serde(default)]
    v: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct FinnhubCandleResponse {
    #[serde(default)]
    s: String,
    #[serde(default)]
    c: Vec<f64>,
    #[serde(default)]
    h: Vec<f64>,
    #[serde(default)]
    l: Vec<f64>,
    #[serde(default)]
    o: Vec<f64>,
    #[serde(default)]
    t: Vec<i64>,
    #[serde(default)]
    v: Vec<f64>,
}

#[derive(Debug, Deserialize)]
struct FinnhubSearchResult {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default, rename = "type")]
    r#type: String,
    #[serde(default, rename = "displaySymbol")]
    display_symbol: Option<String>,
    #[serde(default, rename = "mic")]
    mic: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FinnhubSearchResponse {
    #[serde(default)]
    result: Vec<FinnhubSearchResult>,
}

/// Finnhub exchange name → Finnhub exchange code suffix.
///
/// When a bare symbol (e.g. "SHEL", "EQNR", "ASML") resolves to a non-US
/// exchange via /profile2, we append the exchange code to form the
/// exchange-qualified symbol (e.g. "SHEL.L", "EQNR.OL", "ASML.AS").
/// This ensures /quote, /metric, and /profile2 all reference the same
/// local listing, producing internally coherent currency/unit data.
const FINNHUB_EXCHANGE_SUFFIXES: &[(&str, &str)] = &[
    ("LONDON STOCK EXCHANGE", "L"),
    ("LSE", "L"),
    ("OSLO BORS ASA", "OL"),
    ("OSLO BORSE", "OL"),
    ("EURONEXT AMSTERDAM", "AS"),
    ("EURONEXT PARIS", "PA"),
    ("EURONEXT LISBON", "LS"),
    ("EURONEXT BRUSSELS", "BR"),
    ("EURONEXT DUBLIN", "IR"),
    ("EURONEXT LONDON", "LN"),
    ("FRANKFURT", "F"),
    ("XETRA", "DE"),
    ("DEUTSCHE BOERSE", "DE"),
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
];

/// Resolve a bare Finnhub symbol to its exchange-qualified form when the
/// exchange is non-US. Returns the original symbol if no resolution is needed.
pub fn resolve_finnhub_symbol(symbol: &str, exchange: &str) -> String {
    if symbol.contains('.') {
        return symbol.to_string();
    }
    let exchange_upper = exchange.to_uppercase();
    for (known_exchange, suffix) in FINNHUB_EXCHANGE_SUFFIXES {
        if exchange_upper == known_exchange.to_uppercase() {
            return format!("{}.{}", symbol, suffix);
        }
    }
    symbol.to_string()
}

/// Returns true if the exchange name maps to a known non-US listing.
fn is_finnhub_non_us_exchange(exchange: &str) -> bool {
    if exchange.is_empty() {
        return false;
    }
    let exchange_upper = exchange.to_uppercase();
    for (known_exchange, _) in FINNHUB_EXCHANGE_SUFFIXES {
        if exchange_upper == known_exchange.to_uppercase() {
            return true;
        }
    }
    false
}

/// Returns true if a dotted symbol's suffix matches a known Finnhub
/// exchange suffix (e.g. `ASML.AS`, `SHEL.L`, `EQNR.OL`).
///
/// Only suffixes present in `FINNHUB_EXCHANGE_SUFFIXES` are accepted.
/// This naturally rejects share-class suffixes like `.B` (BRK.B) or
/// `.A` (GOOV.A) because those letters are not exchange suffixes in the
/// Finnhub convention. Single-character exchange suffixes (e.g. `L`
/// for LSE, `F` for Frankfurt) are explicitly allowed.
pub fn is_valid_finnhub_exchange_suffix(symbol: &str) -> bool {
    let dot_pos = match symbol.rfind('.') {
        Some(pos) => pos,
        None => return false,
    };
    let suffix = &symbol[dot_pos + 1..];
    FINNHUB_EXCHANGE_SUFFIXES
        .iter()
        .any(|(_, s)| suffix.eq_ignore_ascii_case(s))
}

/// Generate candidate exchange-qualified symbols for a bare ticker.
///
/// For a bare symbol like "SHEL", produces candidates such as "SHEL.L",
/// "SHEL.OL", "SHEL.AS", etc. — one per known non-US exchange suffix.
/// The caller tries each candidate against /quote; the first that returns
/// valid data wins.
///
/// A bare symbol that already contains a dot is returned as-is (single candidate).
/// For known US-listed ETFs (GLD, SPY, QQQ, ...), the bare symbol is tried FIRST
/// to prevent collision with a different company sharing the same ticker on a
/// non-US exchange (e.g. "GLD" on Oslo Børs = "NewGold Issuer Ltd.").
fn candidate_symbols(symbol: &str) -> Vec<String> {
    if symbol.contains('.') {
        return vec![symbol.to_string()];
    }
    let mut candidates = Vec::new();
    let normalized = symbol.to_uppercase();
    if crate::services::asset_type_norm::KNOWN_ETFS.contains(&normalized.as_str()) {
        candidates.push(symbol.to_string());
    }
    for (_, suffix) in FINNHUB_EXCHANGE_SUFFIXES {
        candidates.push(format!("{}.{}", symbol, suffix));
    }
    candidates
}

#[derive(Debug, Deserialize)]
struct FinnhubSymbol {
    #[serde(default)]
    symbol: String,
    #[serde(default)]
    description: String,
    #[serde(default, rename = "type")]
    r#type: String,
    #[serde(default, rename = "displaySymbol")]
    display_symbol: Option<String>,
    #[serde(default, rename = "mic")]
    mic: Option<String>,
}

#[async_trait]
impl MarketDataProvider for FinnhubProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        self.asset_metadata(query).await
    }

    async fn catalog(&self) -> anyhow::Result<Vec<AssetMetadata>> {
        let url = format!(
            "{}/api/v1/stock/symbol?exchange=US&token={}",
            self.base_url, self.api_key
        );
        let client = self.client.clone();
        let child_rid = crate::trace::request_id();
        let handle = tokio::spawn(async move {
            crate::trace::set_request_id(child_rid);
            let response = client.get(&url).send().await?;
            if !response.status().is_success() {
                anyhow::bail!(
                    "Finnhub /stock/symbol returned status {}",
                    response.status()
                );
            }
            let symbols: Vec<FinnhubSymbol> = response.json().await?;
            Ok(symbols)
        });

        let all_symbols = handle.await??;

        if all_symbols.is_empty() {
            return Ok(Vec::new());
        }

        let mut out = Vec::with_capacity(all_symbols.len());
        for sym in all_symbols {
            let asset_class = match sym.r#type.as_str() {
                "ETF" | "ETP" => AssetClass::Etf,
                "STOCK" | "ADR" | "CEF" => AssetClass::Stock,
                "INDEX" => AssetClass::Index,
                _ => AssetClass::Stock,
            };
            out.push(AssetMetadata {
                ticker: sym.symbol.clone(),
                name: sym.description,
                provider: "Finnhub".to_string(),
                provider_id: sym.symbol,
                asset_class,
                exchange: sym
                    .mic
                    .clone()
                    .unwrap_or_else(|| sym.display_symbol.unwrap_or_default()),
                ath: None,
                atl: None,
                ..Default::default()
            });
        }
        Ok(out)
    }

    async fn fetch_quotes(&self, tickers: &[String]) -> anyhow::Result<Vec<MarketQuote>> {
        eprintln!("[market-provider] provider=Finnhub tickers={:?}", tickers);
        let mut quotes = Vec::new();

        for ticker in tickers {
            // Phase 1: Try exchange-qualified candidate symbols first, then
            // the bare symbol as fallback. We do NOT use bare /profile2 to
            // discover the exchange — that is unreliable for ADRs whose bare
            // ticker resolves to a US listing (e.g. SHEL → XNYS ADR, not LSE).
            //
            // Instead, we try each qualified candidate (SHEL.L, SHEL.OL, ...)
            // against /quote. The first one returning valid data is the local
            // listing. If none qualify, we fall back to the bare symbol.
            let candidates = if ticker.contains('.') {
                vec![ticker.clone()]
            } else {
                candidate_symbols(ticker)
            };

            let mut resolved_symbol: Option<String> = None;
            let mut resolved_quote: Option<FinnhubQuoteResponse> = None;
            let mut resolved_metrics: Option<FinnhubMetricWrapper> = None;

            for candidate in &candidates {
                let quote_url = format!(
                    "{}/api/v1/quote?symbol={}&token={}",
                    self.base_url, candidate, self.api_key
                );
                let quote_resp = match self.client.get(&quote_url).send().await {
                    Ok(r) if r.status().is_success() => r,
                    _ => continue,
                };
                let quote: FinnhubQuoteResponse = match quote_resp.json().await {
                    Ok(q) => q,
                    Err(_) => continue,
                };
                // A valid quote must have a positive current price.
                if quote.c > 0.0 {
                    resolved_symbol = Some(candidate.clone());
                    resolved_quote = Some(quote);
                    // Fetch metrics for the resolved symbol
                    let metric_url = format!(
                        "{}/api/v1/stock/metric?symbol={}&metric=all&token={}",
                        self.base_url, candidate, self.api_key
                    );
                    resolved_metrics = match self.client.get(&metric_url).send().await {
                        Ok(r) if r.status().is_success() => {
                            r.json::<FinnhubMetricWrapper>().await.ok()
                        }
                        _ => None,
                    };
                    eprintln!(
                        "[finnhub-resolution] symbol={} resolved_symbol={} (qualified candidate succeeded)",
                        ticker, candidate
                    );
                    break;
                }
            }

            // Fallback: try bare symbol if no qualified candidate worked
            if resolved_quote.is_none() {
                let quote_url = format!(
                    "{}/api/v1/quote?symbol={}&token={}",
                    self.base_url, ticker, self.api_key
                );
                if let Ok(r) = self.client.get(&quote_url).send().await {
                    if r.status().is_success() {
                        if let Ok(q) = r.json::<FinnhubQuoteResponse>().await {
                            if q.c > 0.0 {
                                resolved_quote = Some(q);
                                resolved_symbol = Some(ticker.clone());
                                eprintln!(
                                    "[finnhub-resolution] symbol={} resolved_symbol={} (bare fallback)",
                                    ticker, ticker
                                );
                            }
                        }
                    }
                }
            }

            let quote = match resolved_quote {
                Some(q) => q,
                None => continue,
            };
            let metrics = resolved_metrics;
            let resolved_sym = resolved_symbol.unwrap_or_else(|| ticker.clone());

            let volume_24h = quote.v.filter(|v| *v > 0.0);

            let mut market_quote = MarketQuote {
                ticker: ticker.clone(),
                provider: "Finnhub".to_string(),
                provider_id: resolved_sym.clone(),
                current_price: quote.c,
                previous_close: Some(quote.pc),
                market_cap: None,
                market_cap_currency: None,
                volume_24h: volume_24h,
                change_percent_24h: Some(quote.dp),
                retrieved_at: Utc::now(),
                currency: None,
                unit: crate::models::money_value::MoneyUnit::Standard,
                volume_currency: None,
            };

            // Enrich with profile data for currency/exchange/unit using the
            // resolved symbol to get the correct listing.
            let profile_url = format!(
                "{}/api/v1/stock/profile2?symbol={}&token={}",
                self.base_url, resolved_sym, self.api_key
            );
            if let Ok(r) = self.client.get(&profile_url).send().await {
                if r.status().is_success() {
                    if let Ok(profile) = r.json::<FinnhubProfileResponse>().await {
                        let normalized_currency =
                            crate::services::exchange_norm::normalize_currency(
                                &profile.exchange,
                                if profile.currency.is_empty() {
                                    None
                                } else {
                                    Some(profile.currency.as_str())
                                },
                            );
                        market_quote.currency = normalized_currency;
                        market_quote.unit =
                            crate::services::exchange_norm::money_unit_for_provider_exchange(
                                "Finnhub",
                                profile.exchange.as_str(),
                            );
                        if let Some(ref m) = metrics {
                            if let Some(market_cap) = m.metric.market_cap_usd {
                                market_quote.market_cap = Some(market_cap * 1_000_000.0);
                                market_quote.market_cap_currency =
                                    Some(crate::models::currency::CurrencyCode::USD);
                            }
                        }
                    }
                }
            }

            quotes.push(market_quote);
        }

        Ok(quotes)
    }

    async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
        let resolved_symbol = self.resolve_symbol_for_historical(ticker).await;
        let naive = match chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d") {
            Ok(d) => d,
            Err(_) => return Ok(None),
        };

        let day_start = chrono::Utc.from_utc_datetime(&naive.and_hms_opt(0, 0, 0).unwrap());
        let from = day_start.timestamp();
        let to = (day_start + chrono::Duration::days(1)).timestamp();

        let url = format!(
            "https://finnhub.io/api/v1/stock/candle?symbol={}&resolution=D&from={}&to={}&token={}",
            resolved_symbol, from, to, self.api_key
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Finnhub candle request failed for {}: {}", ticker, e);
                return Ok(None);
            }
        };

        if !response.status().is_success() {
            return Ok(None);
        }

        let candle: FinnhubCandleResponse = match response.json().await {
            Ok(c) => c,
            Err(_) => return Ok(None),
        };

        if candle.s != "ok" || candle.c.len() != candle.t.len() {
            return Ok(None);
        }

        for (i, ts) in candle.t.iter().enumerate() {
            if let Some(dt) = chrono::Utc.timestamp_opt(*ts, 0).single() {
                if dt.date_naive() == naive && candle.c[i] > 0.0 {
                    return Ok(Some(candle.c[i]));
                }
            }
        }

        Ok(None)
    }

    async fn fetch_asset_details(
        &self,
        ticker: &str,
        symbol: &str,
    ) -> anyhow::Result<Option<AssetDetails>> {
        eprintln!(
            "[market-provider] provider=Finnhub provider_id={} ticker={}",
            symbol, ticker
        );
        eprintln!(
            "[provider-request] provider=Finnhub symbol={} provider_id={}",
            ticker, symbol
        );

        // Phase 1: Discover candidate symbols. For a bare symbol, generate
        // exchange-qualified candidates (SHEL.L, SHEL.OL, ...) and try each
        // against /profile2 + /quote. The first candidate that returns a valid
        // profile and quote is the correct local listing.
        //
        // We do NOT use the bare /profile2?symbol=SHEL to discover the exchange —
        // for ambiguous ADRs this returns the US listing (XNYS), not the intended
        // local exchange. Instead, we probe exchange-qualified symbols directly.
        let candidates: Vec<String> = if symbol.contains('.') {
            vec![symbol.to_string()]
        } else {
            candidate_symbols(symbol)
        };

        let mut resolved_symbol: Option<String> = None;
        let mut resolved_profile: Option<FinnhubProfileResponse> = None;

        for candidate in &candidates {
            let profile_url = format!(
                "{}/api/v1/stock/profile2?symbol={}&token={}",
                self.base_url, candidate, self.api_key
            );
            if let Ok(r) = self.client.get(&profile_url).send().await {
                if r.status().is_success() {
                    if let Ok(profile) = r.json::<FinnhubProfileResponse>().await {
                        if !profile.exchange.is_empty() {
                            resolved_profile = Some(profile);
                            resolved_symbol = Some(candidate.clone());
                            eprintln!(
                                "[finnhub-resolution] symbol={} resolved_symbol={} exchange={}",
                                symbol,
                                candidate,
                                resolved_profile
                                    .as_ref()
                                    .map(|p| &p.exchange)
                                    .unwrap_or(&String::new())
                            );
                            break;
                        }
                    }
                }
            }
        }

        // Fallback: if no qualified candidate produced a profile, try the bare symbol
        if resolved_profile.is_none() {
            let profile_url = format!(
                "{}/api/v1/stock/profile2?symbol={}&token={}",
                self.base_url, symbol, self.api_key
            );
            if let Ok(r) = self.client.get(&profile_url).send().await {
                if r.status().is_success() {
                    if let Ok(profile) = r.json::<FinnhubProfileResponse>().await {
                        resolved_profile = Some(profile);
                        resolved_symbol = Some(symbol.to_string());
                        eprintln!(
                            "[finnhub-resolution] symbol={} resolved_symbol={} (bare fallback)",
                            symbol, symbol
                        );
                    }
                }
            }
        }

        let profile = match resolved_profile {
            Some(p) => p,
            None => return Ok(None),
        };
        let resolved_sym = resolved_symbol.unwrap_or_else(|| symbol.to_string());

        let quote_url = format!(
            "{}/api/v1/quote?symbol={}&token={}",
            self.base_url, resolved_sym, self.api_key
        );
        let metric_url = format!(
            "{}/api/v1/stock/metric?symbol={}&metric=all&token={}",
            self.base_url, resolved_sym, self.api_key
        );

        let quote_response = match self.client.get(&quote_url).send().await {
            Ok(r) if r.status().is_success() => r,
            _ => return Ok(None),
        };
        let metric_response = match self.client.get(&metric_url).send().await {
            Ok(r) if r.status().is_success() => r,
            _ => return Ok(None),
        };

        let quote: FinnhubQuoteResponse = match quote_response.json().await {
            Ok(q) => q,
            Err(_) => return Ok(None),
        };

        let metrics: FinnhubMetricWrapper = match metric_response.json().await {
            Ok(m) => m,
            Err(_) => return Ok(None),
        };

        let industry_str = if profile.finnhub_industry.is_empty() {
            None
        } else {
            Some(profile.finnhub_industry.clone())
        };

        let normalized_currency = crate::services::exchange_norm::normalize_currency(
            &profile.exchange,
            if profile.currency.is_empty() {
                None
            } else {
                Some(profile.currency.as_str())
            },
        );
        let details = AssetDetails {
            ticker: ticker.to_string(),
            name: crate::services::ticker_norm::canonical_name(ticker)
                .unwrap_or_else(|| profile.name),
            asset_type: "stock".to_string(),
            provider: "Finnhub".to_string(),
            provider_id: resolved_sym.clone(),
            current_price: Some(quote.c),
            day_change: Some(quote.d),
            day_change_percent: Some(quote.dp),
            market_cap: profile.market_capitalization.map(|v| v * 1_000_000.0),
            market_cap_currency: profile
                .market_capitalization
                .map(|_| crate::models::currency::CurrencyCode::USD),
            volume: quote.v.filter(|v| *v > 0.0),
            previous_close: Some(quote.pc),
            exchange: if profile.exchange.is_empty() {
                None
            } else {
                Some(profile.exchange.clone())
            },
            ath: None,
            atl: None,
            week_52_high: metrics.metric.week_52_high,
            week_52_low: metrics.metric.week_52_low,
            pe_ratio: metrics.metric.pe_ratio,
            eps: metrics.metric.eps,
            dividend_yield: metrics.metric.dividend_yield,
            shares_outstanding: profile.share_outstanding.map(|v| v * 1_000_000.0),
            beta: metrics.metric.beta,
            forward_pe: metrics.metric.forward_pe,
            ev_revenue: metrics.metric.ev_revenue,
            ev_ebitda: metrics.metric.ev_ebitda,
            gross_margin: metrics.metric.gross_margin,
            operating_margin: metrics.metric.operating_margin,
            net_profit_margin: metrics.metric.net_profit_margin,
            revenue_growth_yoy: metrics.metric.revenue_growth_yoy,
            eps_growth_yoy: metrics.metric.eps_growth_yoy,
            current_ratio: metrics.metric.current_ratio,
            debt_equity_ratio: metrics.metric.debt_equity_ratio,
            performance_1w: None,
            performance_1m: None,
            performance_3m: None,
            performance_6m: None,
            performance_ytd: None,
            performance_1y: None,
            ipo_date: if profile.ipo.is_empty() {
                None
            } else {
                Some(profile.ipo)
            },
            sector: None,
            industry: industry_str,
            country: if profile.country.is_empty() {
                None
            } else {
                Some(profile.country)
            },
            currency: normalized_currency,
            unit: crate::services::exchange_norm::money_unit_for_provider_exchange(
                "Finnhub",
                profile.exchange.as_str(),
            ),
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
        };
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
            "[market-provider] provider=Finnhub provider_id={} start={} end={}",
            symbol, start, end
        );
        let resolved_symbol = self.resolve_symbol_for_historical(symbol).await;
        let start_ts = match chrono::NaiveDate::parse_from_str(start, "%Y-%m-%d") {
            Ok(d) => chrono::Utc
                .from_utc_datetime(&d.and_hms_opt(0, 0, 0).unwrap())
                .timestamp(),
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Finnhub invalid start date {}: {}",
                    start,
                    e
                ));
            }
        };
        let end_ts = match chrono::NaiveDate::parse_from_str(end, "%Y-%m-%d") {
            Ok(d) => chrono::Utc
                .from_utc_datetime(&d.and_hms_opt(23, 59, 59).unwrap())
                .timestamp(),
            Err(e) => {
                return Err(anyhow::anyhow!("Finnhub invalid end date {}: {}", end, e));
            }
        };

        if start_ts >= end_ts {
            return Err(anyhow::anyhow!(
                "Finnhub start_ts {} >= end_ts {} for {}",
                start_ts,
                end_ts,
                symbol
            ));
        }

        let url = format!(
            "https://finnhub.io/api/v1/stock/candle?symbol={}&resolution=D&from={}&to={}&token={}",
            resolved_symbol, start_ts, end_ts, self.api_key
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Finnhub candle request network error for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let body = response
                .text()
                .await
                .unwrap_or_else(|_| "<unreadable>".to_string());
            return Err(anyhow::anyhow!(
                "Finnhub candle returned {} for {}: {}",
                status,
                symbol,
                body
            ));
        }

        let candle: FinnhubCandleResponse = match response.json().await {
            Ok(c) => c,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Finnhub candle JSON parse failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        if candle.s != "ok" || candle.c.len() != candle.t.len() {
            return Err(anyhow::anyhow!(
                "Finnhub candle no_data for {}: s={} candles={} timestamps={}",
                symbol,
                candle.s,
                candle.c.len(),
                candle.t.len()
            ));
        }

        let mut result = Vec::new();
        for (i, ts) in candle.t.iter().enumerate() {
            if candle.c[i] > 0.0 {
                if let Some(dt) = chrono::Utc.timestamp_opt(*ts, 0).single() {
                    result.push((dt.format("%Y-%m-%d").to_string(), candle.c[i]));
                }
            }
        }

        result.sort_by(|a, b| a.0.cmp(&b.0));
        eprintln!(
            "[history][finnhub] resolved {} points for {}",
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
        eprintln!(
            "[market-provider] provider=Finnhub provider_id={} start={} end={}",
            symbol, start, end
        );
        let resolved_symbol = self.resolve_symbol_for_historical(symbol).await;
        let start_ts = match chrono::NaiveDate::parse_from_str(start, "%Y-%m-%d") {
            Ok(d) => chrono::Utc
                .from_utc_datetime(&d.and_hms_opt(0, 0, 0).unwrap())
                .timestamp(),
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Finnhub invalid start date {}: {}",
                    start,
                    e
                ));
            }
        };
        let end_ts = match chrono::NaiveDate::parse_from_str(end, "%Y-%m-%d") {
            Ok(d) => chrono::Utc
                .from_utc_datetime(&d.and_hms_opt(23, 59, 59).unwrap())
                .timestamp(),
            Err(e) => {
                return Err(anyhow::anyhow!("Finnhub invalid end date {}: {}", end, e));
            }
        };

        if start_ts >= end_ts {
            return Err(anyhow::anyhow!(
                "Finnhub start_ts {} >= end_ts {} for {}",
                start_ts,
                end_ts,
                symbol
            ));
        }

        let url = format!(
            "https://finnhub.io/api/v1/stock/candle?symbol={}&resolution=D&from={}&to={}&token={}",
            resolved_symbol, start_ts, end_ts, self.api_key
        );

        let response = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Finnhub candle request network error for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        if !response.status().is_success() {
            let status = response.status();
            let body = response
                .text()
                .await
                .unwrap_or_else(|_| "<unreadable>".to_string());
            return Err(anyhow::anyhow!(
                "Finnhub candle returned {} for {}: {}",
                status,
                symbol,
                body
            ));
        }

        let candle: FinnhubCandleResponse = match response.json().await {
            Ok(c) => c,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "Finnhub candle JSON parse failed for {}: {}",
                    symbol,
                    e
                ));
            }
        };

        if candle.s != "ok" || candle.c.len() != candle.t.len() {
            return Err(anyhow::anyhow!(
                "Finnhub candle no_data for {}: s={} candles={} timestamps={}",
                symbol,
                candle.s,
                candle.c.len(),
                candle.t.len()
            ));
        }

        let mut result = Vec::new();
        for (i, ts) in candle.t.iter().enumerate() {
            let close = candle.c[i];
            let high = candle.h[i];
            let low = candle.l[i];
            let volume = candle.v.get(i).copied();
            if close > 0.0 {
                if let Some(dt) = chrono::Utc.timestamp_opt(*ts, 0).single() {
                    result.push(HistoricalCandle {
                        date: dt.format("%Y-%m-%d").to_string(),
                        close,
                        high,
                        low,
                        volume,
                    });
                }
            }
        }

        result.sort_by(|a, b| a.date.cmp(&b.date));
        eprintln!(
            "[history][finnhub-ohlc] resolved {} candles for {}",
            result.len(),
            symbol
        );
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::Client;
    use wiremock::matchers::{method, path, query_param};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_provider(base_url: &str) -> FinnhubProvider {
        FinnhubProvider {
            client: Client::new(),
            api_key: "test-key".to_string(),
            base_url: base_url.to_string(),
        }
    }

    #[tokio::test]
    async fn catalog_uses_exchange_us() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/symbol"))
            .and(query_param("exchange", "US"))
            .respond_with(ResponseTemplate::new(200).set_body_string("[]"))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.catalog().await;
        assert!(
            result.is_ok(),
            "catalog must succeed when exchange=US is accepted: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn catalog_does_not_use_mic_exchanges() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/symbol"))
            .and(query_param("exchange", "US"))
            .respond_with(ResponseTemplate::new(200).set_body_string("[]"))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.catalog().await;
        assert!(
            result.is_ok(),
            "catalog must succeed with exchange=US, not MIC codes: {:?}",
            result.err()
        );
    }

    #[tokio::test]
    async fn catalog_parses_symbols() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/symbol"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"[
                {"symbol":"AAPL","description":"Apple Inc.","type":"Stock","mic":"XNAS"},
                {"symbol":"SPY","description":"SPDR S&P 500 ETF Trust","type":"ETF","mic":"XNAS"}
            ]"#,
            ))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.catalog().await;
        assert!(
            result.is_ok(),
            "catalog must parse symbols: {:?}",
            result.err()
        );

        let symbols: Vec<_> = result.unwrap().into_iter().map(|a| a.ticker).collect();
        assert!(
            symbols.contains(&"AAPL".to_string()),
            "AAPL must be in catalog"
        );
        assert!(
            symbols.contains(&"SPY".to_string()),
            "SPY must be in catalog"
        );
    }

    #[tokio::test]
    async fn catalog_returns_err_on_http_error() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/symbol"))
            .respond_with(ResponseTemplate::new(401).set_body_string("Unauthorized"))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.catalog().await;
        assert!(
            result.is_err(),
            "catalog must fail on HTTP 401, got: {:?}",
            result
        );
    }

    #[tokio::test]
    async fn catalog_returns_empty_on_empty_payload() {
        let mock_server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/symbol"))
            .respond_with(ResponseTemplate::new(200).set_body_string("[]"))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.catalog().await;
        assert!(
            result.is_ok(),
            "catalog must return Ok on empty payload: {:?}",
            result.err()
        );
        assert!(
            result.unwrap().is_empty(),
            "empty payload must produce empty catalog, not fallback to popular_stocks()"
        );
    }

    #[tokio::test]
    async fn fetch_asset_details_normalizes_foreign_exchange_currency() {
        let mock_server = MockServer::start().await;

        let profile_body = r#"{
            "country": "NO",
            "currency": "USD",
            "exchange": "OSLO BORS ASA",
            "ipo": "2003-10-31",
            "marketCapitalization": 989291.916714,
            "name": "Equinor ASA",
            "phone": "",
            "shareOutstanding": 1015.5,
            "ticker": "EQNR",
            "weburl": "https://www.equinor.com",
            "finnhubIndustry": "Oil & Gas"
        }"#;

        let quote_body = r#"{"c": 366.4, "d": -4.4, "dp": -1.19, "h": 375.0, "l": 362.0, "o": 370.8, "pc": 370.8, "t": 1726000000}"#;

        let metric_body = r#"{"metric": {"52WeekHigh": 425.5, "52WeekLow": 226.4, "beta": 1.96, "peTTM": 8.5, "10DayAverageTradingVolume": 123456.0, "3MonthAverageTradingVolume": 234567.0}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "EQNR.OL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "EQNR.OL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "EQNR.OL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("EQNR", "EQNR").await.unwrap();

        assert!(result.is_some(), "should resolve EQNR details");
        let details = result.unwrap();

        assert_eq!(
            details.currency,
            Some(CurrencyCode::NOK),
            "currency must be NOK for Oslo Bors exchange, not Finnhub's incorrect USD"
        );
        assert_eq!(
            details.market_cap,
            Some(989291.916714 * 1_000_000.0),
            "market cap must be converted from millions to full value"
        );
        assert_eq!(
            details.market_cap_currency,
            Some(CurrencyCode::USD),
            "market cap currency must be USD regardless of instrument currency (NOK)"
        );
        assert_eq!(
            details.week_52_high,
            Some(425.5),
            "numeric values must remain unchanged (NOK denomination)"
        );
        assert_eq!(
            details.week_52_low,
            Some(226.4),
            "numeric values must remain unchanged (NOK denomination)"
        );
        assert_eq!(details.current_price, Some(366.4));
        assert_eq!(details.name, "Equinor ASA");
        assert_eq!(details.exchange, Some("OSLO BORS ASA".to_string()));
    }

    #[tokio::test]
    async fn fetch_asset_details_preserves_us_exchange_currency() {
        let mock_server = MockServer::start().await;

        let profile_body = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "NASDAQ",
            "ipo": "1976-12-12",
            "marketCapitalization": 2500000.0,
            "name": "Apple Inc.",
            "phone": "",
            "shareOutstanding": 15000.0,
            "ticker": "AAPL",
            "weburl": "https://www.apple.com",
            "finnhubIndustry": "Technology"
        }"#;

        let quote_body = r#"{"c": 150.0, "d": 2.0, "dp": 1.33, "h": 151.0, "l": 149.0, "o": 148.0, "pc": 148.0, "t": 1726000000}"#;

        let metric_body = r#"{"metric": {"52WeekHigh": 230.0, "52WeekLow": 160.0, "beta": 1.2, "peTTM": 28.0, "epsTTM": 5.5, "currentDividendYieldTTM": 0.65, "10DayAverageTradingVolume": 50000000.0, "3MonthAverageTradingVolume": 60000000.0, "forwardPE": 26.5, "evRevenueTTM": 7.2, "evEbitdaTTM": 15.3, "grossMarginTTM": 46.68, "operatingMarginTTM": 29.15, "netProfitMarginTTM": 25.3, "revenueGrowthTTMYoy": 8.42, "epsGrowthTTMYoy": 11.5, "currentRatioAnnual": 1.08, "totalDebt/totalEquityAnnual": 0.75}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("AAPL", "AAPL").await.unwrap();

        assert!(result.is_some(), "should resolve AAPL details");
        let details = result.unwrap();

        assert_eq!(
            details.currency,
            Some(CurrencyCode::USD),
            "currency must remain USD for US-listed assets"
        );
        assert_eq!(
            details.market_cap,
            Some(2500000.0 * 1_000_000.0),
            "market cap must be converted from millions to full value"
        );
        assert_eq!(
            details.market_cap_currency,
            Some(CurrencyCode::USD),
            "market cap currency must be USD for US-listed assets"
        );
        assert_eq!(details.week_52_high, Some(230.0));
        assert_eq!(details.week_52_low, Some(160.0));
        assert_eq!(details.current_price, Some(150.0));
        assert_eq!(details.pe_ratio, Some(28.0), "pe_ratio should come from peTTM");
        assert_eq!(details.eps, Some(5.5), "eps should come from epsTTM");
        assert_eq!(details.dividend_yield, Some(0.65), "dividend_yield should come from currentDividendYieldTTM");
        assert_eq!(details.forward_pe, Some(26.5), "forward_pe should come from forwardPE");
        assert_eq!(details.ev_revenue, Some(7.2), "ev_revenue should come from evRevenueTTM");
        assert_eq!(details.ev_ebitda, Some(15.3), "ev_ebitda should come from evEbitdaTTM");
        assert_eq!(details.gross_margin, Some(46.68), "gross_margin should come from grossMarginTTM");
        assert_eq!(details.operating_margin, Some(29.15), "operating_margin should come from operatingMarginTTM");
        assert_eq!(details.net_profit_margin, Some(25.3), "net_profit_margin should come from netProfitMarginTTM");
        assert_eq!(details.revenue_growth_yoy, Some(8.42), "revenue_growth_yoy should come from revenueGrowthTTMYoy");
        assert_eq!(details.eps_growth_yoy, Some(11.5), "eps_growth_yoy should come from epsGrowthTTMYoy");
        assert_eq!(details.current_ratio, Some(1.08), "current_ratio should come from currentRatioAnnual");
        assert_eq!(details.debt_equity_ratio, Some(0.75), "debt_equity_ratio should come from totalDebt/totalEquityAnnual");
    }

    #[tokio::test]
    async fn fetch_asset_details_etf_empty_profile_returns_none_currency() {
        // Regression test: Finnhub /profile2 returns {} for ETFs (no exchange,
        // no currency fields). The quote currency should be None (not Unknown)
        // so that the asset_details resolution can fall back to metadata-based
        // currency inference.
        let mock_server = MockServer::start().await;

        let empty_profile = r#"{}"#;
        let quote_body = r#"{"c": 69.88, "d": -0.06, "dp": -0.0858, "h": 70.0, "l": 69.5, "o": 70.0, "pc": 69.94, "t": 1726000000}"#;
        let metric_body = r#"{"metric": {}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "BND"))
            .respond_with(ResponseTemplate::new(200).set_body_string(empty_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "BND"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "BND"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("BND", "BND").await.unwrap();

        assert!(result.is_some(), "should resolve BND details");
        let details = result.unwrap();

        assert_eq!(
            details.currency,
            None,
            "ETF with empty Finnhub profile must return currency=None, not Unknown"
        );
        assert_eq!(
            details.current_price,
            Some(69.88),
            "price must still be returned"
        );
    }

    #[tokio::test]
    async fn fetch_asset_details_finnhub_lse_unit_is_standard() {
        let mock_server = MockServer::start().await;

        let profile_body = r#"{
            "country": "GB",
            "currency": "GBP",
            "exchange": "LONDON STOCK EXCHANGE",
            "ipo": "2005-07-01",
            "marketCapitalization": 45000000.0,
            "name": "Shell plc",
            "phone": "",
            "shareOutstanding": 7000.0,
            "ticker": "SHEL",
            "weburl": "https://www.shell.com",
            "finnhubIndustry": "Oil & Gas"
        }"#;

        let quote_body = r#"{"c": 26.50, "d": 0.30, "dp": 1.15, "h": 26.80, "l": 26.20, "o": 26.40, "pc": 26.20, "t": 1726000000}"#;

        let metric_body = r#"{"metric": {"52WeekHigh": 30.0, "52WeekLow": 22.0, "beta": 1.1, "peTTM": 12.0, "10DayAverageTradingVolume": 1000000.0, "3MonthAverageTradingVolume": 1200000.0}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("SHEL", "SHEL").await.unwrap();

        assert!(result.is_some(), "should resolve SHEL details");
        let details = result.unwrap();

        assert_eq!(
            details.currency,
            Some(CurrencyCode::GBP),
            "currency must be GBP for LSE-listed SHEL"
        );
        assert_eq!(
            details.unit,
            crate::models::money_value::MoneyUnit::Standard,
            "Finnhub returns LSE prices in GBP major units, not pence (GBX)"
        );
        assert_eq!(
            details.current_price,
            Some(26.50),
            "price must remain 26.50 GBP (not divided by 100)"
        );
    }

    #[test]
    fn resolve_finnhub_symbol_london() {
        let result = resolve_finnhub_symbol("SHEL", "LONDON STOCK EXCHANGE");
        assert_eq!(result, "SHEL.L");
    }

    #[test]
    fn resolve_finnhub_symbol_oslo() {
        let result = resolve_finnhub_symbol("EQNR", "OSLO BORS ASA");
        assert_eq!(result, "EQNR.OL");
    }

    #[test]
    fn resolve_finnhub_symbol_amsterdam() {
        let result = resolve_finnhub_symbol("ASML", "EURONEXT AMSTERDAM");
        assert_eq!(result, "ASML.AS");
    }

    #[test]
    fn resolve_finnhub_symbol_us_exchange_unchanged() {
        let result = resolve_finnhub_symbol("AAPL", "NASDAQ");
        assert_eq!(result, "AAPL");
    }

    #[test]
    fn resolve_finnhub_symbol_empty_exchange_unchanged() {
        let result = resolve_finnhub_symbol("SHEL", "");
        assert_eq!(result, "SHEL");
    }

    #[test]
    fn resolve_finnhub_symbol_already_qualified_unchanged() {
        let result = resolve_finnhub_symbol("SHEL.L", "LONDON STOCK EXCHANGE");
        assert_eq!(result, "SHEL.L");
    }

    #[test]
    fn is_finnhub_non_us_exchange_london() {
        assert!(is_finnhub_non_us_exchange("LONDON STOCK EXCHANGE"));
    }

    #[test]
    fn is_finnhub_non_us_exchange_oslo() {
        assert!(is_finnhub_non_us_exchange("OSLO BORS ASA"));
    }

    #[test]
    fn is_finnhub_non_us_exchange_nasdaq() {
        assert!(!is_finnhub_non_us_exchange("NASDAQ"));
    }

    #[test]
    fn is_finnhub_non_us_exchange_empty() {
        assert!(!is_finnhub_non_us_exchange(""));
    }

    #[test]
    fn is_finnhub_non_us_exchange_case_insensitive() {
        assert!(is_finnhub_non_us_exchange("london stock exchange"));
    }

    /// CRITICAL REGRESSION TEST:
    /// The bare /profile2?symbol=SHEL returns XNYS (US ADR listing).
    /// But Zanthea intends the LSE listing (SHEL.L). Since we try
    /// exchange-qualified candidates first, the quote request goes to
    /// SHEL.L — NOT the bare SHEL ADR symbol.
    #[tokio::test]
    async fn fetch_quotes_uses_qualified_symbol_not_bare_profile_adrm() {
        let mock_server = MockServer::start().await;

        // IMPORTANT: /profile2?symbol=SHEL returns XNYS (US ADR — misleading!)
        // This mock should NOT be used for quote resolution.
        let misleading_profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "XNYS",
            "ipo": "",
            "marketCapitalization": 0,
            "name": "Shell plc ADR",
            "phone": "",
            "shareOutstanding": 0,
            "ticker": "SHEL",
            "weburl": "",
            "finnhubIndustry": ""
        }"#;

        // /profile2?symbol=SHEL.L returns LSE (correct local listing)
        let lse_profile = r#"{
            "country": "GB",
            "currency": "GBP",
            "exchange": "LONDON STOCK EXCHANGE",
            "ipo": "2005-07-01",
            "marketCapitalization": 45000000.0,
            "name": "Shell plc",
            "phone": "",
            "shareOutstanding": 7000.0,
            "ticker": "SHEL",
            "weburl": "https://www.shell.com",
            "finnhubIndustry": "Oil & Gas"
        }"#;

        // The LSE quote — GBP ~26.50 (not the USD ADR ~96)
        let lse_quote = r#"{"c": 26.50, "d": 0.30, "dp": 1.15, "h": 26.80, "l": 26.20, "o": 26.40, "pc": 26.20, "t": 1726000000}"#;

        // Mock the misleading bare-ticker profile — should NOT be used for quote
        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "SHEL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(misleading_profile))
            .mount(&mock_server)
            .await;

        // Mock SHEL.L profile — first candidate that has non-empty exchange
        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_profile))
            .mount(&mock_server)
            .await;

        // Mock SHEL.L quote — this is what should be called
        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_quote))
            .mount(&mock_server)
            .await;

        // Mock SHEL.L metric
        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{"metric": {"52WeekHigh": 30.0, "52WeekLow": 22.0, "beta": 1.1, "peTTM": 12.0}}"#
            ))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_quotes(&["SHEL".to_string()]).await.unwrap();
        assert_eq!(result.len(), 1, "should return exactly 1 quote");
        let q = &result[0];
        assert_eq!(
            q.current_price, 26.50,
            "price must be LSE GBP 26.50, not US ADR ~96"
        );
        assert_eq!(
            q.currency,
            Some(CurrencyCode::GBP),
            "currency must be GBP for LSE listing"
        );
        assert_eq!(
            q.unit,
            crate::models::money_value::MoneyUnit::Standard,
            "LSE prices are in GBP major units, not GBX pence"
        );
    }

    /// EQNR regression: bare /profile2?symbol=EQNR returns XNYS (ADR),
    /// but we resolve to EQNR.OL (Oslo) by trying qualified candidates first.
    #[tokio::test]
    async fn fetch_quotes_eqnr_resolves_to_oslo_not_adr() {
        let mock_server = MockServer::start().await;

        let misleading_profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "XNYS",
            "ipo": "",
            "marketCapitalization": 0,
            "name": "Equinor ASA ADR",
            "phone": "",
            "shareOutstanding": 0,
            "ticker": "EQNR",
            "weburl": "",
            "finnhubIndustry": ""
        }"#;

        let oslo_profile = r#"{
            "country": "NO",
            "currency": "NOK",
            "exchange": "OSLO BORS ASA",
            "ipo": "2003-10-31",
            "marketCapitalization": 989291.916714,
            "name": "Equinor ASA",
            "phone": "",
            "shareOutstanding": 1015.5,
            "ticker": "EQNR",
            "weburl": "https://www.equinor.com",
            "finnhubIndustry": "Oil & Gas"
        }"#;

        let oslo_quote = r#"{"c": 405.0, "d": -4.4, "dp": -1.19, "h": 425.0, "l": 380.0, "o": 410.0, "pc": 410.0, "t": 1726000000}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "EQNR"))
            .respond_with(ResponseTemplate::new(200).set_body_string(misleading_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "EQNR.OL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(oslo_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "EQNR.OL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(oslo_quote))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "EQNR.OL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(
                r#"{"metric": {"52WeekHigh": 425.5, "52WeekLow": 226.4, "beta": 1.96, "peTTM": 8.5}}"#
            ))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_quotes(&["EQNR".to_string()]).await.unwrap();
        assert_eq!(result.len(), 1);
        let q = &result[0];
        assert_eq!(
            q.current_price, 405.0,
            "price must be Oslo NOK 405.0, not US ADR ~44.80"
        );
        assert_eq!(
            q.currency,
            Some(CurrencyCode::NOK),
            "currency must be NOK for Oslo listing"
        );
    }

    /// AZN regression: resolves to AZN.L (London), not XNYS ADR.
    #[tokio::test]
    async fn fetch_quotes_azn_resolves_to_lse() {
        let mock_server = MockServer::start().await;

        let misleading_profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "XNYS",
            "name": "AstraZeneca PLC ADR",
            "ticker": "AZN"
        }"#;

        let lse_profile = r#"{
            "country": "GB",
            "currency": "GBP",
            "exchange": "LONDON STOCK EXCHANGE",
            "name": "AstraZeneca PLC",
            "ticker": "AZN"
        }"#;

        let lse_quote = r#"{"c": 135.0, "d": 1.0, "dp": 0.74, "h": 136.0, "l": 133.0, "o": 134.0, "pc": 134.0, "t": 1726000000}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "AZN"))
            .respond_with(ResponseTemplate::new(200).set_body_string(misleading_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "AZN.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "AZN.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_quote))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "AZN.L"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_string(r#"{"metric": {"52WeekHigh": 160.0, "52WeekLow": 110.0}}"#),
            )
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_quotes(&["AZN".to_string()]).await.unwrap();
        assert_eq!(result.len(), 1);
        let q = &result[0];
        assert_eq!(q.current_price, 135.0);
        assert_eq!(q.currency, Some(CurrencyCode::GBP));
    }

    /// ASML resolves to ASML.AS (Amsterdam), not a US listing.
    #[tokio::test]
    async fn fetch_quotes_asml_resolves_to_amsterdam() {
        let mock_server = MockServer::start().await;

        let misleading_profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "XNYS",
            "name": "ASML Holding ADR",
            "ticker": "ASML"
        }"#;

        let ams_profile = r#"{
            "country": "NL",
            "currency": "EUR",
            "exchange": "EURONEXT AMSTERDAM",
            "name": "ASML Holding NV",
            "ticker": "ASML"
        }"#;

        let ams_quote = r#"{"c": 750.0, "d": 5.0, "dp": 0.67, "h": 755.0, "l": 740.0, "o": 745.0, "pc": 745.0, "t": 1726000000}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "ASML"))
            .respond_with(ResponseTemplate::new(200).set_body_string(misleading_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "ASML.AS"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ams_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "ASML.AS"))
            .respond_with(ResponseTemplate::new(200).set_body_string(ams_quote))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_quotes(&["ASML".to_string()]).await.unwrap();
        assert_eq!(result.len(), 1);
        let q = &result[0];
        assert_eq!(q.current_price, 750.0);
        assert_eq!(q.currency, Some(CurrencyCode::EUR));
    }

    /// US stock: AAPL with XNAS exchange stays bare (no suffix).
    #[tokio::test]
    async fn fetch_quotes_us_stock_stays_bare() {
        let mock_server = MockServer::start().await;

        let profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "NASDAQ",
            "ipo": "1976-12-12",
            "marketCapitalization": 2500000.0,
            "name": "Apple Inc.",
            "phone": "",
            "shareOutstanding": 15000.0,
            "ticker": "AAPL",
            "weburl": "https://www.apple.com",
            "finnhubIndustry": "Technology"
        }"#;

        let quote_body = r#"{"c": 150.0, "d": 2.0, "dp": 1.33, "h": 151.0, "l": 149.0, "o": 148.0, "pc": 148.0, "t": 1726000000}"#;

        // Only mock bare AAPL — no qualified candidates should succeed
        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_quotes(&["AAPL".to_string()]).await.unwrap();
        assert_eq!(result.len(), 1);
        let q = &result[0];
        assert_eq!(q.current_price, 150.0);
        assert_eq!(q.currency, Some(CurrencyCode::USD));
    }

    /// fetch_asset_details with SHEL: bare /profile2 returns XNYS (ADR),
    /// but we resolve to SHEL.L (LSE) via candidate probing.
    #[tokio::test]
    async fn fetch_asset_details_shel_uses_lse_not_adr() {
        let mock_server = MockServer::start().await;

        let misleading_profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "XNYS",
            "name": "Shell plc ADR",
            "ticker": "SHEL",
            "finnhubIndustry": ""
        }"#;

        let lse_profile = r#"{
            "country": "GB",
            "currency": "GBP",
            "exchange": "LONDON STOCK EXCHANGE",
            "ipo": "2005-07-01",
            "marketCapitalization": 45000000.0,
            "name": "Shell plc",
            "phone": "",
            "shareOutstanding": 7000.0,
            "ticker": "SHEL",
            "weburl": "https://www.shell.com",
            "finnhubIndustry": "Oil & Gas"
        }"#;

        let lse_quote = r#"{"c": 26.50, "d": 0.30, "dp": 1.15, "h": 26.80, "l": 26.20, "o": 26.40, "pc": 26.20, "t": 1726000000}"#;

        let lse_metric =
            r#"{"metric": {"52WeekHigh": 30.0, "52WeekLow": 22.0, "beta": 1.1, "peTTM": 12.0}}"#;

        // Bare profile returns XNYS — misleading, should NOT be used
        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "SHEL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(misleading_profile))
            .mount(&mock_server)
            .await;

        // SHEL.L profile — LSE
        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_profile))
            .mount(&mock_server)
            .await;

        // Quote and metric for SHEL.L
        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_quote))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_metric))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("SHEL", "SHEL").await.unwrap();
        assert!(result.is_some());
        let details = result.unwrap();

        assert_eq!(details.exchange, Some("LONDON STOCK EXCHANGE".to_string()));
        assert_eq!(details.currency, Some(CurrencyCode::GBP));
        assert_eq!(details.current_price, Some(26.50));
        assert_eq!(
            details.unit,
            crate::models::money_value::MoneyUnit::Standard
        );
        assert_eq!(details.week_52_high, Some(30.0));
        assert_eq!(details.week_52_low, Some(22.0));
    }

    /// Regression test for Bug 2: when Finnhub resolves an input symbol to a
    /// qualified provider-native symbol (e.g. SHEL → SHEL.L), the returned
    /// AssetDetails must carry `provider_id == resolved_sym`, not the original
    /// input `symbol`. Using the original input violates the provider identity
    /// invariant and causes downstream cache-key mismatches.
    #[tokio::test]
    async fn fetch_asset_details_provider_id_uses_resolved_symbol_not_input() {
        let mock_server = MockServer::start().await;

        let misleading_profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "XNYS",
            "name": "Shell plc ADR",
            "ticker": "SHEL",
            "finnhubIndustry": ""
        }"#;

        let lse_profile = r#"{
            "country": "GB",
            "currency": "GBP",
            "exchange": "LONDON STOCK EXCHANGE",
            "ipo": "2005-07-01",
            "marketCapitalization": 45000000.0,
            "name": "Shell plc",
            "phone": "",
            "shareOutstanding": 7000.0,
            "ticker": "SHEL",
            "weburl": "https://www.shell.com",
            "finnhubIndustry": "Oil & Gas"
        }"#;

        let lse_quote = r#"{"c": 26.50, "d": 0.30, "dp": 1.15, "h": 26.80, "l": 26.20, "o": 26.40, "pc": 26.20, "t": 1726000000}"#;

        let lse_metric =
            r#"{"metric": {"52WeekHigh": 30.0, "52WeekLow": 22.0, "beta": 1.1, "peTTM": 12.0}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "SHEL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(misleading_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_quote))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "SHEL.L"))
            .respond_with(ResponseTemplate::new(200).set_body_string(lse_metric))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("SHEL", "SHEL").await.unwrap();
        assert!(result.is_some());
        let details = result.unwrap();

        assert_eq!(
            details.provider_id, "SHEL.L",
            "provider_id must be the resolved symbol SHEL.L, not the input SHEL"
        );
    }

    /// Regression test for Bug 2 (bare US ticker case): when the input symbol
    /// is already the Finnhub-native symbol (no qualification needed), the
    /// returned `provider_id` must equal that symbol.
    #[tokio::test]
    async fn fetch_asset_details_provider_id_bare_us_symbol() {
        let mock_server = MockServer::start().await;

        let profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "NASDAQ",
            "ipo": "1976-12-12",
            "marketCapitalization": 2500000.0,
            "name": "Apple Inc.",
            "phone": "",
            "shareOutstanding": 15000.0,
            "ticker": "AAPL",
            "weburl": "https://www.apple.com",
            "finnhubIndustry": "Technology"
        }"#;

        let quote_body = r#"{"c": 150.0, "d": 2.0, "dp": 1.33, "h": 151.0, "l": 149.0, "o": 148.0, "pc": 148.0, "t": 1726000000}"#;

        let metric_body = r#"{"metric": {"52WeekHigh": 230.0, "52WeekLow": 160.0, "beta": 1.2, "peTTM": 28.0}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "AAPL"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("AAPL", "AAPL").await.unwrap();
        assert!(result.is_some());
        let details = result.unwrap();

        assert_eq!(
            details.provider_id, "AAPL",
            "provider_id must be AAPL for bare US ticker resolved to itself"
        );
    }

    #[test]
    fn test_is_valid_finnhub_exchange_suffix_accepts_known_exchanges() {
        assert!(is_valid_finnhub_exchange_suffix("ASML.AS"));
        assert!(is_valid_finnhub_exchange_suffix("SHEL.L"));
        assert!(is_valid_finnhub_exchange_suffix("EQNR.OL"));
        assert!(is_valid_finnhub_exchange_suffix("SAN.PA"));
        assert!(is_valid_finnhub_exchange_suffix("ABC.TO"));
    }

    #[test]
    fn test_is_valid_finnhub_exchange_suffix_accepts_single_char_suffixes() {
        assert!(is_valid_finnhub_exchange_suffix("SHEL.L"));
        assert!(is_valid_finnhub_exchange_suffix("ABC.F"));
        assert!(is_valid_finnhub_exchange_suffix("ABC.T"));
        assert!(is_valid_finnhub_exchange_suffix("ABC.S"));
    }

    #[test]
    fn test_is_valid_finnhub_exchange_suffix_rejects_non_exchange_dots() {
        assert!(!is_valid_finnhub_exchange_suffix("BRK.B"));
        assert!(!is_valid_finnhub_exchange_suffix("GOOV.A"));
        assert!(!is_valid_finnhub_exchange_suffix("FOO.Z"));
        assert!(!is_valid_finnhub_exchange_suffix("random.dotted.symbol"));
    }

    #[test]
    fn test_is_valid_finnhub_exchange_suffix_rejects_no_dot() {
        assert!(!is_valid_finnhub_exchange_suffix("AAPL"));
        assert!(!is_valid_finnhub_exchange_suffix(""));
    }

    #[test]
    fn test_is_valid_finnhub_exchange_suffix_case_insensitive() {
        assert!(is_valid_finnhub_exchange_suffix("asml.as"));
        assert!(is_valid_finnhub_exchange_suffix("asml.AS"));
        assert!(is_valid_finnhub_exchange_suffix("shel.l"));
        assert!(is_valid_finnhub_exchange_suffix("eqnr.ol"));
    }

    #[test]
    fn candidate_symbols_tries_bare_first_for_known_etfs() {
        let candidates = candidate_symbols("GLD");
        assert_eq!(candidates.first(), Some(&"GLD".to_string()));
        assert!(candidates.contains(&"GLD.L".to_string()));
        assert!(candidates.contains(&"GLD.OL".to_string()));
    }

    #[test]
    fn candidate_symbols_does_not_try_bare_first_for_unknown_tickers() {
        let candidates = candidate_symbols("SHEL");
        assert_ne!(candidates.first(), Some(&"SHEL".to_string()));
        assert!(candidates.iter().all(|c| c.contains('.')));
    }

    #[test]
    fn candidate_symbols_bare_first_for_spy_qqq() {
        for ticker in &["SPY", "QQQ", "VTI", "SLV", "GDX"] {
            let candidates = candidate_symbols(ticker);
            assert_eq!(
                candidates.first(),
                Some(&ticker.to_string()),
                "first candidate for {} must be the bare symbol",
                ticker
            );
        }
    }

    #[tokio::test]
    async fn asset_metadata_maps_etp_type_to_etf() {
        // Regression test: Finnhub /search returns type "ETP" for ETFs like DGRO,
        // ESGU, and AGGM. These must map to AssetClass::Etf, not Stock or Other.
        let mock_server = MockServer::start().await;

        let search_body = r#"{
            "count": 3,
            "result": [
                {"description": "iShares Core Dividend Growth", "symbol": "DGRO", "type": "ETP"},
                {"description": "iShares MSCI USA ESG Select", "symbol": "ESGU", "type": "ETP"},
                {"description": "iShares Core U.S. Aggregate Bond", "symbol": "AGGM", "type": "ETP"},
                {"description": "Apple Inc.", "symbol": "AAPL", "type": "Common Stock"},
                {"description": "SPDR S&P 500", "symbol": "SPY", "type": "ETF"}
            ]
        }"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/search"))
            .respond_with(ResponseTemplate::new(200).set_body_string(search_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let results = provider.asset_metadata("DGRO").await.unwrap();

        assert!(results.len() >= 5, "should return at least 5 results");

        for (ticker, expected_type) in &[
            ("DGRO", AssetClass::Etf),
            ("ESGU", AssetClass::Etf),
            ("AGGM", AssetClass::Etf),
            ("SPY", AssetClass::Etf),
            ("AAPL", AssetClass::Other),
        ] {
            let found = results.iter().find(|r| r.ticker == *ticker);
            assert!(found.is_some(), "result for {} must be present", ticker);
            let meta = found.unwrap();
            assert_eq!(
                meta.asset_class, *expected_type,
                "ticker {} type must be {:?} (type field from Finnhub: {:?})",
                ticker, expected_type, meta
            );
        }
    }

    #[tokio::test]
    async fn catalog_maps_etp_type_to_etf() {
        // Regression test: Finnhub /stock/symbol returns type "ETP" for ETFs.
        // The catalog path must map these to AssetClass::Etf.
        let mock_server = MockServer::start().await;

        let catalog_body = r#"[
            {"description": "iShares Core Dividend Growth", "symbol": "DGRO", "type": "ETP", "currency": "USD"},
            {"description": "Apple Inc.", "symbol": "AAPL", "type": "Common Stock", "currency": "USD"}
        ]"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/symbol"))
            .respond_with(ResponseTemplate::new(200).set_body_string(catalog_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let results = provider.catalog().await.unwrap();

        let dgro = results.iter().find(|r| r.ticker == "DGRO");
        assert!(dgro.is_some(), "DGRO must be in catalog results");
        assert_eq!(
            dgro.unwrap().asset_class,
            AssetClass::Etf,
            "DGRO (ETP type) must map to AssetClass::Etf in catalog"
        );

        let aapl = results.iter().find(|r| r.ticker == "AAPL");
        assert!(aapl.is_some(), "AAPL must be in catalog results");
        assert_eq!(
            aapl.unwrap().asset_class,
            AssetClass::Stock,
            "AAPL (Common Stock type) maps to Stock in catalog"
        );
    }

    #[tokio::test]
    async fn fetch_asset_details_normalizes_shares_outstanding_from_millions() {
        let mock_server = MockServer::start().await;

        let profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "NASDAQ",
            "ipo": "1976-12-12",
            "marketCapitalization": 2500000.0,
            "name": "Test Co",
            "phone": "",
            "shareOutstanding": 1500.0,
            "ticker": "TEST",
            "weburl": "https://www.test.com",
            "finnhubIndustry": "Technology"
        }"#;

        let quote_body = r#"{"c": 100.0, "d": 1.0, "dp": 1.0, "h": 101.0, "l": 99.0, "o": 99.0, "pc": 99.0, "t": 1726000000}"#;
        let metric_body = r#"{"metric": {"52WeekHigh": 150.0, "52WeekLow": 50.0, "beta": 1.2}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "TEST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "TEST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "TEST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("TEST", "TEST").await.unwrap();
        assert!(result.is_some());
        let details = result.unwrap();

        assert_eq!(
            details.shares_outstanding,
            Some(1_500_000_000.0),
            "Finnhub shareOutstanding=1500.0 (millions) must be normalized to 1,500,000,000 absolute shares"
        );
    }

    #[tokio::test]
    async fn fetch_asset_details_shares_outstanding_none_when_absent() {
        let mock_server = MockServer::start().await;

        let profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "NASDAQ",
            "ipo": "1976-12-12",
            "marketCapitalization": 2500000.0,
            "name": "Test Co",
            "phone": "",
            "ticker": "TEST",
            "weburl": "https://www.test.com",
            "finnhubIndustry": "Technology"
        }"#;

        let quote_body = r#"{"c": 100.0, "d": 1.0, "dp": 1.0, "h": 101.0, "l": 99.0, "o": 99.0, "pc": 99.0, "t": 1726000000}"#;
        let metric_body = r#"{"metric": {"52WeekHigh": 150.0, "52WeekLow": 50.0, "beta": 1.2}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "TEST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "TEST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "TEST"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("TEST", "TEST").await.unwrap();
        assert!(result.is_some());
        let details = result.unwrap();

        assert_eq!(
            details.shares_outstanding,
            None,
            "Missing shareOutstanding must remain None, not zero"
        );
    }

    #[tokio::test]
    async fn fetch_asset_details_normalizes_market_cap_and_shares_consistent() {
        let mock_server = MockServer::start().await;

        let profile = r#"{
            "country": "US",
            "currency": "USD",
            "exchange": "NASDAQ",
            "ipo": "2010-01-01",
            "marketCapitalization": 2500000.0,
            "name": "Big Corp",
            "phone": "",
            "shareOutstanding": 100.0,
            "ticker": "BIG",
            "weburl": "https://www.big.com",
            "finnhubIndustry": "Technology"
        }"#;

        let quote_body = r#"{"c": 250.0, "d": 1.0, "dp": 0.4, "h": 251.0, "l": 249.0, "o": 249.0, "pc": 249.0, "t": 1726000000}"#;
        let metric_body = r#"{"metric": {"52WeekHigh": 300.0, "52WeekLow": 100.0, "beta": 1.5}}"#;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/profile2"))
            .and(query_param("symbol", "BIG"))
            .respond_with(ResponseTemplate::new(200).set_body_string(profile))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/quote"))
            .and(query_param("symbol", "BIG"))
            .respond_with(ResponseTemplate::new(200).set_body_string(quote_body))
            .mount(&mock_server)
            .await;

        Mock::given(method("GET"))
            .and(path("/api/v1/stock/metric"))
            .and(query_param("symbol", "BIG"))
            .respond_with(ResponseTemplate::new(200).set_body_string(metric_body))
            .mount(&mock_server)
            .await;

        let provider = test_provider(&mock_server.uri());
        let result = provider.fetch_asset_details("BIG", "BIG").await.unwrap();
        assert!(result.is_some());
        let details = result.unwrap();

        assert_eq!(
            details.market_cap,
            Some(2_500_000_000_000.0),
            "market cap 2500000.0 (millions) must be normalized to 2.5T USD"
        );
        assert_eq!(
            details.shares_outstanding,
            Some(100_000_000.0),
            "shareOutstanding 100.0 (millions) must be normalized to 100,000,000 absolute shares"
        );
    }
}
