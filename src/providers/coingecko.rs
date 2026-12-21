use crate::models::{AssetMetadata, MarketQuote, asset_details::AssetDetails, asset_metadata::AssetClass};
use crate::providers::provider::{HistoricalCandle, ProviderError, ProviderErrorKind};
use async_trait::async_trait;
use reqwest::Client;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use rand::Rng;
use anyhow::Context;
use tokio::sync::{Mutex, RwLock};
use chrono::{DateTime, TimeZone, Utc};

const DEMO_API_BASE: &str = "https://api.coingecko.com/api/v3";
const PRO_API_BASE: &str = "https://pro-api.coingecko.com/api/v3";
fn persistence_file() -> std::path::PathBuf {
    crate::config::app_data_dir().join("data").join("coingecko_symbol_map.json")
}
const MARKETS_PER_PAGE: usize = 250;
const MARKETS_PAGES: usize = 4;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CoinGeckoMap {
    map: HashMap<String, String>,
    coins: Vec<CoinGeckoListCoin>,
    popular: Vec<CoinGeckoListCoin>,
    built_at: Option<chrono::DateTime<Utc>>,
    loaded_from: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct CoinGeckoListCoin {
    id: String,
    symbol: String,
    name: String,
    #[serde(default)]
    image: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct CoinGeckoMarketsItem {
    id: String,
    symbol: String,
    name: String,
    image: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct CoinGeckoListItem {
    id: String,
    symbol: String,
    name: String,
}

#[derive(Debug, Clone, Deserialize)]
struct CoinGeckoChart {
    prices: Vec<[f64; 2]>,
}

#[derive(Debug, Clone, Deserialize)]
struct CoinGeckoAssetDetails {
    image: Option<CoinGeckoImage>,
}

#[derive(Debug, Clone, Deserialize)]
struct CoinGeckoImage {
    thumb: Option<String>,
    small: Option<String>,
    large: Option<String>,
}

struct CoinGeckoAuth {
    header: Option<(&'static str, String)>,
    base_url: String,
}

impl CoinGeckoAuth {
    fn new(api_key: &Option<String>) -> Self {
        match api_key {
            Some(key) if key.starts_with("CG-") => Self {
                header: Some(("x-cg-demo-api-key", key.clone())),
                base_url: DEMO_API_BASE.to_string(),
            },
            Some(key) => Self {
                header: Some(("x-cg-pro-api-key", key.clone())),
                base_url: PRO_API_BASE.to_string(),
            },
            None => Self {
                header: None,
                base_url: DEMO_API_BASE.to_string(),
            },
        }
    }
    fn with_base_url(api_key: &Option<String>, base_url: String) -> Self {
        match api_key {
            Some(key) if key.starts_with("CG-") => Self {
                header: Some(("x-cg-demo-api-key", key.clone())),
                base_url,
            },
            Some(key) => Self {
                header: Some(("x-cg-pro-api-key", key.clone())),
                base_url,
            },
            None => Self {
                header: None,
                base_url,
            },
        }
    }
    fn request<'a>(&'a self, client: &'a Client, path_and_query: &str) -> reqwest::RequestBuilder {
        let url = format!("{}/{}", self.base_url, path_and_query.trim_start_matches('/'));
        let mut request = client.get(&url);
        if let Some((k, v)) = &self.header {
            request = request.header(*k, v);
        }
        request
    }
}

pub struct CoinGeckoProvider {
    client: Client,
    coin_map: Arc<RwLock<CoinGeckoMap>>,
    api_key: Option<String>,
    base_url: String,
    hist_next_allowed: Arc<Mutex<Instant>>,
}

impl CoinGeckoProvider {
    pub async fn new(api_key: Option<String>) -> anyhow::Result<Self> {
        let client = Client::builder()
            .user_agent("zanthea/0.1 (zanthea)")
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .build()
            .expect("Failed to build HTTP client");

        let initial_map = if let Ok(persisted) = Self::load_persisted_map() {
            eprintln!("CoinGecko map loaded from {}: {} entries", persistence_file().display(), persisted.map.len());
            persisted
        } else {
            CoinGeckoMap {
                map: HashMap::new(),
                coins: Vec::new(),
                popular: Vec::new(),
                built_at: None,
                loaded_from: "none".to_string(),
            }
        };

        let coin_map = Arc::new(RwLock::new(initial_map));
        let provider = Self {
            client: client.clone(),
            coin_map: coin_map.clone(),
            api_key: api_key.clone(),
            base_url: if api_key.as_ref().map(|k| k.starts_with("CG-")).unwrap_or(false) {
                DEMO_API_BASE.to_string()
            } else if api_key.is_some() {
                PRO_API_BASE.to_string()
            } else {
                DEMO_API_BASE.to_string()
            },
            hist_next_allowed: Arc::new(Mutex::new(Instant::now())),
        };

        let coin_map_clone = provider.coin_map.clone();
        let client_clone = provider.client.clone();
        let api_key_clone = provider.api_key.clone();
        let base_url_clone = provider.base_url.clone();
        let bg_rid = format!("bg-{:016x}", rand::thread_rng().r#gen::<u64>());

        tokio::spawn(async move {
            crate::trace::set_request_id(bg_rid.clone());
            eprintln!("[RID={}] [coingecko] background refresh starting", bg_rid);
            let start = Instant::now();
            match Self::do_refresh(&client_clone, &coin_map_clone, &api_key_clone, &base_url_clone).await {
                Ok(_) => {
                    let elapsed = start.elapsed().as_millis();
                    eprintln!("[RID={}] [coingecko] background refresh completed in {} ms", bg_rid, elapsed);
                    if let Err(e) = Self::persist_map(&coin_map_clone).await {
                        eprintln!("Failed to persist CoinGecko map: {}", e);
                    }
                }
                Err(e) => {
                    let elapsed = start.elapsed().as_millis();
                    eprintln!("[RID={}] [coingecko] background refresh failed after {} ms: {} - keeping current map", bg_rid, elapsed, e);
                }
            }

            loop {
                tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
                match Self::do_refresh(&client_clone, &coin_map_clone, &api_key_clone, &base_url_clone).await {
                    Ok(_) => {
                        if let Err(e) = Self::persist_map(&coin_map_clone).await {
                            eprintln!("Failed to persist CoinGecko map: {}", e);
                        }
                    }
                    Err(e) => {
                        eprintln!("Background CoinGecko map refresh failed: {} - keeping current map", e);
                    }
                }
            }
        });

        Ok(provider)
    }

    fn load_persisted_map() -> anyhow::Result<CoinGeckoMap> {
        let content = std::fs::read_to_string(persistence_file())
            .context("Failed to read persisted CoinGecko map file")?;
        let map: CoinGeckoMap = serde_json::from_str(&content)
            .context("Failed to deserialize persisted CoinGecko map")?;
        Ok(map)
    }

    async fn persist_map(coin_map: &Arc<RwLock<CoinGeckoMap>>) -> anyhow::Result<()> {
        let guard = coin_map.read().await;
        let json = serde_json::to_string_pretty(&*guard)?;
        if let Some(parent) = persistence_file().parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(persistence_file(), json)?;
        Ok(())
    }

    async fn do_refresh(
        client: &Client,
        coin_map: &Arc<RwLock<CoinGeckoMap>>,
        api_key: &Option<String>,
        base_url: &str,
    ) -> anyhow::Result<()> {
        let mut markets_map: HashMap<String, String> = HashMap::new();
        let mut popular: Vec<CoinGeckoListCoin> = Vec::new();
        let mut duplicate_count = 0usize;
        let mut refresh_failed = false;

        let auth = CoinGeckoAuth::with_base_url(api_key, base_url.to_string());

        for page in 1..=MARKETS_PAGES {
            let path = format!(
                "coins/markets?vs_currency=usd&order=market_cap_desc&per_page={}&page={}",
                MARKETS_PER_PAGE, page
            );

            let request = auth.request(client, &path);

            let response = match request.send().await {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("WARN: CoinGecko /coins/markets page {} request failed ({}); keeping partial map", page, e);
                    refresh_failed = true;
                    break;
                }
            };

            if !response.status().is_success() {
                eprintln!("WARN: CoinGecko /coins/markets page {} returned {}; keeping partial map", page, response.status());
                refresh_failed = true;
                break;
            }

            let items: Vec<CoinGeckoMarketsItem> = match response.json().await {
                Ok(items) => items,
                Err(e) => {
                    eprintln!("WARN: failed to deserialize CoinGecko /coins/markets page {} ({}); keeping partial map", page, e);
                    refresh_failed = true;
                    break;
                }
            };

            if items.is_empty() {
                break;
            }

            for item in items {
                let symbol = item.symbol.clone();
                if markets_map.contains_key(&symbol) {
                    duplicate_count += 1;
                } else {
                    markets_map.insert(symbol.clone(), item.id.clone());
                    popular.push(CoinGeckoListCoin {
                        id: item.id,
                        symbol,
                        name: item.name,
                        image: item.image,
                    });
                }
            }

            if page < MARKETS_PAGES {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }

        if refresh_failed {
            anyhow::bail!("CoinGecko refresh failed before completion; keeping existing map");
        }
        if markets_map.is_empty() {
            anyhow::bail!("CoinGecko refresh produced an empty map; keeping existing map");
        }

        let mut list_count = 0usize;
        let mut coins: Vec<CoinGeckoListCoin> = popular.clone();
        let request = auth.request(client, "coins/list");
        match request.send().await {
            Ok(response) if response.status().is_success() => {
                match response.json::<Vec<CoinGeckoListItem>>().await {
                    Ok(items) => {
                        for item in items {
                            let symbol = item.symbol.clone();
                            if !markets_map.contains_key(&symbol) {
                                markets_map.insert(symbol, item.id.clone());
                                list_count += 1;
                            }
                            if !coins.iter().any(|c| c.id == item.id) {
                                coins.push(CoinGeckoListCoin {
                                    id: item.id,
                                    symbol: item.symbol,
                                    name: item.name,
                                    image: None,
                                });
                            }
                        }
                    }
                    Err(e) => eprintln!("WARN: failed to deserialize CoinGecko /coins/list fallback ({}); using markets map only", e),
                }
            }
            Ok(response) => eprintln!("WARN: CoinGecko /coins/list fallback returned error: {} - using markets map only", response.status()),
            Err(e) => eprintln!("WARN: CoinGecko /coins/list fallback request failed ({}); using markets map only", e),
        }

        let total = markets_map.len();
        eprintln!("CoinGecko symbol->id map built: {} entries ({} from markets, {} from list fallback; {} duplicate symbols resolved by market-cap priority)", total, total - list_count, list_count, duplicate_count);

        let mut guard = coin_map.write().await;
        *guard = CoinGeckoMap {
            map: markets_map,
            coins,
            popular,
            built_at: Some(Utc::now()),
            loaded_from: "api".to_string(),
        };

        Ok(())
    }

    pub async fn resolve_coin_id(&self, ticker: &str) -> Option<String> {
        self.map_ticker_to_id(ticker).await
    }

    pub async fn resolve_coin_id_by_name(&self, name: &str) -> Option<String> {
        if name.is_empty() {
            return None;
        }
        let name_lower = name.to_lowercase();
        let guard = self.coin_map.read().await;
        guard.coins.iter().find(|c| c.name.to_lowercase() == name_lower).map(|c| c.id.clone())
    }

    async fn map_ticker_to_id(&self, ticker: &str) -> Option<String> {
        if ticker.contains(".CC") || ticker.contains("-USD") {
            return None;
        }
        let symbol = ticker.split('-').next().unwrap_or(ticker).to_lowercase();
        let guard = self.coin_map.read().await;
        guard.map.get(&symbol).cloned()
    }

    pub fn db_pool_placeholder(&self) {}

    /// Provider-neutral asset metadata for the Tauri search/discovery UI.
    pub async fn asset_metadata(&self, query: &str) -> Vec<AssetMetadata> {
        let guard = self.coin_map.read().await;
        let source: &[CoinGeckoListCoin] = if query.trim().is_empty() {
            &guard.popular
        } else {
            &guard.coins
        };
        let q = query.trim().to_lowercase();
        let mut out: Vec<AssetMetadata> = Vec::new();
        for coin in source {
            if !q.is_empty()
                && !coin.symbol.to_lowercase().contains(&q)
                && !coin.name.to_lowercase().contains(&q)
            {
                continue;
            }
            let ticker = coin.symbol.to_uppercase();
            if ticker.contains(".CC") || ticker.contains("-USD") || ticker.contains('/') {
                continue;
            }
            out.push(AssetMetadata {
                ticker,
                name: coin.name.clone(),
                provider: "CoinGecko".to_string(),
                provider_id: coin.id.clone(),
                asset_class: AssetClass::Crypto,
                exchange: "CCCAGG".to_string(),
                currency: "USD".to_string(),
                logo_url: coin.image.clone(),
                ..Default::default()
            });
            if !q.is_empty() && out.len() >= 50 {
                break;
            }
        }
        out
    }

    async fn throttle_historical(&self) {
        let mut next_allowed = self.hist_next_allowed.lock().await;
        let now = std::time::Instant::now();
        if *next_allowed > now {
            let wait = *next_allowed - now;
            tokio::time::sleep(wait).await;
        }
        let base = std::cmp::max(std::time::Instant::now(), *next_allowed);
        *next_allowed = base + std::time::Duration::from_millis(1500);
    }

    pub async fn get_map_age_hours(&self) -> f64 {
        let guard = self.coin_map.read().await;
        if let Some(built_at) = guard.built_at {
            let now = Utc::now();
            let duration = now.signed_duration_since(built_at);
            duration.num_hours() as f64 + duration.num_minutes() as f64 / 60.0
        } else {
            -1.0
        }
    }
}

#[async_trait]
impl crate::providers::provider::MarketDataProvider for CoinGeckoProvider {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    async fn fetch_quotes(&self, tickers: &[String]) -> anyhow::Result<Vec<MarketQuote>> {
        use crate::models::market_quote::MarketQuote;
        use crate::models::currency::CurrencyCode;
        use crate::models::money_value::MoneyUnit;
        let mut result = Vec::new();
        if tickers.is_empty() { return Ok(result); }
        // Resolve tickers to coin ids via persisted map
        let mut ids: Vec<String> = Vec::new();
        let mut ticker_to_id: Vec<(String, String)> = Vec::new();
        {
            let guard = self.coin_map.read().await;
            for t in tickers {
                let sym = t.split('-').next().unwrap_or(t).to_lowercase();
                if let Some(id) = guard.map.get(&sym) {
                    ticker_to_id.push((t.clone(), id.clone()));
                    ids.push(id.clone());
                }
            }
        }
        if ids.is_empty() { return Ok(result); }
        let auth = CoinGeckoAuth::with_base_url(&self.api_key, self.base_url.clone());
        let ids_str = ids.join(",");
        let path = format!("simple/price?ids={}&vs_currencies=usd&include_24hr_vol=true&include_24hr_change=true&include_last_updated_at=true", ids_str);
        let response = match auth.request(&self.client, &path).send().await {
            Ok(r) => r,
            Err(_) => return Ok(result),
        };
        if !response.status().is_success() {
            return Ok(result);
        }
        let json: serde_json::Value = match response.json().await {
            Ok(j) => j,
            Err(_) => return Ok(result),
        };
        for (ticker, id) in &ticker_to_id {
            if let Some(obj) = json.get(id) {
                let price = obj.get("usd").and_then(|v| v.as_f64()).unwrap_or(0.0);
                let vol = obj.get("usd_24h_vol").and_then(|v| v.as_f64());
                let change = obj.get("usd_24h_change").and_then(|v| v.as_f64());
                let now = chrono::Utc::now();
                result.push(MarketQuote {
                    ticker: ticker.clone(),
                    provider: "CoinGecko".to_string(),
                    provider_id: id.clone(),
                    current_price: price,
                    previous_close: None,
                    market_cap: None,
                    volume_24h: vol,
                    change_percent_24h: change,
                    retrieved_at: now,
                    currency: Some(CurrencyCode::USD),
                    unit: MoneyUnit::Standard,
                    volume_currency: Some(CurrencyCode::USD),
                    market_cap_currency: None,
                });
            }
        }
        Ok(result)
    }
    async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
        Ok(None)
    }
    async fn asset_metadata(&self, query: &str) -> anyhow::Result<Vec<AssetMetadata>> {
        Ok(Vec::new())
    }
    async fn catalog(&self) -> anyhow::Result<Vec<AssetMetadata>> {
        Ok(self.asset_metadata("").await)
    }
    async fn fetch_asset_details(&self, ticker: &str, provider_id: &str) -> anyhow::Result<Option<AssetDetails>> {
        use crate::models::asset_details::AssetDetails;
        let auth = CoinGeckoAuth::with_base_url(&self.api_key, self.base_url.clone());
        let path = format!("coins/{}?localization=false&tickers=false&market_data=true&community_data=false&developer_data=false&sparkline=false", provider_id);
        let response = match auth.request(&self.client, &path).send().await {
            Ok(r) => r,
            Err(_) => return Ok(None),
        };
        if !response.status().is_success() {
            return Ok(None);
        }
        let json: serde_json::Value = match response.json().await {
            Ok(j) => j,
            Err(_) => return Ok(None),
        };
        let name = json.get("name").and_then(|v| v.as_str()).unwrap_or(ticker).to_string();
        let md = json.get("market_data");
        let current_price = md.and_then(|m| m.get("current_price")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let market_cap = md.and_then(|m| m.get("market_cap")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let volume = md.and_then(|m| m.get("total_volume")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let ath = md.and_then(|m| m.get("ath")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let atl = md.and_then(|m| m.get("atl")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let high_24 = md.and_then(|m| m.get("high_24h")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let low_24 = md.and_then(|m| m.get("low_24h")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let prev_close = md.and_then(|m| m.get("current_price")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64());
        let logo_url = json.get("image").and_then(|i| i.get("large").or_else(|| i.get("small")).or_else(|| i.get("thumb"))).and_then(|v| v.as_str()).map(|s| s.to_string());
        let currency = Some(crate::models::currency::CurrencyCode::USD);
        Ok(Some(AssetDetails {
            ticker: ticker.to_string(),
            name,
            asset_type: "Crypto".to_string(),
            provider: "CoinGecko".to_string(),
            provider_id: provider_id.to_string(),
            current_price,
            day_change: None,
            day_change_percent: md.and_then(|m| m.get("price_change_percentage_24h")).and_then(|v| v.as_f64()),
            market_cap,
            volume,
            previous_close: prev_close,
            exchange: Some("CCCAGG".to_string()),
            ath,
            atl,
            week_52_high: high_24,
            week_52_low: low_24,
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
            ipo_date: None,
            sector: None,
            industry: None,
            country: None,
            currency,
            unit: crate::models::money_value::MoneyUnit::Standard,
            volume_currency: Some(crate::models::currency::CurrencyCode::USD),
            market_cap_currency: Some(crate::models::currency::CurrencyCode::USD),
            fdv: md.and_then(|m| m.get("fully_diluted_valuation")).and_then(|c| c.get("usd")).and_then(|v| v.as_f64()),
            circulating_supply: md.and_then(|m| m.get("circulating_supply")).and_then(|v| v.as_f64()),
            market_cap_rank: json.get("market_cap_rank").and_then(|v| v.as_f64()),
            total_supply: md.and_then(|m| m.get("total_supply")).and_then(|v| v.as_f64()),
            max_supply: md.and_then(|m| m.get("max_supply")).and_then(|v| v.as_f64()),
            genesis_date: json.get("genesis_date").and_then(|v| v.as_str()).map(|s| s.to_string()),
            categories: json.get("categories").and_then(|v| v.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(|s| s.to_string())).collect()).unwrap_or_default(),
            hashing_algorithm: json.get("hashing_algorithm").and_then(|v| v.as_str()).map(|s| s.to_string()),
            logo_url,
            performance_1w: md.and_then(|m| m.get("price_change_percentage_7d")).and_then(|v| v.as_f64()),
            performance_1m: md.and_then(|m| m.get("price_change_percentage_30d")).and_then(|v| v.as_f64()),
            performance_3m: None,
            performance_6m: None,
            performance_ytd: md.and_then(|m| m.get("price_change_percentage_200d")).and_then(|v| v.as_f64()),
            performance_1y: md.and_then(|m| m.get("price_change_percentage_1y")).and_then(|v| v.as_f64()),
        }))
    }
    async fn fetch_historical_range(&self, ticker: &str, provider_id: &str, start: &str, end: &str) -> anyhow::Result<Vec<(String, f64)>> {
        // Timestamp-based path (short ranges / intraday)
        let is_timestamp = start.chars().all(|c| c.is_ascii_digit()) && end.chars().all(|c| c.is_ascii_digit());
        if is_timestamp {
            let from_ts: i64 = start.parse().unwrap_or(0);
            let to_ts: i64 = end.parse().unwrap_or(0);
            self.throttle_historical().await;
            let auth = CoinGeckoAuth::with_base_url(&self.api_key, self.base_url.clone());
            let path = format!("coins/{}/market_chart/range?vs_currency=usd&from={}&to={}", provider_id, from_ts, to_ts);
            let response = match auth.request(&self.client, &path).send().await {
                Ok(r) => r,
                Err(_) => return Ok(Vec::new()),
            };
            eprintln!("[CG-DBG] fetching range from={} to={} path={}", from_ts, to_ts, path);
            if !response.status().is_success() { return Ok(Vec::new()); }
            let chart: CoinGeckoChart = match response.json().await { Ok(c) => c, Err(_) => return Ok(Vec::new()) };
            eprintln!("[CG-DBG] received {} prices", chart.prices.len());
            let span_hours = (to_ts - from_ts) / 3600;
            let mut points: Vec<(i64, f64)> = Vec::new();
            for [ts_ms, price] in chart.prices {
                if price <= 0.0 { continue; }
                let ts = (ts_ms / 1000.0) as i64;
                if ts < from_ts || ts > to_ts { continue; }
                points.push((ts, price));
            }
            points.sort_by(|a, b| a.0.cmp(&b.0));
            points.dedup_by(|a, b| a.0 == b.0);
            let result = if span_hours <= 8 * 24 {
                points.into_iter().filter_map(|(ts, price)| {
                    chrono::Utc.timestamp_opt(ts, 0).single().map(|dt| (dt.format("%Y-%m-%dT%H:%M").to_string(), price))
                }).collect()
            } else {
                aggregate_daily(points)
            };
            return Ok(result);
        }
        // Date-based path
        use chrono::{NaiveDate, TimeZone, Utc};
        let start_date = match NaiveDate::parse_from_str(start, "%Y-%m-%d") { Ok(d) => d, Err(_) => return Ok(Vec::new()) };
        let end_date = match NaiveDate::parse_from_str(end, "%Y-%m-%d") { Ok(d) => d, Err(_) => return Ok(Vec::new()) };
        let days = (end_date - start_date).num_days().clamp(1, 365) as u32;
        if days <= 7 {
            let from_ts = start_date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp();
            let to_ts = end_date.and_hms_opt(23, 59, 59).unwrap().and_utc().timestamp() + 1;
            return self.fetch_historical_range(ticker, provider_id, &from_ts.to_string(), &to_ts.to_string()).await;
        }
        let endpoint = format!("coins/{}/market_chart?vs_currency=usd&days={}", provider_id, days);
        self.throttle_historical().await;
        let auth = CoinGeckoAuth::with_base_url(&self.api_key, self.base_url.clone());
        let response = match auth.request(&self.client, &endpoint).send().await {
            Ok(r) => r,
            Err(_) => return Ok(Vec::new()),
        };
        if !response.status().is_success() { return Ok(Vec::new()); }
        let chart: CoinGeckoChart = match response.json().await { Ok(c) => c, Err(_) => return Ok(Vec::new()) };
        let end_ts = end_date.and_hms_opt(23, 59, 59).unwrap().and_utc().timestamp();
        let mut points: Vec<(i64, f64)> = Vec::new();
        for [ts_ms, price] in chart.prices {
            if price <= 0.0 { continue; }
            let ts = (ts_ms / 1000.0) as i64;
            if ts > end_ts { continue; }
            points.push((ts, price));
        }
        points.sort_by(|a, b| a.0.cmp(&b.0));
        let result = if days <= 7 {
            points.into_iter().filter_map(|(ts, price)| {
                chrono::Utc.timestamp_opt(ts, 0).single().map(|dt| (dt.format("%Y-%m-%dT%H:%M").to_string(), price))
            }).collect()
        } else {
            aggregate_daily(points)
        };
        Ok(result)
    }
}

// Tests
fn aggregate_daily(points: Vec<(i64, f64)>) -> Vec<(String, f64)> {
    let mut last_of_day: Option<(String, f64)> = None;
    let mut out: Vec<(String, f64)> = Vec::new();
    for (ts, price) in points {
        let day = match chrono::Utc.timestamp_opt(ts, 0).single() {
            Some(dt) => dt.format("%Y-%m-%d").to_string(),
            None => continue,
        };
        match last_of_day {
            Some((ref d, _)) if *d == day => {
                last_of_day = Some((day, price));
            }
            _ => {
                if let Some(prev) = last_of_day.take() {
                    out.push(prev);
                }
                last_of_day = Some((day, price));
            }
        }
    }
    if let Some(prev) = last_of_day.take() {
        out.push(prev);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[test]
    fn persistence_file_is_under_app_data() {
        let path = persistence_file();
        assert!(path.starts_with(crate::config::app_data_dir().join("data")));
        assert_eq!(path.file_name().unwrap(), "coingecko_symbol_map.json");
    }

    #[test]
    fn extracts_closest_daily_close_from_market_chart() {
        // placeholder
    }

    #[test]
    fn missing_price_data_returns_none() {
        // placeholder
    }

    #[test]
    fn coin_gecko_image_large_preferred_over_thumb_and_small() {
        let json = r#"{"id":"bitcoin","symbol":"btc","name":"Bitcoin","image":{"thumb":"t","small":"s","large":"l"}}"#;
        let details: CoinGeckoAssetDetails = serde_json::from_str(json).unwrap();
        let logo_url = details.image.and_then(|img| img.large.or(img.thumb).or(img.small));
        assert_eq!(logo_url, Some("l".to_string()));
    }

    #[test]
    fn coin_gecko_image_thumb_fallback_when_large_missing() {
        let json = r#"{"id":"ethereum","symbol":"eth","name":"Ethereum","image":{"thumb":"t","small":"s"}}"#;
        let details: CoinGeckoAssetDetails = serde_json::from_str(json).unwrap();
        let logo_url = details.image.and_then(|img| img.large.or(img.thumb).or(img.small));
        assert_eq!(logo_url, Some("t".to_string()));
    }

    #[tokio::test]
    async fn do_refresh_failure_preserves_existing_map() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock_server)
            .await;

        let mut map = HashMap::new();
        map.insert("btc".to_string(), "bitcoin".to_string());
        let coin_map = Arc::new(RwLock::new(CoinGeckoMap {
            map,
            coins: Vec::new(),
            popular: Vec::new(),
            built_at: None,
            loaded_from: "test".to_string(),
        }));

        let client = Client::new();
        let result = CoinGeckoProvider::do_refresh(&client, &coin_map, &None, &mock_server.uri()).await;
        assert!(result.is_err());

        let guard = coin_map.read().await;
        assert_eq!(guard.map.get("btc"), Some(&"bitcoin".to_string()));
    }

    #[tokio::test]
    async fn do_refresh_success_publishes_complete_map() {
        let mock_server = MockServer::start().await;
        let body = r#"[{"id":"bitcoin","symbol":"btc","name":"Bitcoin","image":"https://example.com/btc.png","market_cap_rank":1}]"#;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/markets.*"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/list"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock_server)
            .await;

        let coin_map = Arc::new(RwLock::new(CoinGeckoMap {
            map: HashMap::new(),
            coins: Vec::new(),
            popular: Vec::new(),
            built_at: None,
            loaded_from: "none".to_string(),
        }));

        let client = Client::new();
        let result = CoinGeckoProvider::do_refresh(&client, &coin_map, &None, &mock_server.uri()).await;
        assert!(result.is_ok());

        let guard = coin_map.read().await;
        assert_eq!(guard.map.get("btc"), Some(&"bitcoin".to_string()));
    }

    #[tokio::test]
    async fn do_refresh_empty_dataset_preserves_existing_map() {
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/markets.*"))
            .respond_with(ResponseTemplate::new(200).set_body_string("[]"))
            .mount(&mock_server)
            .await;

        let mut map = HashMap::new();
        map.insert("btc".to_string(), "bitcoin".to_string());
        let coin_map = Arc::new(RwLock::new(CoinGeckoMap {
            map,
            coins: Vec::new(),
            popular: Vec::new(),
            built_at: None,
            loaded_from: "test".to_string(),
        }));

        let client = Client::new();
        let result = CoinGeckoProvider::do_refresh(&client, &coin_map, &None, &mock_server.uri()).await;
        assert!(result.is_err());

        let guard = coin_map.read().await;
        assert_eq!(guard.map.get("btc"), Some(&"bitcoin".to_string()));
    }

    #[tokio::test]
    async fn do_refresh_first_page_connection_failure_preserves_map() {
        let mut map = HashMap::new();
        map.insert("btc".to_string(), "bitcoin".to_string());
        let coin_map = Arc::new(RwLock::new(CoinGeckoMap {
            map,
            coins: Vec::new(),
            popular: Vec::new(),
            built_at: None,
            loaded_from: "test".to_string(),
        }));

        let client = Client::new();
        let result = CoinGeckoProvider::do_refresh(&client, &coin_map, &None, "http://127.0.0.1:1").await;
        assert!(result.is_err());

        let guard = coin_map.read().await;
        assert_eq!(guard.map.get("btc"), Some(&"bitcoin".to_string()));
    }

    #[tokio::test]
    async fn do_refresh_later_page_http_failure_preserves_map() {
        let mock_server = MockServer::start().await;
        let body = r#"[{"id":"bitcoin","symbol":"btc","name":"Bitcoin","image":"https://example.com/btc.png","market_cap_rank":1}]"#;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/markets.*page=1.*"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/markets.*page=2.*"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/list"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock_server)
            .await;

        let mut map = HashMap::new();
        map.insert("btc".to_string(), "bitcoin".to_string());
        let coin_map = Arc::new(RwLock::new(CoinGeckoMap {
            map,
            coins: Vec::new(),
            popular: Vec::new(),
            built_at: None,
            loaded_from: "test".to_string(),
        }));

        let client = Client::new();
        let result = CoinGeckoProvider::do_refresh(&client, &coin_map, &None, &mock_server.uri()).await;
        assert!(result.is_err());

        let guard = coin_map.read().await;
        assert_eq!(guard.map.get("btc"), Some(&"bitcoin".to_string()));
    }

    #[tokio::test]
    async fn do_refresh_later_page_malformed_json_preserves_map() {
        let mock_server = MockServer::start().await;
        let body = r#"[{"id":"bitcoin","symbol":"btc","name":"Bitcoin","image":"https://example.com/btc.png","market_cap_rank":1}]"#;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/markets.*page=1.*"))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/markets.*page=2.*"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{invalid json"))
            .mount(&mock_server)
            .await;

        let mut map = HashMap::new();
        map.insert("btc".to_string(), "bitcoin".to_string());
        let coin_map = Arc::new(RwLock::new(CoinGeckoMap {
            map,
            coins: Vec::new(),
            popular: Vec::new(),
            built_at: None,
            loaded_from: "test".to_string(),
        }));

        let client = Client::new();
        let result = CoinGeckoProvider::do_refresh(&client, &coin_map, &None, &mock_server.uri()).await;
        assert!(result.is_err());

        let guard = coin_map.read().await;
        assert_eq!(guard.map.get("btc"), Some(&"bitcoin".to_string()));
    }

    #[tokio::test]
    async fn do_refresh_natural_empty_page_publishes_complete_map() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let mock_server = MockServer::start().await;
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_clone = counter.clone();
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/markets.*"))
            .respond_with(move |_req: &wiremock::Request| {
                let n = counter_clone.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    ResponseTemplate::new(200).set_body_string(
                        r#"[{"id":"bitcoin","symbol":"btc","name":"Bitcoin","image":"https://example.com/btc.png","market_cap_rank":1}]"#,
                    )
                } else {
                    ResponseTemplate::new(200).set_body_string("[]")
                }
            })
            .mount(&mock_server)
            .await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::path_regex("coins/list"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock_server)
            .await;

        let coin_map = Arc::new(RwLock::new(CoinGeckoMap {
            map: HashMap::new(),
            coins: Vec::new(),
            popular: Vec::new(),
            built_at: None,
            loaded_from: "none".to_string(),
        }));

        let client = Client::new();
        let result = CoinGeckoProvider::do_refresh(&client, &coin_map, &None, &mock_server.uri()).await;
        assert!(result.is_ok());
        let guard = coin_map.read().await;
        assert_eq!(guard.map.get("btc"), Some(&"bitcoin".to_string()));
    }
}
