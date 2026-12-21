use crate::models::MarketQuote;
use crate::providers::MarketDataProvider;
use crate::providers::coingecko::CoinGeckoProvider;
use async_trait::async_trait;
use chrono::TimeZone;
use reqwest::Client;
use serde::Deserialize;
use std::any::Any;
use std::sync::Arc;

/// Default CoinCap REST base. CoinCap's legacy keyless v2 host
/// (`api.coincap.io`) has been sunset; the current API is served from
/// `rest.coincap.io/v3` and requires an API key sent as a Bearer token.
/// The base is overridable (via `COINCAP_BASE_URL`) so the endpoint can be
/// pointed at a mock in tests or swapped without a code change.
const DEFAULT_BASE_URL: &str = "https://rest.coincap.io/v3";

/// A single point from CoinCap's `/assets/{id}/history` response.
#[derive(Debug, Deserialize)]
struct CoinCapHistoryPoint {
    /// USD price as a string (CoinCap returns numbers as strings).
    #[serde(rename = "priceUsd")]
    price_usd: Option<String>,
    /// UNIX timestamp in milliseconds.
    time: i64,
}

#[derive(Debug, Deserialize)]
struct CoinCapHistoryResponse {
    #[serde(default)]
    data: Vec<CoinCapHistoryPoint>,
}

/// Historical-crypto fallback provider backed by CoinCap.
///
/// This provider ONLY serves historical crypto closes (canonical tickers
/// like `BTC`, `ETH`). It is intended to sit *after* CoinGecko in the
/// resolver so it is consulted only when CoinGecko fails (e.g. HTTP 429).
///
/// It reuses CoinGecko's already-built symbol→id map to turn a ticker like
/// `ETH` into a coin id, then adapts the handful of ids where
/// CoinCap's id differs from CoinGecko's. No separate/duplicated symbol
/// table is maintained.
#[derive(Clone)]
pub struct CoinCapProvider {
    client: Client,
    /// Reused for ticker→id resolution (shared, already-built map).
    coingecko: Arc<CoinGeckoProvider>,
    /// CoinCap API key (Bearer). When absent the provider cannot reach the
    /// current CoinCap API and will genuinely return `None` (never fake data).
    api_key: Option<String>,
    base_url: String,
}

impl CoinCapProvider {
    pub fn new(coingecko: Arc<CoinGeckoProvider>, api_key: Option<String>) -> Self {
        let base_url =
            std::env::var("COINCAP_BASE_URL").unwrap_or_else(|_| DEFAULT_BASE_URL.to_string());
        Self {
            client: Client::builder()
                .user_agent("zanthea/0.1 (zanthea)")
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(15))
                .build()
                .expect("Failed to build CoinCap HTTP client"),
            coingecko,
            api_key,
            base_url,
        }
    }

    /// Adapt a CoinGecko coin id to CoinCap's id for the small set of assets
    /// where the two services disagree. For everything else the ids match
    /// (bitcoin, ethereum, cardano, solana, ...), so the CoinGecko id is
    /// returned unchanged — this is why we can reuse the CoinGecko map.
    fn coingecko_id_to_coincap_id(id: &str) -> String {
        match id {
            // CoinGecko "binancecoin" -> CoinCap "binance-coin"
            "binancecoin" => "binance-coin".to_string(),
            // CoinGecko "matic-network" -> CoinCap "polygon"
            "matic-network" => "polygon".to_string(),
            // CoinGecko "avalanche-2" -> CoinCap "avalanche"
            "avalanche-2" => "avalanche".to_string(),
            // CoinGecko "ripple" -> CoinCap "xrp"
            "ripple" => "xrp".to_string(),
            // CoinGecko "the-open-network" -> CoinCap "toncoin"
            "the-open-network" => "toncoin".to_string(),
            other => other.to_string(),
        }
    }

    /// Resolve a canonical crypto ticker to a CoinCap asset id, reusing
    /// CoinGecko's map.
    async fn resolve_coincap_id(&self, ticker: &str) -> Option<String> {
        let coingecko_id = self.coingecko.resolve_coin_id(ticker).await?;
        Some(Self::coingecko_id_to_coincap_id(&coingecko_id))
    }
}

#[async_trait]
impl MarketDataProvider for CoinCapProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn fetch_quotes(&self, _tickers: &[String]) -> anyhow::Result<Vec<MarketQuote>> {
        eprintln!("[market-provider] provider=CoinCap");
        // CoinCap is only wired in for historical crypto closes here.
        Ok(Vec::new())
    }

    async fn fetch_close_price(&self, ticker: &str, date: &str) -> anyhow::Result<Option<f64>> {
        eprintln!(
            "[diag][coincap] fetch_close_price ENTER ticker={:?} date={:?}",
            ticker, date
        );

        let asset_id = match self.resolve_coincap_id(ticker).await {
            Some(id) => {
                eprintln!(
                    "[diag][coincap] resolved ticker={:?} asset_id={:?}",
                    ticker, id
                );
                id
            }
            None => {
                eprintln!(
                    "[diag][coincap] returning None: no CoinCap id mapping for ticker={:?}",
                    ticker
                );
                return Ok(None);
            }
        };

        let naive = match chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d") {
            Ok(d) => d,
            Err(_) => {
                eprintln!(
                    "[diag][coincap] returning None: unparseable date={:?}",
                    date
                );
                return Ok(None);
            }
        };

        // CoinCap uses millisecond timestamps. Request a >= 2 day window so a
        // d1 point for the target day is returned, then pick the point closest
        // to the target day's midnight UTC.
        let day_start = chrono::Utc.from_utc_datetime(&naive.and_hms_opt(0, 0, 0).unwrap());
        let start_ms = (day_start - chrono::Duration::days(1)).timestamp_millis();
        let end_ms = (day_start + chrono::Duration::days(1)).timestamp_millis();
        let target_ms = day_start.timestamp_millis();

        let url = format!(
            "{}/assets/{}/history?interval=d1&start={}&end={}",
            self.base_url, asset_id, start_ms, end_ms
        );
        eprintln!("[diag][coincap] requesting URL={}", url);

        let mut request = self.client.get(&url);
        if let Some(key) = &self.api_key {
            request = request.bearer_auth(key);
        }

        let response = match request.send().await {
            Ok(r) => r,
            Err(e) => {
                // Network failure: surface it, but do not fabricate data. Return
                // an error so the resolver records a real provider failure
                // rather than a silent "no data".
                eprintln!("[diag][coincap] request error ticker={:?}: {}", ticker, e);
                anyhow::bail!("CoinCap request failed for {} on {}: {}", ticker, date, e);
            }
        };

        let status = response.status();
        eprintln!("[diag][coincap] HTTP status={}", status);

        if !status.is_success() {
            let body = response
                .text()
                .await
                .unwrap_or_else(|_| "<unreadable response body>".to_string());
            eprintln!(
                "[diag][coincap] HTTP failure status={} body={} for asset_id={:?} date={:?}",
                status, body, asset_id, date
            );
            anyhow::bail!(
                "CoinCap history returned {} for {} on {}: {}",
                status,
                ticker,
                date,
                body
            );
        }

        let history: CoinCapHistoryResponse = match response.json().await {
            Ok(h) => h,
            Err(e) => {
                eprintln!(
                    "[diag][coincap] failed to deserialize response for {:?}: {}",
                    ticker, e
                );
                anyhow::bail!(
                    "Failed to deserialize CoinCap response for {}: {}",
                    ticker,
                    e
                );
            }
        };

        eprintln!(
            "[diag][coincap] asset_id={:?} returned {} history points",
            asset_id,
            history.data.len()
        );

        // Pick the point whose timestamp is closest to the target day's
        // midnight UTC, ignoring non-positive / unparseable prices.
        let mut best: Option<(i64, f64)> = None;
        for point in &history.data {
            let price = match point
                .price_usd
                .as_deref()
                .and_then(|s| s.parse::<f64>().ok())
            {
                Some(p) if p > 0.0 => p,
                _ => continue,
            };
            let dist = (point.time - target_ms).abs();
            match best {
                Some((best_dist, _)) if dist >= best_dist => {}
                _ => best = Some((dist, price)),
            }
        }

        match best {
            Some((_, price)) => {
                eprintln!("[diag][coincap] selected historical price={}", price);
                Ok(Some(price))
            }
            None => {
                eprintln!(
                    "[diag][coincap] returning None: no valid (>0) price points for asset_id={:?}",
                    asset_id
                );
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_divergent_ids_to_coincap() {
        assert_eq!(
            CoinCapProvider::coingecko_id_to_coincap_id("binancecoin"),
            "binance-coin"
        );
        assert_eq!(
            CoinCapProvider::coingecko_id_to_coincap_id("matic-network"),
            "polygon"
        );
        assert_eq!(
            CoinCapProvider::coingecko_id_to_coincap_id("avalanche-2"),
            "avalanche"
        );
        assert_eq!(CoinCapProvider::coingecko_id_to_coincap_id("ripple"), "xrp");
    }

    #[test]
    fn passes_through_matching_ids() {
        // Majors where CoinGecko and CoinCap ids already agree.
        assert_eq!(
            CoinCapProvider::coingecko_id_to_coincap_id("bitcoin"),
            "bitcoin"
        );
        assert_eq!(
            CoinCapProvider::coingecko_id_to_coincap_id("ethereum"),
            "ethereum"
        );
        assert_eq!(
            CoinCapProvider::coingecko_id_to_coincap_id("cardano"),
            "cardano"
        );
        assert_eq!(
            CoinCapProvider::coingecko_id_to_coincap_id("solana"),
            "solana"
        );
    }

    /// Mirror of the closest-point selection so the parsing/selection logic is
    /// unit-tested without any network access.
    fn pick_closest(points: &[(i64, &str)], target_ms: i64) -> Option<f64> {
        let mut best: Option<(i64, f64)> = None;
        for (time, price_str) in points {
            let price = match price_str.parse::<f64>().ok() {
                Some(p) if p > 0.0 => p,
                _ => continue,
            };
            let dist = (time - target_ms).abs();
            match best {
                Some((best_dist, _)) if dist >= best_dist => {}
                _ => best = Some((dist, price)),
            }
        }
        best.map(|(_, p)| p)
    }

    #[test]
    fn selects_point_closest_to_target_day() {
        let target = chrono::Utc
            .from_utc_datetime(
                &chrono::NaiveDate::from_ymd_opt(2026, 7, 15)
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap(),
            )
            .timestamp_millis();

        let points = vec![
            (target - 86_400_000, "1800.5"), // day before
            (target, "1889.48"),             // exact target
            (target + 86_400_000, "1950.0"), // day after
        ];
        assert_eq!(pick_closest(&points, target), Some(1889.48));
    }

    #[test]
    fn ignores_non_positive_and_unparseable_prices() {
        let target = 0i64;
        let points = vec![(0i64, "0"), (1000i64, "-5"), (2000i64, "abc")];
        assert_eq!(pick_closest(&points, target), None);
    }
}
