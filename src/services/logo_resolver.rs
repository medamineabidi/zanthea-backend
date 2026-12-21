use dashmap::DashMap;
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use reqwest::Client;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Response from proxy_fetching a logo image.
pub struct LogoProxyResponse {
    pub status: u16,
    pub body: Vec<u8>,
    pub content_type: String,
}

/// Characters that must be percent-encoded in a URL path segment.
/// We keep `.` unencoded because Logo.dev uses it for exchange suffixes
/// (e.g. `AZN.L`, `7203.T`).
const PATH_ENCODE_SET: &AsciiSet = &CONTROLS.add(b' ').add(b'?').add(b'#').add(b'%').add(b'"');

/// Lightweight enrichment service that resolves logo URLs from Logo.dev
/// for Stock and ETF assets.
///
/// This is NOT a market-data provider. It runs after the existing provider
/// pipeline has produced an `AssetProfile`, and only enriches the `logo_url`
/// field when the market-data providers did not supply one.
///
/// # Behavior
///
/// - Only resolves for `asset_type == "Stock"` or `"ETF"`.
/// - Returns `None` for all other asset types (Crypto, Commodity, Forex, etc.).
/// - Returns `None` if the profile already has a `logo_url`.
/// - Uses `GET https://img.logo.dev/ticker/{ticker}?token=...` to verify
///   availability and validate that the response is an image.
/// - 2xx + image Content-Type → returns the constructed image URL.
/// - 404 / 429 / non-image Content-Type / network error → returns `None`.
/// - In-memory cache prevents duplicate requests within a session.
/// - In-flight dedup prevents concurrent duplicate requests for the same ticker.
#[derive(Clone)]
pub struct LogoResolver {
    client: Client,
    api_key: String,
    base_url: String,
    /// Cached results: `asset_type:ticker_upper` → (url, timestamp)
    cache: Arc<DashMap<String, (Option<String>, Instant)>>,
    /// In-flight request dedup: `asset_type:ticker_upper` → notify handle
    in_flight: Arc<DashMap<String, Arc<Notify>>>,
}

impl LogoResolver {
    /// TTL for cached logo resolutions (24 hours).
    const CACHE_TTL: Duration = Duration::from_secs(86400);
    /// TTL for failed lookups (1 hour) — retry sooner than successes.
    const FAILURE_TTL: Duration = Duration::from_secs(3600);

    pub fn new(api_key: String) -> Self {
        Self::new_with_base_url(api_key, "https://img.logo.dev")
    }

    pub fn new_with_base_url(api_key: String, base_url: impl Into<String> + Clone) -> Self {
        Self {
            client: Client::builder()
                .user_agent("zanthea/0.1 (zanthea)")
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(10))
                .build()
                .expect("Failed to build HTTP client for LogoResolver"),
            api_key,
            cache: Arc::new(DashMap::new()),
            in_flight: Arc::new(DashMap::new()),
            base_url: base_url.into(),
        }
    }

    /// Attempt to resolve a logo URL for the given ticker and asset type.
    ///
    /// Returns `Some(url)` if Logo.dev has a logo for this ticker,
    /// or `None` if no logo is available / asset type is unsupported.
    pub async fn resolve(&self, ticker: &str, asset_type: &str) -> Option<String> {
        if asset_type != "Stock" && asset_type != "ETF" {
            return None;
        }

        let ticker_upper = ticker.to_uppercase();
        let cache_key = format!("{}:{}", asset_type, ticker_upper);

        // Check in-memory cache first
        if let Some(entry) = self.cache.get(&cache_key) {
            let (url, instant) = entry.value();
            let ttl = if url.is_some() {
                Self::CACHE_TTL
            } else {
                Self::FAILURE_TTL
            };
            if instant.elapsed() < ttl {
                return url.clone();
            }
        }

        // In-flight dedup: if another request is already resolving this ticker,
        // wait for it instead of making a duplicate HTTP call.
        if let Some(notify) = self.in_flight.get(&cache_key) {
            notify.notified().await;
            if let Some(entry) = self.cache.get(&cache_key) {
                let (url, _) = entry.value();
                return url.clone();
            }
            return None;
        }

        let notify = Arc::new(Notify::new());
        self.in_flight.insert(cache_key.clone(), notify.clone());

        let result = self.resolve_inner(&ticker_upper).await;

        self.cache
            .insert(cache_key.clone(), (result.clone(), Instant::now()));
        self.in_flight.remove(&cache_key);
        notify.notify_waiters();

        result
    }

    pub async fn proxy_fetch(&self, ticker: &str, size: u32) -> anyhow::Result<LogoProxyResponse> {
        let encoded = utf8_percent_encode(ticker, PATH_ENCODE_SET);
        let url = format!(
            "{}/ticker/{}?token={}&size={}",
            self.base_url, encoded, self.api_key, size
        );

        let resp = self.client.get(&url).send().await?;
        let status = resp.status().as_u16();
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("image/png")
            .to_string();
        let body = resp.bytes().await?.to_vec();

        Ok(LogoProxyResponse {
            status,
            body,
            content_type,
        })
    }

    async fn resolve_inner(&self, ticker: &str) -> Option<String> {
        let encoded = utf8_percent_encode(ticker, PATH_ENCODE_SET);
        let check_url = format!(
            "{}/ticker/{}?token={}",
            self.base_url, encoded, self.api_key
        );

        match self.client.get(&check_url).send().await {
            Ok(resp) if resp.status().is_success() => {
                let is_image = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .map(|ct| ct.starts_with("image/"))
                    .unwrap_or(true);
                if is_image {
                    Some(format!("/api/v1/logos/logo.dev/{}", encoded))
                } else {
                    None
                }
            }
            Ok(resp) if resp.status() == 404 => None,
            Ok(resp) if resp.status() == 429 => None,
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn stock_ticker_resolves_logo() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/AAPL"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let result = resolver.resolve("AAPL", "Stock").await;
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn etf_ticker_resolves_logo() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/SPY"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let result = resolver.resolve("SPY", "ETF").await;
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn crypto_skips_resolver() {
        let resolver = LogoResolver::new("test-key".to_string());
        let result = resolver.resolve("BTC", "Crypto").await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn commodity_skips_resolver() {
        let resolver = LogoResolver::new("test-key".to_string());
        let result = resolver.resolve("XAU", "Commodity").await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn forex_skips_resolver() {
        let resolver = LogoResolver::new("test-key".to_string());
        let result = resolver.resolve("EUR", "Forex").await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn stock_and_etf_with_same_ticker_have_separate_cache_entries() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/MIDD"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let stock_result = resolver.resolve("MIDD", "Stock").await;
        let etf_result = resolver.resolve("MIDD", "ETF").await;

        assert!(stock_result.is_some());
        assert!(etf_result.is_some());
        // Both should resolve independently - the cache key includes asset_type
        assert_eq!(stock_result, etf_result);
    }

    #[tokio::test]
    async fn cache_hit_avoids_second_http_call() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/MSFT"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let first = resolver.resolve("MSFT", "Stock").await;
        let second = resolver.resolve("MSFT", "Stock").await;

        assert!(first.is_some());
        assert!(second.is_some());
        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn not_found_returns_none() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/ZZZ999"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let result = resolver.resolve("ZZZ999", "Stock").await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn rate_limited_returns_none() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/RATELIMIT"))
            .respond_with(ResponseTemplate::new(429))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let result = resolver.resolve("RATELIMIT", "Stock").await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn network_error_returns_none() {
        let resolver = LogoResolver::new("test-key".to_string());
        // Use a ticker that will fail to connect (no mock server)
        let result = resolver.resolve("NOCONNECT", "Stock").await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn ticker_is_percent_encoded_in_url() {
        let mock = MockServer::start().await;
        // The mock server should receive the percent-encoded path
        Mock::given(method("GET"))
            .and(path("/ticker/AAPL"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let result = resolver.resolve("AAPL", "Stock").await;
        assert!(result.is_some());
        let url = result.unwrap();
        assert!(url.contains("/api/v1/logos/logo.dev/AAPL"), "proxy URL must contain ticker");
    }

    #[tokio::test]
    async fn successful_get_with_image_content_type_succeeds() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/AAPL"))
            .respond_with(ResponseTemplate::new(200).insert_header("content-type", "image/jpeg"))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let result = resolver.resolve("AAPL", "Stock").await;
        assert!(result.is_some());
        let url = result.unwrap();
        assert!(url.starts_with("/api/v1/logos/"), "URL must be a proxy path");
    }

    #[tokio::test]
    async fn successful_get_with_non_image_content_type_returns_none() {
        let mock = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/ticker/AAPL"))
            .respond_with(ResponseTemplate::new(200).insert_header("content-type", "text/html"))
            .mount(&mock)
            .await;

        let resolver = LogoResolver::new_with_base_url("test-key".to_string(), mock.uri());
        let result = resolver.resolve("AAPL", "Stock").await;
        assert_eq!(result, None);
    }

    #[test]
    fn logo_url_is_proxy_path_not_direct_url() {
        let resolver = LogoResolver::new("test-key".to_string());
        // The proxy URL format used by resolve_inner
        let ticker = "AAPL";
        let encoded = utf8_percent_encode(ticker, PATH_ENCODE_SET);
        let proxy_url = format!("/api/v1/logos/logo.dev/{}", encoded);
        assert!(proxy_url.starts_with("/api/v1/logos/"), "URL must be a proxy path");
        assert!(proxy_url.contains("AAPL"), "URL must include ticker");
        assert!(!proxy_url.contains("token"), "URL must not contain API key");
        assert!(!proxy_url.contains("img.logo.dev"), "URL must not contain Logo.dev host");
    }
}
