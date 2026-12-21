use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::sync::Arc;
use tokio::sync::RwLock;

/// The two prices a single asset holds in the rolling snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetPrices {
    pub today_price: f64,
    pub yesterday_price: f64,
}

/// Persistent, two-day rolling price snapshot.
///
/// Only the current UTC day and the previous UTC day are ever stored:
///
/// ```json
/// {
///   "today_date": "2026-07-16",
///   "yesterday_date": "2026-07-15",
///   "last_refresh": "2026-07-16T10:57:37Z",
///   "assets": {
///     "BTC": { "today_price": 65000, "yesterday_price": 64964 }
///   }
/// }
/// ```
///
/// Older history is never retained. Daily P&L is computed purely from these
/// two days; the historical price resolver is only consulted to fill a
/// missing "yesterday" when the user skipped one or more days. No current
/// price is ever used as a fake historical price.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PriceSnapshot {
    pub today_date: String,
    pub yesterday_date: String,
    /// RFC3339 timestamp (UTC) of the last successful current-price refresh.
    /// `None` means the snapshot has never been refreshed (or was loaded
    /// from a file written before this field existed). Persisted so the
    /// manual-refresh cooldown can be enforced across restarts.
    pub last_refresh: Option<String>,
    pub assets: HashMap<String, AssetPrices>,
}

/// Minimum gap (seconds) required between two manual refreshes. The backend
/// enforces this; the frontend surfaces the remaining cooldown but cannot
/// bypass it (the server rejects early requests).
pub const REFRESH_COOLDOWN_SECS: u64 = 900;

/// Summary of the snapshot's freshness and refresh eligibility, returned to
/// the client so it can render the last-updated time, refresh status, and
/// cooldown indicator without recomputing anything server-side.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RefreshStatus {
    pub today_date: String,
    pub yesterday_date: String,
    pub last_refresh: Option<String>,
    /// True when the in-memory today prices already match the current UTC day
    /// (i.e. no structural day-change/rollover is needed).
    pub is_current: bool,
    /// True when a manual refresh is currently allowed (cooldown elapsed).
    pub can_refresh: bool,
    /// Seconds remaining before a manual refresh is allowed (0 when allowed).
    pub cooldown_remaining_secs: u64,
    /// True when the snapshot has no prices yet (first launch).
    pub is_empty: bool,
}

fn persistence_file() -> std::path::PathBuf {
    crate::config::app_data_dir().join("data").join("price_snapshot.json")
}

#[derive(Clone)]
pub struct PriceSnapshotCache {
    inner: Arc<RwLock<PriceSnapshot>>,
    /// When false, writes update memory only (used by tests).
    persist_to_disk: bool,
}

impl PriceSnapshotCache {
    /// Load the snapshot from disk, or start empty if missing/unreadable.
    /// A missing/corrupt snapshot is never fatal.
    pub fn load() -> Self {
        let inner = match Self::load_from_disk() {
            Ok(snap) => {
                eprintln!(
                    "[snapshot] loaded from {}: today={} yesterday={} assets={}",
                    persistence_file().display(),
                    snap.today_date,
                    snap.yesterday_date,
                    snap.assets.len()
                );
                snap
            }
            Err(_) => {
                eprintln!(
                    "[snapshot] no persisted snapshot at {} (missing/unreadable); starting empty",
                    persistence_file().display()
                );
                PriceSnapshot::default()
            }
        };

        Self {
            inner: Arc::new(RwLock::new(inner)),
            persist_to_disk: true,
        }
    }

    fn load_from_disk() -> anyhow::Result<PriceSnapshot> {
        let content = fs::read_to_string(persistence_file())
            .context("Failed to read persisted price snapshot")?;
        let snap: PriceSnapshot =
            serde_json::from_str(&content).context("Failed to deserialize price snapshot")?;
        Ok(snap)
    }

    /// Empty, non-persisting snapshot for tests.
    #[cfg(test)]
    pub(crate) fn in_memory() -> Self {
        Self {
            inner: Arc::new(RwLock::new(PriceSnapshot::default())),
            persist_to_disk: false,
        }
    }

    pub async fn today_date(&self) -> String {
        self.inner.read().await.today_date.clone()
    }

    pub async fn yesterday_date(&self) -> String {
        self.inner.read().await.yesterday_date.clone()
    }

    /// True only when the snapshot's `today_date` already matches `today`.
    pub async fn is_current(&self, today: &str) -> bool {
        self.inner.read().await.today_date == today
    }

    pub async fn today_price(&self, asset_id: &str) -> Option<f64> {
        self.inner
            .read()
            .await
            .assets
            .get(asset_id)
            .map(|a| a.today_price)
    }

    pub async fn yesterday_price(&self, asset_id: &str) -> Option<f64> {
        self.inner
            .read()
            .await
            .assets
            .get(asset_id)
            .map(|a| a.yesterday_price)
    }

    pub async fn snapshot(&self) -> PriceSnapshot {
        self.inner.read().await.clone()
    }

    /// Stamp the persisted `last_refresh` to now (UTC RFC3339). Called by
    /// every mutation that applies fresh current prices so the cooldown and
    /// "last updated" indicator reflect reality. Persists immediately.
    pub async fn touch_refresh(&self) -> anyhow::Result<()> {
        {
            let mut guard = self.inner.write().await;
            guard.last_refresh = Some(chrono::Utc::now().to_rfc3339());
        }
        self.persist().await
    }

    /// Seconds remaining in the manual-refresh cooldown, given the last
    /// refresh timestamp. Returns 0 when a refresh is allowed (including when
    /// no previous refresh is recorded — first launch is always allowed).
    async fn cooldown_remaining_secs(&self) -> u64 {
        let last = {
            let guard = self.inner.read().await;
            guard.last_refresh.clone()
        };
        let Some(last) = last else {
            return 0;
        };
        let Ok(last_dt) = chrono::DateTime::parse_from_rfc3339(&last) else {
            return 0;
        };
        let elapsed = chrono::Utc::now().signed_duration_since(last_dt.with_timezone(&chrono::Utc));
        let elapsed_secs = elapsed.num_seconds().max(0) as u64;
        REFRESH_COOLDOWN_SECS.saturating_sub(elapsed_secs)
    }

    /// Build a `RefreshStatus` describing current freshness and whether a
    /// manual refresh is allowed right now. Pure read; safe to call often
    /// (the frontend polls this to drive its cooldown countdown).
    pub async fn refresh_status(&self, today: &str) -> RefreshStatus {
        let guard = self.inner.read().await;
        let last_refresh = guard.last_refresh.clone();
        let is_current = guard.today_date == today;
        let is_empty = guard.assets.is_empty() || guard.today_date.is_empty();
        drop(guard);

        let cooldown_remaining_secs = self.cooldown_remaining_secs().await;
        RefreshStatus {
            today_date: self.today_date().await,
            yesterday_date: self.yesterday_date().await,
            last_refresh,
            is_current,
            can_refresh: cooldown_remaining_secs == 0,
            cooldown_remaining_secs,
            is_empty,
        }
    }

    /// Store freshly-fetched today prices for every asset (current UTC date).
    /// Leaves yesterday untouched.
    pub async fn set_today_prices(
        &self,
        today: &str,
        yesterday: &str,
        prices: &HashMap<String, f64>,
    ) -> anyhow::Result<()> {
        {
            let mut guard = self.inner.write().await;
            guard.today_date = today.to_string();
            guard.yesterday_date = yesterday.to_string();
            for (asset, price) in prices {
                let normalized = crate::services::ticker_norm::normalize(asset);
                let entry = guard.assets.entry(normalized).or_insert(AssetPrices {
                    today_price: *price,
                    yesterday_price: 0.0,
                });
                entry.today_price = *price;
            }
        }
        self.persist().await
    }

    /// Build a *first-launch* snapshot: today prices and yesterday prices for
    /// the given dates. Used when no snapshot existed before.
    pub async fn set_both_days(
        &self,
        today: &str,
        yesterday: &str,
        today_prices: &HashMap<String, f64>,
        yesterday_prices: &HashMap<String, f64>,
    ) -> anyhow::Result<()> {
        {
            let mut guard = self.inner.write().await;
            guard.today_date = today.to_string();
            guard.yesterday_date = yesterday.to_string();
            guard.assets.clear();
            for asset in today_prices.keys().chain(yesterday_prices.keys()) {
                let normalized = crate::services::ticker_norm::normalize(asset);
                let entry = guard.assets.entry(normalized).or_insert(AssetPrices {
                    today_price: 0.0,
                    yesterday_price: 0.0,
                });
                if let Some(p) = today_prices.get(asset) {
                    entry.today_price = *p;
                }
                if let Some(p) = yesterday_prices.get(asset) {
                    entry.yesterday_price = *p;
                }
            }
        }
        self.persist().await
    }

    /// Roll the snapshot forward by one day (case B: exactly one day elapsed).
    ///
    /// The previous `today_price` becomes the new `yesterday_price`, the
    /// previous `today_date` becomes the new `yesterday_date`, and fresh
    /// today prices are applied for `today`. No historical API call is made.
    pub async fn rollover_one_day(
        &self,
        today: &str,
        yesterday: &str,
        today_prices: &HashMap<String, f64>,
    ) -> anyhow::Result<()> {
        {
            let mut guard = self.inner.write().await;
            for entry in guard.assets.values_mut() {
                entry.yesterday_price = entry.today_price;
            }
            guard.yesterday_date = yesterday.to_string();
            guard.today_date = today.to_string();
            for (asset, price) in today_prices {
                let normalized = crate::services::ticker_norm::normalize(asset);
                let entry = guard.assets.entry(normalized).or_insert(AssetPrices {
                    today_price: *price,
                    yesterday_price: 0.0,
                });
                entry.today_price = *price;
            }
        }
        self.persist().await
    }

    /// Replace the snapshot entirely (case C: skipped days). The supplied
    /// `today_prices` and `yesterday_prices` are authoritative; any prior
    /// history is discarded. Only these two dates may exist afterward.
    pub async fn replace_both_days(
        &self,
        today: &str,
        yesterday: &str,
        today_prices: &HashMap<String, f64>,
        yesterday_prices: &HashMap<String, f64>,
    ) -> anyhow::Result<()> {
        self.set_both_days(today, yesterday, today_prices, yesterday_prices)
            .await
    }

    async fn persist(&self) -> anyhow::Result<()> {
        if !self.persist_to_disk {
            return Ok(());
        }
        let snapshot = self.inner.read().await.clone();
        let content = serde_json::to_string_pretty(&snapshot)
            .context("Failed to serialize price snapshot")?;
        if let Some(parent) = persistence_file().parent() {
            fs::create_dir_all(parent).context("Failed to create price snapshot directory")?;
        }
        fs::write(persistence_file(), content).context("Failed to write price snapshot to file")?;
        Ok(())
    }
}

/// Returns `(today_date, yesterday_date)` for the current UTC day.
pub fn today_and_yesterday() -> (String, String) {
    let today = chrono::Utc::now().date_naive();
    let yesterday = today - chrono::Duration::days(1);
    (
        today.format("%Y-%m-%d").to_string(),
        yesterday.format("%Y-%m-%d").to_string(),
    )
}

/// True when `prior` is exactly one calendar day before `current`
/// (YYYY-MM-DD strings). Used to distinguish next-day rollover (case B) from
/// skipped days (case C).
pub fn is_exactly_one_day_before(prior: &str, current: &str) -> bool {
    let prior_date = match chrono::NaiveDate::parse_from_str(prior, "%Y-%m-%d") {
        Ok(d) => d,
        Err(_) => return false,
    };
    let current_date = match chrono::NaiveDate::parse_from_str(current, "%Y-%m-%d") {
        Ok(d) => d,
        Err(_) => return false,
    };
    current_date - prior_date == chrono::Duration::days(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persistence_file_is_under_app_data() {
        let path = persistence_file();
        assert!(path.starts_with(crate::config::app_data_dir().join("data")));
        assert_eq!(path.file_name().unwrap(), "price_snapshot.json");
    }

    fn prices(pairs: &[(&str, f64)]) -> HashMap<String, f64> {
        pairs.iter().map(|(k, v)| (k.to_string(), *v)).collect()
    }

    #[tokio::test]
    async fn first_launch_creates_two_day_snapshot() {
        let cache = PriceSnapshotCache::in_memory();
        let today_prices = prices(&[("BTC", 65000.0), ("ETH", 3450.0)]);
        let yesterday_prices = prices(&[("BTC", 64964.0), ("ETH", 3440.0)]);

        cache
            .set_both_days("2026-07-16", "2026-07-15", &today_prices, &yesterday_prices)
            .await
            .unwrap();

        let snap = cache.snapshot().await;
        assert_eq!(snap.today_date, "2026-07-16");
        assert_eq!(snap.yesterday_date, "2026-07-15");
        assert_eq!(snap.assets.len(), 2);
        assert_eq!(snap.assets.get("BTC").unwrap().today_price, 65000.0);
        assert_eq!(snap.assets.get("BTC").unwrap().yesterday_price, 64964.0);
    }

    #[tokio::test]
    async fn next_day_rollover_reuses_today_as_yesterday_no_history() {
        let cache = PriceSnapshotCache::in_memory();
        cache
            .set_both_days(
                "2026-07-15",
                "2026-07-14",
                &prices(&[("BTC", 64964.0)]),
                &prices(&[("BTC", 64000.0)]),
            )
            .await
            .unwrap();

        // Next day: July 16. Old today (64964) becomes new yesterday price,
        // NO historical fetch occurs.
        cache
            .rollover_one_day("2026-07-16", "2026-07-15", &prices(&[("BTC", 65000.0)]))
            .await
            .unwrap();

        let snap = cache.snapshot().await;
        assert_eq!(snap.today_date, "2026-07-16");
        assert_eq!(snap.yesterday_date, "2026-07-15");
        let btc = snap.assets.get("BTC").unwrap();
        assert_eq!(btc.today_price, 65000.0);
        // Reused from previous today; NOT the old yesterday (64000).
        assert_eq!(btc.yesterday_price, 64964.0);
        assert_eq!(snap.assets.len(), 1);
    }

    #[tokio::test]
    async fn replace_keeps_only_two_days() {
        let cache = PriceSnapshotCache::in_memory();
        cache
            .set_both_days(
                "2026-07-10",
                "2026-07-09",
                &prices(&[("BTC", 60000.0)]),
                &prices(&[("BTC", 59000.0)]),
            )
            .await
            .unwrap();

        // Skipped to July 16. Replace with fresh both-day data.
        cache
            .replace_both_days(
                "2026-07-16",
                "2026-07-15",
                &prices(&[("BTC", 65000.0)]),
                &prices(&[("BTC", 64964.0)]),
            )
            .await
            .unwrap();

        let snap = cache.snapshot().await;
        assert_eq!(snap.today_date, "2026-07-16");
        assert_eq!(snap.yesterday_date, "2026-07-15");
        // Old July 10 data is gone; exactly two dates represented.
        assert_eq!(snap.assets.len(), 1);
        assert_eq!(snap.assets.get("BTC").unwrap().yesterday_price, 64964.0);
    }

    #[test]
    fn date_helpers() {
        assert!(is_exactly_one_day_before("2026-07-15", "2026-07-16"));
        assert!(!is_exactly_one_day_before("2026-07-10", "2026-07-16"));
        let (t, y) = today_and_yesterday();
        assert!(is_exactly_one_day_before(&y, &t));
    }

    #[tokio::test]
    async fn touch_refresh_persists_timestamp_and_sets_cooldown() {
        let cache = PriceSnapshotCache::in_memory();
        cache
            .set_both_days(
                "2026-07-16",
                "2026-07-15",
                &prices(&[("BTC", 65000.0)]),
                &prices(&[("BTC", 64964.0)]),
            )
            .await
            .unwrap();

        // No refresh yet -> cooldown is 0 (first launch allowed).
        let before = cache.refresh_status("2026-07-16").await;
        assert!(before.can_refresh);
        assert_eq!(before.cooldown_remaining_secs, 0);

        cache.touch_refresh().await.unwrap();

        // Immediately after a refresh, the cooldown is in effect.
        let just_after = cache.refresh_status("2026-07-16").await;
        assert!(!just_after.can_refresh);
        assert!(
            just_after.cooldown_remaining_secs > 0
                && just_after.cooldown_remaining_secs <= REFRESH_COOLDOWN_SECS
        );
        assert!(just_after.last_refresh.is_some());
    }

    #[tokio::test]
    async fn empty_snapshot_reports_is_empty_and_allowed() {
        let cache = PriceSnapshotCache::in_memory();
        let status = cache.refresh_status("2026-07-16").await;
        assert!(status.is_empty);
        assert!(status.can_refresh);
    }
}
