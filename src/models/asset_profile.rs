use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Single source of truth for asset metadata.
///
/// Contains everything known about an asset except live prices and historical
/// candles. Persisted in SQLite. Served from SQLite on normal API requests;
/// providers are only contacted when the profile is stale or missing.
///
/// No provider fabricates missing fields. Unavailable fields are `None`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssetProfile {
    // ── Identity ──────────────────────────────────────────────
    /// Human-facing symbol, e.g. "BTC", "AAPL", "XAU".
    pub symbol: String,
    /// Canonical asset class string: "Crypto", "Stock", "ETF",
    /// "Commodity", "Forex", "Index", "Other".
    pub asset_type: String,
    /// Provider that produced this record, e.g. "CoinGecko", "Finnhub".
    pub provider: String,
    /// Opaque provider-specific id used to fetch quotes and history.
    /// Round-trip verbatim; never parsed or assumed.
    pub provider_id: String,

    // ── General ───────────────────────────────────────────────
    /// Display name, e.g. "Bitcoin", "Apple Inc.".
    pub name: String,
    /// Long-form description when the provider supplies one.
    /// `None` when unavailable.
    pub description: Option<String>,
    /// Logo image URL when the provider supplies one (e.g. CoinGecko).
    /// `None` when unavailable.
    pub logo_url: Option<String>,

    // ── Listing ───────────────────────────────────────────────
    /// Exchange MIC / venue code, e.g. "XNAS", "CCCAGG".
    /// `None` when the provider does not expose one.
    pub exchange: Option<String>,
    /// Trading currency, e.g. "USD", "EUR".
    /// `None` when the provider does not expose one.
    pub currency: Option<String>,
    /// Country of incorporation or primary listing.
    /// `None` when unavailable.
    pub country: Option<String>,

    // ── Classification ────────────────────────────────────────
    /// Business sector, e.g. "Technology".
    /// `None` when unavailable.
    pub sector: Option<String>,
    /// Industry sub-classification, e.g. "Consumer Electronics".
    /// `None` when unavailable.
    pub industry: Option<String>,

    // ── Valuation ─────────────────────────────────────────────
    /// Market capitalization in USD.
    /// `None` when unavailable.
    pub market_cap: Option<f64>,
    /// Market cap rank (global or provider-specific).
    /// `None` when unavailable.
    pub market_cap_rank: Option<f64>,
    /// 24h trading volume in USD.
    /// `None` when unavailable.
    pub volume: Option<f64>,
    /// Trailing P/E ratio.
    /// `None` when unavailable.
    pub pe_ratio: Option<f64>,
    /// Earnings per share (EPS), when the provider exposes it.
    /// `None` when unavailable.
    pub eps: Option<f64>,
    /// Dividend yield as a percentage (e.g. 2.5 means 2.5%), when the
    /// provider exposes it. `None` when unavailable.
    pub dividend_yield: Option<f64>,
    /// Shares outstanding (total count), when the provider exposes it.
    /// `None` when unavailable.
    pub shares_outstanding: Option<f64>,
    /// Beta coefficient (systematic risk).
    /// `None` when unavailable.
    pub beta: Option<f64>,
    pub forward_pe: Option<f64>,
    pub ev_revenue: Option<f64>,
    pub ev_ebitda: Option<f64>,
    pub gross_margin: Option<f64>,
    pub operating_margin: Option<f64>,
    pub net_profit_margin: Option<f64>,
    pub revenue_growth_yoy: Option<f64>,
    pub eps_growth_yoy: Option<f64>,
    pub current_ratio: Option<f64>,
    pub debt_equity_ratio: Option<f64>,

    // ── Trading ───────────────────────────────────────────────
    /// 52-week high price in USD.
    /// `None` when unavailable.
    pub week_52_high: Option<f64>,
    /// 52-week low price in USD.
    /// `None` when unavailable.
    pub week_52_low: Option<f64>,

    // ── Crypto-only ───────────────────────────────────────────
    /// All-time high price in USD.
    /// `None` when unavailable.
    pub ath: Option<f64>,
    /// All-time low price in USD.
    /// `None` when unavailable.
    pub atl: Option<f64>,
    /// Circulating supply (tokens/coins available).
    /// `None` when unavailable.
    pub circulating_supply: Option<f64>,
    /// Total supply (tokens/coins mined/minted).
    /// `None` when unavailable.
    pub total_supply: Option<f64>,
    /// Maximum supply (hard cap).
    /// `None` when unavailable or infinite.
    pub max_supply: Option<f64>,
    /// Fully diluted valuation in USD.
    /// `None` when unavailable.
    pub fdv: Option<f64>,
    /// Genesis / launch date (first block or IPO).
    /// `None` when unavailable.
    pub genesis_date: Option<String>,

    // ── Dates ─────────────────────────────────────────────────
    /// IPO date or asset launch date (securities).
    /// `None` when unavailable.
    pub ipo_date: Option<String>,
    /// UTC timestamp of the last successful profile refresh from a provider.
    /// Used to determine staleness. Always present after first refresh.
    pub last_refresh: DateTime<Utc>,
}
