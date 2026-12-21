use serde::Serialize;

/// Asset class, used by the Tauri app to drive discovery UX and to route
/// price/history requests to the correct provider. This layer never invents
/// classes: it mirrors what each upstream provider reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
pub enum AssetClass {
    Crypto,
    Stock,
    #[serde(rename = "ETF")]
    Etf,
    Commodity,
    Forex,
    Index,
    #[default]
    Other,
}

impl AssetClass {
    pub fn as_str(&self) -> &'static str {
        match self {
            AssetClass::Crypto => "Crypto",
            AssetClass::Stock => "Stock",
            AssetClass::Etf => "ETF",
            AssetClass::Commodity => "Commodity",
            AssetClass::Forex => "Forex",
            AssetClass::Index => "Index",
            AssetClass::Other => "Other",
        }
    }
}

/// Provider-neutral description of a single tradeable asset.
///
/// Returned by every provider's `asset_metadata` so the Tauri app can render
/// a universal search/discovery UI without knowing which backend supplied a
/// row. `provider_id` is the opaque string the *same* provider needs later to
/// fetch that asset's price or history (a CoinGecko coin id, a Finnhub
/// symbol, a Twelve Data symbol, etc.). It must be round-tripped verbatim.
///
/// `ticker` + `exchange` together form the natural dedup key on the client;
/// the same symbol on two exchanges is a different asset.
#[derive(Debug, Clone, Default, Serialize)]
pub struct AssetMetadata {
    /// Human-facing symbol, e.g. "BTC", "AAPL", "EUR/USD".
    pub ticker: String,
    /// Display name, e.g. "Bitcoin", "Apple Inc.".
    pub name: String,
    /// Provider that produced this record. One of the `provider_id` values
    /// configured in the resolver (e.g. "CoinGecko", "Finnhub",
    /// "TwelveData", "TwelveData").
    pub provider: String,
    /// Opaque id the originating provider uses to fetch this asset's price and
    /// history. Round-trip only — do not parse or assume structure.
    pub provider_id: String,
    /// Asset class as reported by (or inferred from) the upstream provider.
    pub asset_class: AssetClass,
    /// MIC / venue code when known (e.g. "XNAS", "CCCAGG"). Empty when the
    /// provider does not expose one.
    pub exchange: String,
    /// Currency when known (e.g. "USD", "EUR"). Empty when the provider does
    /// not expose one.
    pub currency: String,
    /// All-time high price in USD, when the provider exposes it (e.g. CoinGecko
    /// `market_data.ath.usd`). `None` when unavailable.
    pub ath: Option<f64>,
    /// All-time low price in USD, when the provider exposes it (e.g. CoinGecko
    /// `market_data.atl.usd`). `None` when unavailable.
    pub atl: Option<f64>,
    /// Market capitalization in USD, when the provider exposes it (e.g. Finnhub
    /// `profile.marketCapitalization`). `None` when unavailable.
    pub market_cap: Option<f64>,
    /// 24-hour trading volume in USD, when the provider exposes it. `None` when
    /// unavailable.
    pub volume: Option<f64>,
    /// Trailing P/E ratio, when the provider exposes it (e.g. Finnhub
    /// `metric.peRatio`). `None` when unavailable.
    pub pe_ratio: Option<f64>,
    /// Earnings per share (EPS), when the provider exposes it.
    /// `None` when unavailable.
    pub eps: Option<f64>,
    /// Dividend yield as a percentage (e.g. 2.5 means 2.5%), when the
    /// provider exposes it. `None` when unavailable.
    pub dividend_yield: Option<f64>,
    /// Shares outstanding (total count), when the provider exposes it
    /// (e.g. Finnhub `profile.shareOutstanding`). `None` when unavailable.
    ///
    /// Contract: This field always represents an ABSOLUTE number of shares,
    /// never a scaled value. Provider-specific unit normalization (e.g.
    /// Finnhub returns millions) must be applied at the provider boundary
    /// before this field is populated. Downstream consumers (SQLite cache,
    /// API serialization, frontend display) must NOT apply additional
    /// conversion.
    pub shares_outstanding: Option<f64>,
    /// Beta coefficient, when the provider exposes it (e.g. Finnhub
    /// `metric.beta`). `None` when unavailable.
    pub beta: Option<f64>,
    /// Forward P/E ratio, when the provider exposes it (e.g. Finnhub
    /// `metric.forwardPE`). `None` when unavailable.
    pub forward_pe: Option<f64>,
    /// EV/Revenue ratio, when the provider exposes it (e.g. Finnhub
    /// `metric.evRevenueTTM`). `None` when unavailable.
    pub ev_revenue: Option<f64>,
    /// EV/EBITDA ratio, when the provider exposes it (e.g. Finnhub
    /// `metric.evEbitdaTTM`). `None` when unavailable.
    pub ev_ebitda: Option<f64>,
    /// Gross margin as a percentage, when the provider exposes it (e.g. Finnhub
    /// `metric.grossMarginTTM`). `None` when unavailable.
    pub gross_margin: Option<f64>,
    /// Operating margin as a percentage, when the provider exposes it (e.g. Finnhub
    /// `metric.operatingMarginTTM`). `None` when unavailable.
    pub operating_margin: Option<f64>,
    /// Net profit margin as a percentage, when the provider exposes it (e.g. Finnhub
    /// `metric.netProfitMarginTTM`). `None` when unavailable.
    pub net_profit_margin: Option<f64>,
    /// Revenue growth year-over-year as a percentage, when the provider exposes it
    /// (e.g. Finnhub `metric.revenueGrowthTTMYoy`). `None` when unavailable.
    pub revenue_growth_yoy: Option<f64>,
    /// EPS growth year-over-year as a percentage, when the provider exposes it
    /// (e.g. Finnhub `metric.epsGrowthTTMYoy`). `None` when unavailable.
    pub eps_growth_yoy: Option<f64>,
    /// Current ratio (current assets / current liabilities), when the provider
    /// exposes it (e.g. Finnhub `metric.currentRatioAnnual`). `None` when unavailable.
    pub current_ratio: Option<f64>,
    /// Debt-to-equity ratio (total debt / total equity), when the provider exposes it
    /// (e.g. Finnhub `metric.totalDebt/totalEquityAnnual`). `None` when unavailable.
    pub debt_equity_ratio: Option<f64>,
    pub week_52_high: Option<f64>,
    /// 52-week low price in USD, when the provider exposes it (e.g. Finnhub
    /// `metric.52WeekLow`). `None` when unavailable.
    pub week_52_low: Option<f64>,
    pub ipo_date: Option<String>,
    pub sector: Option<String>,
    pub industry: Option<String>,
    pub country: Option<String>,
    pub fdv: Option<f64>,
    pub circulating_supply: Option<f64>,
    pub market_cap_rank: Option<f64>,
    pub total_supply: Option<f64>,
    pub max_supply: Option<f64>,
    pub genesis_date: Option<String>,
    pub logo_url: Option<String>,
}

/// Validation rules for numeric metadata fields.
///
/// Each function returns `true` if the value is safe to use as a replacement
/// for an existing cached value. Values that are non-finite (NaN, infinity)
/// or semantically invalid are rejected so they cannot overwrite previously
/// valid data.
///
/// Field semantics (documented per-field):
/// - Strictly positive fields: zero or negative indicates unavailable data
///   (not a genuine market observation). Examples: market_cap, volume,
///   shares_outstanding, market_cap_rank, circulating_supply, total_supply,
///   max_supply (when nonzero), ath/atl, week_52_high/low, fdv.
/// - Signed fields where zero and negatives are legitimate: eps,
///   dividend_yield, revenue_growth_yoy, eps_growth_yoy, debt_equity_ratio
///   (zero = debt-free), net_profit_margin, gross_margin, operating_margin
///   (zero = break-even), current_ratio (theoretically >= 0), pe_ratio
///   (negative = unprofitable).
/// - Context-dependent fields: beta (>0 typically, but 0 may be a valid
///   provider-specific flag), forward_pe/ev_revenue/ev_ebitda (negative is
///   meaningful for loss-making, zero is unusual but not impossible).
///
/// Only non-finite values (NaN, +inf, -inf) are rejected for signed fields.
/// Zero is accepted for all signed fields. For strictly-positive fields,
/// zero and negative are rejected.

pub mod numeric_validation {
    /// Returns true if `v` is finite and greater than zero.
    pub fn is_strictly_positive(v: f64) -> bool {
        v.is_finite() && v > 0.0
    }

    /// Returns true if `v` is finite. Zero and negatives are accepted.
    pub fn is_signed_finite(v: f64) -> bool {
        v.is_finite()
    }

    /// Returns true if `v` is finite and greater than zero.
    /// Used for supply/rank fields where zero means "data not available."
    pub fn is_positive_supply(v: f64) -> bool {
        v.is_finite() && v > 0.0
    }

    /// Returns true if `v` is finite and greater than zero.
    /// Used for price-like fields (prices are always > 0).
    pub fn is_positive_price(v: f64) -> bool {
        v.is_finite() && v > 0.0
    }

    /// Returns true if `v` is finite. Beta is typically > 0, but some
    /// providers may report 0 for certain asset types — accept it.
    pub fn is_valid_beta(v: f64) -> bool {
        v.is_finite()
    }

    /// Returns true if `v` is finite. P/E and forward PE can be negative
    /// (loss-making company) or zero (edge case). Reject only non-finite.
    pub fn is_valid_pe(v: f64) -> bool {
        v.is_finite()
    }

    /// Returns true if `v` is finite. EV/Revenue and EV/EBITDA can be
    /// negative or zero for certain valuations.
    pub fn is_valid_multiple(v: f64) -> bool {
        v.is_finite()
    }

    /// Returns true if `v` is finite. Current ratio should be >= 0;
    /// reject negative and non-finite.
    pub fn is_valid_current_ratio(v: f64) -> bool {
        v.is_finite() && v >= 0.0
    }

    /// Returns true if `v` is finite and greater than zero.
    /// Used for max_supply where zero means "no cap" — but in the
    /// context of crypto metadata, `max_supply: Some(0.0)` from a provider
    /// typically indicates "data unavailable," so we reject it.
    /// `max_supply: None` is the correct representation of "no cap" or
    /// "unknown."
    pub fn is_valid_max_supply(v: f64) -> bool {
        v.is_finite() && v > 0.0
    }

    /// Returns true if `v` is finite and greater than zero.
    /// `market_cap_rank: Some(0.0)` is always invalid (ranks are 1-based).
    pub fn is_valid_market_cap_rank(v: f64) -> bool {
        v.is_finite() && v > 0.0
    }

    /// Validate a numeric field value against its field-specific rule.
    /// Returns `Some(v)` if valid, `None` if invalid (caller should treat
    /// as "don't use this value").
    pub fn validate_strictly_positive(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_strictly_positive(v))
    }

    pub fn validate_signed_finite(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_signed_finite(v))
    }

    pub fn validate_positive_price(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_positive_price(v))
    }

    pub fn validate_positive_supply(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_positive_supply(v))
    }

    pub fn validate_beta(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_valid_beta(v))
    }

    pub fn validate_pe(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_valid_pe(v))
    }

    pub fn validate_multiple(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_valid_multiple(v))
    }

    pub fn validate_current_ratio(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_valid_current_ratio(v))
    }

    pub fn validate_max_supply(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_valid_max_supply(v))
    }

    pub fn validate_market_cap_rank(v: Option<f64>) -> Option<f64> {
        v.filter(|&v| is_valid_market_cap_rank(v))
    }
}

impl AssetMetadata {
    /// Returns true if a numeric metadata field value is valid according to
    /// its field-specific semantics. Used by both merge and completeness
    /// logic to ensure they cannot diverge.
    ///
    /// Strictly positive fields (zero/negative = unavailable):
    ///   market_cap, volume, shares_outstanding, ath, atl,
    ///   week_52_high, week_52_low, fdv, circulating_supply,
    ///   total_supply, max_supply
    ///
    /// Signed fields (only non-finite rejected):
    ///   eps, dividend_yield, revenue_growth_yoy, eps_growth_yoy,
    ///   operating_margin, net_profit_margin, gross_margin,
    ///   debt_equity_ratio, pe_ratio, forward_pe, ev_revenue,
    ///   ev_ebitda, beta
    ///
    /// Special: market_cap_rank must be > 0 (ranks are 1-based).
    /// Special: current_ratio must be >= 0.
    ///
    /// String fields are validated elsewhere (empty, "Unknown").
    pub fn is_valid_numeric(&self, field: &str, v: Option<f64>) -> bool {
        v.is_some() && Self::numeric_is_valid(field, v.unwrap())
    }

    /// Core validation logic shared by `is_valid_numeric` and `sanitize`.
    pub fn numeric_is_valid(field: &str, v: f64) -> bool {
        if !v.is_finite() {
            return false;
        }
        match field {
            "market_cap" | "volume" | "shares_outstanding" | "ath" | "atl" |
            "week_52_high" | "week_52_low" | "fdv" | "circulating_supply" |
            "total_supply" | "max_supply" => v > 0.0,
            "market_cap_rank" => v > 0.0,
            "current_ratio" => v >= 0.0,
            "eps" | "dividend_yield" | "revenue_growth_yoy" | "eps_growth_yoy" |
            "operating_margin" | "net_profit_margin" | "gross_margin" |
            "debt_equity_ratio" | "pe_ratio" | "forward_pe" |
            "ev_revenue" | "ev_ebitda" | "beta" => true,
            _ => true,
        }
    }

    /// Sanitize all numeric fields on this metadata in-place.
    /// Invalid values (non-finite, or semantically invalid like market_cap=0)
    /// are set to `None`.
    pub fn sanitize_numeric_fields(&mut self) {
        self.ath = self.ath.filter(|&v| numeric_validation::is_positive_price(v));
        self.atl = self.atl.filter(|&v| numeric_validation::is_positive_price(v));
        self.market_cap = self.market_cap.filter(|&v| numeric_validation::is_strictly_positive(v));
        self.volume = self.volume.filter(|&v| numeric_validation::is_strictly_positive(v));
        self.pe_ratio = self.pe_ratio.filter(|&v| numeric_validation::is_valid_pe(v));
        self.eps = self.eps.filter(|&v| numeric_validation::is_signed_finite(v));
        self.dividend_yield = self.dividend_yield.filter(|&v| numeric_validation::is_signed_finite(v));
        self.shares_outstanding = self.shares_outstanding.filter(|&v| numeric_validation::is_strictly_positive(v));
        self.beta = self.beta.filter(|&v| numeric_validation::is_valid_beta(v));
        self.forward_pe = self.forward_pe.filter(|&v| numeric_validation::is_valid_pe(v));
        self.ev_revenue = self.ev_revenue.filter(|&v| numeric_validation::is_valid_multiple(v));
        self.ev_ebitda = self.ev_ebitda.filter(|&v| numeric_validation::is_valid_multiple(v));
        self.gross_margin = self.gross_margin.filter(|&v| numeric_validation::is_signed_finite(v));
        self.operating_margin = self.operating_margin.filter(|&v| numeric_validation::is_signed_finite(v));
        self.net_profit_margin = self.net_profit_margin.filter(|&v| numeric_validation::is_signed_finite(v));
        self.revenue_growth_yoy = self.revenue_growth_yoy.filter(|&v| numeric_validation::is_signed_finite(v));
        self.eps_growth_yoy = self.eps_growth_yoy.filter(|&v| numeric_validation::is_signed_finite(v));
        self.current_ratio = self.current_ratio.filter(|&v| numeric_validation::is_valid_current_ratio(v));
        self.debt_equity_ratio = self.debt_equity_ratio.filter(|&v| numeric_validation::is_signed_finite(v));
        self.week_52_high = self.week_52_high.filter(|&v| numeric_validation::is_positive_price(v));
        self.week_52_low = self.week_52_low.filter(|&v| numeric_validation::is_positive_price(v));
        self.fdv = self.fdv.filter(|&v| numeric_validation::is_strictly_positive(v));
        self.circulating_supply = self.circulating_supply.filter(|&v| numeric_validation::is_strictly_positive(v));
        self.market_cap_rank = self.market_cap_rank.filter(|&v| numeric_validation::is_valid_market_cap_rank(v));
        self.total_supply = self.total_supply.filter(|&v| numeric_validation::is_strictly_positive(v));
        self.max_supply = self.max_supply.filter(|&v| numeric_validation::is_valid_max_supply(v));
    }
}

