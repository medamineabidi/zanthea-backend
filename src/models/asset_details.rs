use serde::Serialize;

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

#[derive(Debug, Clone, Serialize)]
pub struct AssetDetails {
    pub ticker: String,
    pub name: String,
    pub asset_type: String,
    pub provider: String,
    pub provider_id: String,
    pub current_price: Option<f64>,
    pub day_change: Option<f64>,
    pub day_change_percent: Option<f64>,
    pub market_cap: Option<f64>,
    pub volume: Option<f64>,
    pub previous_close: Option<f64>,
    pub exchange: Option<String>,
    pub ath: Option<f64>,
    pub atl: Option<f64>,
    pub week_52_high: Option<f64>,
    pub week_52_low: Option<f64>,
    pub pe_ratio: Option<f64>,
    pub eps: Option<f64>,
    pub dividend_yield: Option<f64>,
    pub shares_outstanding: Option<f64>,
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
    pub ipo_date: Option<String>,
    pub sector: Option<String>,
    pub industry: Option<String>,
    pub country: Option<String>,
    pub currency: Option<CurrencyCode>,
    pub unit: MoneyUnit,
    /// Currency of `volume` when volume is monetary (e.g. USD for CoinGecko).
    /// `None` when volume is a share/base-unit count (TwelveData, Finnhub,
    /// Massive/Polygon).
    pub volume_currency: Option<CurrencyCode>,
    /// Currency of `market_cap` when the provider reports it.
    /// - CoinGecko: `Some(USD)` — `usd_market_cap` / `market_cap.usd`
    /// - Finnhub: `Some(USD)` — `profile.marketCapitalization` is USD (millions)
    /// - TwelveData: `Some(USD)` — `overview.MarketCapitalization` is USD
    /// - TwelveData, Massive: `None` — no market cap provided
    /// This is distinct from `currency` (instrument/listing currency);
    /// a EUR stock can have a USD market cap.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_currency: Option<CurrencyCode>,
    pub fdv: Option<f64>,
    pub circulating_supply: Option<f64>,
    pub market_cap_rank: Option<f64>,
    pub total_supply: Option<f64>,
    pub max_supply: Option<f64>,
    pub genesis_date: Option<String>,
    pub categories: Vec<String>,
    pub hashing_algorithm: Option<String>,
    pub logo_url: Option<String>,
    pub performance_1w: Option<f64>,
    pub performance_1m: Option<f64>,
    pub performance_3m: Option<f64>,
    pub performance_6m: Option<f64>,
    pub performance_ytd: Option<f64>,
    pub performance_1y: Option<f64>,
}
