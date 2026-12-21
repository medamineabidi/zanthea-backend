use serde::Serialize;

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

#[derive(Debug, Clone, Serialize)]
pub struct AssetResponse {
    pub id: Option<i64>,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub exchange: Option<String>,
    pub currency: Option<String>,
    pub provider: String,
    pub provider_id: String,
    pub logo_url: Option<String>,
}

impl From<crate::models::AssetProfile> for AssetResponse {
    fn from(profile: crate::models::AssetProfile) -> Self {
        Self {
            id: None,
            symbol: profile.symbol,
            name: profile.name,
            asset_type: profile.asset_type,
            exchange: profile.exchange,
            currency: profile.currency,
            provider: profile.provider,
            provider_id: profile.provider_id,
            logo_url: profile.logo_url,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AssetLookupResponse {
    pub id: i64,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub currency: Option<String>,
    pub exchange: Option<String>,
    pub provider: String,
    pub provider_id: String,
}

impl From<crate::database::repositories::asset_repo::Asset> for AssetLookupResponse {
    fn from(asset: crate::database::repositories::asset_repo::Asset) -> Self {
        Self {
            id: asset.id.unwrap_or(0),
            symbol: asset.symbol,
            name: asset.name,
            asset_type: asset.asset_type,
            currency: asset.currency,
            exchange: asset.exchange,
            provider: asset.provider,
            provider_id: asset.provider_id,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AssetSearchResult {
    pub id: Option<i64>,
    pub symbol: String,
    pub name: String,
    pub asset_type: String,
    pub exchange: String,
    pub currency: Option<String>,
    pub provider: String,
    pub provider_id: String,
    pub logo_url: Option<String>,
}

impl From<crate::models::AssetProfile> for AssetSearchResult {
    fn from(profile: crate::models::AssetProfile) -> Self {
        Self {
            id: None,
            symbol: profile.symbol,
            name: profile.name,
            asset_type: profile.asset_type,
            exchange: profile.exchange.unwrap_or_default(),
            currency: profile.currency,
            provider: profile.provider,
            provider_id: profile.provider_id,
            logo_url: profile.logo_url,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct AssetSearchResponse {
    pub query: String,
    pub count: usize,
    pub assets: Vec<AssetSearchResult>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AssetCatalogResponse {
    pub version: u32,
    pub count: usize,
    pub assets: Vec<AssetResponse>,
}

/// Lightweight logo-only response for fast frontend logo resolution.
/// Returns only symbol and logo_url pairs from the local SQLite cache,
/// avoiding the full 26K-asset catalog fetch over the wire.
#[derive(Debug, Clone, Serialize)]
pub struct AssetLogoResponse {
    pub symbol: String,
    pub logo_url: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct QuoteResponse {
    pub asset_id: Option<i64>,
    pub price: Option<f64>,
    pub change_percent: Option<f64>,
    pub market_cap: Option<f64>,
    pub volume: Option<f64>,
    pub timestamp: Option<String>,
    pub currency: Option<CurrencyCode>,
    pub unit: MoneyUnit,
    /// Currency of `volume` when volume is monetary (e.g. USD for CoinGecko).
    /// `None` when volume is a share/base-unit count.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume_currency: Option<CurrencyCode>,
    /// Currency of `market_cap` when the provider reports it.
    /// `Some(USD)` for Finnhub, CoinGecko; `None` otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap_currency: Option<CurrencyCode>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CandleResponse {
    pub asset_id: Option<i64>,
    pub date: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: Option<f64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct AssetDetailsResponse {
    pub asset: AssetResponse,
    pub quote: Option<QuoteResponse>,
    pub candles: Vec<CandleResponse>,
    pub ath: Option<f64>,
    pub atl: Option<f64>,
    pub week_52_high: Option<f64>,
    pub week_52_low: Option<f64>,
    pub pe_ratio: Option<f64>,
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
    pub fdv: Option<f64>,
    pub circulating_supply: Option<f64>,
    pub market_cap_rank: Option<f64>,
    pub total_supply: Option<f64>,
    pub max_supply: Option<f64>,
    pub genesis_date: Option<String>,
    pub previous_close: Option<f64>,
    pub eps: Option<f64>,
    pub dividend_yield: Option<f64>,
    pub shares_outstanding: Option<f64>,
    pub performance_1w: Option<f64>,
    pub performance_1m: Option<f64>,
    pub performance_3m: Option<f64>,
    pub performance_6m: Option<f64>,
    pub performance_ytd: Option<f64>,
    pub performance_1y: Option<f64>,
}

impl From<crate::models::AssetDetails> for AssetDetailsResponse {
    fn from(details: crate::models::AssetDetails) -> Self {
        Self {
            asset: AssetResponse {
                id: None,
                symbol: details.ticker,
                name: details.name,
                asset_type: details.asset_type,
                exchange: details.exchange,
                currency: details.currency.map(|c| c.as_str().to_string()),
                provider: details.provider,
                provider_id: details.provider_id,
                logo_url: details.logo_url,
            },
            quote: Some(QuoteResponse {
                asset_id: None,
                price: details.current_price,
                change_percent: details.day_change_percent,
                market_cap: details.market_cap,
                volume: details.volume,
                timestamp: None,
                currency: details.currency,
                unit: details.unit,
                volume_currency: details.volume_currency,
                market_cap_currency: details.market_cap_currency,
            }),
            candles: Vec::new(),
            ath: details.ath,
            atl: details.atl,
            week_52_high: details.week_52_high,
            week_52_low: details.week_52_low,
            pe_ratio: details.pe_ratio,
            beta: details.beta,
            forward_pe: details.forward_pe,
            ev_revenue: details.ev_revenue,
            ev_ebitda: details.ev_ebitda,
            gross_margin: details.gross_margin,
            operating_margin: details.operating_margin,
            net_profit_margin: details.net_profit_margin,
            revenue_growth_yoy: details.revenue_growth_yoy,
            eps_growth_yoy: details.eps_growth_yoy,
            current_ratio: details.current_ratio,
            debt_equity_ratio: details.debt_equity_ratio,
            ipo_date: details.ipo_date,
            sector: details.sector,
            industry: details.industry,
            country: details.country,
            fdv: details.fdv,
            circulating_supply: details.circulating_supply,
            market_cap_rank: details.market_cap_rank,
            total_supply: details.total_supply,
            max_supply: details.max_supply,
            genesis_date: details.genesis_date,
            previous_close: details.previous_close,
            eps: details.eps,
            dividend_yield: details.dividend_yield,
            shares_outstanding: details.shares_outstanding,
            performance_1w: details.performance_1w,
            performance_1m: details.performance_1m,
            performance_3m: details.performance_3m,
            performance_6m: details.performance_6m,
            performance_ytd: details.performance_ytd,
            performance_1y: details.performance_1y,
            currency: details.currency,
            unit: details.unit,
        }
    }
}
