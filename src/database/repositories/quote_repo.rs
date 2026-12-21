use anyhow::Context;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;

#[derive(Debug, Clone)]
pub struct Quote {
    pub asset_id: i64,
    pub price: f64,
    pub change_percent: Option<f64>,
    pub previous_close: Option<f64>,
    pub day_change: Option<f64>,
    pub market_cap: Option<f64>,
    pub volume: Option<f64>,
    pub timestamp: String,
    /// Source/listing currency preserved from the `MarketQuote` at upsert time.
    ///
    /// `None` when the original quote had `None` (provider did not disclose).
    /// Serialized as a text ISO code or NULL in the database.
    pub currency: Option<CurrencyCode>,
    /// Unit preserved from the `MarketQuote` at upsert time.
    ///
    /// Stored as the string "standard" or "minor" so it survives a
    /// SQLite round trip without any re-derivation.
    pub unit: MoneyUnit,
    /// Currency of volume when monetary (e.g. USD for CoinGecko).
    /// `None` when volume is share/base-unit count (no currency).
    pub volume_currency: Option<CurrencyCode>,
    /// Currency of market_cap when the provider reports it (e.g. USD
    /// for Finnhub, CoinGecko). `None` when market cap
    /// is unavailable or is a share/base-unit valuation.
    pub market_cap_currency: Option<CurrencyCode>,
}

pub trait QuoteRepository: Send + Sync {
    async fn find_latest(&self, asset_id: i64) -> anyhow::Result<Option<Quote>>;
    async fn upsert(&self, quote: &Quote) -> anyhow::Result<()>;
}

#[derive(Clone, Debug)]
pub struct SqliteQuoteRepository {
    pool: Arc<SqlitePool>,
}

impl Quote {
    pub fn from_market_quote(asset_id: i64, quote: &crate::models::MarketQuote) -> Self {
        let day_change = quote.previous_close.map(|pc| quote.current_price - pc);
        Self {
            asset_id,
            price: quote.current_price,
            change_percent: quote.change_percent_24h,
            previous_close: quote.previous_close,
            day_change,
            market_cap: quote.market_cap,
            volume: quote.volume_24h,
            timestamp: quote.retrieved_at.to_rfc3339(),
            currency: quote.currency,
            unit: quote.unit,
            volume_currency: quote.volume_currency,
            market_cap_currency: quote.market_cap_currency,
        }
    }
}

impl SqliteQuoteRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl QuoteRepository for SqliteQuoteRepository {
    async fn find_latest(&self, asset_id: i64) -> anyhow::Result<Option<Quote>> {
        let row = sqlx::query!(
            r#"
            SELECT
                asset_id,
                price,
                change_percent,
                previous_close,
                day_change,
                market_cap,
                volume,
                volume_currency,
                market_cap_currency,
                timestamp,
                currency,
                unit
            FROM latest_quotes WHERE asset_id = ?
            "#,
            asset_id
        )
        .fetch_optional(&*self.pool)
        .await
        .context("Failed to find latest quote")?;

        Ok(row.map(|r| Quote {
            asset_id: r.asset_id,
            price: r.price,
            change_percent: r.change_percent,
            previous_close: r.previous_close,
            day_change: r.day_change,
            market_cap: r.market_cap,
            volume: r.volume,
            volume_currency: r
                .volume_currency
                .as_deref()
                .and_then(CurrencyCode::from_str),
            market_cap_currency: r
                .market_cap_currency
                .as_deref()
                .and_then(CurrencyCode::from_str),
            timestamp: r.timestamp,
            currency: r.currency.as_deref().and_then(CurrencyCode::from_str),
            unit: MoneyUnit::from_str(&r.unit).unwrap_or(MoneyUnit::Standard),
        }))
    }

    async fn upsert(&self, quote: &Quote) -> anyhow::Result<()> {
        let currency_str = quote.currency.as_ref().map(|c| c.as_str().to_string());
        let unit_str = quote.unit.as_str().to_string();
        let volume_currency_str = quote
            .volume_currency
            .as_ref()
            .map(|c| c.as_str().to_string());
        let market_cap_currency_str = quote
            .market_cap_currency
            .as_ref()
            .map(|c| c.as_str().to_string());
        sqlx::query!(
            r#"
            INSERT INTO latest_quotes (
                asset_id, price, change_percent, previous_close, day_change,
                market_cap, volume, volume_currency, market_cap_currency, timestamp, currency, unit
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
            ON CONFLICT(asset_id) DO UPDATE SET
                price = excluded.price,
                change_percent = excluded.change_percent,
                previous_close = excluded.previous_close,
                day_change = excluded.day_change,
                market_cap = excluded.market_cap,
                volume = excluded.volume,
                volume_currency = excluded.volume_currency,
                market_cap_currency = excluded.market_cap_currency,
                timestamp = excluded.timestamp,
                currency = excluded.currency,
                unit = excluded.unit
            "#,
            quote.asset_id,
            quote.price,
            quote.change_percent,
            quote.previous_close,
            quote.day_change,
            quote.market_cap,
            quote.volume,
            volume_currency_str,
            market_cap_currency_str,
            quote.timestamp,
            currency_str,
            unit_str
        )
        .execute(&*self.pool)
        .await
        .context("Failed to upsert quote")?;

        Ok(())
    }
}
