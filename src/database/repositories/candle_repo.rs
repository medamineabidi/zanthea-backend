use anyhow::Context;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct Candle {
    pub asset_id: i64,
    pub timestamp: String,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: Option<f64>,
}

pub trait CandleRepository: Send + Sync {
    async fn find_range(
        &self,
        asset_id: i64,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<Candle>>;
    async fn upsert_batch(&self, candles: &[Candle]) -> anyhow::Result<()>;
}

impl Candle {
    pub fn from_close(asset_id: i64, timestamp: String, close: f64) -> Self {
        Self {
            asset_id,
            timestamp,
            open: close,
            high: close,
            low: close,
            close,
            volume: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct SqliteCandleRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteCandleRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl CandleRepository for SqliteCandleRepository {
    async fn find_range(
        &self,
        asset_id: i64,
        start: &str,
        end: &str,
    ) -> anyhow::Result<Vec<Candle>> {
        sqlx::query_as!(
            Candle,
            "SELECT asset_id, timestamp, open, high, low, close, volume FROM candles WHERE asset_id = ? AND timestamp >= ? AND timestamp <= ? ORDER BY timestamp ASC",
            asset_id,
            start,
            end
        )
        .fetch_all(&*self.pool)
        .await
        .context("Failed to find candles in range")
    }

    async fn upsert_batch(&self, candles: &[Candle]) -> anyhow::Result<()> {
        for candle in candles {
            sqlx::query!(
                "INSERT INTO candles (asset_id, timestamp, open, high, low, close, volume) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT(asset_id, timestamp) DO UPDATE SET open = excluded.open, high = excluded.high, low = excluded.low, close = excluded.close, volume = excluded.volume",
                candle.asset_id,
                candle.timestamp,
                candle.open,
                candle.high,
                candle.low,
                candle.close,
                candle.volume
            )
            .execute(&*self.pool)
            .await
            .context("Failed to upsert candle")?;
        }

        Ok(())
    }
}
