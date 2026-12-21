use crate::models::currency::CurrencyCode;
use crate::services::fx::HistoricalFxObservation;
use sqlx::Row;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

pub struct SqliteHistoricalFxRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteHistoricalFxRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }

    pub async fn find_candidates(
        &self,
        base: CurrencyCode,
        quote: CurrencyCode,
        requested_date: &str,
    ) -> anyhow::Result<Vec<HistoricalFxObservation>> {
        let rows = sqlx::query(
            r#"
            SELECT base_currency, quote_currency, actual_rate_date, rate, provider, retrieved_at
            FROM historical_fx_rates
            WHERE base_currency = ?1
              AND quote_currency = ?2
              AND actual_rate_date <= ?3
            ORDER BY actual_rate_date DESC
            "#,
        )
        .bind(base.as_str())
        .bind(quote.as_str())
        .bind(requested_date)
        .fetch_all(&*self.pool)
        .await?;

        let mut observations = Vec::new();
        for row in rows {
            let base: String = row.get("base_currency");
            let quote: String = row.get("quote_currency");
            observations.push(HistoricalFxObservation {
                base_currency: CurrencyCode::from_str(&base).unwrap_or(base_currency_fallback(base)),
                quote_currency: CurrencyCode::from_str(&quote).unwrap_or(quote_currency_fallback(quote)),
                actual_rate_date: row.get("actual_rate_date"),
                rate: row.get("rate"),
                provider: row.get("provider"),
                retrieved_at: row.get("retrieved_at"),
            });
        }
        Ok(observations)
    }

    pub async fn upsert(&self, observation: &HistoricalFxObservation, _requested_date: &str) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO historical_fx_rates (
                base_currency, quote_currency, actual_rate_date, rate, provider, retrieved_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
            ON CONFLICT(base_currency, quote_currency, actual_rate_date, provider)
            DO UPDATE SET
                rate = excluded.rate,
                retrieved_at = excluded.retrieved_at
            "#,
        )
        .bind(observation.base_currency.as_str())
        .bind(observation.quote_currency.as_str())
        .bind(&observation.actual_rate_date)
        .bind(observation.rate)
        .bind(&observation.provider)
        .bind(&observation.retrieved_at)
        .execute(&*self.pool)
        .await?;
        Ok(())
    }
}

fn base_currency_fallback(value: String) -> CurrencyCode {
    CurrencyCode::from_str(&value).unwrap_or(CurrencyCode::USD)
}

fn quote_currency_fallback(value: String) -> CurrencyCode {
    CurrencyCode::from_str(&value).unwrap_or(CurrencyCode::USD)
}
#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::SqlitePool;

    #[tokio::test]
    async fn historical_fx_repository_insert_read_upsert() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let repo = SqliteHistoricalFxRepository::new(Arc::new(pool));

        let obs = HistoricalFxObservation {
            base_currency: CurrencyCode::EUR,
            quote_currency: CurrencyCode::USD,
            actual_rate_date: "2024-01-05".to_string(),
            rate: 1.1,
            provider: "frankfurter".to_string(),
            retrieved_at: "2024-01-05T00:00:00Z".to_string(),
        };
        repo.upsert(&obs, "2024-01-05").await.unwrap();

        let found = repo.find_candidates(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-05").await.unwrap();
        assert_eq!(found.len(), 1);
        assert!((found[0].rate - 1.1).abs() < f64::EPSILON);

        let mut obs2 = obs.clone();
        obs2.rate = 1.2;
        repo.upsert(&obs2, "2024-01-05").await.unwrap();
        let found = repo.find_candidates(CurrencyCode::EUR, CurrencyCode::USD, "2024-01-05").await.unwrap();
        assert_eq!(found.len(), 1);
        assert!((found[0].rate - 1.2).abs() < f64::EPSILON);
    }

    #[tokio::test]
    async fn historical_fx_repository_primary_key_uniqueness() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();

        sqlx::query(
            r#"
            INSERT INTO historical_fx_rates (
                base_currency, quote_currency, actual_rate_date, rate, provider, retrieved_at
            ) VALUES ('EUR', 'USD', '2024-01-05', 1.1, 'frankfurter', '2024-01-05T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let result = sqlx::query(
            r#"
            INSERT INTO historical_fx_rates (
                base_currency, quote_currency, actual_rate_date, rate, provider, retrieved_at
            ) VALUES ('EUR', 'USD', '2024-01-05', 1.2, 'frankfurter', '2024-01-05T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await;

        assert!(result.is_err());
    }
}
