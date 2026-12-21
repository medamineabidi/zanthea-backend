use crate::models::currency::CurrencyCode;
use crate::models::money_value::MoneyUnit;
use crate::services::historical_price_service::{HistoricalPriceObservation, PriceAdjustmentBasis};
use sqlx::Row;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

pub struct SqliteHistoricalPriceRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteHistoricalPriceRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }

    pub async fn find_candidates(
        &self,
        provider: &str,
        provider_id: &str,
        symbol: &str,
        currency: CurrencyCode,
        unit: MoneyUnit,
        adjustment_basis: PriceAdjustmentBasis,
        requested_date: &str,
    ) -> anyhow::Result<Vec<HistoricalPriceObservation>> {
        let currency_str = currency.as_str().to_string();
        let unit_str = unit.as_str().to_string();
        let basis_str = adjustment_basis.as_str().to_string();

        let rows = sqlx::query(
            r#"
            SELECT provider, provider_id, symbol, asset_type, currency, unit,
                   adjustment_basis, actual_date, price, source_timestamp, retrieved_at
            FROM historical_price_observations
            WHERE provider = ?1
              AND provider_id = ?2
              AND symbol = ?3
              AND currency = ?4
              AND unit = ?5
              AND adjustment_basis = ?6
              AND actual_date <= ?7
            ORDER BY actual_date DESC
            "#,
        )
        .bind(provider)
        .bind(provider_id)
        .bind(symbol)
        .bind(currency_str)
        .bind(unit_str)
        .bind(basis_str)
        .bind(requested_date)
        .fetch_all(&*self.pool)
        .await?;

        let mut observations = Vec::new();
        for row in rows {
            let currency: String = row.get("currency");
            let unit: String = row.get("unit");
            let basis: String = row.get("adjustment_basis");
            observations.push(HistoricalPriceObservation {
                provider: row.get("provider"),
                provider_id: row.get("provider_id"),
                symbol: row.get("symbol"),
                asset_type: row.get("asset_type"),
                currency: CurrencyCode::from_str(&currency).unwrap_or(CurrencyCode::USD),
                unit: MoneyUnit::from_str(&unit).unwrap_or(MoneyUnit::Standard),
                adjustment_basis: PriceAdjustmentBasis::from_str(&basis),
                actual_date: row.get("actual_date"),
                price: row.get("price"),
                retrieved_at: row.get("retrieved_at"),
            });
        }
        Ok(observations)
    }

    pub async fn upsert(&self, observation: &HistoricalPriceObservation) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            INSERT INTO historical_price_observations (
                provider, provider_id, symbol, asset_type, currency, unit,
                adjustment_basis, actual_date, price, source_timestamp, retrieved_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
            ON CONFLICT(provider, provider_id, symbol, currency, unit, adjustment_basis, actual_date)
            DO UPDATE SET
                asset_type = excluded.asset_type,
                price = excluded.price,
                source_timestamp = excluded.source_timestamp,
                retrieved_at = excluded.retrieved_at
            "#,
        )
        .bind(&observation.provider)
        .bind(&observation.provider_id)
        .bind(&observation.symbol)
        .bind(&observation.asset_type)
        .bind(observation.currency.as_str())
        .bind(observation.unit.as_str())
        .bind(observation.adjustment_basis.as_str())
        .bind(&observation.actual_date)
        .bind(observation.price)
        .bind(Option::<String>::None)
        .bind(&observation.retrieved_at)
        .execute(&*self.pool)
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::SqlitePool;

    #[tokio::test]
    async fn historical_price_repository_insert_read_upsert() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let repo = SqliteHistoricalPriceRepository::new(Arc::new(pool));

        let mut obs = HistoricalPriceObservation {
            provider: "CoinGecko".to_string(),
            provider_id: "AAPL".to_string(),
            symbol: "AAPL".to_string(),
            asset_type: "Stock".to_string(),
            currency: CurrencyCode::USD,
            unit: MoneyUnit::Standard,
            adjustment_basis: PriceAdjustmentBasis::Raw,
            actual_date: "2024-01-05".to_string(),
            price: 100.0,
            retrieved_at: "2024-01-05T00:00:00Z".to_string(),
        };
        repo.upsert(&obs).await.unwrap();

        let found = repo
            .find_candidates("CoinGecko", "AAPL", "AAPL", CurrencyCode::USD, MoneyUnit::Standard, PriceAdjustmentBasis::Raw, "2024-01-05")
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].price, 100.0);

        obs.price = 110.0;
        repo.upsert(&obs).await.unwrap();
        let found = repo
            .find_candidates("CoinGecko", "AAPL", "AAPL", CurrencyCode::USD, MoneyUnit::Standard, PriceAdjustmentBasis::Raw, "2024-01-05")
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].price, 110.0);
    }

    #[tokio::test]
    async fn historical_price_repository_primary_key_uniqueness() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();

        sqlx::query(
            r#"
            INSERT INTO historical_price_observations (
                provider, provider_id, symbol, asset_type, currency, unit,
                adjustment_basis, actual_date, price, retrieved_at
            ) VALUES ('CoinGecko', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-05', 100.0, '2024-01-05T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .unwrap();

        let result = sqlx::query(
            r#"
            INSERT INTO historical_price_observations (
                provider, provider_id, symbol, asset_type, currency, unit,
                adjustment_basis, actual_date, price, retrieved_at
            ) VALUES ('CoinGecko', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-05', 110.0, '2024-01-05T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn historical_price_repository_canonical_identity_isolation() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let repo = SqliteHistoricalPriceRepository::new(Arc::new(pool));

        let base = HistoricalPriceObservation {
            provider: "CoinGecko".to_string(),
            provider_id: "AAPL".to_string(),
            symbol: "AAPL".to_string(),
            asset_type: "Stock".to_string(),
            currency: CurrencyCode::USD,
            unit: MoneyUnit::Standard,
            adjustment_basis: PriceAdjustmentBasis::Raw,
            actual_date: "2024-01-05".to_string(),
            price: 100.0,
            retrieved_at: "2024-01-05T00:00:00Z".to_string(),
        };
        repo.upsert(&base).await.unwrap();

        let mut other_provider = base.clone();
        other_provider.provider = "CoinCap".to_string();
        other_provider.price = 101.0;
        repo.upsert(&other_provider).await.unwrap();

        let mut other_currency = base.clone();
        other_currency.currency = CurrencyCode::EUR;
        other_currency.price = 102.0;
        repo.upsert(&other_currency).await.unwrap();

        let found = repo
            .find_candidates("CoinGecko", "AAPL", "AAPL", CurrencyCode::USD, MoneyUnit::Standard, PriceAdjustmentBasis::Raw, "2024-01-05")
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].price, 100.0);
        assert_eq!(found[0].provider, "CoinGecko");
        assert_eq!(found[0].currency, CurrencyCode::USD);
    }


    #[tokio::test]
    async fn batch8_historical_price_identity_all_seven_fields() {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        sqlx::migrate!("./src/database/migrations").run(&pool).await.unwrap();
        let repo = SqliteHistoricalPriceRepository::new(Arc::new(pool));

        let base = HistoricalPriceObservation {
            provider: "P".to_string(),
            provider_id: "PID".to_string(),
            symbol: "SYM".to_string(),
            asset_type: "Stock".to_string(),
            currency: CurrencyCode::USD,
            unit: MoneyUnit::Standard,
            adjustment_basis: PriceAdjustmentBasis::Raw,
            actual_date: "2024-01-05".to_string(),
            price: 100.0,
            retrieved_at: "2024-01-05T00:00:00Z".to_string(),
        };
        repo.upsert(&base).await.unwrap();

        let mut dup = base.clone();
        dup.price = 999.0;
        repo.upsert(&dup).await.unwrap();
        let found = repo.find_candidates("P", "PID", "SYM", CurrencyCode::USD, MoneyUnit::Standard, PriceAdjustmentBasis::Raw, "2024-01-05").await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].price, 999.0);

        let variants: Vec<HistoricalPriceObservation> = vec![
            { let mut o = base.clone(); o.provider = "P2".to_string(); o.price = 1.0; o },
            { let mut o = base.clone(); o.provider_id = "PID2".to_string(); o.price = 2.0; o },
            { let mut o = base.clone(); o.symbol = "SYM2".to_string(); o.price = 3.0; o },
            { let mut o = base.clone(); o.currency = CurrencyCode::EUR; o.price = 4.0; o },
            { let mut o = base.clone(); o.unit = MoneyUnit::Minor; o.price = 5.0; o },
            { let mut o = base.clone(); o.adjustment_basis = PriceAdjustmentBasis::SplitAdjusted; o.price = 6.0; o },
            { let mut o = base.clone(); o.actual_date = "2024-01-06".to_string(); o.price = 7.0; o },
        ];
        for v in &variants {
            repo.upsert(v).await.unwrap();
        }
        let base_found = repo.find_candidates("P", "PID", "SYM", CurrencyCode::USD, MoneyUnit::Standard, PriceAdjustmentBasis::Raw, "2024-01-05").await.unwrap();
        assert_eq!(base_found.len(), 1);
        assert_eq!(base_found[0].price, 999.0);
    }
}
