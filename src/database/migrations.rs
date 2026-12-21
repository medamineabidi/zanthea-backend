use anyhow::Context;
use sqlx::Acquire;
use sqlx::Executor;
use sqlx::migrate::{AppliedMigration, MigrateError, Migrator};
use sqlx::sqlite::SqlitePool;
use sqlx::sqlite::SqlitePoolOptions;
use std::collections::HashMap;
use std::time::Duration;
use std::time::Instant;

pub async fn run_migrations(pool: &SqlitePool) -> anyhow::Result<()> {
    let migrator = sqlx::migrate!("./src/database/migrations");
    let mut conn = pool.acquire().await.context("failed to acquire migration connection")?;

    sqlx::Executor::execute(&mut *conn, "PRAGMA foreign_keys = OFF")
        .await
        .context("failed to disable foreign keys for migration")?;

    let result = run_migrations_with_foreign_key_check(&mut *conn, &migrator).await;

    let _ = sqlx::Executor::execute(&mut *conn, "PRAGMA foreign_keys = ON").await;
    let fk_enabled: (i64,) = sqlx::query_as("PRAGMA foreign_keys")
        .fetch_one(&mut *conn)
        .await
        .context("failed to verify foreign key enforcement")?;
    if fk_enabled.0 != 1 {
        return Err(anyhow::anyhow!("foreign key enforcement is not enabled"));
    }

    result.map_err(|e| anyhow::anyhow!("Failed to run migrations: {e}"))
}

async fn run_migrations_with_foreign_key_check(
    conn: &mut sqlx::SqliteConnection,
    migrator: &Migrator,
) -> Result<(), MigrateError> {
    sqlx::Executor::execute(
        &mut *conn,
        r#"
CREATE TABLE IF NOT EXISTS _sqlx_migrations (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    installed_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    success BOOLEAN NOT NULL,
    checksum BLOB NOT NULL,
    execution_time BIGINT NOT NULL
);
                "#,
    )
    .await?;

    let version: Option<(i64,)> = sqlx::query_as(
        "SELECT version FROM _sqlx_migrations WHERE success = false ORDER BY version LIMIT 1",
    )
    .fetch_optional(&mut *conn)
    .await?;

    if let Some((version,)) = version {
        return Err(MigrateError::Dirty(version));
    }

    let rows: Vec<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&mut *conn)
            .await?;

    let applied_migrations: Vec<AppliedMigration> = rows
        .into_iter()
        .map(|(version, checksum)| AppliedMigration {
            version,
            checksum: checksum.into(),
        })
        .collect();

    validate_applied_migrations(&applied_migrations, migrator)?;

    let applied_migrations: HashMap<_, _> = applied_migrations
        .into_iter()
        .map(|m| (m.version, m))
        .collect();

    for migration in migrator.iter() {
        if migration.migration_type.is_down_migration() {
            continue;
        }

        match applied_migrations.get(&migration.version) {
                Some(applied_migration) => {
                    let checksum_ok = migration.checksum == applied_migration.checksum
                        || is_historical_migration_checksum(
                            migration.version,
                            applied_migration.checksum.as_ref(),
                        );
                    if !checksum_ok {
                        return Err(MigrateError::VersionMismatch(migration.version));
                    }
                }
            None => {
                let mut tx = sqlx::Acquire::begin(&mut *conn).await?;
                let start = Instant::now();

                tx.execute(&*migration.sql)
                    .await
                    .map_err(|e| MigrateError::ExecuteMigration(e, migration.version))?;

                let violations: Vec<(String, i64, String, i64)> =
                    sqlx::query_as("PRAGMA foreign_key_check")
                        .fetch_all(&mut *tx)
                        .await?;

                if !violations.is_empty() {
                    tx.rollback().await?;
                    return Err(MigrateError::ExecuteMigration(
                        sqlx::Error::Protocol(format!(
                            "foreign key check failed: {violations:?}"
                        )),
                        migration.version,
                    ));
                }

                let _ = sqlx::query(
                    r#"
                    INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
                    VALUES (?1, ?2, TRUE, ?3, -1)
                    "#,
                )
                .bind(migration.version)
                .bind(&*migration.description)
                .bind(&*migration.checksum)
                .execute(&mut *tx)
                .await?;

                tx.commit().await?;

                let elapsed = start.elapsed();

                let _ = sqlx::query(
                    r#"
                    UPDATE _sqlx_migrations
                    SET execution_time = ?1
                    WHERE version = ?2
                    "#,
                )
                .bind(elapsed.as_nanos() as i64)
                .bind(migration.version)
                .execute(&mut *conn)
                .await?;
            }
        }
    }

    Ok(())
}

fn is_historical_migration_checksum(version: i64, checksum: &[u8]) -> bool {
    const HISTORICAL: &[(i64, &str)] = &[
        (
            11,
            "27432222e0bfee8967f321a74899801900a57c3322cf4619672b479002dfade73f69b664b9c2d0e8e121eeb2992fef32",
        ),
        (
            19,
            "54a3479f6f8a51f7370045c2d392844edfa42d8bc5afad2b00d1065e2f66a46fd03f86562a4b0ac883ab6f77f58f5823",
        ),
    ];
    HISTORICAL.iter().any(|(v, hex)| {
        *v == version && hex_decode(hex).as_slice() == checksum
    })
}

fn hex_decode(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap_or(0))
        .collect()
}

fn validate_applied_migrations(
    applied_migrations: &[sqlx::migrate::AppliedMigration],
    migrator: &Migrator,
) -> Result<(), MigrateError> {
    if migrator.ignore_missing {
        return Ok(());
    }

    let migrations: std::collections::HashSet<_> =
        migrator.iter().map(|m| m.version).collect();

    for applied_migration in applied_migrations {
        if !migrations.contains(&applied_migration.version) {
            return Err(MigrateError::VersionMissing(applied_migration.version));
        }
    }

    Ok(())
}

    #[tokio::test]
    async fn migration_checksum_historical_both_accepted() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_hist_both.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        // Tamper to historical checksums
        let h11 = hex_decode("27432222e0bfee8967f321a74899801900a57c3322cf4619672b479002dfade73f69b664b9c2d0e8e121eeb2992fef32");
        let h19 = hex_decode("54a3479f6f8a51f7370045c2d392844edfa42d8bc5afad2b00d1065e2f66a46fd03f86562a4b0ac883ab6f77f58f5823");
        sqlx::query("UPDATE _sqlx_migrations SET checksum=? WHERE version=11").bind(h11).execute(&pool).await.unwrap();
        sqlx::query("UPDATE _sqlx_migrations SET checksum=? WHERE version=19").bind(h19).execute(&pool).await.unwrap();
        let result = run_migrations(&pool).await;
        assert!(result.is_ok(), "{:?}", result.err());
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

    #[tokio::test]
    async fn migration_checksum_current_accepted() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_current.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        let result = run_migrations(&pool).await;
        assert!(result.is_ok(), "{:?}", result.err());
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

    #[tokio::test]
    async fn migration_checksum_historical_11_only_accepted() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_hist_11.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        let h11 = hex_decode("27432222e0bfee8967f321a74899801900a57c3322cf4619672b479002dfade73f69b664b9c2d0e8e121eeb2992fef32");
        sqlx::query("UPDATE _sqlx_migrations SET checksum=? WHERE version=11").bind(h11).execute(&pool).await.unwrap();
        let result = run_migrations(&pool).await;
        assert!(result.is_ok(), "{:?}", result.err());
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

    #[tokio::test]
    async fn migration_checksum_historical_19_only_accepted() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_hist_19.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        let h19 = hex_decode("54a3479f6f8a51f7370045c2d392844edfa42d8bc5afad2b00d1065e2f66a46fd03f86562a4b0ac883ab6f77f58f5823");
        sqlx::query("UPDATE _sqlx_migrations SET checksum=? WHERE version=19").bind(h19).execute(&pool).await.unwrap();
        let result = run_migrations(&pool).await;
        assert!(result.is_ok(), "{:?}", result.err());
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

    #[tokio::test]
    async fn migration_checksum_incorrect_11_rejected() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_bad_11.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        let bad = vec![0u8; 48];
        sqlx::query("UPDATE _sqlx_migrations SET checksum=? WHERE version=11").bind(bad).execute(&pool).await.unwrap();
        let result = run_migrations(&pool).await;
        assert!(result.is_err());
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

    #[tokio::test]
    async fn migration_checksum_incorrect_19_rejected() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_bad_19.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        let bad = vec![0u8; 48];
        sqlx::query("UPDATE _sqlx_migrations SET checksum=? WHERE version=19").bind(bad).execute(&pool).await.unwrap();
        let result = run_migrations(&pool).await;
        assert!(result.is_err());
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

    #[tokio::test]
    async fn migration_checksum_incorrect_unrelated_rejected() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_bad_10.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        let bad = vec![0u8; 48];
        sqlx::query("UPDATE _sqlx_migrations SET checksum=? WHERE version=10").bind(bad).execute(&pool).await.unwrap();
        let result = run_migrations(&pool).await;
        assert!(result.is_err());
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

    #[tokio::test]
    async fn migration_checksum_fresh_records_current() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let db_path = tmp.path().join("mig_fresh2.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = SqlitePoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        run_migrations(&pool).await.unwrap();
        let row: (Vec<u8>,) = sqlx::query_as("SELECT checksum FROM _sqlx_migrations WHERE version=11").fetch_one(&pool).await.unwrap();
        let current = hex_decode("4d16c706db1945a778d9274013c37839ab868df20c4be90cfc23fb00af32b5553a9d3e6e09856958b6eb2e0621b9a180");
        assert_eq!(row.0, current);
        pool.close().await;
        let _ = std::fs::remove_file(db_path);
    }

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn migrations_pass_against_production_db_copy() {
        let (test_db_path, _temp_dir_guard) = match std::env::var("ZANTHEA_TEST_DB") {
            Ok(p) => (p, None),
            Err(_) => {
                let tmp = tempfile::TempDir::new().expect("temp dir");
                let p = tmp.path().join("migrations_validation.db");
                let _ = std::fs::remove_file(&p);
                let _ = std::fs::File::create(&p);
                (p.to_string_lossy().to_string(), Some(tmp))
            }
        };

        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite:{}", test_db_path))
            .await
            .expect("failed to connect to test database copy");

        let result = run_migrations(&pool).await;
        assert!(result.is_ok(), "migrations failed: {:?}", result.err());

        let columns: Vec<(String,)> = sqlx::query_as(
            "SELECT name FROM pragma_table_info('market_metadata_cache') WHERE name IN ('forward_pe', 'ev_revenue', 'ev_ebitda', 'gross_margin', 'operating_margin', 'net_profit_margin', 'revenue_growth_yoy', 'eps_growth_yoy', 'current_ratio', 'debt_equity_ratio')"
        )
        .fetch_all(&pool)
        .await
        .expect("failed to query columns");

        let found: std::collections::HashSet<String> = columns.into_iter().map(|(name,)| name).collect();
        let expected = [
            "forward_pe", "ev_revenue", "ev_ebitda", "gross_margin",
            "operating_margin", "net_profit_margin", "revenue_growth_yoy",
            "eps_growth_yoy", "current_ratio", "debt_equity_ratio",
        ];
        for col in expected {
            assert!(found.contains(col), "column {} should exist after migration 42", col);
        }

        let vol_cols: Vec<(String,)> = sqlx::query_as(
            "SELECT name FROM pragma_table_info('market_quotes_cache') WHERE name IN ('volume_currency', 'market_cap_currency')"
        )
        .fetch_all(&pool)
        .await
        .expect("failed to query columns");
        assert_eq!(vol_cols.len(), 2, "volume_currency and market_cap_currency should exist");

        drop(_temp_dir_guard);
        pool.close().await;
    }

    #[tokio::test]
    async fn snapshot_version_unique_identity() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert portfolio");

        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert quote set");
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert fx set");

        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to insert version");

        let duplicate = sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 200.0, 0.0, 200.0, 90.0, 110.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await;

        assert!(duplicate.is_err());

        pool.close().await;
    }

    #[tokio::test]
    async fn snapshot_version_immutable_update_rejected() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert portfolio");
        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert quote set");
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert fx set");
        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to insert version");

        let result = sqlx::query("UPDATE portfolio_snapshot_versions SET holdings_market_value = 200.0 WHERE portfolio_id = 1 AND date = '2024-01-01' AND generation = 1")
            .execute(&pool)
            .await;
        assert!(result.is_err());

        pool.close().await;
    }

    #[tokio::test]
    async fn snapshot_version_immutable_delete_rejected() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert portfolio");
        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert quote set");
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert fx set");
        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to insert version");

        let result = sqlx::query("DELETE FROM portfolio_snapshot_versions WHERE portfolio_id = 1 AND date = '2024-01-01' AND generation = 1")
            .execute(&pool)
            .await;
        assert!(result.is_err());

        pool.close().await;
    }

    #[tokio::test]
    async fn quote_observation_set_unique_ownership() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert portfolio");
        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert quote set");
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert fx set");

        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to insert first version");

        let result = sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-02', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-02', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-02T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await;

        assert!(result.is_err());

        pool.close().await;
    }

    #[tokio::test]
    async fn fx_observation_set_unique_ownership() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert portfolio");
        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert quote set");
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert fx set");

        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to insert first version");

        let result = sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-02', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-02', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-02T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await;

        assert!(result.is_err());

        pool.close().await;
    }

    #[tokio::test]
    async fn legacy_write_invalidates_selection() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert portfolio");
        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert quote set");
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool)
            .await
            .expect("failed to insert fx set");
        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool)
        .await
        .expect("failed to insert version");

        sqlx::query("INSERT INTO portfolio_snapshots (portfolio_id, date, total_value, total_cost_basis, total_pnl, created_at, current_generation, selection_stale) VALUES (1, '2024-01-01', 100.0, 90.0, 10.0, '2024-01-01T00:00:00Z', 1, 0)")
            .execute(&pool)
            .await
            .expect("failed to insert selected snapshot");

        sqlx::query("UPDATE portfolio_snapshots SET total_value = 110.0 WHERE portfolio_id = 1 AND date = '2024-01-01'")
            .execute(&pool)
            .await
            .expect("failed to update legacy field");

        let row: (Option<i64>, i64) = sqlx::query_as("SELECT current_generation, selection_stale FROM portfolio_snapshots WHERE portfolio_id = 1 AND date = '2024-01-01'")
            .fetch_one(&pool)
            .await
            .expect("failed to read snapshot");
        assert!(row.0.is_none());
        assert_eq!(row.1, 1);

        pool.close().await;
    }

    #[tokio::test]
    async fn fresh_database_initializes_correctly() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");

        let result = run_migrations(&pool).await;
        assert!(result.is_ok(), "fresh migrations failed: {:?}", result.err());

        let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM _sqlx_migrations WHERE success = 1")
            .fetch_one(&pool)
            .await
            .expect("failed to count migrations");

        assert!(count.0 >= 41, "expected at least 41 migrations, got {}", count.0);

        let columns: Vec<(String,)> = sqlx::query_as(
            "SELECT name FROM pragma_table_info('market_metadata_cache') WHERE name IN ('forward_pe', 'ev_revenue', 'ev_ebitda', 'gross_margin', 'operating_margin', 'net_profit_margin', 'revenue_growth_yoy', 'eps_growth_yoy', 'current_ratio', 'debt_equity_ratio')"
        )
        .fetch_all(&pool)
        .await
        .expect("failed to query columns");

        assert_eq!(columns.len(), 10, "all 10 fundamental ratio columns should exist");

        pool.close().await;
    }
    #[tokio::test]
    async fn concurrent_migration_attempts_do_not_duplicate_migrations() {
        let db_path = std::path::PathBuf::from("zanthea_concurrency_test.db");
        let _ = std::fs::remove_file(&db_path);
        let url = "sqlite:file:zanthea_concurrency?mode=memory&cache=shared".to_string();
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("failed to connect concurrency test database");

        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let pool_a = pool.clone();
        let barrier_a = barrier.clone();
        let task_a = tokio::spawn(async move {
            barrier_a.wait().await;
            run_migrations(&pool_a).await
        });
        let pool_b = pool.clone();
        let barrier_b = barrier.clone();
        let task_b = tokio::spawn(async move {
            barrier_b.wait().await;
            run_migrations(&pool_b).await
        });
        let first = task_a.await.expect("first migration task panicked");
        let second = task_b.await.expect("second migration task panicked");

        assert!(first.is_ok() || second.is_ok(), "at least one concurrent migration attempt must succeed");

        let count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM _sqlx_migrations WHERE success = 1")
            .fetch_one(&pool)
            .await
            .expect("failed to count migrations");
        assert!(count.0 >= 47, "expected all migrations, got {}", count.0);

        let fk_enabled: (i64,) = sqlx::query_as("PRAGMA foreign_keys")
            .fetch_one(&pool)
            .await
            .expect("failed to read foreign_keys");
        assert_eq!(fk_enabled.0, 1, "foreign keys must be enabled");

        pool.close().await;
        let _ = std::fs::remove_file(&db_path);
    }
    #[tokio::test]
    async fn quote_observation_consistency_rejects_mismatched_insert() {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query(r#"INSERT INTO quote_observation_set_members (quote_observation_set_id, asset_id, provider, provider_id, symbol, asset_type, currency, unit, adjustment_basis, actual_date, price, retrieved_at) VALUES (1, 1, 'historical', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-01', 100.0, '2024-01-01T00:00:00Z')"#)
            .execute(&pool).await.unwrap();
        sqlx::query(r#"INSERT INTO fx_observation_set_members (fx_observation_set_id, base_currency, quote_currency, actual_rate_date, rate, provider, retrieved_at) VALUES (1, 'EUR', 'USD', '2024-01-01', 1.1, 'frankfurter', '2024-01-01T00:00:00Z')"#)
            .execute(&pool).await.unwrap();
        sqlx::query(r#"INSERT INTO portfolio_snapshot_versions (portfolio_id, date, generation, holdings_market_value, cash_balance, portfolio_value_cash_inclusive, total_cost_basis, total_pnl, holdings_completeness_status, cash_completeness_status, portfolio_completeness_status, invalidation_generation, valuation_algorithm_version, accounting_methodology_version, transaction_cutoff_date, transaction_ordering_version, price_adjustment_policy, fx_conversion_convention, quote_observation_set_id, fx_observation_set_id, created_at) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')"#)
            .execute(&pool).await.unwrap();

        let invalid = sqlx::query(r#"INSERT INTO portfolio_snapshot_position_inputs (portfolio_id, date, generation, asset_id, symbol, asset_type, quantity_used, cost_basis_used, valuation_currency, valuation_unit, price_status, price_provider, price_provider_id, price_actual_date, price, price_currency, price_unit, price_adjustment_basis, fx_status, fx_base_currency, fx_quote_currency, fx_actual_rate_date, fx_rate, fx_provider, market_value, unrealized_pnl, valuation_status, quote_observation_set_id, fx_observation_set_id) VALUES (1, '2024-01-01', 1, 1, 'AAPL', 'Stock', 10.0, 90.0, 'USD', 'standard', 'Complete', 'historical', 'WRONG', '2024-01-01', 100.0, 'USD', 'standard', 'raw', 'Complete', 'EUR', 'USD', '2024-01-01', 1.1, 'frankfurter', 100.0, 10.0, 'Complete', 1, 1)"#)
            .execute(&pool).await;
        assert!(invalid.is_err(), "wrong quote provider_id must be rejected");

        let invalid_fx = sqlx::query(r#"INSERT INTO portfolio_snapshot_position_inputs (portfolio_id, date, generation, asset_id, symbol, asset_type, quantity_used, cost_basis_used, valuation_currency, valuation_unit, price_status, price_provider, price_provider_id, price_actual_date, price, price_currency, price_unit, price_adjustment_basis, fx_status, fx_base_currency, fx_quote_currency, fx_actual_rate_date, fx_rate, fx_provider, market_value, unrealized_pnl, valuation_status, quote_observation_set_id, fx_observation_set_id) VALUES (1, '2024-01-01', 1, 2, 'MSFT', 'Stock', 1.0, 1.0, 'EUR', 'standard', 'Complete', 'historical', 'AAPL', '2024-01-01', 100.0, 'USD', 'standard', 'raw', 'Complete', 'EUR', 'USD', '2024-01-01', 9.9, 'frankfurter', 100.0, 1.0, 'Complete', 1, 1)"#)
            .execute(&pool).await;
        assert!(invalid_fx.is_err(), "wrong fx rate must be rejected");

        let valid_incomplete = sqlx::query(r#"INSERT INTO portfolio_snapshot_position_inputs (portfolio_id, date, generation, asset_id, symbol, asset_type, quantity_used, cost_basis_used, valuation_currency, valuation_unit, price_status, fx_status, valuation_status) VALUES (1, '2024-01-01', 1, 3, 'CASH', 'Cash', 1.0, 0.0, NULL, NULL, 'IncompleteMissingPrice', 'NoConversionRequired', 'Incomplete')"#)
            .execute(&pool).await;
        assert!(valid_incomplete.is_ok(), "incomplete position without observation membership must be allowed");

        pool.close().await;
    }

    #[tokio::test]
    async fn legacy_same_value_update_invalidates_selection() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .expect("failed to create in-memory SQLite pool");
        run_migrations(&pool).await.expect("migrations failed");

        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Test', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.expect("failed to insert portfolio");
        sqlx::query("INSERT INTO quote_observation_sets (quote_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool).await.expect("failed to insert quote set");
        sqlx::query("INSERT INTO fx_observation_sets (fx_observation_set_id, created_at) VALUES (1, '2024-01-01T00:00:00Z')")
            .execute(&pool).await.expect("failed to insert fx set");
        sqlx::query(
            r#"
            INSERT INTO portfolio_snapshot_versions (
                portfolio_id, date, generation, holdings_market_value, cash_balance,
                portfolio_value_cash_inclusive, total_cost_basis, total_pnl,
                holdings_completeness_status, cash_completeness_status,
                portfolio_completeness_status, invalidation_generation,
                valuation_algorithm_version, accounting_methodology_version,
                transaction_cutoff_date, transaction_ordering_version,
                price_adjustment_policy, fx_conversion_convention,
                quote_observation_set_id, fx_observation_set_id, created_at
            ) VALUES (1, '2024-01-01', 1, 100.0, 0.0, 100.0, 90.0, 10.0, 'Complete', 'Unknown', 'Incomplete', 1, 'v1', 'fifo_v1', '2024-01-01', 'executed_at,id', 'raw', 'frankfurter_usd_per_source', 1, 1, '2024-01-01T00:00:00Z')
            "#,
        )
        .execute(&pool).await.expect("failed to insert version");
        sqlx::query("INSERT INTO portfolio_snapshots (portfolio_id, date, total_value, total_cost_basis, total_pnl, created_at, current_generation, selection_stale) VALUES (1, '2024-01-01', 100.0, 90.0, 10.0, '2024-01-01T00:00:00Z', 1, 0)")
            .execute(&pool).await.expect("failed to insert selected snapshot");

        sqlx::query("UPDATE portfolio_snapshots SET total_value = 100.0, cash_balance = 5.0 WHERE portfolio_id = 1 AND date = '2024-01-01'")
            .execute(&pool).await.expect("failed to update legacy field");

        let row: (Option<i64>, i64, f64) = sqlx::query_as("SELECT current_generation, selection_stale, cash_balance FROM portfolio_snapshots WHERE portfolio_id = 1 AND date = '2024-01-01'")
            .fetch_one(&pool).await.expect("failed to read snapshot");
        assert!(row.0.is_none());
        assert_eq!(row.1, 1);
        assert!((row.2 - 5.0).abs() < f64::EPSILON);

        pool.close().await;
    }

}


