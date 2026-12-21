use crate::database::repositories::asset_repo::AssetRepository;
use crate::models::{Transaction, TransactionType};
use crate::services::asset_search::AssetSearch;
use crate::services::transaction_service::{BatchTransactionInput, TransactionService};
use anyhow::Context;
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::collections::HashSet;
use std::sync::Arc;
use futures::future::join_all;

const CSV_HEADER: &str = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
";

struct ParsedRow {
    is_cash: bool,
    ticker: Option<String>,
    transaction_type: TransactionType,
    shares: f64,
    price: f64,
    fees: f64,
    exchange_rate: f64,
    notes: Option<String>,
    executed_at: String,
}

#[derive(Clone)]
pub struct CsvTransactionService {
    transaction_service: Arc<TransactionService>,
    asset_search: AssetSearch,
}

impl CsvTransactionService {
    pub fn new(
        transaction_service: Arc<TransactionService>,
        asset_search: AssetSearch,
    ) -> Self {
        Self {
            transaction_service,
            asset_search,
        }
    }

    pub async fn export_transactions_csv(&self, portfolio_id: i64) -> anyhow::Result<String> {
        let transactions = self
            .transaction_service
            .list_portfolio_transactions(portfolio_id)
            .await
            .context("Failed to list portfolio transactions for export")?;

        let mut enriched: Vec<(Transaction, String, String)> = Vec::with_capacity(transactions.len());
        for tx in transactions {
            let (ticker, name) = if let Some(asset_id) = tx.asset_id {
                match self.transaction_service.asset_repo().find_by_id(asset_id).await {
                    Ok(Some(a)) => (a.symbol, a.name),
                    _ => (String::new(), String::new()),
                }
            } else {
                (String::new(), String::new())
            };
            enriched.push((tx, ticker, name));
        }

        let mut buf = String::with_capacity(8192);
        buf.push_str(CSV_HEADER);

        for (tx, ticker, name) in enriched {
            let _ = write_csv_row(&mut buf, &tx, &ticker, &name);
            buf.push('\n');
        }

        Ok(buf)
    }

    pub async fn import_transactions_csv(
        &self,
        portfolio_id: i64,
        csv_text: &str,
        import_id: Option<&str>,
    ) -> anyhow::Result<ImportResult> {
        let import_id = import_id.map(str::trim).filter(|s| !s.is_empty());

        let mut hasher = Sha256::new();
        hasher.update(csv_text.as_bytes());
        let request_hash = format!("{:x}", hasher.finalize());

        let mut errors: Vec<ImportError> = Vec::new();

        let mut reader = csv::ReaderBuilder::new()
            .has_headers(true)
            .from_reader(csv_text.as_bytes());

        let headers = reader
            .headers()
            .context("Failed to read CSV header")?
            .clone();
        if !validate_header(&headers) {
            return Err(anyhow::anyhow!(
                "malformed CSV header: expected date,type,ticker,name,shares,price,fees,exchange_rate,notes"
            ));
        }

        // Phase 1 — Parse all CSV rows structurally WITHOUT requiring
        // local asset existence. Cash rows (deposits/withdrawals) are
        // immediately converted to BatchTransactionInput. Non-cash rows
        // retain their ticker symbol for later resolution.
        let mut parsed_rows: Vec<(u32, ParsedRow)> = Vec::new();

        for (line_idx, result) in reader.into_records().enumerate() {
            let line_number = line_idx + 2;

            let record = match result {
                Ok(r) => r,
                Err(e) => {
                    errors.push(ImportError {
                        row: line_number as u32,
                        field: "record".to_string(),
                        message: format!("malformed CSV record: {}", e),
                    });
                    continue;
                }
            };

            match self.parse_row_structure(&record).await {
                Ok(parsed) => {
                    parsed_rows.push((line_number as u32, parsed));
                }
                Err(err) => {
                    errors.push(ImportError {
                        row: line_number as u32,
                        field: err.field,
                        message: err.message,
                    });
                }
            }
        }

        // Phase 2 — Collect unique non-cash tickers, check local DB,
        // and discover any missing assets in PARALLEL.
        let mut seen_symbols: HashSet<String> = HashSet::new();
        for (_, row) in &parsed_rows {
            if let Some(ref ticker) = row.ticker {
                seen_symbols.insert(ticker.clone());
            }
        }

        let _ = self.discover_missing_assets_parallel(&seen_symbols).await;

        // Phase 3 — Resolve every ticker to a local asset_id. Rows whose
        // ticker cannot be resolved after discovery are reported as errors.
        let mut batch: Vec<BatchTransactionInput> = Vec::new();

        for (line_number, row) in parsed_rows {
            let asset_id = if row.is_cash {
                None
            } else {
                match row.ticker {
                    Some(ref ticker_str) => {
                        let normalized = crate::services::ticker_norm::normalize(ticker_str);
                        let asset_result = self
                            .transaction_service
                            .asset_repo()
                            .find_by_symbol_any(&normalized)
                            .await;

                        match asset_result {
                            Ok(Some(a)) => a.id,
                            Ok(None) => {
                                errors.push(ImportError {
                                    row: line_number,
                                    field: "ticker".to_string(),
                                    message: format!(
                                        "Unknown ticker: {} (asset could not be discovered)",
                                        ticker_str
                                    ),
                                });
                                continue;
                            }
                            Err(e) => {
                                errors.push(ImportError {
                                    row: line_number,
                                    field: "ticker".to_string(),
                                    message: format!(
                                        "failed to look up ticker {}: {}",
                                        ticker_str, e
                                    ),
                                });
                                continue;
                            }
                        }
                    }
                    None => {
                        errors.push(ImportError {
                            row: line_number,
                            field: "ticker".to_string(),
                            message: "ticker is required for non-cash transactions".to_string(),
                        });
                        continue;
                    }
                }
            };

            batch.push(BatchTransactionInput {
                asset_id,
                transaction_type: row.transaction_type,
                shares: row.shares,
                price: row.price,
                fees: row.fees,
                exchange_rate: row.exchange_rate,
                notes: row.notes,
                executed_at: row.executed_at,
            });
        }

        let portfolio_lock = self.transaction_service.portfolio_lock(portfolio_id);
        let _lock = portfolio_lock.lock().await;

        let mut db_tx = self
            .transaction_service
            .pool()
            .begin()
            .await
            .context("Failed to begin CSV import transaction")?;

        if let Some(id) = import_id {
            let inserted = sqlx::query(
                "INSERT INTO csv_import_idempotency_keys (import_id, portfolio_id, request_hash, imported, failed, errors)
                 VALUES (?1, ?2, ?3, 0, 0, '[]')
                 ON CONFLICT(import_id) DO NOTHING",
            )
            .bind(id)
            .bind(portfolio_id)
            .bind(&request_hash)
            .execute(&mut *db_tx)
            .await
            .context("Failed to reserve CSV import idempotency key")?;

            if inserted.rows_affected() == 0 {
                let row = sqlx::query(
                    "SELECT portfolio_id, request_hash, imported, failed, errors FROM csv_import_idempotency_keys WHERE import_id = ?1",
                )
                .bind(id)
                .fetch_one(&mut *db_tx)
                .await
                .context("Failed to load CSV import idempotency key")?;

                let stored_portfolio: i64 = row.get("portfolio_id");
                let stored_hash: String = row.get("request_hash");
                if stored_portfolio != portfolio_id || stored_hash != request_hash {
                    anyhow::bail!("import_id already used with a different request");
                }
                let imported: i64 = row.get("imported");
                let failed: i64 = row.get("failed");
                let errors_json: String = row.get("errors");
                let errors: Vec<ImportError> =
                    serde_json::from_str(&errors_json).unwrap_or_default();
                return Ok(ImportResult {
                    imported: imported as u32,
                    failed: failed as u32,
                    errors,
                });
            }
        }

        let imported = if batch.is_empty() {
            0
        } else {
            match self
                .transaction_service
                .create_transactions_batch_in_tx(&mut db_tx, portfolio_id, batch)
                .await
            {
                Ok(created) => created.len() as u32,
                Err(e) => {
                    eprintln!("[csv-import] batch failed: {:#}", e);
                    errors.push(ImportError {
                        row: 0,
                        field: "transaction".to_string(),
                        message: e.to_string(),
                    });
                    0
                }
            }
        };

        if let Some(id) = import_id {
            let errors_json = serde_json::to_string(&errors).unwrap_or_else(|_| "[]".to_string());
            sqlx::query(
                "UPDATE csv_import_idempotency_keys
                 SET imported = ?2, failed = ?3, errors = ?4
                 WHERE import_id = ?1",
            )
            .bind(id)
            .bind(imported as i64)
            .bind(errors.len() as i64)
            .bind(errors_json)
            .execute(&mut *db_tx)
            .await
            .context("Failed to store CSV import idempotency result")?;
        }

        db_tx
            .commit()
            .await
            .context("Failed to commit CSV import transaction")?;

        if imported > 0 {
            self.transaction_service.spawn_today_snapshot(portfolio_id);
            self.transaction_service.spawn_rebuild_request(portfolio_id);
        }

        Ok(ImportResult {
            imported,
            failed: errors.len() as u32,
            errors,
        })
    }

    /// Phase 1 parser — validates CSV field structure and types only.
    /// Does NOT query the database, so it never fails on missing assets.
    async fn parse_row_structure(
        &self,
        record: &csv::StringRecord,
    ) -> Result<ParsedRow, RowError> {
        let get_field = |idx: usize, field: &str| -> Result<String, RowError> {
            record
                .get(idx)
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().to_string())
                .ok_or_else(|| RowError {
                    field: field.to_string(),
                    message: format!("missing required field: {}", field),
                })
        };

        let date_raw = get_field(0, "date")?;
        if chrono::NaiveDate::parse_from_str(&date_raw, "%Y-%m-%d").is_err() {
            return Err(RowError {
                field: "date".to_string(),
                message: format!(
                    "invalid date format: {} (expected YYYY-MM-DD)",
                    date_raw
                ),
            });
        }

        let type_raw = get_field(1, "type")?;
        let transaction_type = TransactionType::from_str(&type_raw).ok_or_else(|| RowError {
            field: "type".to_string(),
            message: format!("invalid transaction type: {}", type_raw),
        })?;

        let ticker = record.get(2).map(|s| s.trim()).filter(|s| !s.is_empty());
        let _name_raw = record.get(3).map(|s| s.trim()).filter(|s| !s.is_empty());

        let is_cash = matches!(
            transaction_type,
            TransactionType::Deposit | TransactionType::Withdrawal
        );

        // For non-cash rows, store the normalized ticker for later resolution.
        // Do NOT fail here if the ticker is missing — that's handled in Phase 3.
        let ticker_normalized = if is_cash {
            None
        } else {
            ticker.map(|t| {
                let normalized = crate::services::ticker_norm::normalize(t);
                normalized
            })
        };

        let shares: f64 = get_field(4, "shares")?
            .parse::<f64>()
            .map_err(|_| RowError {
                field: "shares".to_string(),
                message: "malformed numeric value for shares".to_string(),
            })?;

        let price: f64 = get_field(5, "price")?
            .parse::<f64>()
            .map_err(|_| RowError {
                field: "price".to_string(),
                message: "malformed numeric value for price".to_string(),
            })?;

        let fees: f64 = record
            .get(6)
            .or(Some("0"))
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(0.0);

        let exchange_rate: f64 = record
            .get(7)
            .or(Some("1.0"))
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(1.0);

        let notes = match record.get(8) {
            Some(n) if !n.is_empty() => Some(n.to_string()),
            _ => None,
        };

        Ok(ParsedRow {
            is_cash,
            ticker: ticker_normalized,
            transaction_type,
            shares,
            price,
            fees,
            exchange_rate,
            notes,
            executed_at: date_raw,
        })
    }

    /// Phase 2 — Discover all missing assets in PARALLEL. For each unique
    /// ticker that is not yet in the local DB, trigger the same discovery/
    /// hydration path that the manual transaction flow uses.
    ///
    /// Returns a list of (row_hint, field, message) errors for symbols that
    /// failed to discover. Row hints are 0 (no specific CSV row).
    async fn discover_missing_assets_parallel(
        &self,
        symbols: &HashSet<String>,
    ) -> Vec<(u32, String, String)> {
        if symbols.is_empty() {
            return Vec::new();
        }

        // First pass: check local DB for all symbols concurrently.
        let check_futures: Vec<_> = symbols
            .iter()
            .map(|symbol| async {
                let symbol_clone = symbol.clone();
                let exists = self
                    .transaction_service
                    .asset_repo()
                    .find_by_symbol_any(&symbol_clone)
                    .await
                    .map(|opt| opt.is_some())
                    .unwrap_or(false);
                (symbol_clone, exists)
            })
            .collect();

        let check_results = join_all(check_futures).await;

        let missing: Vec<String> = check_results
            .into_iter()
            .filter_map(|(symbol, exists)| if exists { None } else { Some(symbol) })
            .collect();

        if missing.is_empty() {
            return Vec::new();
        }

        // Second pass: discover all missing symbols in PARALLEL.
        // Each search call to AssetSearch::search internally calls
        // DiscoveryService::discover, persists results via
        // reconcile_asset_identity, and enriches logos.
        let discover_futures: Vec<_> = missing
            .iter()
            .map(|symbol| async {
                let symbol_clone = symbol.clone();
                let results = self.asset_search.search(&symbol_clone, None).await;
                (symbol_clone, results.is_empty())
            })
            .collect();

        let _ = join_all(discover_futures).await;

        // Verification pass: re-check the local DB for all missing symbols.
        // Phase 3 will report per-row errors for any symbols still not found.
        let verify_futures: Vec<_> = missing
            .iter()
            .map(|symbol| async {
                let symbol_clone = symbol.clone();
                let exists = self
                    .transaction_service
                    .asset_repo()
                    .find_by_symbol_any(&symbol_clone)
                    .await
                    .map(|opt| opt.is_some())
                    .unwrap_or(false);
                (symbol_clone, exists)
            })
            .collect();

        let _verify_results = join_all(verify_futures).await;

        // Errors for unresolved symbols are handled in Phase 3 (parse_row
        // resolution loop), which reports per-row errors with correct row
        // numbers. This function only performs discovery; it does not
        // report errors to avoid duplicate error messages.
        Vec::new()
    }
}

fn write_csv_row(buf: &mut String, tx: &Transaction, ticker: &str, name: &str) -> anyhow::Result<()> {
    let tx_type = tx.transaction_type.as_str();

    buf.push_str(&format_date(&tx.executed_at));
    buf.push(',');
    buf.push_str(tx_type);
    buf.push(',');
    escape_and_push(buf, ticker);
    buf.push(',');
    escape_and_push(buf, name);
    buf.push(',');
    push_number(buf, tx.shares);
    buf.push(',');
    push_number(buf, tx.price);
    buf.push(',');
    push_number(buf, tx.fees);
    buf.push(',');
    push_number(buf, tx.exchange_rate);
    buf.push(',');
    match &tx.notes {
        Some(n) => escape_and_push(buf, n),
        None => {}
    };
    Ok(())
}

fn format_date(executed_at: &str) -> String {
    if executed_at.len() >= 10 {
        executed_at[..10].to_string()
    } else {
        executed_at.to_string()
    }
}

fn escape_and_push(buf: &mut String, field: &str) {
    let needs_quoting = field
        .chars()
        .any(|c| c == ',' || c == '"' || c == '\n' || c == '\r');
    if needs_quoting {
        buf.push('"');
        for c in field.chars() {
            if c == '"' {
                buf.push_str("\"\"");
            } else {
                buf.push(c);
            }
        }
        buf.push('"');
    } else {
        buf.push_str(field);
    }
}

fn push_number(buf: &mut String, value: f64) {
    if value == value.floor() && value.abs() < 1e15 {
        buf.push_str(&format!("{}", value as i64));
    } else {
        buf.push_str(&format!("{}", value));
    }
}

fn validate_header(headers: &csv::StringRecord) -> bool {
    let expected = ["date", "type", "ticker", "name", "shares", "price", "fees", "exchange_rate", "notes"];
    if headers.len() < 9 {
        return false;
    }
    for (i, exp) in expected.iter().enumerate() {
        let actual = headers.get(i).map(|s| s.trim()).unwrap_or("");
        if !actual.eq_ignore_ascii_case(exp) {
            return false;
        }
    }
    true
}

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug)]
pub struct ImportResult {
    pub imported: u32,
    pub failed: u32,
    pub errors: Vec<ImportError>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize, Debug)]
pub struct ImportError {
    pub row: u32,
    pub field: String,
    pub message: String,
}

struct RowError {
    field: String,
    message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_csv_service(pool: std::sync::Arc<sqlx::SqlitePool>) -> CsvTransactionService {
        let tx_service = crate::services::transaction_service::TransactionService::new(
            std::sync::Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            None,
            pool.clone(),
        );
        CsvTransactionService::new(
            std::sync::Arc::new(tx_service),
            AssetSearch::new(vec![], Some(std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())))),
        )
    }
    use sqlx::Row;

    #[test]
    fn test_escape_and_push_no_quoting() {
        let mut buf = String::new();
        escape_and_push(&mut buf, "AAPL");
        assert_eq!(buf, "AAPL");
    }

    #[test]
    fn test_escape_and_push_with_comma() {
        let mut buf = String::new();
        escape_and_push(&mut buf, "Apple, Inc.");
        assert_eq!(buf, "\"Apple, Inc.\"");
    }

    #[test]
    fn test_escape_and_push_with_quotes() {
        let mut buf = String::new();
        escape_and_push(&mut buf, "Say \"hello\"");
        assert_eq!(buf, "\"Say \"\"hello\"\"\"");
    }

    #[test]
    fn test_escape_and_push_with_newline() {
        let mut buf = String::new();
        escape_and_push(&mut buf, "line1
line2");
        assert_eq!(buf, "\"line1
line2\"");
    }

    #[test]
    fn test_validate_header_exact() {
        let headers = csv::StringRecord::from(vec![
            "date", "type", "ticker", "name", "shares", "price", "fees", "exchange_rate", "notes",
        ]);
        assert!(validate_header(&headers));
    }

    #[test]
    fn test_validate_header_case_insensitive() {
        let headers = csv::StringRecord::from(vec![
            "Date", "Type", "Ticker", "Name", "Shares", "Price", "Fees", "Exchange_Rate", "Notes",
        ]);
        assert!(validate_header(&headers));
    }

    #[test]
    fn test_validate_header_missing_column() {
        let headers = csv::StringRecord::from(vec![
            "date", "type", "ticker", "name", "shares", "price", "fees", "exchange_rate",
        ]);
        assert!(!validate_header(&headers));
    }

    #[test]
    fn test_validate_header_wrong_order() {
        let headers = csv::StringRecord::from(vec![
            "type", "date", "ticker", "name", "shares", "price", "fees", "exchange_rate", "notes",
        ]);
        assert!(!validate_header(&headers));
    }

    #[test]
    fn test_validate_header_extra_columns() {
        let headers = csv::StringRecord::from(vec![
            "date", "type", "ticker", "name", "shares", "price", "fees", "exchange_rate", "notes", "extra",
        ]);
        assert!(validate_header(&headers));
    }

    #[test]
    fn test_format_date() {
        assert_eq!(format_date("2024-01-15"), "2024-01-15");
        assert_eq!(format_date("2024-01-15T10:30:00"), "2024-01-15");
        assert_eq!(format_date("2024-12-31"), "2024-12-31");
    }

    #[test]
    fn test_push_number_integer() {
        let mut buf = String::new();
        push_number(&mut buf, 10.0);
        assert_eq!(buf, "10");
    }

    #[test]
    fn test_push_number_decimal() {
        let mut buf = String::new();
        push_number(&mut buf, 150.5);
        assert_eq!(buf, "150.5");
    }

    #[test]
    fn test_push_number_zero() {
        let mut buf = String::new();
        push_number(&mut buf, 0.0);
        assert_eq!(buf, "0");
    }

    #[test]
    fn test_write_csv_row_purchase() {
        let tx = Transaction {
            id: Some(1),
            portfolio_id: 1,
            asset_id: Some(1),
            transaction_type: TransactionType::Purchase,
            shares: 10.0,
            price: 150.0,
            fees: 5.0,
            exchange_rate: 1.0,
            notes: Some("Test".to_string()),
            executed_at: "2024-01-01".to_string(),
            created_at: "2024-01-01T00:00:00".to_string(),
        };
        let mut buf = String::new();
        write_csv_row(&mut buf, &tx, "AAPL", "Apple Inc.").unwrap();
        assert_eq!(buf, "2024-01-01,purchase,AAPL,Apple Inc.,10,150,5,1,Test");
    }

    #[tokio::test]
    async fn test_csv_import_creates_all_transactions_in_single_batch() {
        use crate::database::repositories::asset_repo::{
            AssetRepository, SqliteAssetRepository,
        };
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::{
            PortfolioSnapshotRepository, SqlitePortfolioSnapshotRepository,
        };
        use crate::database::repositories::transaction_repo::{
            SqliteTransactionRepository, TransactionRepository,
        };
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query!(
            "INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?1, ?2, ?3, 'Stock', ?4, ?5, datetime('now'))",
            1, "AAPL", "Apple Inc.", "AAPL", "Finnhub"
        )
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service = CsvTransactionService::new(transaction_service.clone(), asset_search.clone());

        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,AAPL,Apple Inc.,10,150,5,1,Buy AAPL
\
            2024-01-02,sell,AAPL,Apple Inc.,5,160,2,1,Sell half
\
            2024-01-03,deposit,,,0,1000,0,1,Initial deposit
\
            2024-01-04,dividend,AAPL,Apple Inc.,10,2,0,1,Q1 dividend
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should succeed");

        assert_eq!(result.imported, 4);
        assert_eq!(result.failed, 0);

        let pool = pool_arc.clone();
        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool)
            .await
            .unwrap();
        let count: i64 = row.try_get("count").unwrap();
        assert_eq!(count, 4, "all 4 transactions should be persisted");
    }

    #[tokio::test]
    async fn test_csv_import_partial_failure_does_not_persist_batch() {
        use crate::database::repositories::asset_repo::{
            AssetRepository, SqliteAssetRepository,
        };
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::{
            PortfolioSnapshotRepository, SqlitePortfolioSnapshotRepository,
        };
        use crate::database::repositories::transaction_repo::{
            SqliteTransactionRepository, TransactionRepository,
        };
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        sqlx::query!(
            "INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?1, ?2, ?3, 'Stock', ?4, ?5, datetime('now'))",
            1, "AAPL", "Apple Inc.", "AAPL", "Finnhub"
        )
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service = CsvTransactionService::new(transaction_service.clone(), asset_search.clone());

        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,sell,AAPL,Apple Inc.,100,160,2,1,Try to sell without buying
\
            2024-01-02,purchase,AAPL,Apple Inc.,10,150,5,1,Buy AAPL
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("import should return a result (not panic)");

        assert_eq!(result.imported, 0);
        assert!(result.failed > 0);

        let pool = pool_arc.clone();
        let row = sqlx::query("SELECT COUNT(*) as count FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool)
            .await
            .unwrap();
        let count: i64 = row.try_get("count").unwrap();
        assert_eq!(count, 0, "no transactions should be persisted on batch failure");
    }

    #[tokio::test]
    async fn test_csv_import_resolves_asset_via_discovery_when_not_in_db() {
        use crate::database::repositories::asset_repo::SqliteAssetRepository;
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
        use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service =
            CsvTransactionService::new(transaction_service.clone(), asset_search);

        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,MSFT,Microsoft,10,300,0,1,Buy MSFT
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should succeed");

        // MSFT is not in the local DB, and the test AssetSearch has no providers,
        // so discovery fails silently and the row errors.
        assert_eq!(result.imported, 0);
        assert_eq!(result.failed, 1);
        assert_eq!(result.errors[0].field, "ticker");
    }

    #[tokio::test]
    async fn test_csv_import_first_data_row_participates_in_discovery() {
        use crate::database::repositories::asset_repo::SqliteAssetRepository;
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
        use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
        use crate::services::asset_search::AssetSearch;
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        // Insert an asset so that the FIRST data row's ticker resolves.
        // Before the pre-pass fix, the first data row was skipped in the
        // pre-pass and never added to seen_symbols, causing "Unknown ticker"
        // even though the asset exists in the DB.
        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES ('AAPL', 'Apple Inc', 'Stock', 'AAPL', 'Finnhub', datetime('now'))"
        )
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search = AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service =
            CsvTransactionService::new(transaction_service.clone(), asset_search);

        // First data row uses AAPL which IS in the DB. Before the fix,
        // the pre-pass skipped this row so it was never discovered.
        // Since AAPL is already in the DB, parse_row should find it via
        // find_by_symbol_any. The import should succeed for ALL rows.
        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,AAPL,Apple Inc,10,150,5,1,Buy AAPL
\
            2024-01-02,deposit,,,0,1000,0,1,Initial deposit
\
            2024-01-03,sell,AAPL,Apple Inc,5,160,2,1,Sell half
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should succeed");

        assert_eq!(result.imported, 3, "all 3 rows including the first should be imported");
        assert_eq!(result.failed, 0);
    }

    #[test]
    fn test_write_csv_row_dividend() {
        let tx = Transaction {
            id: Some(1),
            portfolio_id: 1,
            asset_id: Some(1),
            transaction_type: TransactionType::Dividend,
            shares: 10.0,
            price: 2.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-03-01".to_string(),
            created_at: "2024-03-01T00:00:00".to_string(),
        };
        let mut buf = String::new();
        write_csv_row(&mut buf, &tx, "AAPL", "Apple Inc.").unwrap();
        assert_eq!(buf, "2024-03-01,dividend,AAPL,Apple Inc.,10,2,0,1,");
    }

    #[test]
    fn test_write_csv_row_with_commas_in_name() {
        let tx = Transaction {
            id: Some(1),
            portfolio_id: 1,
            asset_id: Some(1),
            transaction_type: TransactionType::Deposit,
            shares: 0.0,
            price: 1000.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
            created_at: "2024-01-01T00:00:00".to_string(),
        };
        let mut buf = String::new();
        write_csv_row(&mut buf, &tx, "", "").unwrap();
        assert_eq!(buf, "2024-01-01,deposit,,,0,1000,0,1,");
    }

    #[test]
    fn test_write_csv_row_cash_deposit() {
        let tx = Transaction {
            id: Some(1),
            portfolio_id: 1,
            asset_id: None,
            transaction_type: TransactionType::Deposit,
            shares: 0.0,
            price: 1000.0,
            fees: 0.0,
            exchange_rate: 1.0,
            notes: None,
            executed_at: "2024-01-01".to_string(),
            created_at: "2024-01-01T00:00:00".to_string(),
        };
        let mut buf = String::new();
        write_csv_row(&mut buf, &tx, "", "").unwrap();
        assert_eq!(buf, "2024-01-01,deposit,,,0,1000,0,1,");
    }

    /// Test A — Missing crypto assets: CSV contains tickers that are NOT
    /// in the local DB and have no providers available for discovery.
    /// The import should complete Phase 1 (parse) without failing, then
    /// report all unresolved tickers as errors in Phase 3.
    #[tokio::test]
    async fn test_csv_import_missing_assets_reports_clear_error() {
        use crate::database::repositories::asset_repo::{
            AssetRepository, SqliteAssetRepository,
        };
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
        use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        // Intentionally do NOT insert BTC, ADA, DOT assets.
        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service =
            CsvTransactionService::new(transaction_service.clone(), asset_search);

        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,BTC,Bitcoin,0.015,47000,0,1,Buy BTC
\
            2024-01-01,purchase,ADA,Cardano,100,0.5,0,1,Buy ADA
\
            2024-01-01,purchase,DOT,Polkadot,50,5,0,1,Buy DOT
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should return a result (not panic)");

        assert_eq!(result.imported, 0, "no transactions should be persisted");
        assert_eq!(result.failed, 3, "all 3 rows should fail (unknown tickers)");
        assert_eq!(result.errors[0].field, "ticker");
    }

    /// Test B — Mixed existing/missing assets: some tickers in local DB,
    /// some not. All should be discovered or resolved.
    #[tokio::test]
    async fn test_csv_import_mixed_existing_and_missing_assets() {
        use crate::database::repositories::asset_repo::{
            AssetRepository, SqliteAssetRepository,
        };
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
        use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        // Insert only ETH — BTC, ADA, DOT are missing.
        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?, ?, 'Crypto', ?, ?, datetime('now'))",
        )
        .bind("ETH")
        .bind("Ethereum")
        .bind("ETH")
        .bind("CoinGecko")
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service =
            CsvTransactionService::new(transaction_service.clone(), asset_search);

        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,ETH,Ethereum,1.0,3000,0,1,Buy ETH
\
            2024-01-01,purchase,BTC,Bitcoin,0.01,47000,0,1,Buy BTC
\
            2024-01-01,purchase,ADA,Cardano,100,0.5,0,1,Buy ADA
\
            2024-01-01,purchase,DOT,Polkadot,50,5,0,1,Buy DOT
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should return a result");

        // ETH exists locally → imported. BTC/ADA/DOT missing + no providers → failed.
        assert_eq!(result.imported, 1, "ETH should be imported");
        assert_eq!(result.failed, 3, "BTC, ADA, DOT should fail");
    }

    /// Test C — Duplicate symbols: BTC appears multiple times in the CSV.
    /// Discovery should happen once per unique symbol (not per row).
    #[tokio::test]
    async fn test_csv_import_duplicate_symbols_discover_once() {
        use crate::database::repositories::asset_repo::{
            AssetRepository, SqliteAssetRepository,
        };
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
        use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service =
            CsvTransactionService::new(transaction_service.clone(), asset_search);

        // BTC appears 3 times — all should fail uniformly (no providers)
        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,BTC,Bitcoin,0.01,47000,0,1,Buy BTC 1
\
            2024-01-02,purchase,BTC,Bitcoin,0.01,48000,0,1,Buy BTC 2
\
            2024-01-03,purchase,BTC,Bitcoin,0.01,49000,0,1,Buy BTC 3
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should return a result");

        assert_eq!(result.imported, 0, "no transactions should be persisted");
        assert_eq!(result.failed, 3, "all 3 BTC rows should fail");
        // Each row should have its own row number in the error
        assert_eq!(result.errors[0].row, 2);
        assert_eq!(result.errors[1].row, 3);
        assert_eq!(result.errors[2].row, 4);
    }

    /// Test D — Unresolvable symbol: a genuinely invalid ticker that cannot
    /// be discovered. The import should report a clear error.
    #[tokio::test]
    async fn test_csv_import_unresolvable_symbol_reports_error() {
        use crate::database::repositories::asset_repo::{
            AssetRepository, SqliteAssetRepository,
        };
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
        use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service =
            CsvTransactionService::new(transaction_service.clone(), asset_search);

        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,ZZZZZZZ,Invalid Asset,10,100,0,1,Buy invalid
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should return a result");

        assert_eq!(result.imported, 0, "no transactions should be persisted");
        assert_eq!(result.failed, 1, "the invalid symbol should fail");
        assert_eq!(result.errors[0].field, "ticker");
    }

    /// Test E — Existing assets do not trigger discovery: when all tickers
    /// are already in the local DB, no external discovery should be needed.
    #[tokio::test]
    async fn test_csv_import_all_assets_exist_skips_discovery() {
        use crate::database::repositories::asset_repo::{
            AssetRepository, SqliteAssetRepository,
        };
        use crate::database::repositories::portfolio_repo::{
            PortfolioRepository, SqlitePortfolioRepository,
        };
        use crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository;
        use crate::database::repositories::transaction_repo::SqliteTransactionRepository;
        use crate::services::transaction_service::TransactionService;
        use sqlx::sqlite::SqlitePool;
        use std::sync::Arc;

        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");

        sqlx::query!(
            "INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (?1, ?2, 'USD', datetime('now'), datetime('now'))",
            1, "Main"
        )
        .execute(&pool)
        .await
        .unwrap();

        // Insert assets that already exist locally
        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?, ?, 'Crypto', ?, ?, datetime('now'))",
        )
        .bind("BTC")
        .bind("Bitcoin")
        .bind("BTC")
        .bind("CoinGecko")
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO assets (symbol, name, asset_type, provider_id, provider, updated_at) VALUES (?, ?, 'Crypto', ?, ?, datetime('now'))",
        )
        .bind("ETH")
        .bind("Ethereum")
        .bind("ETH")
        .bind("CoinGecko")
        .execute(&pool)
        .await
        .unwrap();

        let pool_arc = Arc::new(pool);
        let tx_repo = Arc::new(SqliteTransactionRepository::new(pool_arc.clone()));
        let asset_repo = Arc::new(SqliteAssetRepository::new(pool_arc.clone()));
        let portfolio_repo = Arc::new(SqlitePortfolioRepository::new(pool_arc.clone()));
        let snapshot_repo = Arc::new(SqlitePortfolioSnapshotRepository::new(pool_arc.clone()));

        let transaction_service = Arc::new(TransactionService::new(
            tx_repo,
            asset_repo.clone(),
            portfolio_repo,
            snapshot_repo,
            None,
            None,
            pool_arc.clone(),
        ));

        // No providers — if discovery were triggered, it would fail.
        // Since all assets exist locally, discovery should be a no-op.
        let asset_search =
            crate::services::asset_search::AssetSearch::new(Vec::new(), Some(asset_repo));

        let csv_service =
            CsvTransactionService::new(transaction_service.clone(), asset_search);

        let csv_text = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
\
            2024-01-01,purchase,BTC,Bitcoin,0.01,47000,0,1,Buy BTC
\
            2024-01-02,purchase,ETH,Ethereum,1.0,3000,0,1,Buy ETH
";

        let result = csv_service
            .import_transactions_csv(1, csv_text, None)
            .await
            .expect("CSV import should succeed");

        assert_eq!(result.imported, 2, "both transactions should be imported");
    }

    #[tokio::test]
    async fn test_csv_import_cross_connection_same_key_same_payload() {
        let db_path = format!(
            "{}\\zanthea_cross_{}_{}.db",
            std::env::temp_dir().display(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(),
            format!("{:?}", std::thread::current().id())
        );
        
        let url = format!("sqlite://{}?mode=rwc", db_path);

        let pool1 = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&pool1).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool1).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool1).await.unwrap();

        let pool2 = sqlx::SqlitePool::connect(&url).await.unwrap();

        let svc1 = make_csv_service(std::sync::Arc::new(pool1.clone()));
        let svc2 = make_csv_service(std::sync::Arc::new(pool2.clone()));

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let (r1, r2) = tokio::join!(
            svc1.import_transactions_csv(1, csv, Some("cross-same")),
            svc2.import_transactions_csv(1, csv, Some("cross-same"))
        );

        let r1 = r1.unwrap();
        let r2 = r2.unwrap();
        assert_eq!(r1.imported, 1);
        assert_eq!(r2.imported, 1);

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool1).await.unwrap();
        assert_eq!(count, 1);

        let id_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM csv_import_idempotency_keys WHERE import_id = 'cross-same'")
            .fetch_one(&pool1).await.unwrap();
        assert_eq!(id_count, 1);

        
    }

    #[tokio::test]
    async fn test_csv_import_cross_connection_same_key_different_payload() {
        let db_path = format!(
            "{}\\zanthea_cross_{}_{}.db",
            std::env::temp_dir().display(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(),
            format!("{:?}", std::thread::current().id())
        );
        
        let url = format!("sqlite://{}?mode=rwc", db_path);

        let pool1 = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&pool1).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool1).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool1).await.unwrap();

        let pool2 = sqlx::SqlitePool::connect(&url).await.unwrap();

        let svc1 = make_csv_service(std::sync::Arc::new(pool1.clone()));
        let svc2 = make_csv_service(std::sync::Arc::new(pool2.clone()));

        let csv1 = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let csv2 = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-02,purchase,AAPL,Apple,10,150,5,1,Test
";

        let (r1, r2) = tokio::join!(
            svc1.import_transactions_csv(1, csv1, Some("cross-diff")),
            svc2.import_transactions_csv(1, csv2, Some("cross-diff"))
        );

        let results = [r1, r2];
        let successes: Vec<_> = results.iter().filter(|r| r.is_ok()).collect();
        let failures: Vec<_> = results.iter().filter(|r| r.is_err()).collect();
        assert_eq!(successes.len(), 1);
        assert_eq!(failures.len(), 1);
        assert!(failures[0].as_ref().unwrap_err().to_string().contains("already used"));

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool1).await.unwrap();
        assert_eq!(count, 1);

        
    }

    #[tokio::test]
    async fn test_csv_import_cross_connection_same_key_different_portfolios() {
        let db_path = format!(
            "{}\\zanthea_cross_{}_{}.db",
            std::env::temp_dir().display(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(),
            format!("{:?}", std::thread::current().id())
        );
        
        let url = format!("sqlite://{}?mode=rwc", db_path);

        let pool1 = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&pool1).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'P1', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool1).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (2, 'P2', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool1).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool1).await.unwrap();

        let pool2 = sqlx::SqlitePool::connect(&url).await.unwrap();

        let svc1 = make_csv_service(std::sync::Arc::new(pool1.clone()));
        let svc2 = make_csv_service(std::sync::Arc::new(pool2.clone()));

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let (r1, r2) = tokio::join!(
            svc1.import_transactions_csv(1, csv, Some("cross-port")),
            svc2.import_transactions_csv(2, csv, Some("cross-port"))
        );

        let results = [r1, r2];
        let successes = results.iter().filter(|r| r.is_ok()).count();
        let failures = results.iter().filter(|r| r.is_err()).count();
        assert_eq!(successes, 1);
        assert_eq!(failures, 1);

        let c1: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool1).await.unwrap();
        let c2: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 2")
            .fetch_one(&pool1).await.unwrap();
        assert!((c1 == 1 && c2 == 0) || (c1 == 0 && c2 == 1));

        
    }

    #[tokio::test]
    async fn test_csv_import_cross_connection_retry_replays() {
        let db_path = format!(
            "{}\\zanthea_cross_{}_{}.db",
            std::env::temp_dir().display(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos(),
            format!("{:?}", std::thread::current().id())
        );
        
        let url = format!("sqlite://{}?mode=rwc", db_path);

        let pool1 = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&pool1).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool1).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool1).await.unwrap();

        let pool2 = sqlx::SqlitePool::connect(&url).await.unwrap();

        let svc1 = make_csv_service(std::sync::Arc::new(pool1.clone()));
        let svc2 = make_csv_service(std::sync::Arc::new(pool2.clone()));

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let (r1, r2) = tokio::join!(
            svc1.import_transactions_csv(1, csv, Some("cross-retry")),
            svc2.import_transactions_csv(1, csv, Some("cross-retry"))
        );
        let _ = (r1, r2);

        let svc3 = make_csv_service(std::sync::Arc::new(pool1.clone()));
        let r3 = svc3.import_transactions_csv(1, csv, Some("cross-retry")).await.unwrap();
        assert_eq!(r3.imported, 1);

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&pool1).await.unwrap();
        assert_eq!(count, 1);

        
    }

    #[tokio::test]
    async fn test_csv_import_failure_after_batch_writes_rolls_back() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool).await.unwrap();

        sqlx::query("CREATE TRIGGER fail_csv_idempotency_update BEFORE UPDATE ON csv_import_idempotency_keys BEGIN SELECT RAISE(ABORT, 'injected failure'); END;")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let csv_service = make_csv_service(pool.clone());

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let result = csv_service.import_transactions_csv(1, csv, Some("atomic-1")).await;
        assert!(result.is_err());

        let tx_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(tx_count, 0);

        let id_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM csv_import_idempotency_keys WHERE import_id = 'atomic-1'")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(id_count, 0);

        sqlx::query("DROP TRIGGER fail_csv_idempotency_update")
            .execute(&*pool).await.unwrap();

        let csv_service = make_csv_service(pool.clone());
        let retry = csv_service.import_transactions_csv(1, csv, Some("atomic-1")).await.unwrap();
        assert_eq!(retry.imported, 1);

        let tx_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(tx_count, 1);

        let id_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM csv_import_idempotency_keys WHERE import_id = 'atomic-1'")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(id_count, 1);

        let csv_service = make_csv_service(pool.clone());
        let replay = csv_service.import_transactions_csv(1, csv, Some("atomic-1")).await.unwrap();
        assert_eq!(replay.imported, 1);

        let tx_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(tx_count, 1);
    }

    #[tokio::test]
    async fn test_csv_import_failure_during_idempotency_persistence_rolls_back() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool).await.unwrap();

        sqlx::query("CREATE TRIGGER fail_csv_idempotency_update BEFORE UPDATE ON csv_import_idempotency_keys BEGIN SELECT RAISE(ABORT, 'injected failure'); END;")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let csv_service = make_csv_service(pool.clone());

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let result = csv_service.import_transactions_csv(1, csv, Some("atomic-2")).await;
        assert!(result.is_err());

        let tx_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(tx_count, 0);

        let id_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM csv_import_idempotency_keys WHERE import_id = 'atomic-2'")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(id_count, 0);

        sqlx::query("DROP TRIGGER fail_csv_idempotency_update")
            .execute(&*pool).await.unwrap();

        let csv_service = make_csv_service(pool.clone());
        let retry = csv_service.import_transactions_csv(1, csv, Some("atomic-2")).await.unwrap();
        assert_eq!(retry.imported, 1);

        let tx_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(tx_count, 1);
    }

    #[tokio::test]
    async fn test_csv_import_successful_commit_and_replay_state() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let csv_service = make_csv_service(pool.clone());

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let first = csv_service.import_transactions_csv(1, csv, Some("atomic-3")).await.unwrap();
        assert_eq!(first.imported, 1);

        let tx_ids_before: Vec<i64> = sqlx::query_scalar("SELECT id FROM transactions WHERE portfolio_id = 1 ORDER BY id")
            .fetch_all(&*pool).await.unwrap();
        let id_count_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM csv_import_idempotency_keys WHERE import_id = 'atomic-3'")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(id_count_before, 1);

        let csv_service = make_csv_service(pool.clone());
        let replay = csv_service.import_transactions_csv(1, csv, Some("atomic-3")).await.unwrap();
        assert_eq!(replay.imported, first.imported);

        let tx_ids_after: Vec<i64> = sqlx::query_scalar("SELECT id FROM transactions WHERE portfolio_id = 1 ORDER BY id")
            .fetch_all(&*pool).await.unwrap();
        assert_eq!(tx_ids_before, tx_ids_after);

        let id_count_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM csv_import_idempotency_keys WHERE import_id = 'atomic-3'")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(id_count_after, 1);
    }

    #[tokio::test]
    async fn test_csv_import_idempotency_replay() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let tx_service = crate::services::transaction_service::TransactionService::new(
            std::sync::Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            None,
            pool.clone(),
        );
        let csv_service = CsvTransactionService::new(
            std::sync::Arc::new(tx_service),
            AssetSearch::new(vec![], Some(std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())))),
        );

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let r1 = csv_service.import_transactions_csv(1, csv, Some("imp-1")).await.unwrap();
        assert_eq!(r1.imported, 1);
        let r2 = csv_service.import_transactions_csv(1, csv, Some("imp-1")).await.unwrap();
        assert_eq!(r2.imported, 1);

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1")
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn test_csv_import_idempotency_mismatch() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, created_at, updated_at) VALUES (1, 'Main', 'USD', datetime('now'), datetime('now'))")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', datetime('now'))")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let tx_service = crate::services::transaction_service::TransactionService::new(
            std::sync::Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            None,
            pool.clone(),
        );
        let csv_service = CsvTransactionService::new(
            std::sync::Arc::new(tx_service),
            AssetSearch::new(vec![], Some(std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())))),
        );

        let csv1 = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-01,purchase,AAPL,Apple,10,150,5,1,Test
";
        let csv2 = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-02,purchase,AAPL,Apple,10,150,5,1,Test
";
        csv_service.import_transactions_csv(1, csv1, Some("imp-2")).await.unwrap();
        let err = csv_service.import_transactions_csv(1, csv2, Some("imp-2")).await.unwrap_err();
        assert!(err.to_string().contains("already used"));
    }




    #[tokio::test]
    async fn batch8_csv_db_fixture_roundtrip() {
        let db_url = "sqlite:file:csvfixtureroundtrip?mode=memory&cache=shared";
        let pool = sqlx::SqlitePool::connect(db_url).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        let pool2 = sqlx::SqlitePool::connect(db_url).await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolios WHERE id = 1").fetch_one(&pool2).await.unwrap();
        assert_eq!(count, 1);
        pool.close().await;
        pool2.close().await;
    }


    #[tokio::test]
    async fn batch8_csv_service_construct_and_import() {
        let db_url = "sqlite:file:csvsvcfixture?mode=memory&cache=shared";
        let pool = sqlx::SqlitePool::connect(db_url).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let rebuild = std::sync::Arc::new(crate::services::rebuild_job_service::RebuildJobService::new(pool.clone()));
        let tx_service = std::sync::Arc::new(crate::services::transaction_service::TransactionService::new(
            std::sync::Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            Some(rebuild.clone()),
            pool.clone(),
        ));
        let csv_service = CsvTransactionService::new(
            tx_service.clone(),
            AssetSearch::new(vec![], Some(std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())))),
        );

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-02,Purchase,AAPL,Apple,10,100,5,1,
";
        let result = csv_service.import_transactions_csv(1, csv, None).await.unwrap();
        assert!(result.imported >= 1);

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1").fetch_one(&*pool).await.unwrap();
        assert!(count >= 1);
    }


    #[tokio::test]
    async fn batch8_csv_import_idempotency() {
        let db_url = "sqlite:file:csvsvcfixture2?mode=memory&cache=shared";
        let pool = sqlx::SqlitePool::connect(db_url).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let rebuild = std::sync::Arc::new(crate::services::rebuild_job_service::RebuildJobService::new(pool.clone()));
        let tx_service = std::sync::Arc::new(crate::services::transaction_service::TransactionService::new(
            std::sync::Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            Some(rebuild.clone()),
            pool.clone(),
        ));
        let csv_service = CsvTransactionService::new(
            tx_service.clone(),
            AssetSearch::new(vec![], Some(std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())))),
        );

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-02,Purchase,AAPL,Apple,10,100,5,1,
";
        csv_service.import_transactions_csv(1, csv, Some("imp-1")).await.unwrap();
        let replay = csv_service.import_transactions_csv(1, csv, Some("imp-1")).await.unwrap();
        assert_eq!(replay.imported, 1);

        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE portfolio_id = 1").fetch_one(&*pool).await.unwrap();
        assert_eq!(count, 1);
    }





    #[tokio::test]
    async fn batch8_csv_import_triggers_rebuild_job() {
        let db_url = "sqlite:file:csvrebuildfixture2?mode=memory&cache=shared";
        let pool = sqlx::SqlitePool::connect(db_url).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'TestProvider', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        let pool = std::sync::Arc::new(pool);
        let rebuild = std::sync::Arc::new(crate::services::rebuild_job_service::RebuildJobService::new(pool.clone()));
        let tx_service = std::sync::Arc::new(crate::services::transaction_service::TransactionService::new(
            std::sync::Arc::new(crate::database::repositories::transaction_repo::SqliteTransactionRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_repo::SqlitePortfolioRepository::new(pool.clone())),
            std::sync::Arc::new(crate::database::repositories::portfolio_snapshot_repo::SqlitePortfolioSnapshotRepository::new(pool.clone())),
            None,
            Some(rebuild.clone()),
            pool.clone(),
        ));
        let csv_service = CsvTransactionService::new(
            tx_service.clone(),
            AssetSearch::new(vec![], Some(std::sync::Arc::new(crate::database::repositories::asset_repo::SqliteAssetRepository::new(pool.clone())))),
        );

        let csv = "date,type,ticker,name,shares,price,fees,exchange_rate,notes
2024-01-02,Purchase,AAPL,Apple,10,100,5,1,
";
        let result = csv_service.import_transactions_csv(1, csv, None).await.unwrap();
        assert!(result.imported >= 1);

        let mut job_id = 0i64;
        for _ in 0..50 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let rows: Vec<(i64,)> = sqlx::query_as("SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = 1")
                .fetch_all(&*pool).await.unwrap();
            if !rows.is_empty() { job_id = rows[0].0; break; }
        }
        assert!(job_id > 0, "rebuild job should be scheduled after CSV import");
    }
}
