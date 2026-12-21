use std::sync::Arc;

use chrono::Utc;
use sqlx::SqlitePool;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ClaimedJob {
    pub job_id: i64,
    pub portfolio_id: i64,
    pub dirty_dates: Vec<String>,
    pub portfolio_revision: i64,
    pub valuation_revision: i64,
    pub worker_id: String,
    pub lease_token: String,
    pub lease_expires_at: String,
    pub attempt: i64,
}

#[derive(Clone)]
pub struct RebuildJobService {
    pool: Arc<SqlitePool>,
    vault_state: Option<Arc<crate::state::vault_state::VaultState>>,
}

impl RebuildJobService {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool, vault_state: None }
    }

    pub fn set_vault_state(&mut self, vault_state: Arc<crate::state::vault_state::VaultState>) {
        self.vault_state = Some(vault_state);
    }

    pub fn pool(&self) -> Arc<SqlitePool> {
        self.pool.clone()
    }

    pub async fn portfolio_revision(&self, portfolio_id: i64) -> anyhow::Result<i64> {
        let row: Option<(i64,)> =
            sqlx::query_as("SELECT revision FROM portfolio_revisions WHERE portfolio_id = ?")
                .bind(portfolio_id)
                .fetch_optional(&*self.pool)
                .await?;
        Ok(row.map(|r| r.0).unwrap_or(0))
    }

    pub async fn valuation_revision(&self) -> anyhow::Result<i64> {
        let row: Option<(i64,)> =
            sqlx::query_as("SELECT revision FROM valuation_input_revisions WHERE scope = 'global'")
                .fetch_optional(&*self.pool)
                .await?;
        Ok(row.map(|r| r.0).unwrap_or(0))
    }
    pub async fn request_rebuild(
        &self,
        portfolio_id: i64,
        dirty_dates: &[String],
        reason: &str,
        valuation_revision_override: Option<i64>,
        portfolio_revision_override: Option<i64>,
    ) -> anyhow::Result<i64> {
        let _vault_guard = if let Some(vault_state) = &self.vault_state {
            if vault_state.is_locking() || !vault_state.is_unlocked() {
                return Err(anyhow::anyhow!("vault is locked"));
            }
            match vault_state.try_active_guard() {
                Some(guard) => Some(guard),
                None => return Err(anyhow::anyhow!("vault is locked")),
            }
        } else {
            None
        };

        if let Some(vault_state) = &self.vault_state {
            if vault_state.is_locking() || !vault_state.is_unlocked() {
                return Err(anyhow::anyhow!("vault is locked"));
            }
        }
        let portfolio_revision = match portfolio_revision_override {
            Some(v) => v,
            None => self.portfolio_revision(portfolio_id).await?,
        };
        let valuation_revision = match valuation_revision_override {
            Some(v) => v,
            None => self.valuation_revision().await?,
        };

        let mut tx = self.pool.begin().await?;
        let job_id = self
            .request_rebuild_in_tx(
                &mut *tx,
                portfolio_id,
                dirty_dates,
                reason,
                portfolio_revision,
                valuation_revision,
            )
            .await?;
        tx.commit().await?;
        Ok(job_id)
    }

    async fn request_rebuild_in_tx(
        &self,
        tx: &mut sqlx::SqliteConnection,
        portfolio_id: i64,
        dirty_dates: &[String],
        reason: &str,
        portfolio_revision: i64,
        valuation_revision: i64,
    ) -> anyhow::Result<i64> {
        let dirty_start = dirty_dates.iter().min().cloned().unwrap_or_else(|| "0000-01-01".to_string());
        let dirty_end = dirty_dates.iter().max().cloned().unwrap_or_else(|| "9999-12-31".to_string());

        let pending: Option<(i64,)> = sqlx::query_as(
            "SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = ? AND status = 'pending' LIMIT 1",
        )
        .bind(portfolio_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some((job_id,)) = pending {
            sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET dirty_start_date = min(dirty_start_date, ?),
                     dirty_end_date = max(dirty_end_date, ?),
                     portfolio_revision = max(portfolio_revision, ?),
                     valuation_revision = max(valuation_revision, ?),
                     updated_at = ?
                 WHERE job_id = ?",
            )
            .bind(&dirty_start)
            .bind(&dirty_end)
            .bind(portfolio_revision)
            .bind(valuation_revision)
            .bind(chrono::Utc::now().to_rfc3339())
            .bind(job_id)
            .execute(&mut *tx)
            .await?;

            for date in dirty_dates {
                sqlx::query(
                    "INSERT OR IGNORE INTO portfolio_rebuild_job_dates (job_id, valuation_date) VALUES (?, ?)",
                )
                .bind(job_id)
                .bind(date)
                .execute(&mut *tx)
                .await?;
            }

            return Ok(job_id);
        }

        let running: Option<(i64, i64, i64)> = sqlx::query_as(
            "SELECT job_id, portfolio_revision, valuation_revision
             FROM portfolio_rebuild_jobs
             WHERE portfolio_id = ? AND status = 'running'
             LIMIT 1",
        )
        .bind(portfolio_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some((running_job_id, running_pr, running_vr)) = running {
            if running_pr >= portfolio_revision && running_vr >= valuation_revision {
                return Ok(running_job_id);
            }
        }

        let request_sequence: (i64,) = sqlx::query_as(
            "SELECT COALESCE(MAX(request_sequence), 0) + 1 FROM portfolio_rebuild_jobs WHERE portfolio_id = ?",
        )
        .bind(portfolio_id)
        .fetch_one(&mut *tx)
        .await?;

        let now = chrono::Utc::now().to_rfc3339();
        let job_id: i64 = sqlx::query_scalar(
            "INSERT INTO portfolio_rebuild_jobs (
                portfolio_id, status, trigger_reason, dirty_start_date, dirty_end_date,
                portfolio_revision, valuation_revision, request_sequence, created_at, updated_at
            ) VALUES (?, 'pending', ?, ?, ?, ?, ?, ?, ?, ?)
            RETURNING job_id",
        )
        .bind(portfolio_id)
        .bind(reason)
        .bind(&dirty_start)
        .bind(&dirty_end)
        .bind(portfolio_revision)
        .bind(valuation_revision)
        .bind(request_sequence.0)
        .bind(&now)
        .bind(&now)
        .fetch_one(&mut *tx)
        .await?;

        for date in dirty_dates {
            sqlx::query(
                "INSERT OR IGNORE INTO portfolio_rebuild_job_dates (job_id, valuation_date) VALUES (?, ?)",
            )
            .bind(job_id)
            .bind(date)
            .execute(&mut *tx)
            .await?;
        }

        Ok(job_id)
    }

    pub async fn request_rebuild_for_portfolio(
        &self,
        portfolio_id: i64,
        dirty_dates: &[String],
        reason: &str,
    ) -> anyhow::Result<i64> {
        self.request_rebuild(portfolio_id, dirty_dates, reason, None, None).await
    }

    pub async fn claim_next_job(&self, worker_id: &str, lease_seconds: i64) -> anyhow::Result<Option<ClaimedJob>> {
        let now = chrono::Utc::now().to_rfc3339();
        let lease_expires = (chrono::Utc::now() + chrono::Duration::seconds(lease_seconds)).to_rfc3339();

        let mut tx = self.pool.begin().await?;
        let candidate: Option<(i64, i64)> = sqlx::query_as(
            "SELECT job_id, portfolio_id
             FROM portfolio_rebuild_jobs
             WHERE status = 'pending'
               AND (next_retry_at IS NULL OR next_retry_at <= ?)
             ORDER BY request_sequence ASC, job_id ASC
             LIMIT 1",
        )
        .bind(&now)
        .fetch_optional(&mut *tx)
        .await?;

        let Some((job_id, portfolio_id)) = candidate else {
            tx.commit().await?;
            return Ok(None);
        };

        let token = uuid::Uuid::new_v4().to_string();
        let affected = sqlx::query(
            "UPDATE portfolio_rebuild_jobs
             SET status = 'running',
                 worker_id = ?,
                 lease_token = ?,
                 lease_expires_at = ?,
                 claimed_at = ?,
                 attempt = attempt + 1,
                 updated_at = ?
             WHERE job_id = ?
               AND status = 'pending'
               AND (next_retry_at IS NULL OR next_retry_at <= ?)",
        )
        .bind(worker_id)
        .bind(&token)
        .bind(&lease_expires)
        .bind(&now)
        .bind(&now)
        .bind(job_id)
        .bind(&now)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        if affected != 1 {
            tx.rollback().await?;
            return Ok(None);
        }

        let row: (i64, i64, i64) = sqlx::query_as(
            "SELECT portfolio_revision, valuation_revision, attempt
             FROM portfolio_rebuild_jobs
             WHERE job_id = ?",
        )
        .bind(job_id)
        .fetch_one(&mut *tx)
        .await?;

        let dates: Vec<(String,)> = sqlx::query_as(
            "SELECT valuation_date FROM portfolio_rebuild_job_dates WHERE job_id = ? ORDER BY valuation_date",
        )
        .bind(job_id)
        .fetch_all(&mut *tx)
        .await?;
        let dirty_dates = dates.into_iter().map(|d| d.0).collect();

        tx.commit().await?;

        Ok(Some(ClaimedJob {
            job_id,
            portfolio_id,
            dirty_dates,
            portfolio_revision: row.0,
            valuation_revision: row.1,
            worker_id: worker_id.to_string(),
            lease_token: token,
            lease_expires_at: lease_expires,
            attempt: row.2,
        }))
    }
    pub async fn renew_lease(
        &self,
        job_id: i64,
        worker_id: &str,
        lease_token: &str,
        lease_seconds: i64,
    ) -> anyhow::Result<bool> {
        let now = chrono::Utc::now().to_rfc3339();
        let expires = (chrono::Utc::now() + chrono::Duration::seconds(lease_seconds)).to_rfc3339();
        let affected = sqlx::query(
            "UPDATE portfolio_rebuild_jobs
             SET lease_expires_at = ?, updated_at = ?
             WHERE job_id = ?
               AND status = 'running'
               AND worker_id = ?
               AND lease_token = ?
               AND lease_expires_at > ?",
        )
        .bind(&expires)
        .bind(&now)
        .bind(job_id)
        .bind(worker_id)
        .bind(lease_token)
        .bind(&now)
        .execute(&*self.pool)
        .await?
        .rows_affected();
        Ok(affected == 1)
    }

    pub async fn complete_job(
        &self,
        job_id: i64,
        worker_id: &str,
        lease_token: &str,
    ) -> anyhow::Result<String> {
        let now = chrono::Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;

        let superseded = sqlx::query(
            "UPDATE portfolio_rebuild_jobs
             SET status = 'superseded',
                 superseded_by_job_id = (
                    SELECT j2.job_id
                    FROM portfolio_rebuild_jobs j2
                    WHERE j2.portfolio_id = portfolio_rebuild_jobs.portfolio_id
                      AND j2.request_sequence > portfolio_rebuild_jobs.request_sequence
                      AND j2.status IN ('pending', 'running', 'succeeded')
                    ORDER BY j2.request_sequence DESC
                    LIMIT 1
                 ),
                 updated_at = ?
             WHERE job_id = ?
               AND status = 'running'
               AND worker_id = ?
               AND lease_token = ?
               AND lease_expires_at > ?
               AND EXISTS (
                    SELECT 1
                    FROM portfolio_rebuild_jobs j2
                    WHERE j2.portfolio_id = portfolio_rebuild_jobs.portfolio_id
                      AND j2.request_sequence > portfolio_rebuild_jobs.request_sequence
                      AND j2.status IN ('pending', 'running', 'succeeded')
               )",
        )
        .bind(&now)
        .bind(job_id)
        .bind(worker_id)
        .bind(lease_token)
        .bind(&now)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        if superseded == 1 {
            tx.commit().await?;
            return Ok("superseded".to_string());
        }

        let completed = sqlx::query(
            "UPDATE portfolio_rebuild_jobs
             SET status = 'succeeded',
                 completed_at = ?,
                 worker_id = NULL,
                 lease_token = NULL,
                 lease_expires_at = NULL,
                 updated_at = ?
             WHERE job_id = ?
               AND status = 'running'
               AND worker_id = ?
               AND lease_token = ?
               AND lease_expires_at > ?
               AND NOT EXISTS (
                    SELECT 1
                    FROM portfolio_rebuild_jobs j2
                    WHERE j2.portfolio_id = portfolio_rebuild_jobs.portfolio_id
                      AND j2.request_sequence > portfolio_rebuild_jobs.request_sequence
                      AND j2.status IN ('pending', 'running', 'succeeded')
               )",
        )
        .bind(&now)
        .bind(&now)
        .bind(job_id)
        .bind(worker_id)
        .bind(lease_token)
        .bind(&now)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        if completed != 1 {
            tx.rollback().await?;
            return Err(anyhow::anyhow!("job completion rejected"));
        }

        let portfolio_id: i64 = sqlx::query_scalar(
            "SELECT portfolio_id FROM portfolio_rebuild_jobs WHERE job_id = ?",
        )
        .bind(job_id)
        .fetch_one(&mut *tx)
        .await?;

        let dates: Vec<(String,)> = sqlx::query_as(
            "SELECT valuation_date FROM portfolio_rebuild_job_dates WHERE job_id = ?",
        )
        .bind(job_id)
        .fetch_all(&mut *tx)
        .await?;

        for (date,) in dates {
            let generation: i64 = sqlx::query_scalar(
                "INSERT INTO portfolio_snapshot_generation_counters (portfolio_id, valuation_date, next_generation)
                 VALUES (?, ?, 2)
                 ON CONFLICT (portfolio_id, valuation_date)
                 DO UPDATE SET next_generation = next_generation + 1
                 RETURNING next_generation - 1",
            )
            .bind(portfolio_id)
            .bind(&date)
            .fetch_one(&mut *tx)
            .await?;

            let existing: Option<(Option<i64>,)> = sqlx::query_as(
                "SELECT assigned_generation FROM portfolio_rebuild_job_dates WHERE job_id = ? AND valuation_date = ?",
            )
            .bind(job_id)
            .bind(&date)
            .fetch_optional(&mut *tx)
            .await?;

            if existing.and_then(|r| r.0).is_none() {
                let affected = sqlx::query(
                    "UPDATE portfolio_rebuild_job_dates
                     SET assigned_generation = ?
                     WHERE job_id = ? AND valuation_date = ? AND assigned_generation IS NULL",
                )
                .bind(generation)
                .bind(job_id)
                .bind(&date)
                .execute(&mut *tx)
                .await?
                .rows_affected();
                if affected != 1 {
                    tx.rollback().await?;
                    return Err(anyhow::anyhow!("generation reservation conflict"));
                }
            } else if existing.and_then(|r| r.0) != Some(generation) {
                tx.rollback().await?;
                return Err(anyhow::anyhow!("generation reservation conflict"));
            }
        }

        tx.commit().await?;
        Ok("succeeded".to_string())
    }
    pub async fn fail_job(
        &self,
        job_id: i64,
        worker_id: &str,
        lease_token: &str,
        retryable: bool,
        error_code: &str,
        error_detail: &str,
        retry_at: Option<&str>,
    ) -> anyhow::Result<()> {
        let now = chrono::Utc::now().to_rfc3339();
        let mut tx = self.pool.begin().await?;

        let running: Option<(i64,)> = sqlx::query_as(
            "SELECT portfolio_id
             FROM portfolio_rebuild_jobs
             WHERE job_id = ? AND status = 'running'
               AND worker_id = ? AND lease_token = ? AND lease_expires_at > ?",
        )
        .bind(job_id)
        .bind(worker_id)
        .bind(lease_token)
        .bind(&now)
        .fetch_optional(&mut *tx)
        .await?;

        let Some((portfolio_id,)) = running else {
            tx.rollback().await?;
            return Err(anyhow::anyhow!("job failure rejected"));
        };

        let pending: Option<(i64,)> = sqlx::query_as(
            "SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = ? AND status = 'pending' LIMIT 1",
        )
        .bind(portfolio_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some((pending_job_id,)) = pending {
            sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET dirty_start_date = min(
                        (SELECT dirty_start_date FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT dirty_start_date FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     dirty_end_date = max(
                        (SELECT dirty_end_date FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT dirty_end_date FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     portfolio_revision = max(
                        (SELECT portfolio_revision FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT portfolio_revision FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     valuation_revision = max(
                        (SELECT valuation_revision FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT valuation_revision FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     updated_at = ?
                 WHERE job_id = ?",
            )
            .bind(job_id)
            .bind(pending_job_id)
            .bind(job_id)
            .bind(pending_job_id)
            .bind(job_id)
            .bind(pending_job_id)
            .bind(job_id)
            .bind(pending_job_id)
            .bind(&now)
            .bind(pending_job_id)
            .execute(&mut *tx)
            .await?;

            sqlx::query(
                "INSERT OR IGNORE INTO portfolio_rebuild_job_dates (job_id, valuation_date)
                 SELECT ?, valuation_date FROM portfolio_rebuild_job_dates WHERE job_id = ?",
            )
            .bind(pending_job_id)
            .bind(job_id)
            .execute(&mut *tx)
            .await?;

            let affected = sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET status = 'superseded',
                     superseded_by_job_id = ?,
                     last_error_code = ?,
                     last_error_detail = ?,
                     worker_id = NULL,
                     lease_token = NULL,
                     lease_expires_at = NULL,
                     updated_at = ?
                 WHERE job_id = ?
                   AND status = 'running'
                   AND worker_id = ?
                   AND lease_token = ?
                   AND lease_expires_at > ?",
            )
            .bind(pending_job_id)
            .bind(error_code)
            .bind(error_detail)
            .bind(&now)
            .bind(job_id)
            .bind(worker_id)
            .bind(lease_token)
            .bind(&now)
            .execute(&mut *tx)
            .await?
            .rows_affected();

            if affected != 1 {
                tx.rollback().await?;
                return Err(anyhow::anyhow!("retryable failure transition rejected"));
            }
        } else if retryable {
            let affected = sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET status = 'pending',
                     worker_id = NULL,
                     lease_token = NULL,
                     lease_expires_at = NULL,
                     claimed_at = NULL,
                     next_retry_at = ?,
                     last_error_code = ?,
                     last_error_detail = ?,
                     updated_at = ?
                 WHERE job_id = ?
                   AND status = 'running'
                   AND worker_id = ?
                   AND lease_token = ?
                   AND lease_expires_at > ?",
            )
            .bind(retry_at.unwrap_or(&now))
            .bind(error_code)
            .bind(error_detail)
            .bind(&now)
            .bind(job_id)
            .bind(worker_id)
            .bind(lease_token)
            .bind(&now)
            .execute(&mut *tx)
            .await?
            .rows_affected();

            if affected != 1 {
                tx.rollback().await?;
                return Err(anyhow::anyhow!("retryable failure transition rejected"));
            }
        } else {
            let affected = sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET status = 'failed',
                     failed_at = ?,
                     last_error_code = ?,
                     last_error_detail = ?,
                     worker_id = NULL,
                     lease_token = NULL,
                     lease_expires_at = NULL,
                     updated_at = ?
                 WHERE job_id = ?
                   AND status = 'running'
                   AND worker_id = ?
                   AND lease_token = ?
                   AND lease_expires_at > ?",
            )
            .bind(&now)
            .bind(error_code)
            .bind(error_detail)
            .bind(&now)
            .bind(job_id)
            .bind(worker_id)
            .bind(lease_token)
            .bind(&now)
            .execute(&mut *tx)
            .await?
            .rows_affected();

            if affected != 1 {
                tx.rollback().await?;
                return Err(anyhow::anyhow!("terminal failure transition rejected"));
            }
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn reclaim_expired_job(&self, job_id: i64, now: &str) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;

        let row: Option<(i64, i64, i64)> = sqlx::query_as(
            "SELECT portfolio_id, attempt, max_attempts
             FROM portfolio_rebuild_jobs
             WHERE job_id = ? AND status = 'running' AND lease_expires_at <= ?",
        )
        .bind(job_id)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;

        let Some((portfolio_id, attempt, max_attempts)) = row else {
            tx.rollback().await?;
            return Ok(false);
        };

        let pending: Option<(i64,)> = sqlx::query_as(
            "SELECT job_id FROM portfolio_rebuild_jobs WHERE portfolio_id = ? AND status = 'pending' LIMIT 1",
        )
        .bind(portfolio_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some((pending_job_id,)) = pending {
            sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET dirty_start_date = min(
                        (SELECT dirty_start_date FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT dirty_start_date FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     dirty_end_date = max(
                        (SELECT dirty_end_date FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT dirty_end_date FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     portfolio_revision = max(
                        (SELECT portfolio_revision FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT portfolio_revision FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     valuation_revision = max(
                        (SELECT valuation_revision FROM portfolio_rebuild_jobs WHERE job_id = ?),
                        (SELECT valuation_revision FROM portfolio_rebuild_jobs WHERE job_id = ?)
                     ),
                     updated_at = ?
                 WHERE job_id = ?",
            )
            .bind(job_id)
            .bind(pending_job_id)
            .bind(job_id)
            .bind(pending_job_id)
            .bind(job_id)
            .bind(pending_job_id)
            .bind(job_id)
            .bind(pending_job_id)
            .bind(now)
            .bind(pending_job_id)
            .execute(&mut *tx)
            .await?;

            sqlx::query(
                "INSERT OR IGNORE INTO portfolio_rebuild_job_dates (job_id, valuation_date)
                 SELECT ?, valuation_date FROM portfolio_rebuild_job_dates WHERE job_id = ?",
            )
            .bind(pending_job_id)
            .bind(job_id)
            .execute(&mut *tx)
            .await?;

            let affected = sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET status = 'superseded',
                     superseded_by_job_id = ?,
                     worker_id = NULL,
                     lease_token = NULL,
                     lease_expires_at = NULL,
                     updated_at = ?
                 WHERE job_id = ?
                   AND status = 'running'
                   AND lease_expires_at <= ?",
            )
            .bind(pending_job_id)
            .bind(now)
            .bind(job_id)
            .bind(now)
            .execute(&mut *tx)
            .await?
            .rows_affected();

            if affected != 1 {
                tx.rollback().await?;
                return Ok(false);
            }
        } else if attempt < max_attempts {
            let affected = sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET status = 'pending',
                     worker_id = NULL,
                     lease_token = NULL,
                     lease_expires_at = NULL,
                     claimed_at = NULL,
                     next_retry_at = NULL,
                     updated_at = ?
                 WHERE job_id = ?
                   AND status = 'running'
                   AND lease_expires_at <= ?",
            )
            .bind(now)
            .bind(job_id)
            .bind(now)
            .execute(&mut *tx)
            .await?
            .rows_affected();

            if affected != 1 {
                tx.rollback().await?;
                return Ok(false);
            }
        } else {
            let affected = sqlx::query(
                "UPDATE portfolio_rebuild_jobs
                 SET status = 'failed',
                     failed_at = ?,
                     worker_id = NULL,
                     lease_token = NULL,
                     lease_expires_at = NULL,
                     updated_at = ?
                 WHERE job_id = ?
                   AND status = 'running'
                   AND lease_expires_at <= ?",
            )
            .bind(now)
            .bind(now)
            .bind(job_id)
            .bind(now)
            .execute(&mut *tx)
            .await?
            .rows_affected();

            if affected != 1 {
                tx.rollback().await?;
                return Ok(false);
            }
        }

        tx.commit().await?;
        Ok(true)
    }

    pub async fn recover_on_startup(&self, now: &str) -> anyhow::Result<usize> {
        let rows: Vec<(i64,)> = sqlx::query_as(
            "SELECT job_id FROM portfolio_rebuild_jobs WHERE status = 'running' AND lease_expires_at <= ?",
        )
        .bind(now)
        .fetch_all(&*self.pool)
        .await?;

        let mut count = 0;
        for (job_id,) in rows {
            if self.reclaim_expired_job(job_id, now).await? {
                count += 1;
            }
        }
        Ok(count)
    }

    pub async fn process_valuation_invalidations(&self) -> anyhow::Result<usize> {
        let mut processed_events = 0;
        loop {
            let event: Option<(i64, i64, String, String, String, String, String)> = sqlx::query_as(
                "SELECT event_id, valuation_revision, provider, provider_id, symbol, asset_type, actual_date
                 FROM valuation_invalidation_events
                 WHERE processed_at IS NULL
                 ORDER BY event_id
                 LIMIT 1",
            )
            .fetch_optional(&*self.pool)
            .await?;

            let Some((event_id, valuation_revision, provider, provider_id, symbol, asset_type, actual_date)) = event else {
                break;
            };

            let portfolio_ids: Vec<(i64,)> = if asset_type == "FX" {
                sqlx::query_as("SELECT id FROM portfolios")
                    .fetch_all(&*self.pool)
                    .await?
            } else {
                let rows: Vec<(i64,)> = sqlx::query_as(
                    "SELECT DISTINCT t.portfolio_id
                     FROM transactions t
                     JOIN assets a ON a.id = t.asset_id
                     WHERE a.provider = ? AND a.provider_id = ? AND a.symbol = ? AND a.asset_type = ?",
                )
                .bind(&provider)
                .bind(&provider_id)
                .bind(&symbol)
                .bind(&asset_type)
                .fetch_all(&*self.pool)
                .await?;
                if rows.is_empty() {
                    sqlx::query_as("SELECT id FROM portfolios").fetch_all(&*self.pool).await?
                } else {
                    rows
                }
            };

            if portfolio_ids.is_empty() {
                sqlx::query("UPDATE valuation_invalidation_events SET processed_at = ? WHERE event_id = ?")
                    .bind(chrono::Utc::now().to_rfc3339())
                    .bind(event_id)
                    .execute(&*self.pool)
                    .await?;
                processed_events += 1;
                continue;
            }

            for (portfolio_id,) in portfolio_ids {
                let mut tx = self.pool.begin().await?;

                sqlx::query(
                    "INSERT INTO valuation_invalidation_portfolio_state (event_id, portfolio_id, status)
                     VALUES (?, ?, 'pending')
                     ON CONFLICT (event_id, portfolio_id) DO NOTHING",
                )
                .bind(event_id)
                .bind(portfolio_id)
                .execute(&mut *tx)
                .await?;

                let status: Option<(String,)> = sqlx::query_as(
                    "SELECT status FROM valuation_invalidation_portfolio_state WHERE event_id = ? AND portfolio_id = ?",
                )
                .bind(event_id)
                .bind(portfolio_id)
                .fetch_optional(&mut *tx)
                .await?;

                if status.map(|s| s.0).as_deref() == Some("processed") {
                    tx.commit().await?;
                    continue;
                }

                let job_id = self
                    .request_rebuild_in_tx(
                        &mut *tx,
                        portfolio_id,
                        &[actual_date.clone()],
                        "valuation_input",
                        self.portfolio_revision(portfolio_id).await?,
                        valuation_revision,
                    )
                    .await?;

                sqlx::query(
                    "UPDATE valuation_invalidation_portfolio_state
                     SET status = 'processed', processed_at = ?, job_id = ?
                     WHERE event_id = ? AND portfolio_id = ? AND status = 'pending'",
                )
                .bind(chrono::Utc::now().to_rfc3339())
                .bind(job_id)
                .bind(event_id)
                .bind(portfolio_id)
                .execute(&mut *tx)
                .await?;

                tx.commit().await?;
            }

            let pending: (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM valuation_invalidation_portfolio_state WHERE event_id = ? AND status = 'pending'",
            )
            .bind(event_id)
            .fetch_one(&*self.pool)
            .await?;

            if pending.0 == 0 {
                sqlx::query("UPDATE valuation_invalidation_events SET processed_at = ? WHERE event_id = ?")
                    .bind(chrono::Utc::now().to_rfc3339())
                    .bind(event_id)
                    .execute(&*self.pool)
                    .await?;
                processed_events += 1;
            }
        }

        Ok(processed_events)
    }

    pub async fn reserve_generation(&self, portfolio_id: i64, valuation_date: &str, job_id: i64) -> anyhow::Result<i64> {
        let mut tx = self.pool.begin().await?;

        let existing: Option<(Option<i64>,)> = sqlx::query_as(
            "SELECT assigned_generation FROM portfolio_rebuild_job_dates WHERE job_id = ? AND valuation_date = ?",
        )
        .bind(job_id)
        .bind(valuation_date)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some((Some(generation),)) = existing {
            tx.commit().await?;
            return Ok(generation);
        }

        let generation: i64 = sqlx::query_scalar(
            "INSERT INTO portfolio_snapshot_generation_counters (portfolio_id, valuation_date, next_generation)
             VALUES (?, ?, 2)
             ON CONFLICT (portfolio_id, valuation_date)
             DO UPDATE SET next_generation = next_generation + 1
             RETURNING next_generation - 1",
        )
        .bind(portfolio_id)
        .bind(valuation_date)
        .fetch_one(&mut *tx)
        .await?;

        let affected = sqlx::query(
            "UPDATE portfolio_rebuild_job_dates
             SET assigned_generation = ?
             WHERE job_id = ? AND valuation_date = ? AND assigned_generation IS NULL",
        )
        .bind(generation)
        .bind(job_id)
        .bind(valuation_date)
        .execute(&mut *tx)
        .await?
        .rows_affected();

        if affected != 1 {
            tx.rollback().await?;
            return Err(anyhow::anyhow!("generation reservation conflict"));
        }

        tx.commit().await?;
        Ok(generation)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::SqlitePool;

    #[tokio::test]
    async fn tmp_filedb_check() {
        let tmp = tempfile::TempDir::new().unwrap();
        let db_path = tmp.path().join("tmpfiledb.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let _ = std::fs::remove_file(&db_path);
        let p1 = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&p1).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&p1).await.unwrap();
        p1.close().await;
        let p2 = sqlx::SqlitePool::connect(&url).await.unwrap();
        let c: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolios").fetch_one(&p2).await.unwrap();
        assert_eq!(c, 1);
        p2.close().await;
        let _ = std::fs::remove_file(&db_path);
    }

    async fn setup() -> (Arc<SqlitePool>, RebuildJobService) {
        let pool = SqlitePool::connect("sqlite::memory:").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let svc = RebuildJobService::new(Arc::new(pool.clone()));
        (Arc::new(pool), svc)
    }




    #[tokio::test]
    async fn generation_reservation_is_idempotent() {
        let (_pool, svc) = setup().await;
        let job_id = svc.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let g1 = svc.reserve_generation(1, "2024-01-01", job_id).await.unwrap();
        let g2 = svc.reserve_generation(1, "2024-01-01", job_id).await.unwrap();
        assert_eq!(g1, 1);
        assert_eq!(g2, 1);

        let job2 = svc.request_rebuild_for_portfolio(1, &["2024-01-02".to_string()], "test").await.unwrap();
        let g3 = svc.reserve_generation(1, "2024-01-02", job2).await.unwrap();
        assert_eq!(g3, 1);
    }

    #[tokio::test]
    async fn claim_and_complete_job() {
        let (_pool, svc) = setup().await;
        svc.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = svc.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        assert_eq!(claimed.dirty_dates, vec!["2024-01-01".to_string()]);
        let status = svc.complete_job(claimed.job_id, "worker-1", &claimed.lease_token).await.unwrap();
        assert_eq!(status, "succeeded");
    }

    #[tokio::test]
    async fn expired_reclamation_requeues_job() {
        let (_pool, svc) = setup().await;
        svc.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed = svc.claim_next_job("worker-1", 1).await.unwrap().unwrap();
        let future = "9999-12-31T23:59:59Z";
        let reclaimed = svc.reclaim_expired_job(claimed.job_id, future).await.unwrap();
        assert!(reclaimed);
        let claimed2 = svc.claim_next_job("worker-2", 60).await.unwrap().unwrap();
        assert_ne!(claimed2.worker_id, claimed.worker_id);
    }

    #[tokio::test]
    async fn retry_with_pending_job_merges_and_supersedes() {
        let (_pool, svc) = setup().await;
        let job_a = svc.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let claimed_a = svc.claim_next_job("worker-1", 60).await.unwrap().unwrap();
        sqlx::query("UPDATE portfolios SET opening_balance = 1.0 WHERE id = 1")
            .execute(&*svc.pool())
            .await
            .unwrap();
        let job_b = svc.request_rebuild_for_portfolio(1, &["2024-01-02".to_string()], "test").await.unwrap();
        assert_ne!(job_a, job_b);

        svc.fail_job(claimed_a.job_id, "worker-1", &claimed_a.lease_token, true, "E", "boom", None).await.unwrap();

        let pending: (String,) = sqlx::query_as("SELECT status FROM portfolio_rebuild_jobs WHERE job_id = ?")
            .bind(job_b)
            .fetch_one(&*svc.pool())
            .await
            .unwrap();
        assert_eq!(pending.0, "pending");

        let superseded: (String,) = sqlx::query_as("SELECT status FROM portfolio_rebuild_jobs WHERE job_id = ?")
            .bind(job_a)
            .fetch_one(&*svc.pool())
            .await
            .unwrap();
        assert_eq!(superseded.0, "superseded");
    }


    #[tokio::test]
    async fn batch8_invalidation_durable_restart_recovery() {
        let tmp = tempfile::TempDir::new().unwrap();
        let db_path = tmp.path().join("restart_recovery.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        {
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        sqlx::query("PRAGMA busy_timeout = 5000").execute(&pool).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
            sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
                .execute(&pool).await.unwrap();
            sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
                .execute(&pool).await.unwrap();
            sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
                .execute(&pool).await.unwrap();
            sqlx::query("INSERT INTO historical_price_observations (provider, provider_id, symbol, asset_type, currency, unit, adjustment_basis, actual_date, price, retrieved_at) VALUES ('CoinGecko', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-01', 150.0, '2024-01-01T00:00:00Z')")
                .execute(&pool).await.unwrap();
            let unprocessed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM valuation_invalidation_events WHERE processed_at IS NULL").fetch_one(&pool).await.unwrap();
            assert!(unprocessed >= 1);
            pool.close().await;
        }

        // reopen
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        let svc = RebuildJobService::new(std::sync::Arc::new(pool.clone()));
        let processed = svc.process_valuation_invalidations().await.unwrap();
        assert!(processed >= 1);

        let job_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_rebuild_jobs WHERE portfolio_id = 1").fetch_one(&pool).await.unwrap();
        assert!(job_count >= 1);

        let second = svc.process_valuation_invalidations().await.unwrap();
        assert_eq!(second, 0);

        pool.close().await;
        let _ = std::fs::remove_file(&db_path);
    }


    #[tokio::test]
    async fn batch8_invalidation_failed_processing_atomicity() {
        let tmp = tempfile::TempDir::new().unwrap();
        let db_path = tmp.path().join("failed_proc.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        // create invalidation event
        sqlx::query("INSERT INTO historical_price_observations (provider, provider_id, symbol, asset_type, currency, unit, adjustment_basis, actual_date, price, retrieved_at) VALUES ('CoinGecko', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-01', 150.0, '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        let events_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM valuation_invalidation_events WHERE processed_at IS NULL").fetch_one(&pool).await.unwrap();
        assert!(events_before >= 1);
        let jobs_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_rebuild_jobs").fetch_one(&pool).await.unwrap();

        // install failure trigger
        sqlx::query("CREATE TRIGGER fail_rebuild_insert BEFORE INSERT ON portfolio_rebuild_jobs BEGIN SELECT RAISE(ABORT, 'fail'); END")
            .execute(&pool).await.unwrap();

        let svc = RebuildJobService::new(std::sync::Arc::new(pool.clone()));
        let result = svc.process_valuation_invalidations().await;
        assert!(result.is_err());

        // event still unprocessed
        let events_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM valuation_invalidation_events WHERE processed_at IS NULL").fetch_one(&pool).await.unwrap();
        assert_eq!(events_before, events_after);
        // no new jobs
        let jobs_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM portfolio_rebuild_jobs").fetch_one(&pool).await.unwrap();
        assert_eq!(jobs_before, jobs_after);

        // remove trigger
        sqlx::query("DROP TRIGGER fail_rebuild_insert").execute(&pool).await.unwrap();

        // retry
        let processed = svc.process_valuation_invalidations().await.unwrap();
        assert!(processed >= 1);
        let events_processed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM valuation_invalidation_events WHERE processed_at IS NOT NULL").fetch_one(&pool).await.unwrap();
        assert!(events_processed >= 1);

        pool.close().await;
        let _ = std::fs::remove_file(&db_path);
    }


    #[tokio::test]
    async fn batch8_migration_0052_job_id_column() {
        let pool = sqlx::SqlitePool::connect("sqlite::memory:").await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        let cols: Vec<(String,)> = sqlx::query_as("SELECT name FROM pragma_table_info('valuation_invalidation_portfolio_state')")
            .fetch_all(&pool).await.unwrap();
        let names: Vec<String> = cols.into_iter().map(|c| c.0).collect();
        assert!(names.iter().any(|n| n == "job_id"));
    }


    #[tokio::test]
    async fn batch8_competing_workers_single_claim() {
        let tmp = tempfile::TempDir::new().unwrap();
        let db_path = tmp.path().join("conc.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        let svc1 = RebuildJobService::new(std::sync::Arc::new(pool.clone()));
        svc1.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();

        let pool2 = sqlx::SqlitePool::connect(&url).await.unwrap();
        sqlx::query("PRAGMA busy_timeout = 5000").execute(&pool2).await.unwrap();
        let svc2 = RebuildJobService::new(std::sync::Arc::new(pool2.clone()));

        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();

        let h1 = tokio::spawn(async move {
            b1.wait().await;
            svc1.claim_next_job("worker-a", 60).await
        });
        let h2 = tokio::spawn(async move {
            b2.wait().await;
            svc2.claim_next_job("worker-b", 60).await
        });

        let r1 = h1.await.unwrap().unwrap();
        let r2 = h2.await.unwrap().unwrap();
        // exactly one should be Some
        let count = r1.is_some() as i32 + r2.is_some() as i32;
        assert_eq!(count, 1);

        pool.close().await;
        pool2.close().await;
        let _ = std::fs::remove_file(&db_path);
    }


    #[tokio::test]
    async fn batch8_competing_generation_reservations() {
        let tmp = tempfile::TempDir::new().unwrap();
    let db_path = tmp.path().join("concgen.db");
    let db_path = db_path.to_string_lossy().replace('\\', "/");
    let url = format!("sqlite:///{}?mode=rwc", db_path);
let options = url
    .parse::<sqlx::sqlite::SqliteConnectOptions>()
    .unwrap()
    .create_if_missing(true)
    .busy_timeout(std::time::Duration::from_secs(5));
let pool = sqlx::SqlitePool::connect_with(options).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        let svc1 = RebuildJobService::new(std::sync::Arc::new(pool.clone()));
        let svc2 = RebuildJobService::new(std::sync::Arc::new(pool.clone()));
        let job1 = svc1.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();
        let job2 = svc2.request_rebuild_for_portfolio(1, &["2024-01-01".to_string()], "test").await.unwrap();

        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let j1 = job1;
        let j2 = job2;
        let h1 = tokio::spawn(async move {
            b1.wait().await;
            svc1.reserve_generation(1, "2024-01-01", j1).await
        });
        let h2 = tokio::spawn(async move {
            b2.wait().await;
            svc2.reserve_generation(1, "2024-01-01", j2).await
        });
        let r1 = h1.await.unwrap().unwrap();
        let r2 = h2.await.unwrap().unwrap();
        // idempotent for same job would be same; for different jobs, distinct but no conflict (max 2)
        assert!(r1 >= 1 && r2 >= 1);

        pool.close().await;
        let _ = std::fs::remove_file(&db_path);
    }


    #[tokio::test]
    async fn batch8_concurrent_invalidation_processing() {
        let tmp = tempfile::TempDir::new().unwrap();
        let db_path = tmp.path().join("concinv.db");
        let db_path = db_path.to_string_lossy().replace('\\', "/");
        let _ = std::fs::remove_file(&db_path);
        let url = format!("sqlite:///{}?mode=rwc", db_path);
        let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
        crate::database::migrations::run_migrations(&pool).await.unwrap();
        sqlx::query("INSERT INTO portfolios (id, name, base_currency, opening_balance, created_at, updated_at) VALUES (1, 'Main', 'USD', 0.0, '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO assets (id, symbol, name, asset_type, provider_id, provider, updated_at) VALUES (1, 'AAPL', 'Apple', 'Stock', 'AAPL', 'CoinGecko', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO transactions (id, portfolio_id, asset_id, transaction_type, shares, price, fees, exchange_rate, executed_at, created_at) VALUES (1, 1, 1, 'Purchase', 10.0, 100.0, 0.0, 1.0, '2024-01-01', '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        // two price obs -> two events
        sqlx::query("INSERT INTO historical_price_observations (provider, provider_id, symbol, asset_type, currency, unit, adjustment_basis, actual_date, price, retrieved_at) VALUES ('CoinGecko', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-01', 150.0, '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO historical_price_observations (provider, provider_id, symbol, asset_type, currency, unit, adjustment_basis, actual_date, price, retrieved_at) VALUES ('CoinGecko', 'AAPL', 'AAPL', 'Stock', 'USD', 'standard', 'raw', '2024-01-02', 160.0, '2024-01-01T00:00:00Z')")
            .execute(&pool).await.unwrap();

        let pool2 = sqlx::SqlitePool::connect(&url).await.unwrap();
        sqlx::query("PRAGMA busy_timeout = 5000").execute(&pool2).await.unwrap();
        let svc1 = RebuildJobService::new(std::sync::Arc::new(pool.clone()));
        let svc2 = RebuildJobService::new(std::sync::Arc::new(pool2.clone()));

        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let h1 = tokio::spawn(async move {
            b1.wait().await;
            svc1.process_valuation_invalidations().await
        });
        let h2 = tokio::spawn(async move {
            b2.wait().await;
            svc2.process_valuation_invalidations().await
        });
        let r1 = h1.await.unwrap().unwrap();
        let r2 = h2.await.unwrap().unwrap();
        // total processed events = 2
        assert!(r1 + r2 >= 2);

        // no unprocessed events
        let unprocessed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM valuation_invalidation_events WHERE processed_at IS NULL").fetch_one(&pool).await.unwrap();
        assert_eq!(unprocessed, 0);

        pool.close().await;
        pool2.close().await;
        let _ = std::fs::remove_file(&db_path);
    }
}
