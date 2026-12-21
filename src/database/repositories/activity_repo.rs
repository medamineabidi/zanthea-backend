use anyhow::Context;
use chrono::Utc;
use sqlx::sqlite::SqlitePool;
use std::sync::Arc;

use crate::models::ActivityEvent;

pub trait ActivityRepository: Send + Sync {
    async fn record(
        &self,
        event_type: &str,
        entity_type: &str,
        entity_id: Option<&str>,
        metadata: Option<&serde_json::Value>,
    ) -> anyhow::Result<ActivityEvent>;
    async fn recent(&self, limit: i64) -> anyhow::Result<Vec<ActivityEvent>>;
    async fn prune(&self, keep_limit: i64) -> anyhow::Result<()>;
}

#[derive(Clone, Debug)]
pub struct SqliteActivityRepository {
    pool: Arc<SqlitePool>,
}

impl SqliteActivityRepository {
    pub fn new(pool: Arc<SqlitePool>) -> Self {
        Self { pool }
    }
}

impl ActivityRepository for SqliteActivityRepository {
    async fn record(
        &self,
        event_type: &str,
        entity_type: &str,
        entity_id: Option<&str>,
        metadata: Option<&serde_json::Value>,
    ) -> anyhow::Result<ActivityEvent> {
        let now = Utc::now().to_rfc3339();
        let metadata_str = metadata.map(|v| v.to_string());
        let result = sqlx::query(
            "INSERT INTO activity_events (event_type, entity_type, entity_id, metadata, created_at) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(event_type)
        .bind(entity_type)
        .bind(entity_id)
        .bind(&metadata_str)
        .bind(&now)
        .execute(&*self.pool)
        .await
        .context("Failed to record activity event")?;

        let id = result.last_insert_rowid();
        let event = sqlx::query_as::<_, ActivityEvent>(
            "SELECT id, event_type, entity_type, entity_id, metadata, created_at FROM activity_events WHERE id = ?1",
        )
        .bind(id)
        .fetch_one(&*self.pool)
        .await
        .context("Failed to fetch recorded activity event")?;

        Ok(event)
    }

    async fn recent(&self, limit: i64) -> anyhow::Result<Vec<ActivityEvent>> {
        sqlx::query_as::<_, ActivityEvent>(
            "SELECT id, event_type, entity_type, entity_id, metadata, created_at FROM activity_events ORDER BY created_at DESC, id DESC LIMIT ?1",
        )
        .bind(limit)
        .fetch_all(&*self.pool)
        .await
        .context("Failed to fetch recent activity")
    }

    async fn prune(&self, keep_limit: i64) -> anyhow::Result<()> {
        if keep_limit <= 0 {
            return Ok(());
        }
        sqlx::query(
            "DELETE FROM activity_events WHERE id NOT IN (SELECT id FROM activity_events ORDER BY created_at DESC, id DESC LIMIT ?1)",
        )
        .bind(keep_limit)
        .execute(&*self.pool)
        .await
        .context("Failed to prune activity events")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePool;

    async fn setup_test_db() -> SqlitePool {
        let pool = SqlitePool::connect("sqlite::memory:")
            .await
            .expect("failed to create test pool");
        crate::database::migrations::run_migrations(&pool)
            .await
            .expect("failed to run migrations");
        pool
    }

    #[tokio::test]
    async fn test_record_returns_exact_event() {
        let pool = setup_test_db().await;
        let repo = SqliteActivityRepository::new(Arc::new(pool));

        let metadata = serde_json::json!({"ticker": "BTC"});
        let event = repo
            .record(
                "watchlist_added",
                "watchlist_item",
                Some("42"),
                Some(&metadata),
            )
            .await
            .expect("record should succeed");

        assert_eq!(event.event_type, "watchlist_added");
        assert_eq!(event.entity_type, "watchlist_item");
        assert_eq!(event.entity_id, Some("42".to_string()));
        assert_eq!(event.metadata, Some(metadata));
        assert!(event.id > 0);
        assert!(!event.created_at.is_empty());
    }

    #[tokio::test]
    async fn test_recent_returns_newest_first() {
        let pool = setup_test_db().await;
        let repo = SqliteActivityRepository::new(Arc::new(pool));

        repo.record("first", "test", None, None)
            .await
            .expect("record 1");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        repo.record("second", "test", None, None)
            .await
            .expect("record 2");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        repo.record("third", "test", None, None)
            .await
            .expect("record 3");

        let events = repo.recent(3).await.expect("recent should succeed");
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].event_type, "third");
        assert_eq!(events[1].event_type, "second");
        assert_eq!(events[2].event_type, "first");
    }

    #[tokio::test]
    async fn test_recent_limit_clamping() {
        let pool = setup_test_db().await;
        let repo = SqliteActivityRepository::new(Arc::new(pool));

        for i in 0..5 {
            repo.record(&format!("event_{}", i), "test", None, None)
                .await
                .expect("record");
        }

        let events = repo.recent(100).await.expect("recent should succeed");
        assert_eq!(events.len(), 5);

        let events = repo.recent(0).await.expect("recent with 0 should succeed");
        assert_eq!(events.len(), 0);
    }

    #[tokio::test]
    async fn test_prune_keeps_newest() {
        let pool = setup_test_db().await;
        let repo = SqliteActivityRepository::new(Arc::new(pool));

        for i in 0..10 {
            repo.record(&format!("event_{}", i), "test", None, None)
                .await
                .expect("record");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }

        repo.prune(5).await.expect("prune should succeed");

        let events = repo.recent(100).await.expect("recent should succeed");
        assert_eq!(events.len(), 5);
        assert_eq!(events[0].event_type, "event_9");
        assert_eq!(events[4].event_type, "event_5");
    }

    #[tokio::test]
    async fn test_metadata_survives_roundtrip() {
        let pool = setup_test_db().await;
        let repo = SqliteActivityRepository::new(Arc::new(pool));

        let metadata = serde_json::json!({
            "ticker": "BTC",
            "nested": {
                "provider": "coingecko",
                "values": [1, 2, 3]
            }
        });
        let event = repo
            .record(
                "watchlist_added",
                "watchlist_item",
                Some("1"),
                Some(&metadata),
            )
            .await
            .expect("record should succeed");

        assert_eq!(event.metadata, Some(metadata.clone()));

        let recent = repo.recent(1).await.expect("recent should succeed");
        assert_eq!(recent[0].metadata, Some(metadata));
    }
}
