use crate::database::repositories::activity_repo::{ActivityRepository, SqliteActivityRepository};
use crate::models::ActivityEvent;
use std::sync::Arc;

pub trait ActivityServiceTrait: Send + Sync {
    async fn record_activity(
        &self,
        event_type: &str,
        entity_type: &str,
        entity_id: Option<&str>,
        metadata: Option<&serde_json::Value>,
    ) -> anyhow::Result<ActivityEvent>;
    async fn get_recent_activity(&self, limit: i64) -> anyhow::Result<Vec<ActivityEvent>>;
}

#[derive(Debug, Clone)]
pub struct ActivityService {
    repo: Arc<SqliteActivityRepository>,
}

impl ActivityService {
    pub fn new(repo: Arc<SqliteActivityRepository>) -> Self {
        Self { repo }
    }
}

impl ActivityServiceTrait for ActivityService {
    async fn record_activity(
        &self,
        event_type: &str,
        entity_type: &str,
        entity_id: Option<&str>,
        metadata: Option<&serde_json::Value>,
    ) -> anyhow::Result<ActivityEvent> {
        let event = self
            .repo
            .record(event_type, entity_type, entity_id, metadata)
            .await?;
        self.repo.prune(500).await?;
        Ok(event)
    }

    async fn get_recent_activity(&self, limit: i64) -> anyhow::Result<Vec<ActivityEvent>> {
        let clamped = limit.max(1).min(100);
        self.repo.recent(clamped).await
    }
}
