use cairn_common::identity::AppearanceSnapshot;
use serde::Serialize;

use crate::storage::{DbError, DbResult, LocalDb, TrackedConnection};

#[derive(Debug, Clone, Serialize)]
pub struct RemoteActor {
    pub appearance: AppearanceSnapshot,
    pub actor_label: String,
}

impl RemoteActor {
    pub async fn record_conn(
        &self,
        conn: &TrackedConnection,
        job_id: &str,
        action: &str,
    ) -> DbResult<()> {
        let actor = serde_json::to_string(self).map_err(|error| DbError::Row(error.to_string()))?;
        conn.execute(
            "INSERT INTO remote_lifecycle_actions (id, job_id, action, actor) VALUES (?1, ?2, ?3, ?4)",
            (uuid::Uuid::new_v4().to_string(), job_id, action, actor),
        )
        .await?;
        Ok(())
    }

    pub fn record(&self, db: &LocalDb, job_id: &str, action: &'static str) -> Result<(), String> {
        let actor = self.clone();
        let job_id = job_id.to_owned();
        crate::storage::run_db_blocking(move || async move {
            db.write(|conn| {
                let actor = actor.clone();
                let job_id = job_id.clone();
                Box::pin(async move { actor.record_conn(conn, &job_id, action).await })
            })
            .await
            .map_err(|error| error.to_string())
        })
    }
}
