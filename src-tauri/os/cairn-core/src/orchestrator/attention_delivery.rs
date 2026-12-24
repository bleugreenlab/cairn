use super::attention::AttentionEvent;
use super::attention_push::{Boundary, Wake};
use super::Orchestrator;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;
#[doc(hidden)]
pub fn create_resolved_push(orch: &Orchestrator, event: &AttentionEvent) -> Result<usize, String> {
    cairn_attention::delivery::create_resolved_push(&crate::attention_host::runtime(orch), event)
}
#[doc(hidden)]
pub async fn push_to_issue_watchers(
    db: &LocalDb,
    issue_uri: &str,
    exclude_job: Option<&str>,
    content_ref: &str,
    wake: Wake,
    boundary: Boundary,
    key: &str,
) -> Result<Vec<String>, String> {
    cairn_attention::delivery::push_to_issue_watchers(
        Arc::new(crate::attention_host::CoreRecipients),
        db,
        issue_uri,
        exclude_job,
        content_ref,
        wake,
        boundary,
        key,
    )
    .await
}
#[doc(hidden)]
pub async fn create_catchup_pushes_for_watchers(
    db: &LocalDb,
    child_uri: &str,
    occurrence: &str,
) -> Result<usize, String> {
    cairn_attention::delivery::create_catchup_pushes_for_watchers(
        Arc::new(crate::attention_host::CoreRecipients),
        db,
        child_uri,
        occurrence,
    )
    .await
}
pub(crate) async fn create_catchup_pushes_for_job(
    db: &LocalDb,
    child_job_id: &str,
    occurrence: &str,
) -> Result<usize, String> {
    cairn_attention::delivery::create_catchup_pushes_for_job(
        Arc::new(crate::attention_host::CoreRecipients),
        db,
        child_job_id,
        occurrence,
    )
    .await
}
pub async fn render_push_resolved(
    orch: &Orchestrator,
    push: &crate::orchestrator::attention_push::Push,
) -> String {
    cairn_attention::delivery::render_push_resolved(&crate::attention_host::runtime(orch), push)
        .await
}
pub async fn render_pushes_resolved(
    orch: &Orchestrator,
    pushes: &[crate::orchestrator::attention_push::Push],
) -> Option<String> {
    cairn_attention::delivery::render_pushes_resolved(&crate::attention_host::runtime(orch), pushes)
        .await
}

#[doc(hidden)]
pub async fn publish_queue_summary(
    db: &LocalDb,
    recipient: &str,
    owner_key: &str,
    summary: &cairn_attention::push::QueuePlacementSummary,
) -> Result<(bool, bool), String> {
    let recipient = recipient.to_string();
    let key = format!(
        "{}{}",
        cairn_attention::push::QUEUE_PLACEMENT_PREFIX,
        owner_key
    );
    let content = serde_json::to_string(summary).map_err(|e| e.to_string())?;
    let fingerprint = format!("{}:{}", summary.job_id, summary.generation);
    db.write(move |conn| {
        let recipient = recipient.clone();
        let key = key.clone();
        let content = content.clone();
        let fingerprint = fingerprint.clone();
        Box::pin(async move {
            // WHY: a slower publisher may hold a snapshot older than the generation
            // another sweep already handed off, so never supersede it backwards.
            let mut latest = conn
                .query(
                    "SELECT content_ref FROM attention_pushes WHERE recipient=?1 AND key=?2
                 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    cairn_db::turso::params![recipient.as_str(), key.as_str()],
                )
                .await?;
            if let Some(row) = latest.next().await? {
                use cairn_core_base::storage::RowExt;
                if let Ok(previous) = serde_json::from_str::<
                    cairn_attention::push::QueuePlacementSummary,
                >(&row.text(0)?)
                {
                    let incoming: cairn_attention::push::QueuePlacementSummary =
                        serde_json::from_str(&content).expect("serialized summary");
                    if previous.job_id == incoming.job_id
                        && previous.generation > incoming.generation
                    {
                        return Ok((false, false));
                    }
                }
            }
            drop(latest);
            let incoming: cairn_attention::push::QueuePlacementSummary =
                serde_json::from_str(&content).expect("serialized summary");
            if incoming.render_text().is_empty() {
                conn.execute(
                    "UPDATE attention_pushes SET retired_at=unixepoch(),
                     retirement_reason='queue_placement_settled'
                     WHERE recipient=?1 AND key=?2 AND delivered_event_id IS NULL AND retired_at IS NULL",
                    cairn_db::turso::params![recipient, key],
                ).await?;
                return Ok((false, true));
            }
            // WHY: publication can reconcile legacy prose or stale members without
            // advancing the carrier generation, so any captured receipt is invalidated.
            conn.execute(
                "UPDATE attention_pushes SET content_ref=?1,generation=generation+1
                 WHERE recipient=?2 AND key=?3 AND fingerprint=?4
                 AND delivered_event_id IS NULL AND retired_at IS NULL AND content_ref<>?1",
                cairn_db::turso::params![content.as_str(), recipient.as_str(), key.as_str(), fingerprint.as_str()],
            ).await?;
            let created = cairn_attention::push::push_fingerprinted_conn(
                conn,
                &recipient,
                &content,
                Wake::Passive,
                Boundary::Event,
                &key,
                Some(&fingerprint),
                true,
            )
            .await?
            .is_some();
            let mut rows = conn
                .query(
                    "SELECT 1 FROM attention_pushes
                 WHERE recipient=?1 AND key=?2 AND fingerprint=?3
                   AND delivered_event_id IS NOT NULL LIMIT 1",
                    cairn_db::turso::params![recipient, key, fingerprint],
                )
                .await?;
            Ok((created, rows.next().await?.is_some()))
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_core_base::storage::LocalDb;
    use cairn_db::turso::params;

    pub const CHILD_URI: &str = "cairn://p/proj/2";

    pub async fn seed_queue_summary(
        db: &LocalDb,
        recipient: &str,
        owner_key: &str,
        summary: &cairn_attention::push::QueuePlacementSummary,
    ) -> Result<(bool, bool), String> {
        super::publish_queue_summary(db, recipient, owner_key, summary).await
    }

    pub async fn migrated_db() -> LocalDb {
        cairn_core_base::storage::migrated_test_db("attention-delivery.db").await
    }

    pub async fn seed(
        db: &LocalDb,
        sub_state: &str,
        fact_kinds_json: Option<&str>,
        until_kind: Option<&str>,
    ) {
        db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','w','Project','proj','/tmp/repo',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('parent','p',1,'Parent','active','active','none',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('issue-1','p',2,'Child','active','active','none',1,1);
            INSERT INTO jobs(id, project_id, issue_id, uri_segment, status, current_session_id, created_at, updated_at)
              VALUES('watcher','p','parent','watcher','running','sess',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES('exec-1','r','issue-1','p','running',1,1);
            INSERT INTO jobs(id, project_id, issue_id, execution_id, uri_segment, status, current_session_id, created_at, updated_at)
              VALUES('child-job','p','issue-1','exec-1','builder','running','sess2',1,1);
            INSERT INTO runs(id, project_id, job_id, issue_id, created_at, updated_at)
              VALUES('run-1','p','child-job','issue-1',1,1);
            ",
        )
        .await
        .unwrap();
        let sub_state = sub_state.to_string();
        let fact_kinds_json = fact_kinds_json.map(str::to_string);
        let until_kind = until_kind.map(str::to_string);
        db.write(move |conn| {
            let sub_state = sub_state.clone();
            let fact_kinds_json = fact_kinds_json.clone();
            let until_kind = until_kind.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO wake_subscriptions
                       (id, job_id, source_kind, source_ref, fact_kinds_json, state,
                        mute_until_kind, mute_until_ref, created_by, created_at, updated_at, one_shot)
                     VALUES('sub-1','watcher','issue',?1,?2,?3,?4,NULL,'agent',1,1,0)",
                    params![CHILD_URI, fact_kinds_json.as_deref(), sub_state.as_str(), until_kind.as_deref()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    pub fn test_orchestrator(db: impl Into<std::sync::Arc<LocalDb>>) -> Orchestrator {
        use crate::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::sync::Arc;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(db.into(), search_index));
        let services = Arc::new(TestServicesBuilder::new().build());
        OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }
}
