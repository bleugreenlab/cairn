#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::handle_session_crash;
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;
pub async fn test_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    LocalDb::open_migrated_for_test(temp.keep().join("reseed-fallback.db"))
        .await
        .unwrap()
}
pub fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let services = Arc::new(TestServicesBuilder::new().build());
    OrchestratorBuilder::new(
        db_state,
        services,
        config_dir,
        crate::surface_testing::surface_ports(),
    )
    .build()
}
/// Seed the shape `finalize_run` observes at a crashed resume: a job on an open
/// session with a settled transcript to rebuild from, and a crashed run carrying
/// that session, its start mode, and whatever exit reason the backend recorded.
pub async fn seed_crashed_run(
    db: &LocalDb,
    run_id: &str,
    session_id: &str,
    start_mode: &str,
    exit_reason: Option<&str>,
) {
    let exit_reason = exit_reason.map_or("NULL".to_string(), |reason| format!("'{reason}'"));
    db.execute_script(format!(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-reseed','W',1,1);
         INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p-reseed','w-reseed','Project','prj','/tmp/prj',1,1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('i-reseed','p-reseed',3104,'Reseed','active',1,1);
         INSERT INTO jobs (id, issue_id, project_id, status, node_name, uri_segment,
                           current_session_id, model, created_at, updated_at)
           VALUES ('job-reseed','i-reseed','p-reseed','running','builder','builder',
                   '{session_id}','opus',1,1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES ('{session_id}','job-reseed','claude','native-{session_id}','open',1,1,1);
         INSERT INTO runs (id, job_id, session_id, status, started_at, start_mode, exit_reason,
                           created_at, updated_at)
           VALUES ('{run_id}','job-reseed','{session_id}','crashed',2,'{start_mode}',{exit_reason},1,3);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, ended_at, updated_at)
           VALUES ('turn-{run_id}','{session_id}','{run_id}','job-reseed',1,'interrupted','initial',1,3,3);
         INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type,
                             data, parent_tool_use_id, created_at)
           VALUES ('e-{run_id}-1','{run_id}','{session_id}','turn-{run_id}',1,2,'user',
                   '{{\"content\":\"start the work\"}}',NULL,2),
                  ('e-{run_id}-2','{run_id}','{session_id}','turn-{run_id}',2,3,'assistant',
                   '{{\"content\":\"working on it\"}}',NULL,3);"
    ))
    .await
    .unwrap();
}
/// The shape a crashed fork leaves: the job's merged Claude session, whose
/// conversation carries `marker`, replaced by an open successor whose fork
/// launch crashed before the CLI confirmed a conversation (`backend_id` still
/// NULL) because the source could not be resolved.
pub async fn seed_crashed_fork(db: &LocalDb, marker: &str) {
    db.execute_script(format!(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-reseed','W',1,1);
         INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p-reseed','w-reseed','Project','prj','/tmp/prj',1,1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('i-reseed','p-reseed',3104,'Reseed','active',1,1);
         INSERT INTO jobs (id, issue_id, project_id, status, node_name, uri_segment,
                           current_session_id, model, created_at, updated_at)
           VALUES ('job-reseed','i-reseed','p-reseed','running','builder','builder',
                   'sess-fork','opus',1,1);
         INSERT INTO sessions (id, job_id, backend, backend_id, status, terminal_reason,
                               sequence, created_at, updated_at, closed_at)
           VALUES ('sess-parent','job-reseed','claude','native-parent','closed','issue_merged',
                   1,1,2,2);
         INSERT INTO sessions (id, job_id, backend, status, parent_session_id, sequence,
                               created_at, updated_at)
           VALUES ('sess-fork','job-reseed','claude','open','sess-parent',2,2,2);
         UPDATE sessions SET replaced_by_id = 'sess-fork' WHERE id = 'sess-parent';
         INSERT INTO runs (id, job_id, session_id, status, start_mode, created_at, updated_at)
           VALUES ('run-parent','job-reseed','sess-parent','exited','fresh',1,2);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, ended_at, updated_at)
           VALUES ('turn-parent','sess-parent','run-parent','job-reseed',1,'complete','initial',1,2,2);
         INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, event_type,
                             data, parent_tool_use_id, created_at)
           VALUES ('e-parent-1','run-parent','sess-parent','turn-parent',1,1,'user',
                   '{{\"content\":\"{marker}: start the work\"}}',NULL,1),
                  ('e-parent-2','run-parent','sess-parent','turn-parent',2,2,'assistant',
                   '{{\"content\":\"working on {marker}\"}}',NULL,2);
         INSERT INTO runs (id, job_id, session_id, status, started_at, start_mode, exit_reason,
                           created_at, updated_at)
           VALUES ('run-fork','job-reseed','sess-fork','crashed',3,'fork','session_unresolvable',3,4);
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            created_at, ended_at, updated_at)
           VALUES ('turn-fork','sess-fork','run-fork','job-reseed',1,'interrupted','initial',3,4,4);"
    ))
    .await
    .unwrap();
}
/// The content of every seed stored on this job.
pub async fn seed_contents(orch: &Orchestrator) -> Vec<String> {
    use cairn_core_base::storage::RowExt;
    orch.db
        .local
        .query_all(
            "SELECT e.data FROM events e JOIN runs r ON r.id = e.run_id
             WHERE r.job_id = 'job-reseed' AND e.event_type = 'user:seed'
             ORDER BY e.created_at, e.sequence",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}
/// Every session boundary on this job that tells the user its conversation was
/// rebuilt because the native session could not be resumed.
pub async fn reseed_notices(orch: &Orchestrator) -> Vec<serde_json::Value> {
    orch.db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT e.data FROM events e JOIN runs r ON r.id = e.run_id
                         WHERE r.job_id = 'job-reseed'
                           AND e.event_type = 'system:session_boundary'
                         ORDER BY e.created_at, e.sequence",
                        (),
                    )
                    .await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    use cairn_core_base::storage::RowExt;
                    let data: serde_json::Value = serde_json::from_str(&row.text(0)?).unwrap();
                    if data["raw"]["reason"] == "session_unresolvable" {
                        found.push(data["raw"].clone());
                    }
                }
                Ok(found)
            })
        })
        .await
        .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ordinary_crashed_resume_is_only_logged() {
    let db = test_db().await;
    seed_crashed_run(&db, "run-ordinary", "sess-ordinary", "resume", None).await;
    let orch = test_orchestrator(db);

    assert!(
        handle_session_crash(&orch, "run-ordinary").is_none(),
        "a resume that crashed for some other reason has no automatic recovery"
    );
    assert!(reseed_notices(&orch).await.is_empty());
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fresh_run_never_plans_a_reseed() {
    let db = test_db().await;
    seed_crashed_run(
        &db,
        "run-fresh",
        "sess-fresh",
        "fresh",
        Some("session_unresolvable"),
    )
    .await;
    let orch = test_orchestrator(db);

    assert!(
        handle_session_crash(&orch, "run-fresh").is_none(),
        "a fresh run passes no --resume flag, so it can never be the one to recover"
    );
    assert!(reseed_notices(&orch).await.is_empty());
}
