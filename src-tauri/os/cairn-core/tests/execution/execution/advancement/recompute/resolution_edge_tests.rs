use super::artifact_present_tests::long_running_snapshot_json;
use cairn_core::execution::advancement::recompute_execution_jobs;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, SearchIndex};
use cairn_db::turso::params;
use std::path::Path;
use std::sync::Arc;

const CHILD_URI: &str = "cairn://p/res/2";

async fn test_db(dir: &Path) -> Arc<LocalDb> {
    let db = LocalDb::open_migrated_for_test(dir.join("resolution-edge.db"))
        .await
        .unwrap();
    Arc::new(db)
}

async fn seed(db: &LocalDb) {
    let snapshot = long_running_snapshot_json();
    db.write(move |conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','res','/tmp/res',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES ('parent','p',1,'Parent','active','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, progress, attention, parent_issue_id, created_at, updated_at) VALUES ('child','p',2,'Child','active','active','none','parent',1,1)", ()).await?;
                conn.execute("INSERT INTO jobs (id, project_id, issue_id, uri_segment, node_name, status, created_at, updated_at) VALUES ('coordinator','p','parent','coordinator','coordinator','running',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-child','recipe','child','p','running',1,1,?1)", (snapshot.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-child','e-child','coordinator','child','p','running','coordinator','coordinator',1,1)", ()).await?;
                conn.execute("INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at) VALUES ('s-child','j-child','codex','open',1,1,1)", ()).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at) VALUES ('t-child','s-child','j-child',1,'complete','initial',1,2,2)", ()).await?;
                conn.execute("INSERT INTO wake_subscriptions (id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at, one_shot) VALUES ('sub','coordinator','issue',?1,'active','agent',1,1,0)", (CHILD_URI,)).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
}

type Boot = (
    Orchestrator,
    tokio::sync::mpsc::UnboundedReceiver<cairn_core::internal::effects::types::WorkflowEffect>,
);

fn boot(db: Arc<LocalDb>, dir: &Path, name: &str) -> Boot {
    let search = Arc::new(SearchIndex::open_or_create(dir.join(format!("search-{name}"))).unwrap());
    let db_state = Arc::new(DbState::new(db, search));
    let services = Arc::new(TestServicesBuilder::new().build());
    let (effect_tx, effect_rx) = tokio::sync::mpsc::unbounded_channel();
    let orch = OrchestratorBuilder::new(
        db_state,
        services,
        dir.join(format!("config-{name}")),
        cairn_core::internal::surface_testing::surface_ports(),
    )
    .effect_tx(Some(effect_tx))
    .build();
    (orch, effect_rx)
}

async fn resolved_push_count(db: &LocalDb) -> i64 {
    db.query_one(
        "SELECT COUNT(*) FROM attention_pushes WHERE key = ?1",
        params![format!("resolved:{CHILD_URI}")],
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

async fn text_of(db: &LocalDb, sql: &str) -> String {
    db.query_one(sql, (), |row| row.text(0)).await.unwrap()
}

async fn restore_stale_job(db: &LocalDb) {
    db.execute(
        "UPDATE jobs SET status = 'running' WHERE id = 'j-child'",
        (),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_sweep_over_an_already_resolved_child_announces_nothing() {
    let temp = tempfile::tempdir().unwrap();
    let db = test_db(temp.path()).await;
    seed(&db).await;
    db.execute(
            "UPDATE issues SET merged_at = 100, status = 'merged', progress = 'merged' WHERE id = 'child'",
            (),
        )
        .await
        .unwrap();

    let (orch, _effects) = boot(db.clone(), temp.path(), "only");
    recompute_execution_jobs(&orch, "e-child").unwrap();

    assert_eq!(
        text_of(&db, "SELECT status FROM jobs WHERE id = 'j-child'").await,
        "complete",
        "the sweep must really settle the stale job, or it proves nothing"
    );
    assert_eq!(
        resolved_push_count(&db).await,
        0,
        "an issue that was already resolved must not be announced again"
    );
}

#[tokio::test]
async fn a_second_boot_does_not_replay_a_resolution_the_first_delivered() {
    let temp = tempfile::tempdir().unwrap();
    let db = test_db(temp.path()).await;
    seed(&db).await;
    db.execute("UPDATE issues SET merged_at = 100 WHERE id = 'child'", ())
        .await
        .unwrap();

    {
        let (first, _effects) = boot(db.clone(), temp.path(), "boot-1");
        recompute_execution_jobs(&first, "e-child").unwrap();
    }
    assert_eq!(
        resolved_push_count(&db).await,
        1,
        "the boot that resolves the child announces it"
    );

    db.execute(
            "UPDATE attention_pushes SET delivered_event_id = 'delivered' WHERE delivered_event_id IS NULL",
            (),
        )
        .await
        .unwrap();
    restore_stale_job(&db).await;
    // WHY: Second-resolution fingerprints would deduplicate a replay from two boots in the same second.
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;

    {
        let (second, _effects) = boot(db.clone(), temp.path(), "boot-2");
        recompute_execution_jobs(&second, "e-child").unwrap();
    }

    assert_eq!(
        text_of(&db, "SELECT status FROM jobs WHERE id = 'j-child'").await,
        "complete",
        "the second boot must really settle the stale job again"
    );
    assert_eq!(
        resolved_push_count(&db).await,
        1,
        "a rebuild must not re-announce a resolution the coordinator already had"
    );
}
