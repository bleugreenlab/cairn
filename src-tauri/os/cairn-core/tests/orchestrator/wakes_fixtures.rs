use std::sync::Arc;

use cairn_attention::wakes::rebuild::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use cairn_domain::commit_refusal::CommitRefusal;
use futures_util::future::BoxFuture;
use tempfile::tempdir;

pub async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("wakes.db").await
}

pub async fn set_thread_status(db: &LocalDb, status: &str) {
    db.execute(
        "UPDATE threads SET status = ?1 WHERE id = 'thread'",
        params![status],
    )
    .await
    .unwrap();
}

pub fn test_orchestrator_with_services(
    db: LocalDb,
    services: cairn_core_base::services::Services,
) -> Orchestrator {
    let temp = tempdir().unwrap();
    let config_dir = temp.keep();
    let index_path = config_dir.join("search-index.db");
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
    ));
    let orch = Orchestrator::builder(
        db_state,
        Arc::new(services),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch
}

pub async fn seed_run(db: &LocalDb, job_id: &str) {
    db.execute(
        "INSERT INTO runs(id, project_id, job_id, created_at, updated_at) VALUES(?1, 'p', ?2, 1, 1)",
        params![format!("{job_id}-run"), job_id.to_string()],
    )
    .await
    .unwrap();
}

pub struct QueueableNodeFixture {
    pub job_id: &'static str,
    pub run_id: &'static str,
    pub issue_uri: &'static str,
    pub terminal_uri: &'static str,
}

pub async fn seed_queueable_node(db: &LocalDb) -> QueueableNodeFixture {
    db.execute_script(
            "
            INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','P','/tmp',1,1);
            INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
            INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e','recipe','i','p','running',1,1);
            INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, branch, status, current_session_id, created_at, updated_at) VALUES('j','e','builder','i','p','builder','builder','agent/builder','running','s',1,1);
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at) VALUES('s','j','claude','open',1,1,1);
            INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, created_at, updated_at) VALUES('r','p','i','j','s','live',1,1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at) VALUES('t','s','r','j',1,'running','initial',1,1,1);
            UPDATE jobs SET current_turn_id = 't' WHERE id = 'j';
            ",
        )
        .await
        .unwrap();

    QueueableNodeFixture {
        job_id: "j",
        run_id: "r",
        issue_uri: "cairn://p/p/1",
        terminal_uri: "cairn://p/p/1/1/builder/terminal/run-1",
    }
}

pub const TARGET: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub const CONTAINING: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
pub const OLDER: &str = "cccccccccccccccccccccccccccccccccccccccc";

pub fn shared(digit: char) -> String {
    format!("abcdef{}", digit.to_string().repeat(34))
}

pub struct Graph;

impl Containment for Graph {
    fn contains<'a>(
        &'a self,
        _project: &'a str,
        target_commit: &'a str,
        boot_commit: &'a str,
    ) -> BoxFuture<'a, Result<bool, String>> {
        let answer =
            target_commit == boot_commit || (target_commit == TARGET && boot_commit == CONTAINING);
        Box::pin(async move { Ok(answer) })
    }

    fn resolve_commit<'a>(
        &'a self,
        _project: &'a str,
        revision: &'a str,
    ) -> BoxFuture<'a, Result<String, CommitRefusal>> {
        let matching: Vec<String> = if revision == "main" {
            vec![CONTAINING.to_string()]
        } else {
            [TARGET, CONTAINING, OLDER]
                .map(str::to_string)
                .into_iter()
                .chain([shared('0'), shared('1')])
                .filter(|commit| commit.starts_with(revision))
                .collect()
        };
        let answer = match matching.as_slice() {
            [] => Err(CommitRefusal::Unresolvable(format!(
                "Could not resolve branch ref '{revision}' to a commit"
            ))),
            [one] => Ok(one.clone()),
            many => Err(CommitRefusal::Ambiguous {
                candidates: many
                    .iter()
                    .map(|id| (id.clone(), format!("subject {}", &id[..7])))
                    .collect(),
                total: many.len(),
            }),
        };
        Box::pin(async move { answer })
    }
}

pub fn boot(source_commit: Option<&str>) -> RunnerBoot {
    RunnerBoot {
        booted_at: 1_800_000_000,
        version: "0.13.9".to_string(),
        build_id: "content-v2:test".to_string(),
        source_commit: source_commit.map(str::to_string),
        build_change: None,
    }
}

pub fn commit_clause() -> RebuildClause {
    RebuildClause::new(RebuildTarget::from_stored(TARGET).unwrap(), "p")
}

pub fn queueable_orchestrator(db: LocalDb) -> Orchestrator {
    test_orchestrator_with_services(
        db,
        TestServicesBuilder::new()
            .with_process(RecordingProcessSpawner::new())
            .build(),
    )
}

pub async fn notice_fixture(temp: &std::path::Path) -> (Orchestrator, Arc<LocalDb>) {
    let (orch, db) = cairn_core::routes::fixture::orchestrator(temp, &[]).await;
    db.execute_batch(
            "INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('n0','p','n0','active',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,uri_segment,created_at,updated_at) VALUES('n0-job','n0','p','running','thread',1,1);
             INSERT INTO runs(id,job_id,status,created_at,updated_at) VALUES('n0-run','n0-job','running',1,1);",
        )
        .await
        .unwrap();
    (orch, db)
}

pub fn project_clause() -> RebuildClause {
    RebuildClause::new(RebuildTarget::from_stored(TARGET).unwrap(), "cairn")
}

pub async fn subscribe_n0(orch: &Orchestrator, boot: Option<&RunnerBoot>) -> String {
    let outcome = subscribe_rebuild_once(
        &cairn_core::attention_host::measurements(orch),
        "n0-job",
        &project_clause(),
        "agent",
        boot,
        &Graph,
    )
    .await
    .unwrap();
    if boot.is_none() {
        assert_eq!(outcome, RebuildSubscribeOutcome::NoBootRecorded);
    }
    let db = orch.db.local.clone();
    db.query_opt_text(
            "SELECT fact_key FROM delivery_receipts WHERE fact_key LIKE 'rebuild-wake:%'
             UNION ALL SELECT ?1 || id FROM wake_subscriptions WHERE job_id = 'n0-job' AND one_shot = 1",
            params![REBUILD_WAKE_KEY_PREFIX],
        )
        .await
        .unwrap()
        .and_then(|key| key.strip_prefix(REBUILD_WAKE_KEY_PREFIX).map(str::to_owned))
        .expect("the subscription or its firing")
}
