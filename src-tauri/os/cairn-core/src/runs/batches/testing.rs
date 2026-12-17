//! A live native-loop run whose turn can park an execution batch.

use crate::backends::openrouter::OPENROUTER_BACKEND_KEY;
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Arc;

/// One live run of the Cairn-native loop in a turn that can park, and a
/// workspace response `slow` declaring 300 s.
pub async fn env() -> Orchestrator {
    env_capturing().await.0
}

/// [`env`], and everything it emits to the frontend.
pub async fn env_capturing() -> (
    Orchestrator,
    Arc<cairn_core_base::services::testing::CapturingEmitter>,
) {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("test.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let emitted = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitted.clone())
                .build(),
        ),
        root.join("config"),
        crate::surface_testing::surface_ports(),
    )
    .build();
    // Outside core's own unit tests the fleet starts closed until its
    // settings are published, as a booting server publishes them.
    orch.fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    seed_parkable_run(&orch).await;
    let responses = orch.config_dir.join("responses");
    std::fs::create_dir_all(&responses).unwrap();
    std::fs::write(
        responses.join("slow.md"),
        "---\nname: Slow\ndescription: a reasoning call\nmodels: [openrouter/test-model]\ntimeout: 300s\n---\nLabel this.",
    )
    .unwrap();
    (orch, emitted)
}

/// The live native-loop run `run-1` in a turn that can park, seeded into any test
/// orchestrator's database (its project `p` and workspace kept if present)
/// with its process registered, so a host batch for it can suspend.
pub async fn seed_parkable_run(orch: &Orchestrator) {
    let local = &orch.db.local;
    let project = format!(
        "INSERT OR IGNORE INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','{}',1,1)",
        tempfile::tempdir().unwrap().keep().join("repo").display()
    );
    for sql in [
        "INSERT OR IGNORE INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1)",
        project.as_str(),
        "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i','p',1,'T','active',1,1)",
        "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e','recipe','i','p','running',1,1)",
        "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-1','e','i','p','Builder','running',1,1,'builder')",
        "INSERT INTO sessions (id,job_id,status,backend_id,backend,created_at,updated_at) VALUES ('session-1','job-1','open','handle-1','openrouter',1,1)",
        "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-1','i','p','job-1','live','session-1',1,1)",
        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('pred-turn','session-1','run-1','job-1',1,'running','initial',1,1)",
        "UPDATE jobs SET current_session_id='session-1', current_turn_id='pred-turn' WHERE id='job-1'",
    ] {
        local.execute(sql, ()).await.unwrap();
    }
    register_live_run(orch, OPENROUTER_BACKEND_KEY);
}

/// Make the fixture's live run a Codex run: every call it makes is nested
/// in a `functions.exec` cell, so none can park, whether or not it carries
/// Codex's `callId`. Its session row says Codex too, as a live Codex
/// run's does.
pub async fn carried_by_codex(orch: &Orchestrator) {
    orch.db
        .local
        .execute(
            "UPDATE sessions SET backend='codex' WHERE id='session-1'",
            (),
        )
        .await
        .unwrap();
    register_live_run(orch, "codex");
}

/// Register `run-1`'s live process, in its turn `pred-turn`, as `backend`.
fn register_live_run(orch: &Orchestrator, backend: &str) {
    let mut handle = crate::agent_process::process::RunHandle::new(
        Arc::new(std::sync::Mutex::new(None)),
        Arc::new(std::sync::Mutex::new(None)),
        Some("session-1".to_string()),
        Some("job-1".to_string()),
    );
    handle.backend = Some(backend.to_string());
    handle.begin_turn("pred-turn");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);
}

/// Publish a batch's in-memory progress as its follower would; an empty list
/// forgets it.
pub fn publish_progress_for_test(request_id: &str, items: Vec<super::progress::ItemProgress>) {
    super::progress::publish(request_id, items);
}
