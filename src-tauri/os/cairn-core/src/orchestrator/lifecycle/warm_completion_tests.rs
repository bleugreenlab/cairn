#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use crate::agent_process::process::RunHandle;
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, SearchIndex};
use serde_json::Value;
use std::sync::{Arc, Mutex};
type DbChangeHook = Box<dyn FnMut() -> bool + Send>;
#[derive(Clone, Default)]
pub struct SharedCaptureEmitter {
    #[doc(hidden)]
    pub events: Arc<Mutex<Vec<(String, Value)>>>,
    pub on_db_change: Arc<Mutex<Option<DbChangeHook>>>,
}
impl SharedCaptureEmitter {
    pub fn events_named(&self, name: &str) -> Vec<Value> {
        self.events
            .lock()
            .unwrap()
            .iter()
            .filter(|(event, _)| event == name)
            .map(|(_, payload)| payload.clone())
            .collect()
    }
}
impl EventEmitter for SharedCaptureEmitter {
    fn emit(&self, event: &str, payload: Value) -> Result<(), String> {
        if event == "db-change" {
            let callback = self.on_db_change.lock().unwrap().take();
            if let Some(mut callback) = callback {
                if !callback() {
                    *self.on_db_change.lock().unwrap() = Some(callback);
                }
            }
        }
        self.events
            .lock()
            .unwrap()
            .push((event.to_string(), payload));
        Ok(())
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.emit(event, Value::Null)
    }
}
pub async fn test_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.keep().join("warm-completion.db"))
        .await
        .unwrap();
    db
}
pub fn test_orchestrator(db: LocalDb) -> Orchestrator {
    test_orchestrator_with_emitter(db, None).0
}
pub fn test_orchestrator_with_emitter(
    db: LocalDb,
    emitter: Option<SharedCaptureEmitter>,
) -> (Orchestrator, SharedCaptureEmitter) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.keep();
    let config_dir = root.join("config");
    std::fs::create_dir_all(config_dir.join("agents")).unwrap();
    std::fs::create_dir_all(config_dir.join("recipes")).unwrap();
    let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
    let emitter = emitter.unwrap_or_default();
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_emitter(emitter.clone())
            .build(),
    );
    (
        OrchestratorBuilder::new(
            db_state,
            services,
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .provider_test_keys()
        .build(),
        emitter,
    )
}
#[doc(hidden)]
pub fn register_warm_process(orch: &Orchestrator, run_id: &str, job_id: Option<&str>) {
    let mut processes = orch.process_state.processes.lock().unwrap();
    let child = Arc::new(Mutex::new(None));
    let stdin = Arc::new(Mutex::new(Some(
        cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
    )));
    let handle = RunHandle::new(
        child,
        stdin,
        Some(format!("sess-{run_id}")),
        job_id.map(str::to_string),
    );
    processes.register(run_id.to_string(), handle);
}
pub async fn turn_state(orch: &Orchestrator, id: &str) -> String {
    let id = id.to_string();
    orch.db
        .local
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT state FROM turns WHERE id = ?1", (id.as_str(),))
                    .await?;
                rows.next().await?.unwrap().text(0)
            })
        })
        .await
        .unwrap()
}
pub async fn seed_top_level_run(
    db: &LocalDb,
    run_id: &str,
    job_id: &str,
    turn_id: &str,
    attention: &str,
) {
    let run_id = run_id.to_string();
    let job_id = job_id.to_string();
    let turn_id = turn_id.to_string();
    let attention = attention.to_string();
    db.write(move |conn| {
            let run_id = run_id.clone();
            let job_id = job_id.clone();
            let turn_id = turn_id.clone();
            let attention = attention.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-attn','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-attn','w-attn','Project','prj','/tmp/prj',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-attn','p-attn',42,'Toast issue','active',?1,1,1)", (attention.as_str(),)).await?;
                conn.execute("INSERT INTO jobs (id, issue_id, project_id, status, node_name, uri_segment, created_at, updated_at) VALUES (?1,'i-attn','p-attn','running','builder','builder',1,1)", (job_id.as_str(),)).await?;
                conn.execute("INSERT INTO runs (id, job_id, status, created_at, updated_at) VALUES (?1,?2,'live',1,1)", (run_id.as_str(), job_id.as_str())).await?;
                conn.execute("INSERT INTO turns (id, session_id, job_id, run_id, sequence, state, start_reason, created_at, updated_at) VALUES (?1,'sess-attn',?2,?3,1,'running','initial',1,1)", (turn_id.as_str(), job_id.as_str(), run_id.as_str())).await?;
                conn.execute("UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2", (turn_id.as_str(), job_id.as_str())).await?;
                Ok::<_, DbError>(())
            })
        }).await.unwrap();
}
