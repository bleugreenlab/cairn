#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use crate::agent_process::orphan::RecordingProcessTable;
use crate::agent_process::process::RunHandle;
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};
use cairn_db::turso::params;
use cairn_fleet::handle::DrainProjectionFleetExt as _;
use std::sync::{Arc, Mutex};

// WHY: Seeded rows must predate boot so the wall-clock rows written by a launch
// can be identified independently.
pub const BOOT_AT: i64 = 1_000_000;

pub fn test_orchestrator(db: LocalDb, recovery_pending: bool) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let builder = Orchestrator::builder(
        state,
        Arc::new(TestServicesBuilder::new().build()),
        root,
        crate::surface_testing::surface_ports(),
    )
    .provider_test_keys();
    let orch = if recovery_pending {
        builder.startup_recovery_pending().build()
    } else {
        builder.build()
    };
    // WHY: Outside the core unit tests, the fleet stays closed until settings publication.
    orch.fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    orch
}

pub struct RecordingBackend {
    prompts: Arc<Mutex<Vec<String>>>,
    starts: Arc<Mutex<Vec<crate::backends::SessionStart>>>,
    refuse: Arc<std::sync::atomic::AtomicUsize>,
    swallow: Arc<std::sync::atomic::AtomicUsize>,
}

impl crate::backends::AgentBackend for RecordingBackend {
    fn name(&self) -> &str {
        "Claude"
    }
    fn is_available(&self) -> Result<(), String> {
        Ok(())
    }
    fn discover_models(
        &self,
    ) -> Result<Vec<cairn_models::types::catalog::DiscoveredModel>, String> {
        Ok(Vec::new())
    }
    fn serves(
        &self,
        _: &Orchestrator,
        _: Option<&str>,
    ) -> Vec<cairn_models::types::catalog::ServedVerb> {
        Vec::new()
    }
    fn supports_resume(&self) -> bool {
        true
    }
    fn supports_warm_processes(&self) -> bool {
        true
    }
    fn start_session(
        &self,
        config: crate::backends::SessionConfig,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        use std::sync::atomic::Ordering;
        if self
            .refuse
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err("the provider refused the start".into());
        }
        let swallowed = self
            .swallow
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if !swallowed {
            self.prompts.lock().unwrap().push(config.prompt.clone());
            self.starts
                .lock()
                .unwrap()
                .push(config.session_start.clone());
        }
        let session_id = config.session_start.session_id().to_string();
        orch.process_state
            .register_process(
                config.run_id.clone(),
                RunHandle::test_handle(Some(&session_id), None),
            )
            .map_err(|error| error.to_string())?;
        crate::backends::transition_recording_run_to_live(orch, &config.run_id)?;
        Ok(())
    }
}

pub async fn host(
    name: &str,
) -> (
    Orchestrator,
    Arc<LocalDb>,
    Arc<Mutex<Vec<String>>>,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    host_with(name, false).await
}

pub async fn host_with(
    name: &str,
    recovery_pending: bool,
) -> (
    Orchestrator,
    Arc<LocalDb>,
    Arc<Mutex<Vec<String>>>,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    let (orch, db, prompts, _starts, backend) = host_recording(name, recovery_pending).await;
    (orch, db, prompts, backend)
}

pub async fn host_recording(
    name: &str,
    recovery_pending: bool,
) -> (
    Orchestrator,
    Arc<LocalDb>,
    Arc<Mutex<Vec<String>>>,
    Arc<Mutex<Vec<crate::backends::SessionStart>>>,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    let orch = test_orchestrator(migrated_test_db(name).await, recovery_pending);
    let db = orch.db.local.clone();
    db.execute_script(format!(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','{}',1,1);",
        tempfile::tempdir().unwrap().keep().join("repo").display()
    ))
    .await
    .unwrap();
    let (prompts, starts, backend) = install_recording_backend(&orch);
    (orch, db, prompts, starts, backend)
}

pub type Recorded<T> = Arc<Mutex<Vec<T>>>;

pub fn install_recording_backend(
    orch: &Orchestrator,
) -> (
    Recorded<String>,
    Recorded<crate::backends::SessionStart>,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let starts = Arc::new(Mutex::new(Vec::new()));
    let recorded = prompts.clone();
    let recorded_starts = starts.clone();
    let backend =
        crate::orchestrator::session::install_orchestrator_test_session_backend(orch, move || {
            Box::new(RecordingBackend {
                prompts: recorded.clone(),
                starts: recorded_starts.clone(),
                refuse: Arc::default(),
                swallow: Arc::default(),
            })
        });
    (prompts, starts, backend)
}

pub async fn seed_node_job(db: &LocalDb, job: &str, number: i64, issue_status: &str) {
    seed_node_job_with_edges(db, job, number, issue_status, serde_json::json!([])).await;
}

pub async fn seed_delivery_node_job(db: &LocalDb, job: &str, number: i64) {
    let publish = crate::models::RecipeEdge {
        id: "builder-pr".into(),
        edge_type: crate::models::RecipeEdgeType::Control,
        source_node_id: "builder".into(),
        source_handle: crate::models::PUBLISH_HANDLE.into(),
        target_node_id: "pr".into(),
        target_handle: "control-in".into(),
    };
    seed_node_job_with_edges(db, job, number, "active", serde_json::json!([publish])).await;
    db.execute(
        "UPDATE jobs SET delivery_lifecycle = 1 WHERE id = ?1",
        params![job],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
         VALUES('mr-' || ?1,?1,'p','i-' || ?1,'PR','cairn/' || ?1,'main','open',1,1)",
        params![job],
    )
    .await
    .unwrap();
}

pub async fn seed_idle_delivery_builder(db: &LocalDb, job: &str, number: i64) {
    seed_delivery_node_job(db, job, number).await;
    seed_turn(
        db,
        &format!("turn-{job}"),
        job,
        Some(&format!("r-{job}")),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    db.execute(
        "UPDATE jobs SET status = 'idle' WHERE id = ?1",
        params![job],
    )
    .await
    .unwrap();
}

async fn seed_node_job_with_edges(
    db: &LocalDb,
    job: &str,
    number: i64,
    issue_status: &str,
    edges: serde_json::Value,
) {
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "recipe", "name": "Recipe", "description": null,
            "trigger": "manual",
            "nodes": [
                {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
            ],
            "edges": edges
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": format!("i-{job}"), "projectId": "p", "triggerType": "manual"},
        "delegatedPackets": [], "createdAt": 1
    })
    .to_string();
    db.execute(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
         VALUES('i-' || ?1,'p',?2,'I',?3,1,1)",
        params![job, number, issue_status],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
         VALUES ('exec-' || ?1, 'recipe', 'i-' || ?1, 'p', 'running', 1, 1, ?2, 'manual')",
        params![job, snapshot],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
         VALUES(?1,'exec-' || ?1,'builder','i-' || ?1,'p','running','Builder','builder','s-' || ?1,'opus',1,1)",
        params![job],
    )
    .await
    .unwrap();
    seed_session_and_run(db, job).await;
}

pub async fn seed_thread_session(db: &LocalDb, job: &str, thread: &str, thread_status: &str) {
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "host-thread", "name": "Session Host", "description": null,
            "trigger": "manual", "nodes": [], "edges": []
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": null, "projectId": "p", "triggerType": "manual"},
        "delegatedPackets": [], "createdAt": 1
    })
    .to_string();
    db.execute(
        "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
         VALUES (?1, 'p', ?1, ?2, 'none', 1, 1)",
        params![thread, thread_status],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot, triggered_by)
         VALUES ('exec-' || ?1, 'host-thread', 'p', 'running', 1, ?2, 'manual')",
        params![job, snapshot],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO jobs(id,execution_id,thread_id,project_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
         VALUES(?1,'exec-' || ?1,?2,'p','running','Thread','thread','s-' || ?1,'opus',1,1)",
        params![job, thread],
    )
    .await
    .unwrap();
    seed_session_and_run(db, job).await;
}

pub async fn seed_session_and_run(db: &LocalDb, job: &str) {
    db.execute(
        "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
         VALUES('s-' || ?1,?1,'claude','handle-' || ?1,'open',1,1,1)",
        params![job],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO runs(id,project_id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
         VALUES('r-' || ?1,'p',?1,'s-' || ?1,'live',2,'fresh',1,2)",
        params![job],
    )
    .await
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
pub async fn seed_turn(
    db: &LocalDb,
    id: &str,
    job: &str,
    run: Option<&str>,
    seq: i64,
    state: &str,
    start_reason: &str,
    end_reason: Option<&str>,
) {
    db.execute(
        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,created_at,started_at,ended_at,updated_at)
         VALUES(?1,'s-' || ?2,?3,?2,?4,?5,?6,?7,?4,
                CASE WHEN ?5 = 'pending' THEN NULL ELSE ?4 END,
                CASE WHEN ?5 IN ('pending','running') THEN NULL ELSE ?4 END,
                ?4)",
        params![id, job, run, seq, state, start_reason, end_reason],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2",
        params![id, job],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('e-' || ?1,COALESCE(?2,'r-' || ?3),'s-' || ?3,?1,?4,?4,'user','{\"content\":\"build the feature\"}',NULL,?4)",
        params![id, run, job, seq],
    )
    .await
    .unwrap();
}

pub async fn reconcile(orch: &Orchestrator) {
    let boot = orch.clone();
    tokio::task::spawn_blocking(move || {
        super::reconcile_stale_runs(
            &boot,
            boot.services.emitter.as_ref(),
            BOOT_AT,
            &RecordingProcessTable::default(),
        )
    })
    .await
    .unwrap();
}

pub async fn resume(orch: &Orchestrator) -> super::RestartResumeSummary {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || super::resume_jobs_interrupted_by_restart(&orch, BOOT_AT))
        .await
        .unwrap()
}

pub async fn text(db: &LocalDb, sql: &str, id: &str) -> Option<String> {
    db.query_opt_text(sql, (id.to_string(),)).await.unwrap()
}

pub async fn status(db: &LocalDb, job: &str) -> String {
    text(db, "SELECT status FROM jobs WHERE id = ?1", job)
        .await
        .expect("job exists")
}

pub async fn settlement(db: &LocalDb, turn: &str) -> String {
    text(
        db,
        "SELECT state || '/' || COALESCE(end_reason, '-') FROM turns WHERE id = ?1",
        turn,
    )
    .await
    .expect("turn exists")
}

pub async fn launched_turns(db: &LocalDb, job: &str) -> Vec<(String, String)> {
    let job = job.to_string();
    db.read(move |conn| {
        let job = job.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, start_reason FROM turns WHERE job_id = ?1 AND created_at >= ?2",
                    params![job.as_str(), BOOT_AT],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push((row.get::<String>(0)?, row.get::<String>(1)?));
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

pub async fn launch_prompts(db: &LocalDb, recorded: &Mutex<Vec<String>>, job: &str) -> String {
    let mut prompts = recorded.lock().unwrap().clone();
    let job = job.to_string();
    let prepared = db
        .read(move |conn| {
            let job = job.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT prompt FROM prepared_ordinary_launches WHERE job_id = ?1",
                        params![job.as_str()],
                    )
                    .await?;
                let mut out = Vec::new();
                while let Some(row) = rows.next().await? {
                    out.push(row.get::<String>(0)?);
                }
                Ok(out)
            })
        })
        .await
        .unwrap();
    prompts.extend(prepared);
    prompts.join("\n---\n")
}

pub async fn await_prompts(prompts: &Mutex<Vec<String>>, count: usize) {
    for _ in 0..500 {
        if prompts.lock().unwrap().len() >= count {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!(
        "the provider received {} prompt(s), expected {count}",
        prompts.lock().unwrap().len()
    );
}

pub fn reboot(
    predecessor: &Orchestrator,
    prompts: Arc<Mutex<Vec<String>>>,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    reboot_with(predecessor, prompts, Arc::default(), 0, 0, false)
}

pub fn reboot_recording(
    predecessor: &Orchestrator,
    prompts: Arc<Mutex<Vec<String>>>,
    refused_starts: usize,
    swallowed_starts: usize,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    Arc<Mutex<Vec<crate::backends::SessionStart>>>,
) {
    let starts = Arc::new(Mutex::new(Vec::new()));
    let (orch, backend) = reboot_with(
        predecessor,
        prompts,
        starts.clone(),
        refused_starts,
        swallowed_starts,
        false,
    );
    (orch, backend, starts)
}

pub fn reboot_in_recovery(
    predecessor: &Orchestrator,
    prompts: Arc<Mutex<Vec<String>>>,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    reboot_with(predecessor, prompts, Arc::default(), 0, 0, true)
}

pub fn reboot_in_recovery_recording(
    predecessor: &Orchestrator,
    prompts: Arc<Mutex<Vec<String>>>,
    swallowed_starts: usize,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    Arc<Mutex<Vec<crate::backends::SessionStart>>>,
) {
    let starts = Arc::new(Mutex::new(Vec::new()));
    let (orch, backend) = reboot_with(
        predecessor,
        prompts,
        starts.clone(),
        0,
        swallowed_starts,
        true,
    );
    (orch, backend, starts)
}

fn reboot_with(
    predecessor: &Orchestrator,
    prompts: Arc<Mutex<Vec<String>>>,
    starts: Arc<Mutex<Vec<crate::backends::SessionStart>>>,
    refused_starts: usize,
    swallowed_starts: usize,
    recovery_pending: bool,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    let mut builder = Orchestrator::builder(
        predecessor.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    );
    if let Some(secrets) = predecessor.provider_secret_backend() {
        builder = builder.provider_secrets(secrets);
    }
    let orch = if recovery_pending {
        builder.startup_recovery_pending().build()
    } else {
        builder.build()
    };
    if let Some(accounts) = predecessor.provider_metadata().unwrap() {
        orch.edit_provider_metadata(|metadata| {
            *metadata = accounts;
            Ok(((), true))
        })
        .unwrap();
    }
    let refuse = Arc::new(std::sync::atomic::AtomicUsize::new(refused_starts));
    let swallow = Arc::new(std::sync::atomic::AtomicUsize::new(swallowed_starts));
    let backend =
        crate::orchestrator::session::install_orchestrator_test_session_backend(&orch, move || {
            Box::new(RecordingBackend {
                prompts: prompts.clone(),
                starts: starts.clone(),
                refuse: refuse.clone(),
                swallow: swallow.clone(),
            })
        });
    (orch, backend)
}

pub async fn tick(orch: &Orchestrator, now: i64) -> super::RestartResumeSummary {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || super::resume_owed_restart_turns(&orch, now))
        .await
        .unwrap()
}

pub async fn seed_delegated_task_cut(db: &LocalDb, spawner: &str, number: i64, task: &str) {
    seed_node_job(db, spawner, number, "active").await;
    let packets = serde_json::json!([{
        "id": format!("pkt-{task}"),
        "parentJobId": spawner,
        "parentTurnId": null,
        "origin": "task_tool",
        "title": "Explore",
        "problemStatement": "x",
        "agentConfigId": "Explore",
        "ownership": { "cwd": "/tmp" },
        "outputContract": { "schemaType": "return" },
        "status": "running",
        "resultArtifactJobId": task,
        "background": false,
        "createdAt": 0
    }]);
    let node = serde_json::json!({
        "id": format!("delegated-{task}-agent"), "nodeType": "agent", "name": "Explore",
        "position": {"x": 2.0, "y": 0.0}
    });
    db.execute(
        "UPDATE executions
            SET snapshot = json_insert(json_set(snapshot, '$.delegatedPackets', json(?1)),
                                       '$.recipe.nodes[#]', json(?3))
          WHERE id = 'exec-' || ?2",
        params![packets.to_string(), spawner, node.to_string()],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,status,
                          node_name,uri_segment,current_session_id,model,created_at,updated_at,
                          started_at)
         VALUES(?1,'exec-' || ?2,'delegated-' || ?1 || '-agent',?2,'i-' || ?2,'p','running',
                'Explore',?1,'s-' || ?1,'opus',2,2,2)",
        params![task, spawner],
    )
    .await
    .unwrap();
    seed_session_and_run(db, task).await;
    seed_turn(
        db,
        &format!("turn-{task}"),
        task,
        Some(&format!("r-{task}")),
        2,
        "interrupted",
        "initial",
        Some("host_restart"),
    )
    .await;
    db.execute(
        "UPDATE runs SET status = 'exited', exit_reason = 'runner_shutdown' WHERE job_id = ?1",
        params![task],
    )
    .await
    .unwrap();
}

pub async fn ledger(db: &LocalDb, turn: &str) -> Vec<String> {
    use cairn_core_base::storage::RowExt as _;
    db.query_all(
        "SELECT CASE event_type
                  WHEN 'system:restart_resume_attempt' THEN
                    'attempt:' || COALESCE(json_extract(data, '$.raw.attempt'), '?') || '/' ||
                    COALESCE(json_extract(data, '$.raw.outcome'), '?')
                  ELSE 'given_up/' || COALESCE(json_extract(data, '$.raw.reason'), '?')
                END
           FROM events
          WHERE turn_id = ?1
            AND event_type IN ('system:restart_resume_attempt', 'system:restart_resume_given_up')
          ORDER BY created_at, sequence",
        (turn.to_string(),),
        |row| row.text(0),
    )
    .await
    .unwrap()
}
