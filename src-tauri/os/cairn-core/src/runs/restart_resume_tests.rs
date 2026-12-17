//! Engine restart and resume coverage, with fixtures shared by the terminal host's
//! tests for resuming a session without stopping its terminal. Cell and process
//! fixtures for those tests live with the terminal host.

#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use crate::agent_process::orphan::RecordingProcessTable;
use crate::agent_process::process::RunHandle;
use crate::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
/// This host's boot. Every seeded run starts long before it, so the sweep reads
/// each one as a predecessor's leftover. Rows a launch writes carry the wall
/// clock, far past it.
pub const BOOT_AT: i64 = 1_000_000;
/// The opening of the restart notice, as the agent reads it.
const RESTART_NOTE: &str = "Cairn restarted while your previous turn was in progress";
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
    );
    let orch = if recovery_pending {
        builder.startup_recovery_pending().build()
    } else {
        builder.build()
    };
    // Outside core's own unit tests the fleet starts closed until its
    // settings are published, as a booting server publishes them.
    orch.fleet
        .publish_drain_projection(&cairn_config::fleet::FleetConfig::default());
    orch
}
/// A provider that records the prompt and session start each launch carried and
/// registers a process for it, so a cold continuation completes without
/// spawning anything.
pub struct RecordingBackend {
    prompts: Arc<Mutex<Vec<String>>>,
    starts: Arc<Mutex<Vec<crate::backends::SessionStart>>>,
    /// Starts still to refuse before anything is recorded, as a provider that
    /// fails to spawn would.
    refuse: Arc<std::sync::atomic::AtomicUsize>,
    /// Starts still to swallow: the process spawns and is registered, but the
    /// host dies before it writes the prompt, so the provider receives nothing.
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
/// An orchestrator over a fresh database holding one project, with the
/// recording provider installed. Keep the returned guard alive for the test.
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
/// [`host`], optionally still inside startup recovery.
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
/// [`host_with`], also handing back the session start each launch carried.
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
/// What the recording provider captured, one entry per launch.
pub type Recorded<T> = Arc<Mutex<Vec<T>>>;
/// Install the recording provider on an orchestrator another fixture built,
/// handing back each launch's prompt and session start. Keep the returned
/// guard alive for the test.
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
/// Builder job `job` on issue number `number` (in `issue_status`), its own
/// execution of a builder recipe, a confirmed Claude session `s-{job}`, and a
/// `live` run `r-{job}` that started before boot. Turns are seeded separately.
pub async fn seed_node_job(db: &LocalDb, job: &str, number: i64, issue_status: &str) {
    seed_node_job_with_edges(db, job, number, issue_status, serde_json::json!([])).await;
}
/// [`seed_node_job`] as a delivery producer: its recipe wires the builder to the
/// PR node by `publish` (`cairn_workflow::inputs::is_delivery_node`), so the
/// job is stamped `delivery_lifecycle = 1`, and its PR `mr-{job}` is open,
/// owned by the builder. Turns are seeded separately.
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
/// The clean Idle delivery builder: [`seed_delivery_node_job`] resting between
/// turns. Its last turn `turn-{job}` completed, it reads `idle`, and nothing is
/// pending on it: no wait, question, permission or task. Its run `r-{job}` is
/// still live from before boot, as a warm process leaves it.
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
/// The session job `job` of thread `thread` (`active` or `closed`), on the
/// thread's host execution, with the same confirmed session and live run.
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
/// A turn of `job` at position `seq` (also its creation second), made the job's
/// current turn. `run` NULL is a turn no run ever claimed.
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
/// Run the boot sweep the way startup recovery does, off the async runtime.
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
/// Run the post-readiness resume step.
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
async fn await_permission_successor_start(db: &LocalDb, successor: &str) {
    // The recording provider can observe the prompt before the start is persisted.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while settlement(db, successor).await != "running/-" {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the successor actually started");
}

/// Turns a launch on this host minted for `job` (seeded turns predate boot).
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
async fn launched_runs(db: &LocalDb, job: &str) -> i64 {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM runs WHERE job_id = ?1 AND created_at >= ?2",
        params![job, BOOT_AT],
    )
    .await
    .unwrap()
    .unwrap_or(0)
}
/// Every prompt a launch of `job` carried: what the provider received, and what
/// durable admission holds for a launch still queued.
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
/// cairn/5143: boot settled the run and interrupted the turn, then left the job
/// reading `running` with nothing serving it, forever. Now the sweep reprojects
/// it to Pending and the resume step admits exactly one continuation, which the
/// agent opens on the restart notice. A second pass, or a DAG advance of the
/// same execution, launches nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_interrupted_job_is_reprojected_and_resumed_once() {
    let (orch, db, prompts, _backend) = host("restart-resume-node").await;
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    reconcile(&orch).await;

    assert_eq!(
        status(&db, "j").await,
        "pending",
        "a job whose run boot settled must not read running without a run"
    );
    assert_eq!(settlement(&db, "turn-j").await, "interrupted/host_restart");
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id = ?1", "r-j")
            .await
            .as_deref(),
        Some("crashed")
    );
    assert!(
        launched_turns(&db, "j").await.is_empty(),
        "the sweep itself launches nothing"
    );

    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (1, 1), "{summary:?}");
    let turns = launched_turns(&db, "j").await;
    assert_eq!(turns.len(), 1, "exactly one continuation: {turns:?}");
    assert_eq!(turns[0].1, "follow_up");
    assert_eq!(
        text(
            &db,
            "SELECT predecessor_id FROM turns WHERE id = ?1",
            &turns[0].0
        )
        .await
        .as_deref(),
        Some("turn-j")
    );
    assert_eq!(launched_runs(&db, "j").await, 1);
    assert_eq!(status(&db, "j").await, "running");
    launch_prompts(&db, &prompts, "j").await;

    let again = resume(&orch).await;
    assert_eq!(
        again,
        super::RestartResumeSummary::default(),
        "resumed once"
    );
    assert_eq!(launched_turns(&db, "j").await.len(), 1);

    let claimed = crate::execution::advancement::advance_execution_with_actions(&orch, "exec-j")
        .await
        .unwrap();
    assert!(
        claimed.is_empty(),
        "the DAG must not claim a job the boot resume already launched: {claimed:?}"
    );
    assert_eq!(launched_runs(&db, "j").await, 1);
}
/// Wait for the provider to have received `count` prompts. Promotion after
/// readiness runs in the background.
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
/// cairn/4758 (a, b): before startup recovery is ready the boot resume starts
/// nothing and spends nothing, because the agent's callbacks would be refused.
/// Once readiness opens it resumes the job exactly once, and a further pass
/// resumes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_resume_waits_for_readiness_then_resumes_once() {
    let (orch, db, prompts, _backend) = host_with("restart-resume-readiness", true).await;
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    reconcile(&orch).await;

    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    assert!(launched_turns(&db, "j").await.is_empty());
    assert_eq!(launched_runs(&db, "j").await, 0);
    assert_eq!(settlement(&db, "turn-j").await, "interrupted/host_restart");

    orch.mark_startup_recovery_ready();
    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (1, 1), "{summary:?}");
    await_prompts(&prompts, 1).await;
    assert_eq!(launched_runs(&db, "j").await, 1);

    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    assert_eq!(launched_runs(&db, "j").await, 1);
    assert_eq!(prompts.lock().unwrap().len(), 1);
}
/// cairn/4758 (c), the 10-30 specimen: a check-results nudge reached a
/// restart-interrupted job inside the recovery window. Its launch is held in
/// admission rather than handed to a process the gateway would refuse, starts
/// once readiness opens, and is the job's single automatic resume: the boot
/// resume then stands down.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_wake_inside_the_recovery_window_is_held_and_becomes_the_one_resume() {
    let (orch, db, prompts, _backend) = host_with("restart-resume-held-wake", true).await;
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    reconcile(&orch).await;

    let woken = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &woken,
            "j",
            Some(crate::execution::jobs::ResumeMessage::cairn(
                "check results landed",
            )),
            None,
            None,
        )
    })
    .await
    .unwrap()
    .expect("the wake is accepted and held");

    // Held: a durable queued launch, its run starting and its turn pending, and
    // nothing handed to the provider.
    assert_eq!(launched_runs(&db, "j").await, 1);
    assert_eq!(
        db.query_opt_text(
            "SELECT r.state FROM runtime_admission_requests r JOIN prepared_ordinary_launches p ON p.request_id = r.request_id WHERE p.job_id = 'j'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("queued")
    );
    let turns = launched_turns(&db, "j").await;
    assert_eq!(turns.len(), 1, "{turns:?}");
    assert_eq!(settlement(&db, &turns[0].0).await, "pending/-");
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        prompts.lock().unwrap().is_empty(),
        "no turn may reach a process before readiness"
    );

    orch.mark_startup_recovery_ready();
    await_prompts(&prompts, 1).await;
    let summary = resume(&orch).await;
    assert_eq!(summary.admitted, 0, "{summary:?}");
    assert_eq!(launched_runs(&db, "j").await, 1);
    assert_eq!(launched_turns(&db, "j").await.len(), 1);
    assert_eq!(prompts.lock().unwrap().len(), 1);
}
/// A `run` call held open on its socket past grace (cairn/4887), as a host
/// leaves it when it dies: the turn still `running`, and a pending
/// `hold='inline'` run-batch row bound to the call.
async fn seed_held_run_call(db: &LocalDb, job: &str, turn: &str) {
    let condition = serde_json::json!({
        "kind": "run_batch",
        "request_id": "req-held",
        "commits": true,
        "label": "cargo test",
        "host": false
    })
    .to_string();
    db.execute(
        "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,kind,state,created_at,hold)
         VALUES('wait-' || ?1, ?1, 'r-' || ?1, 's-' || ?1, ?2, 'toolu-held', ?3, NULL, 'run_batch', 'pending', 1, 'inline')",
        params![job, turn, condition],
    )
    .await
    .unwrap();
    // A raw insert is not a writer: give the job the count its wait carries.
    cairn_db::stored_status::jobs::seed_from_sources_for_test(db)
        .await
        .unwrap();
}
async fn held_tool_results(db: &LocalDb) -> Vec<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT data FROM events WHERE event_type = 'tool_result' AND data LIKE '%toolu-held%'",
                    (),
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
    .unwrap()
}
/// The host died while a `run` call was held open on its socket, and the
/// batch's machine may still be running it. Boot answers nothing: the held
/// row becomes the park it would have been, and the stale-run sweep settles
/// the turn that way, so cairn/5143's boot resume never selects it. Exactly
/// one thing resumes the turn: the batch's own result when it reaches the
/// row (cairn/5536). Both orders of the two sweeps hold that.
async fn a_held_call_resumes_once_after_restart(name: &str, stale_sweep_first: bool) {
    let (orch, db, _prompts, _backend) = host(name).await;
    seed_node_job(&db, "jh", 1, "active").await;
    seed_turn(
        &db,
        "turn-jh",
        "jh",
        Some("r-jh"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_held_run_call(&db, "jh", "turn-jh").await;

    if stale_sweep_first {
        reconcile(&orch).await;
        assert_eq!(
            settlement(&db, "turn-jh").await,
            "yielded/-",
            "a turn holding a call open settles as the park it becomes"
        );
        crate::runs::durable_suspend::reconcile(&orch).await;
    } else {
        crate::runs::durable_suspend::reconcile(&orch).await;
        reconcile(&orch).await;
    }

    assert_eq!(
        text(
            &db,
            "SELECT state FROM agent_waits WHERE id = ?1",
            "wait-jh"
        )
        .await
        .as_deref(),
        Some("pending"),
        "boot answers nothing for a batch its machine may still be running"
    );
    assert_eq!(
        text(
            &db,
            "SELECT COALESCE(hold, 'none') FROM agent_waits WHERE id = ?1",
            "wait-jh"
        )
        .await
        .as_deref(),
        Some("none"),
        "the held call became a park"
    );
    assert_eq!(settlement(&db, "turn-jh").await, "yielded/-");
    assert!(held_tool_results(&db).await.is_empty());

    let summary = resume(&orch).await;
    assert_eq!(
        summary.selected, 0,
        "the boot resume must not resume a turn its wait will resume: {summary:?}"
    );

    crate::runs::batches::adopted::deliver_batch_result(
        &orch,
        &db,
        "req-held",
        "succeeded",
        "the held batch's real result",
    )
    .await;
    let mut resolved = None;
    for _ in 0..200 {
        resolved = text(
            &db,
            "SELECT state FROM agent_waits WHERE id = ?1",
            "wait-jh",
        )
        .await;
        if resolved.as_deref() == Some("resolved") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(resolved.as_deref(), Some("resolved"));
    let results = held_tool_results(&db).await;
    assert_eq!(
        results.len(),
        1,
        "one answer for the held call: {results:?}"
    );
    assert!(
        results[0].contains("the held batch's real result"),
        "{}",
        results[0]
    );
    let successors: i64 = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM turns WHERE predecessor_id = ?1",
            params!["turn-jh"],
        )
        .await
        .unwrap()
        .unwrap_or(0);
    assert_eq!(successors, 1, "exactly one successor");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_call_resumes_once_after_restart_in_boot_order() {
    a_held_call_resumes_once_after_restart("restart-held-boot-order", true).await;
}
/// An assistant event of `turn` on `job`'s run at `sequence`, making `tools`.
async fn seed_calls(db: &LocalDb, job: &str, turn: &str, sequence: i64, tools: serde_json::Value) {
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('e-calls-' || ?1 || ?3,'r-' || ?1,'s-' || ?1,?2,?3,?3,'assistant',?4,NULL,?3)",
        params![
            job,
            turn,
            sequence,
            serde_json::json!({
                "eventType": "assistant",
                "sessionId": format!("s-{job}"),
                "isError": false,
                "toolUses": tools,
            })
            .to_string()
        ],
    )
    .await
    .unwrap();
}
async fn seed_ledger_row(db: &LocalDb, job: &str, tool_use_id: &str, report: &str) {
    db.execute(
        "INSERT INTO write_replay_ledger(run_id,tool_use_id,report,created_at)
         VALUES('r-' || ?1,?2,?3,1)",
        params![job, tool_use_id, report],
    )
    .await
    .unwrap();
}
/// Every recorded result for one call, as the parsed transcript events.
async fn results_for(db: &LocalDb, tool_use_id: &str) -> Vec<serde_json::Value> {
    let tool_use_id = tool_use_id.to_string();
    db.read(move |conn| {
        let tool_use_id = tool_use_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT data FROM events
                     WHERE event_type = 'tool_result'
                       AND json_extract(data, '$.toolUseId') = ?1",
                    params![tool_use_id.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(serde_json::from_str(&row.get::<String>(0)?).unwrap());
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}
/// The restart cut a `run` call off between its `tool_use` and its result. The
/// sweep answers it on the interrupted turn, and the continuation, a fresh turn
/// on a fresh run, still opens owing nothing, with the answer in its prompt. How
/// the provider's native resume presents its own copy of the call is only
/// observable on a real rebuild.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_answers_the_cut_off_call_and_the_resume_owes_none() {
    let (orch, db, prompts, _backend) = host("restart-resume-tool-call").await;
    seed_node_job(&db, "jc", 1, "active").await;
    seed_turn(
        &db,
        "turn-jc",
        "jc",
        Some("r-jc"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('e-tool','r-jc','s-jc','turn-jc',2,2,'assistant',?1,NULL,2)",
        params![serde_json::json!({
            "eventType": "assistant",
            "sessionId": "s-jc",
            "isError": false,
            "toolUses": [{"id": "toolu_cut", "name": "mcp__cairn__run", "input": {"command": "cargo build"}}]
        })
        .to_string()],
    )
    .await
    .unwrap();
    let owed = |run: String, turn: String| {
        let orch = orch.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                crate::orchestrator::lifecycle::pending_tool_result_ids(&orch, &run, &turn)
            })
            .await
            .unwrap()
            .unwrap()
        }
    };
    assert_eq!(
        owed("r-jc".into(), "turn-jc".into()).await,
        vec!["toolu_cut".to_string()],
        "the seeded call is one a turn would owe a result for"
    );

    reconcile(&orch).await;
    let summary = resume(&orch).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");

    let turns = launched_turns(&db, "jc").await;
    assert_eq!(turns.len(), 1, "{turns:?}");
    let run = text(
        &db,
        "SELECT id FROM runs WHERE job_id = ?1 AND id != 'r-jc'",
        "jc",
    )
    .await
    .expect("the continuation has its own run");
    assert!(
        owed(run, turns[0].0.clone()).await.is_empty(),
        "the continuation opens owing no tool result"
    );
    assert!(
        owed("r-jc".into(), "turn-jc".into()).await.is_empty(),
        "the interrupted turn owes nothing once the sweep answered it"
    );
    let results = results_for(&db, "toolu_cut").await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["raw"]["reason"], "host_restart");
    launch_prompts(&db, &prompts, "jc").await;
}
/// cairn/5000's specimen: a `cairn:~/rebase` replay was in flight when the host
/// was rebuilt, and nothing ever answered it. It resolves once to a failure that
/// says what to re-read, the ledger agrees, the job is not left running, and the
/// agent hears the same words when its one resume opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rebase_replay_write_cut_off_by_a_restart_resolves_once_and_the_session_continues() {
    let (orch, db, prompts, _backend) = host("restart-rebase-replay-write").await;
    seed_node_job(&db, "jw", 1, "active").await;
    seed_turn(
        &db,
        "turn-jw",
        "jw",
        Some("r-jw"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_calls(
        &db,
        "jw",
        "turn-jw",
        2,
        serde_json::json!([{
            "id": "toolu_replay",
            "name": "mcp__cairn__write",
            "input": {"changes": [{
                "target": "cairn:~/rebase",
                "mode": "patch",
                "payload": {"action": "replay", "resolution": "take-committed-tip"}
            }]}
        }]),
    )
    .await;
    seed_ledger_row(
        &db,
        "jw",
        "toolu_replay",
        crate::callback::write_replay::RESOURCE_PENDING,
    )
    .await;

    reconcile(&orch).await;

    assert_eq!(status(&db, "jw").await, "pending");
    let results = results_for(&db, "toolu_replay").await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["isError"], true);
    assert_eq!(results[0]["raw"]["reason"], "host_restart");
    assert_eq!(results[0]["raw"]["effect"], "partial");
    results[0]["toolResult"].as_str().unwrap();
    let row = text(
        &db,
        "SELECT report FROM write_replay_ledger WHERE tool_use_id = ?1",
        "toolu_replay",
    )
    .await
    .unwrap();
    assert!(
        !crate::callback::write_replay::is_pending(&row),
        "the ledger settles with the transcript: {row}"
    );

    let summary = resume(&orch).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    launch_prompts(&db, &prompts, "jw").await;

    // A later pass finds the call answered and the job already resumed.
    reconcile(&orch).await;
    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    assert_eq!(results_for(&db, "toolu_replay").await.len(), 1);
    assert_eq!(launched_turns(&db, "jw").await.len(), 1);
}
/// What a restart says about each kind of call, from the only evidence it has.
#[test]
fn each_kind_of_call_is_answered_with_what_the_restart_can_know() {
    use crate::orchestrator::lifecycle::{lost_call_answer, CallEffect, LedgerRow, Loss};
    use serde_json::json;
    fn restart_answer(
        name: &str,
        input: &serde_json::Value,
        ledger: Option<&LedgerRow>,
        twin: bool,
    ) -> crate::orchestrator::lifecycle::LostCallAnswer {
        lost_call_answer(Loss::HostRestart, name, input, ledger, twin)
    }

    let resource_write = json!({"changes": [
        {"target": "cairn:~/todos", "mode": "patch", "payload": {}},
        {"target": "cairn:~/plan", "mode": "patch", "payload": {}},
    ]});
    let file_write = json!({
        "changes": [{"target": "file:src/lib.rs", "mode": "patch", "payload": {}}],
        "commit_msg": "edit",
    });
    let row = |report: &str| LedgerRow {
        report: report.to_string(),
        finalized: true,
        outcome_id: Some("toolu_restart".to_string()),
    };
    let write = "mcp__cairn__write";
    let none = serde_json::Value::Null;

    let never_started = restart_answer(write, &resource_write, None, false);
    assert_eq!(never_started.effect, CallEffect::None);

    // Byte-identical open writes cannot name their own call, so they claim no
    // ledger row: the absence of one proves nothing.
    let twin = restart_answer(write, &resource_write, None, true);
    assert_eq!(twin.effect, CallEffect::Unknown);

    let checkpoint = format!(
        "{}\n{}",
        crate::callback::write_replay::RESOURCE_PENDING,
        json!({"applied": [{"index": 0, "target": "cairn:~/todos", "mode": "patch"}]}),
    );
    let pending = restart_answer(write, &resource_write, Some(&row(&checkpoint)), false);
    assert_eq!(pending.effect, CallEffect::Partial);
    // No late notice survives a restart, so the answer leads to the record.
    assert!(
        pending
            .text
            .contains("Its outcome record is at `cairn:~/writes/toolu_restart`."),
        "{}",
        pending.text
    );
    assert!(!never_started.text.contains("cairn:~/writes/"));
    let sealed = pending
        .seal_report
        .as_deref()
        .expect("a pending row is sealed");
    let report: serde_json::Value = serde_json::from_str(sealed).unwrap();
    assert_eq!(report["applied"][0]["target"], "cairn:~/todos");
    assert!(report.get("failures").is_none(), "{report}");
    assert_eq!(report["unsettled"].as_array().unwrap().len(), 1, "{report}");
    assert_eq!(report["unsettled"][0]["target"], "cairn:~/plan");
    assert_eq!(report["unsettled"][0]["state"], "unconfirmed");
    report["unsettled"][0]["note"].as_str().unwrap();

    let recorded = r#"{"applied":[{"index":0}],"commit":{"status":"committed"}}"#;

    let stopped = json!({"applied": [], "unsettled": [
        {"index": 0, "state": "not_started", "note": "not applied"}
    ]})
    .to_string();
    let sealed_by_stop = restart_answer(write, &resource_write, Some(&row(&stopped)), false);
    assert_eq!(sealed_by_stop.effect, CallEffect::Partial);

    let post_seal = LedgerRow {
        report: recorded.to_string(),
        finalized: false,
        outcome_id: None,
    };
    let unfinished = restart_answer(write, &file_write, Some(&post_seal), false);
    assert_eq!(unfinished.effect, CallEffect::Partial);

    let maybe_committed = restart_answer(write, &file_write, None, false);
    assert_eq!(maybe_committed.effect, CallEffect::Unknown);

    let commit_run = restart_answer(
        "mcp__cairn__run",
        &json!({"commands": [{"command": "x"}], "commit_msg": "m"}),
        None,
        false,
    );
    assert_eq!(commit_run.effect, CallEffect::Unknown);
    let plain_run = restart_answer("run", &json!({"commands": []}), None, false);
    assert_eq!(plain_run.effect, CallEffect::None);

    // A provider's own shell has no `run` semantics: nothing restores its tree.
    for name in ["Bash", "Task", "mcp__other__thing"] {
        let other = restart_answer(name, &none, None, false);
        assert_eq!(other.effect, CallEffect::Unknown, "{name}");
    }
}
/// What a process end says about each kind of call. A drained write's ledger
/// row is complete, so its absence now proves a file write committed nothing;
/// a write still running when the answer is written is the one left unknown.
/// Every other row reads as it does after a restart.
#[test]
fn each_kind_of_call_is_answered_with_what_a_process_end_can_know() {
    use crate::orchestrator::lifecycle::{
        lost_call_answer, process_end_opening, CallEffect, LedgerRow, Loss,
    };
    use serde_json::json;

    let opening = process_end_opening("provider_silence_recovery");
    let drained = Loss::ProcessEnd {
        opening: &opening,
        drained: true,
    };
    let still_running = Loss::ProcessEnd {
        opening: &opening,
        drained: false,
    };
    let write = "mcp__cairn__write";
    let file_write = json!({
        "changes": [{"target": "file:src/lib.rs", "mode": "patch", "payload": {}}],
        "commit_msg": "edit",
    });
    let outside_write = json!({
        "changes": [{"target": "file:/tmp/notes.txt", "mode": "create", "payload": {}}],
    });

    /// A case's name, its loss, the write's input, its ledger row, whether it
    /// has an identical open twin, and the effect its answer must state.
    type Case<'a> = (
        &'a str,
        Loss<'a>,
        &'a serde_json::Value,
        Option<LedgerRow>,
        bool,
        CallEffect,
    );
    let cases: Vec<Case> = vec![
        (
            "outside write, no row",
            drained,
            &outside_write,
            None,
            false,
            CallEffect::Unknown,
        ),
        (
            "still running",
            still_running,
            &file_write,
            None,
            false,
            CallEffect::Unknown,
        ),
    ];
    for (case, loss, input, ledger, twin, effect) in cases {
        let answer = lost_call_answer(loss, write, input, ledger.as_ref(), twin);
        assert_eq!(answer.effect, effect, "{case}: {}", answer.text);
    }
}
/// A write whose report was recorded took effect, so its answer carries that
/// report and does not read as a failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_landed_before_the_restart_is_answered_with_its_report() {
    let (orch, db, _prompts, _backend) = host("restart-landed-write").await;
    seed_node_job(&db, "jl", 1, "active").await;
    seed_turn(
        &db,
        "turn-jl",
        "jl",
        Some("r-jl"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_calls(
        &db,
        "jl",
        "turn-jl",
        2,
        serde_json::json!([{
            "id": "toolu_landed",
            "name": "mcp__cairn__write",
            "input": {"changes": [{"target": "file:a.rs", "mode": "patch", "payload": {}}], "commit_msg": "m"}
        }]),
    )
    .await;
    let report = r#"{"applied":[{"index":0}],"commit":{"status":"committed","sha":"abc"}}"#;
    seed_ledger_row(&db, "jl", "toolu_landed", report).await;

    reconcile(&orch).await;

    let results = results_for(&db, "toolu_landed").await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["isError"], false);
    assert_eq!(results[0]["raw"]["effect"], "landed");
    assert!(results[0]["toolResult"].as_str().unwrap().contains(report));
    assert_eq!(
        text(
            &db,
            "SELECT report FROM write_replay_ledger WHERE tool_use_id = ?1",
            "toolu_landed"
        )
        .await
        .as_deref(),
        Some(report),
        "a finished row is final"
    );
}
/// One owner per call: an active wait row keeps its call, and the settlement
/// answers the turn's other open call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_an_active_wait_owns_is_left_to_that_wait() {
    let (orch, db, _prompts, _backend) = host("restart-owned-call").await;
    seed_node_job(&db, "jo", 1, "active").await;
    seed_turn(
        &db,
        "turn-jo",
        "jo",
        Some("r-jo"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_calls(
        &db,
        "jo",
        "turn-jo",
        2,
        serde_json::json!([
            {"id": "toolu_owned", "name": "mcp__cairn__run", "input": {"commands": [{"waitFor": {"duration": "3m"}}]}},
            {"id": "toolu_free", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}},
        ]),
    )
    .await;
    db.execute(
        "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,state,created_at)
         VALUES('wait-jo','jo','r-jo','s-jo','turn-jo','toolu_owned','{\"kind\":\"duration\"}',NULL,'pending',1)",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;

    assert!(results_for(&db, "toolu_owned").await.is_empty());
    let free = results_for(&db, "toolu_free").await;
    assert_eq!(free.len(), 1, "{free:?}");
    assert_eq!(free[0]["raw"]["effect"], "none");
}
/// A turn holding a `run` call open settles as a park, not as interrupted, but a
/// sibling call it had in flight has no wait to answer it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_sibling_of_a_held_call_is_answered_and_the_held_call_stays_its_waits() {
    let (orch, db, _prompts, _backend) = host("restart-held-sibling").await;
    seed_node_job(&db, "js", 1, "active").await;
    seed_turn(
        &db,
        "turn-js",
        "js",
        Some("r-js"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_held_run_call(&db, "js", "turn-js").await;
    seed_calls(
        &db,
        "js",
        "turn-js",
        2,
        serde_json::json!([
            {"id": "toolu-held", "name": "mcp__cairn__run", "input": {"commands": [{"command": "cargo test"}]}},
            {"id": "toolu_sibling", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}},
        ]),
    )
    .await;

    reconcile(&orch).await;

    assert_eq!(settlement(&db, "turn-js").await, "yielded/-");
    assert!(results_for(&db, "toolu-held").await.is_empty());
    assert_eq!(results_for(&db, "toolu_sibling").await.len(), 1);
}
/// Not every recorded result carries its turn. A real answer must not be buried
/// under a false one because it did.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_answered_by_a_result_with_no_turn_is_not_answered_again() {
    let (orch, db, prompts, _backend) = host("restart-turnless-result").await;
    seed_node_job(&db, "jn", 1, "active").await;
    seed_turn(
        &db,
        "turn-jn",
        "jn",
        Some("r-jn"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_calls(
        &db,
        "jn",
        "turn-jn",
        2,
        serde_json::json!([{"id": "toolu_done", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}}]),
    )
    .await;
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('e-done','r-jn','s-jn',NULL,3,3,'tool_result',?1,NULL,3)",
        params![serde_json::json!({
            "eventType": "tool_result",
            "sessionId": "s-jn",
            "isError": false,
            "toolUseId": "toolu_done",
            "toolResult": "the real answer",
        })
        .to_string()],
    )
    .await
    .unwrap();

    reconcile(&orch).await;

    let results = results_for(&db, "toolu_done").await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0]["toolResult"], "the real answer");

    assert_eq!(resume(&orch).await.admitted, 1);
    launch_prompts(&db, &prompts, "jn").await;
}
/// A standing thread's session job derives Idle rather than Pending, and nothing
/// else wakes a thread whose turn the restart killed, so it is resumed too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restart_interrupted_thread_session_is_resumed_once() {
    let (orch, db, prompts, _backend) = host("restart-resume-thread").await;
    seed_thread_session(&db, "jt", "th", "active").await;
    seed_turn(
        &db,
        "turn-jt",
        "jt",
        Some("r-jt"),
        1,
        "running",
        "initial",
        None,
    )
    .await;

    reconcile(&orch).await;
    assert_eq!(status(&db, "jt").await, "idle");
    assert_eq!(settlement(&db, "turn-jt").await, "interrupted/host_restart");

    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (1, 1), "{summary:?}");
    assert_eq!(launched_turns(&db, "jt").await.len(), 1);
    assert!(launch_prompts(&db, &prompts, "jt")
        .await
        .contains(RESTART_NOTE));

    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    assert_eq!(launched_turns(&db, "jt").await.len(), 1);
}
/// Tenet 822: a pending turn that runner death orphaned before any run claimed
/// it is resumed once at boot, by the same step, and its notice says nothing
/// ran rather than warning about an in-flight call. The two settlements are
/// disjoint by construction (one takes runless turns, the other turns bound to
/// a stale run), so a boot with both resumes each job exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn orphaned_pending_turn_is_resumed_once_after_readiness() {
    let (orch, db, prompts, _backend) = host("restart-resume-orphan").await;
    seed_node_job(&db, "ja", 1, "active").await;
    seed_turn(
        &db,
        "turn-ja",
        "ja",
        Some("r-ja"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_node_job(&db, "jo", 2, "active").await;
    seed_turn(
        &db,
        "turn-jo0",
        "jo",
        Some("r-jo"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    seed_turn(&db, "turn-jo", "jo", None, 2, "pending", "follow_up", None).await;

    reconcile(&orch).await;
    assert_eq!(settlement(&db, "turn-ja").await, "interrupted/host_restart");
    assert_eq!(
        settlement(&db, "turn-jo").await,
        "cancelled/orphaned_pending"
    );
    assert_eq!(status(&db, "jo").await, "pending");

    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (2, 2), "{summary:?}");
    assert_eq!(launched_turns(&db, "ja").await.len(), 1);
    assert_eq!(launched_turns(&db, "jo").await.len(), 1);
    launch_prompts(&db, &prompts, "jo").await;
    let prompts_jo: Vec<String> = text(
        &db,
        "SELECT prompt FROM prepared_ordinary_launches WHERE job_id = ?1",
        "jo",
    )
    .await
    .into_iter()
    .collect();
    assert!(
        prompts_jo
            .iter()
            .all(|prompt| !prompt.contains(RESTART_NOTE)),
        "a turn that never ran had no call in flight"
    );

    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
}
/// The jobs that must not auto-resume: a user's interrupt, an operator's Stop
/// (sticky hold), a job on a merged issue, and a closed thread. The restart reaches each of them and none is relaunched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jobs_that_must_not_auto_resume_get_no_continuation() {
    let (orch, db, _prompts, _backend) = host("restart-resume-negatives").await;

    // A warm Stop: the user interrupted the turn; the process stayed warm on a
    // run the restart then killed.
    seed_node_job(&db, "j-user", 1, "active").await;
    seed_turn(
        &db,
        "t-user",
        "j-user",
        Some("r-j-user"),
        1,
        "interrupted",
        "initial",
        Some("user_stop"),
    )
    .await;

    // `stop_job`: the live turn cancelled with no end reason, the goal held off.
    seed_node_job(&db, "j-hold", 2, "active").await;
    seed_turn(
        &db,
        "t-hold",
        "j-hold",
        Some("r-j-hold"),
        1,
        "cancelled",
        "initial",
        None,
    )
    .await;
    db.execute(
        "UPDATE jobs SET goal_intent = 'off' WHERE id = 'j-hold'",
        (),
    )
    .await
    .unwrap();

    // Mid-turn on an issue that has since merged.
    seed_node_job(&db, "j-merged", 3, "merged").await;
    seed_turn(
        &db,
        "t-merged",
        "j-merged",
        Some("r-j-merged"),
        1,
        "running",
        "initial",
        None,
    )
    .await;

    // A closed thread's session, mid-turn.
    seed_thread_session(&db, "j-closed", "th-closed", "closed").await;
    seed_turn(
        &db,
        "t-closed",
        "j-closed",
        Some("r-j-closed"),
        1,
        "running",
        "initial",
        None,
    )
    .await;

    reconcile(&orch).await;
    assert_eq!(
        settlement(&db, "t-merged").await,
        "interrupted/host_restart"
    );
    assert_eq!(status(&db, "j-merged").await, "cancelled");

    let summary = resume(&orch).await;
    assert_eq!(summary.admitted, 0, "{summary:?}");
    for job in ["j-user", "j-hold", "j-merged", "j-closed"] {
        assert!(
            launched_turns(&db, job).await.is_empty(),
            "{job} must not be resumed"
        );
        assert_eq!(launched_runs(&db, job).await, 0, "{job}");
        assert_ne!(status(&db, job).await, "running", "{job}");
    }
}
/// A watchdog lease on turn `turn` of job `job` (on its run `r-{job}`), in
/// `state` with `reason`, last written at `updated_at`.
async fn seed_watchdog_lease(
    db: &LocalDb,
    job: &str,
    turn: &str,
    state: &str,
    reason: Option<&str>,
    updated_at: i64,
) {
    db.execute(
        "INSERT INTO codex_watchdog_leases(run_id,session_id,provider_turn_id,generation,
             runner_boot_id,phase,phase_deadline_at,last_provider_progress_at,
             last_worker_heartbeat_at,armed_at,updated_at,state,terminal_reason)
         VALUES('r-' || ?1,'s-' || ?1,?2,'generation','earlier-boot','post_tool_continuation',
                1,1,1,1,?3,?4,?5)",
        params![job, turn, updated_at, state, reason],
    )
    .await
    .unwrap();
}
/// Job `job` (issue `number`) as a runner restart leaves a watchdog recovery
/// it killed: its turn cut `interrupted/watchdog_recovery`, the recovery's
/// claim on it taken before this boot, its run `exited/runner_shutdown`, and
/// the job still reading `running` because the held claim kept it there.
async fn seed_dead_watchdog_claim(db: &LocalDb, job: &str, number: i64) {
    seed_node_job(db, job, number, "active").await;
    seed_turn(
        db,
        &format!("turn-{job}"),
        job,
        Some(&format!("r-{job}")),
        1,
        "interrupted",
        "initial",
        Some("watchdog_recovery"),
    )
    .await;
    db.execute(
        "UPDATE runs SET status = 'exited', exit_reason = 'runner_shutdown' WHERE job_id = ?1",
        params![job],
    )
    .await
    .unwrap();
    seed_watchdog_lease(db, job, &format!("turn-{job}"), "recovery_claimed", None, 2).await;
}
/// A head the provider cut off (`provider_interrupt`) or a watchdog kill whose
/// continuation budget ran out (`watchdog_recovery`) is truncated work, not a
/// restart casualty: boot never selects it for a resume. Each head is seeded in
/// the shape every other filter of the selection admits (job resting, no live
/// run, turn ended after boot), beside a `host_restart` head of the same shape
/// that is selected, so only the end reason keeps them out. A watchdog cut
/// whose claim boot handed over (cairn/9106) is a restart cut, and is selected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_restart_cut_heads_are_selected_for_a_boot_resume() {
    let (orch, db, _prompts, _backend) = host("restart-resume-truncated").await;
    let heads = [
        ("j-provider", "t-provider", "provider_interrupt"),
        ("j-watchdog", "t-watchdog", "watchdog_recovery"),
        ("j-handed", "t-handed", "watchdog_recovery"),
        ("j-retry", "t-retry", "provider_retry_terminal"),
        ("j-restart", "t-restart", "host_restart"),
    ];
    for (number, (job, turn, end_reason)) in (1..).zip(heads) {
        seed_node_job(&db, job, number, "active").await;
        seed_turn(
            &db,
            turn,
            job,
            Some(&format!("r-{job}")),
            1,
            "interrupted",
            "initial",
            Some(end_reason),
        )
        .await;
        db.execute(
            "UPDATE runs SET status = 'exited' WHERE job_id = ?1",
            params![job],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET status = 'idle' WHERE id = ?1",
            params![job],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE turns SET ended_at = ?1 WHERE id = ?2",
            params![BOOT_AT + 5, turn],
        )
        .await
        .unwrap();
    }
    seed_watchdog_lease(
        &db,
        "j-handed",
        "t-handed",
        "terminalized",
        Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED),
        BOOT_AT,
    )
    .await;

    assert_eq!(
        owed_resumes(&orch).await,
        [("j-handed", "t-handed"), ("j-restart", "t-restart")]
            .map(|(job, turn)| (job.to_string(), turn.to_string())),
        "only restart casualties are resumed at boot"
    );
}
/// What the owed-resume selection finds, as `(job, cut turn)` pairs.
async fn owed_resumes(orch: &Orchestrator) -> Vec<(String, String)> {
    let selector = orch.clone();
    tokio::task::spawn_blocking(move || super::select_owed_resumes(&selector))
        .await
        .unwrap()
        .expect("the selection reads")
        .into_iter()
        .map(|owed| (owed.job_id, owed.cut.id))
        .collect()
}
/// A clean `complete` head on an Idle delivery builder is never owed a resume:
/// the owed-resume selection skips it at rest and after a restart, and neither
/// the boot resume nor a later pass launches it. A delivery builder a restart
/// cut, or whose watchdog cut boot handed over, rests Idle the same way and is
/// still owed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_idle_delivery_builder_is_never_owed_a_resume() {
    let (orch, db, prompts, _backend) = host("restart-resume-idle-delivery").await;
    seed_idle_delivery_builder(&db, "j-clean", 1).await;
    for (number, job, end_reason) in [
        (2, "j-restart", "host_restart"),
        (3, "j-watchdog", "watchdog_recovery"),
    ] {
        seed_delivery_node_job(&db, job, number).await;
        seed_turn(
            &db,
            &format!("turn-{job}"),
            job,
            Some(&format!("r-{job}")),
            1,
            "interrupted",
            "initial",
            Some(end_reason),
        )
        .await;
        db.execute(
            "UPDATE runs SET status = 'exited', exit_reason = 'runner_shutdown' WHERE job_id = ?1",
            params![job],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET status = 'idle' WHERE id = ?1",
            params![job],
        )
        .await
        .unwrap();
    }
    seed_watchdog_lease(
        &db,
        "j-watchdog",
        "turn-j-watchdog",
        "terminalized",
        Some(cairn_db::watchdog_handover::RECOVERY_CLAIMANT_RESTARTED),
        BOOT_AT,
    )
    .await;
    let owed = [
        ("j-restart", "turn-j-restart"),
        ("j-watchdog", "turn-j-watchdog"),
    ]
    .map(|(job, turn)| (job.to_string(), turn.to_string()));
    assert_eq!(owed_resumes(&orch).await, owed, "at rest");

    let (orch, _restarted) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;
    assert_eq!(status(&db, "j-clean").await, "idle");
    assert_eq!(owed_resumes(&orch).await, owed, "after the restart");
    let summary = resume(&orch).await;
    assert_eq!(summary.selected, 2, "{summary:?}");
    for now in [
        BOOT_AT + RETRY_SECS,
        BOOT_AT + 10 * super::RESTART_RESUME_WINDOW_SECS,
    ] {
        tick(&orch, now).await;
    }
    assert!(launched_turns(&db, "j-clean").await.is_empty());
    assert!(ledger(&db, "turn-j-clean").await.is_empty());
    assert_eq!(
        text(
            &db,
            "SELECT current_turn_id FROM jobs WHERE id = ?1",
            "j-clean"
        )
        .await
        .as_deref(),
        Some("turn-j-clean")
    );
    assert_eq!(status(&db, "j-clean").await, "idle");
}
/// The jobs the unowned-running sweep's candidate query selects.
async fn unowned_candidates(db: &LocalDb) -> Vec<String> {
    use cairn_core_base::storage::RowExt as _;
    db.query_all(
        crate::orchestrator::lifecycle::UNOWNED_CANDIDATE_SQL,
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}
/// One unowned-running sweep at `now`, off the async runtime.
async fn sweep_unowned(
    orch: &Orchestrator,
    now: i64,
) -> crate::orchestrator::lifecycle::UnownedSweep {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::sweep_unowned_running_in(&orch, &orch.db.local, now)
    })
    .await
    .unwrap()
    .expect("the sweep runs")
}
/// A clean Idle delivery builder waits on review; it is not running with
/// nothing moving it. The unowned-running candidate query, the re-derivation
/// of running jobs with nothing behind them, and the sweep over both leave it
/// alone, before and after a restart, while a running job whose provider
/// failed its turn is a candidate beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_clean_idle_delivery_builder_is_not_an_unowned_running_candidate() {
    let (orch, db, prompts, _backend) = host("unowned-idle-delivery").await;
    seed_idle_delivery_builder(&db, "jd", 1).await;
    seed_node_job(&db, "jf", 2, "active").await;
    seed_turn(
        &db,
        "turn-jf",
        "jf",
        Some("r-jf"),
        1,
        "interrupted",
        "initial",
        Some("provider_failure"),
    )
    .await;
    assert_eq!(unowned_candidates(&db).await, ["jf"]);
    let assert_left_alone = |sweep: crate::orchestrator::lifecycle::UnownedSweep, step: &str| {
        assert!(
            !sweep.rederived.iter().any(|job| job == "jd")
                && !sweep.reported.iter().any(|(job, _)| job == "jd"),
            "{step}: {sweep:?}"
        );
    };
    let later = BOOT_AT + 10 * crate::orchestrator::lifecycle::UNOWNED_OWED_SECS;
    assert!(super::jobs_running_with_nothing_behind(&db, i64::MAX)
        .await
        .unwrap()
        .is_empty());
    assert_left_alone(sweep_unowned(&orch, later).await, "at rest");
    assert_eq!(status(&db, "jd").await, "idle");

    let (orch, _restarted) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;
    assert_eq!(status(&db, "jd").await, "idle");
    assert!(!unowned_candidates(&db).await.iter().any(|job| job == "jd"));
    assert!(!super::jobs_running_with_nothing_behind(&db, i64::MAX)
        .await
        .unwrap()
        .iter()
        .any(|(job, _)| job == "jd"));
    assert_left_alone(sweep_unowned(&orch, later).await, "after the restart");
    assert_eq!(status(&db, "jd").await, "idle");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boot_finishes_a_retry_cut_recorded_before_the_process_exited() {
    let (orch, db, _prompts, _backend) = host("restart-resume-retry-cut").await;
    seed_node_job(&db, "j-retry", 1, "active").await;
    seed_turn(
        &db,
        "t-retry",
        "j-retry",
        Some("r-j-retry"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    db.execute(
        "UPDATE runs SET exit_reason = 'codex_overload_retry_expired',
             error_message = 'retry cut' WHERE id = 'r-j-retry'",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;
    assert_eq!(
        settlement(&db, "t-retry").await,
        "interrupted/provider_retry_terminal"
    );
    assert_eq!(
        text(
            &db,
            "SELECT status || '/' || exit_reason || '/' || error_message FROM runs WHERE id = ?1",
            "r-j-retry",
        )
        .await
        .as_deref(),
        Some("crashed/codex_overload_retry_expired/retry cut"),
    );
    assert_eq!(resume(&orch).await.selected, 0);
}

/// cairn/9106: a watchdog recovery the restart killed left its claim on the
/// cut turn. Boot hands the claim over, re-derives the node to Pending, and
/// the restart resume continues it exactly once, in a turn whose predecessor
/// is the cut turn, with the attempt on that turn's ledger.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watchdog_claim_left_by_a_restart_is_resumed_once() {
    let (orch, db, prompts, _backend) = host("restart-resume-watchdog-claim").await;
    seed_dead_watchdog_claim(&db, "j", 1).await;
    let (orch, _restarted) = reboot(&orch, prompts.clone());

    reconcile(&orch).await;
    assert_eq!(
        text(
            &db,
            "SELECT state || '/' || COALESCE(terminal_reason, '-') FROM codex_watchdog_leases
              WHERE provider_turn_id = ?1",
            "turn-j",
        )
        .await
        .as_deref(),
        Some("terminalized/recovery_claimant_restarted")
    );
    assert_eq!(status(&db, "j").await, "pending");

    let summary = resume(&orch).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    await_prompts(&prompts, 1).await;
    let turns = launched_turns(&db, "j").await;
    assert_eq!(turns.len(), 1, "{turns:?}");
    assert_eq!(
        text(
            &db,
            "SELECT predecessor_id FROM turns WHERE id = ?1",
            &turns[0].0
        )
        .await
        .as_deref(),
        Some("turn-j")
    );
    assert_eq!(ledger(&db, "turn-j").await, vec!["attempt:1/admitted"]);
    assert_eq!(
        tick(&orch, BOOT_AT + RETRY_SECS).await,
        super::RestartResumeSummary::default(),
        "resumed exactly once"
    );
}
/// A resume that fails (here: the job's agent cannot be resolved, so the launch
/// is refused after its turn was minted) settles the job wants-to-run, and is
/// tried again only once its retry interval has run, each attempt on the
/// ledger. Covers both restart settlements.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_resume_settles_wants_to_run_and_is_retried_after_its_interval() {
    let (orch, db, _prompts, _backend) = host("restart-resume-refused").await;
    seed_node_job(&db, "jf", 1, "active").await;
    seed_turn(
        &db,
        "t-jf",
        "jf",
        Some("r-jf"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_node_job(&db, "jfo", 2, "active").await;
    seed_turn(&db, "t-jfo", "jfo", None, 1, "pending", "initial", None).await;
    db.execute(
        "UPDATE jobs SET agent_config_id = 'no-such-agent' WHERE id IN ('jf', 'jfo')",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;
    assert_eq!(settlement(&db, "t-jfo").await, "cancelled/orphaned_pending");
    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.refused), (2, 2), "{summary:?}");

    for job in ["jf", "jfo"] {
        assert_eq!(
            status(&db, job).await,
            "pending",
            "{job} rests wants-to-run, not failed"
        );
        let turns = launched_turns(&db, job).await;
        assert_eq!(turns.len(), 1, "{job}: {turns:?}");
        assert_eq!(
            settlement(&db, &turns[0].0).await,
            "cancelled/launch_refused"
        );
    }

    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    for job in ["jf", "jfo"] {
        assert_eq!(
            launched_turns(&db, job).await.len(),
            1,
            "{job} gets no second attempt inside its interval"
        );
    }

    let retried = tick(&orch, BOOT_AT + RETRY_SECS).await;
    assert_eq!((retried.selected, retried.refused), (2, 2), "{retried:?}");
    for (job, turn) in [("jf", "t-jf"), ("jfo", "t-jfo")] {
        assert_eq!(launched_turns(&db, job).await.len(), 2, "{job}");
        assert_eq!(
            ledger(&db, turn).await,
            vec![
                "attempt:1/refused_transient".to_string(),
                "attempt:2/refused_transient".to_string()
            ],
            "{job}"
        );
        assert_eq!(status(&db, job).await, "pending");
    }
}
/// A coordinator node on its own parent issue, with an open session and no turns,
/// so the boot resume has nothing to say about it.
async fn seed_parent_coordinator(db: &LocalDb, number: i64) {
    db.execute(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
         VALUES('parent','p',?1,'Parent','active',1,1)",
        params![number],
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('parent-exec','recipe','parent','p','running',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,status,uri_segment,
                          current_session_id,created_at,updated_at,started_at)
           VALUES('parent-job','p','parent','parent-exec','running','coordinator',
                  'parent-session',3,3,3);
         INSERT INTO sessions(id,job_id,status,sequence,created_at,updated_at)
           VALUES('parent-session','parent-job','open',1,3,3);",
    )
    .await
    .unwrap();
}
/// `(recipient, key, content_ref, fingerprint)` of every `child-unresumed:` push,
/// delivered or not.
async fn unresumed_pushes(db: &LocalDb) -> Vec<(String, String, String, String)> {
    use cairn_core_base::storage::RowExt as _;
    db.query_all(
        "SELECT recipient, key, content_ref, fingerprint FROM attention_pushes
          WHERE key LIKE 'child-unresumed:%'",
        (),
        |row| {
            Ok((
                row.text(0)?,
                row.text(1)?,
                row.text(2)?,
                row.opt_text(3)?.unwrap_or_default(),
            ))
        },
    )
    .await
    .unwrap()
}
/// Every row the child node owns that the sweep could have written to, so a test
/// can assert it wrote to none of them.
async fn child_footprint(db: &LocalDb, job: &str) -> String {
    use cairn_core_base::storage::RowExt as _;
    let mut footprint = status(db, job).await;
    for sql in [
        "SELECT id || '/' || state || '/' || COALESCE(end_reason, '-') || '/' || updated_at
           FROM turns WHERE job_id = ?1 ORDER BY id",
        "SELECT id || '/' || COALESCE(status, '-') || '/' || updated_at
           FROM runs WHERE job_id = ?1 ORDER BY id",
        "SELECT id || '/' || status || '/' || updated_at
           FROM sessions WHERE job_id = ?1 ORDER BY id",
    ] {
        let rows = db
            .query_all(sql, (job.to_string(),), |row| row.text(0))
            .await
            .unwrap();
        footprint.push('\n');
        footprint.push_str(&rows.join(","));
    }
    footprint
}
/// Child node `jc` on issue 2 with a parent coordinator on issue 1, plus the
/// `review` task the standard recipe creates up front: `pending`, no turns, and
/// waiting on the node.
async fn seed_child_with_parent(db: &LocalDb) {
    seed_parent_coordinator(db, 1).await;
    seed_node_job(db, "jc", 2, "active").await;
    db.execute_script(
        "UPDATE issues SET parent_issue_id = 'parent' WHERE id = 'i-jc';
         INSERT INTO jobs(id,execution_id,recipe_node_id,parent_job_id,issue_id,project_id,status,
                          node_name,uri_segment,current_session_id,model,created_at,updated_at)
           VALUES('review-jc','exec-jc','review-node','jc','i-jc','p','pending','Review','review',
                  's-review-jc','opus',1,1);
         INSERT INTO sessions(id,job_id,status,sequence,created_at,updated_at)
           VALUES('s-review-jc','review-jc','open',1,1,1);",
    )
    .await
    .unwrap();
}
/// Pass the restart resume's bound from `BOOT_AT`, one retry interval at a
/// time, and return how many obligations it gave up.
async fn drive_past_the_bound(orch: &Orchestrator) -> usize {
    let mut given_up = 0;
    for step in 1..=(super::RESTART_RESUME_WINDOW_SECS / RETRY_SECS) {
        given_up += tick(orch, BOOT_AT + step * RETRY_SECS).await.given_up;
    }
    given_up
}
/// While the resume is owed the sweep can say nothing honestly, so it tells
/// nothing, and it withdraws a fact about a node that is not standing. Once the
/// resume gives up, the parent is told.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_sweep_tells_a_parent_nothing_while_the_resume_is_owed() {
    use crate::orchestrator::lifecycle::sweep_unresumed_children;
    const CHILD_NODE: &str = "cairn://p/p/2/1/builder";

    let (orch, db, _prompts, _backend) = host("restart-unresumed-owed").await;
    seed_child_with_parent(&db).await;
    seed_turn(&db, "turn-jc", "jc", None, 2, "pending", "follow_up", None).await;
    refuse_launches(&db, "jc").await;
    db.execute(
        "INSERT INTO attention_pushes (id, recipient, content_ref, wake, boundary, key, created_at)
         VALUES ('stale', 'parent-job', 'cairn://p/p/9/1/builder', 'wake', 'event',
                 'child-unresumed:cairn://p/p/9/1/builder', 1)",
        (),
    )
    .await
    .unwrap();
    reconcile(&orch).await;
    assert_eq!(resume(&orch).await.refused, 1);

    let owed = sweep_unresumed_children(&orch).await;
    assert!(owed.told.is_empty(), "{owed:?}");
    assert_eq!(owed.withdrawn, 1, "the node that is not standing goes");

    assert_eq!(drive_past_the_bound(&orch).await, 1);
    let after = sweep_unresumed_children(&orch).await;
    assert_eq!(
        after.told,
        vec![(CHILD_NODE.to_string(), vec!["parent-job".to_string()])]
    );
}
/// cairn/4835. A child with a pending runless turn, an open provider session and
/// a parent coordinator goes through the real boot path: the sweep settles the
/// turn `orphaned_pending`, every resume is refused until the bound gives it up,
/// and the parent is told once. Neither another tick nor another boot tells it
/// again, and nothing on this path touches the child after the give-up,
/// because the parent decides what happens to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_whose_orphaned_turn_was_never_resumed_wakes_its_parent_once() {
    use crate::orchestrator::lifecycle::{render_unresumed_push_body, sweep_unresumed_children};
    const CHILD_NODE: &str = "cairn://p/p/2/1/builder";

    let (orch, db, _prompts, _backend) = host("restart-unresumed-child").await;
    seed_child_with_parent(&db).await;
    seed_turn(
        &db,
        "turn-jc0",
        "jc",
        Some("r-jc"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    seed_turn(&db, "turn-jc", "jc", None, 2, "pending", "follow_up", None).await;
    db.execute(
        "UPDATE jobs SET agent_config_id = 'no-such-agent' WHERE id = 'jc'",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;
    assert_eq!(
        status(&db, "review-jc").await,
        "pending",
        "the review task is still waiting on the node, as in production"
    );
    assert_eq!(
        settlement(&db, "turn-jc").await,
        "cancelled/orphaned_pending"
    );

    let summary = resume(&orch).await;
    assert_eq!(summary.refused, 1, "{summary:?}");
    let before_the_give_up = sweep_unresumed_children(&orch).await;
    assert!(
        before_the_give_up.told.is_empty() && unresumed_pushes(&db).await.is_empty(),
        "the resume is still owed, so saying it failed would be false"
    );
    assert_eq!(drive_past_the_bound(&orch).await, 1);
    let footprint = child_footprint(&db, "jc").await;

    let told = sweep_unresumed_children(&orch).await;
    assert_eq!(
        told.told,
        vec![(CHILD_NODE.to_string(), vec!["parent-job".to_string()])],
        "one wake, to the parent coordinator"
    );
    let expected = vec![(
        "parent-job".to_string(),
        format!("child-unresumed:{CHILD_NODE}"),
        CHILD_NODE.to_string(),
        "turn-jc".to_string(),
    )];
    assert_eq!(unresumed_pushes(&db).await, expected);

    render_unresumed_push_body(&orch, "parent-job", CHILD_NODE)
        .await
        .expect("the body renders");

    let again = sweep_unresumed_children(&orch).await;
    assert!(again.told.is_empty(), "{again:?}");
    assert_eq!(unresumed_pushes(&db).await, expected);

    let later_boot = chrono::Utc::now().timestamp() + 10;
    let boot = orch.clone();
    tokio::task::spawn_blocking(move || {
        super::reconcile_stale_runs(
            &boot,
            boot.services.emitter.as_ref(),
            later_boot,
            &RecordingProcessTable::default(),
        );
        super::resume_jobs_interrupted_by_restart(&boot, later_boot)
    })
    .await
    .map(|summary| assert_eq!(summary.selected, 0, "{summary:?}"))
    .unwrap();
    let next_boot = sweep_unresumed_children(&orch).await;
    assert!(next_boot.told.is_empty(), "{next_boot:?}");
    assert_eq!(
        unresumed_pushes(&db).await,
        expected,
        "another boot over unchanged state repeats nothing"
    );

    assert_eq!(
        child_footprint(&db, "jc").await,
        footprint,
        "the sweep observes and never writes to the child"
    );
}
/// A pending turn bound to a stale run never began. It used to settle `failed`,
/// which reprojection would read as a failed job; it now settles resumable, and
/// its resume is told nothing ran. Its stamped delivery returns to the queue
/// only when the run never started: a started run may already have handed the
/// prompt to its process, and the native resume must not get that wake twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_turn_on_a_stale_run_settles_resumable_and_keeps_a_delivery_it_may_have_made() {
    let (orch, db, prompts, _backend) = host("restart-pending-turn").await;
    // `jn`: a cold launch whose run never started. `js`: a run that started.
    for (number, job) in [(1, "jn"), (2, "js")] {
        seed_node_job(&db, job, number, "active").await;
        let run = format!("r-{job}");
        seed_turn(
            &db,
            &format!("t-{job}0"),
            job,
            Some(&run),
            1,
            "complete",
            "initial",
            None,
        )
        .await;
        seed_turn(
            &db,
            &format!("t-{job}1"),
            job,
            Some(&run),
            2,
            "pending",
            "follow_up",
            None,
        )
        .await;
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
             VALUES('brief-' || ?1,'r-' || ?1,'s-' || ?1,'t-' || ?1 || '1',3,3,'attention:briefing','{}',NULL,3)",
            params![job],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO attention_pushes (id, recipient, content_ref, wake, boundary, key, created_at, delivered_event_id)
             VALUES ('push-' || ?1, ?1, 'cairn://p/p/1', 'wake', 'event', 'direct:m-' || ?1, 1, 'brief-' || ?1)",
            params![job],
        )
        .await
        .unwrap();
    }
    db.execute(
        "UPDATE runs SET status = 'starting', started_at = NULL WHERE id = 'r-jn'",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;

    for job in ["jn", "js"] {
        assert_eq!(
            settlement(&db, &format!("t-{job}1")).await,
            "cancelled/host_restart",
            "{job}"
        );
        assert_eq!(status(&db, job).await, "pending", "{job}");
    }
    let delivery = |job: &'static str| {
        let db = db.clone();
        async move {
            text(
                &db,
                "SELECT COALESCE(delivered_event_id, 'undelivered') FROM attention_pushes WHERE id = ?1",
                &format!("push-{job}"),
            )
            .await
        }
    };
    assert_eq!(
        delivery("jn").await.as_deref(),
        Some("undelivered"),
        "a run that never started cannot have carried the prompt"
    );
    assert_eq!(
        text(&db, "SELECT id FROM events WHERE id = ?1", "brief-jn").await,
        None
    );
    assert_eq!(
        delivery("js").await.as_deref(),
        Some("brief-js"),
        "a started run may have delivered it, so the delivery stands"
    );

    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (2, 2), "{summary:?}");
    for job in ["jn", "js"] {
        launch_prompts(&db, &prompts, job).await;
    }
}
/// The in-session reaper answers a different question and keeps the ordinary
/// crash settlement: no restart marker, and a pending turn still fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reaper_settlement_is_unchanged() {
    let (_orch, db, _prompts, _backend) = host("restart-reaper-unchanged").await;
    seed_node_job(&db, "jr", 1, "active").await;
    seed_turn(
        &db,
        "t-run",
        "jr",
        Some("r-jr"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_turn(
        &db,
        "t-pend",
        "jr",
        Some("r-jr"),
        2,
        "pending",
        "follow_up",
        None,
    )
    .await;

    let settled = db
        .write(|conn| {
            Box::pin(async move {
                super::settle_stale_run(conn, "r-jr", "stale", super::StaleRunSettlement::Reaped, 5)
                    .await
            })
        })
        .await
        .unwrap();

    assert_eq!(settled.map(|turns| turns.len()), Some(2));
    assert_eq!(settlement(&db, "t-run").await, "interrupted/-");
    assert_eq!(settlement(&db, "t-pend").await, "failed/-");
}
/// The reaper settles a turn that held a `run` call open with the ordinary
/// crash shape, not as a park: the host is alive, so nothing restarts the
/// call. Its held row is cancelled, so the next boot cannot resume the
/// crashed turn from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_reaper_cancels_a_held_call_and_keeps_the_crash_shape() {
    let (_orch, db, _prompts, _backend) = host("restart-reaper-held-call").await;
    seed_node_job(&db, "jr", 1, "active").await;
    seed_turn(
        &db,
        "t-run",
        "jr",
        Some("r-jr"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_held_run_call(&db, "jr", "t-run").await;

    db.write(|conn| {
        Box::pin(async move {
            super::settle_stale_run(conn, "r-jr", "stale", super::StaleRunSettlement::Reaped, 5)
                .await
        })
    })
    .await
    .unwrap();

    assert_eq!(settlement(&db, "t-run").await, "interrupted/-");
    assert_eq!(
        text(
            &db,
            "SELECT state FROM agent_waits WHERE id = ?1",
            "wait-jr"
        )
        .await
        .as_deref(),
        Some("cancelled")
    );
}
/// The provider can drain its abort frames only after teardown removed its
/// handle. Exercise the real reader, not pre-inserted transcript rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_abort_frames_belong_to_restart_turn_and_resume_once() {
    shutdown_abort_frames(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_stop_before_shutdown_stays_user_interrupted_and_never_resumes() {
    shutdown_abort_frames(true).await;
}
async fn shutdown_abort_frames(operator_stop: bool) {
    let (orch, db, prompts, _backend) = host("shutdown-abort-frames").await;
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
         VALUES('call-j','r-j','s-j','turn-j',2,2,'assistant',?1,2)",
        (serde_json::json!({"eventType":"assistant","toolUses":[{"id":"toolu_cut","name":"mcp__cairn__run","input":{"commands":[{"command":"cargo test"}]}}]}).to_string(),),
    ).await.unwrap();
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some("s-j".into()),
        Some("j".into()),
    );
    handle.begin_turn("turn-j");
    orch.process_state
        .register_process("r-j".into(), handle)
        .unwrap();

    let frames = [
        serde_json::json!({"type":"user","uuid":"abort-frame","session_id":"s-j","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_cut","is_error":true,"content":"The user doesn't want to proceed with this tool use. STOP what you are doing and wait for the user to tell you how to proceed."}]}}),
        serde_json::json!({"type":"user","uuid":"abort-frame","session_id":"s-j","message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user for tool use]"}]}}),
        serde_json::json!({"type":"result","session_id":"s-j","subtype":"error_during_execution","is_error":true,"errors":["[ede_diagnostic] result_type=user last_content_type=n/a stop_reason=tool_use"],"terminal_reason":"aborted_tools","stop_reason":"tool_use","duration_ms":10,"duration_api_ms":10,"num_turns":1,"total_cost_usd":0.0,"usage":{"input_tokens":0,"output_tokens":0}}),
    ].map(|frame| {
        serde_json::from_value::<cairn_models::wire::claude_stream::ClaudeEvent>(frame.clone())
            .expect("the specimen frame must pass the production wire parser");
        frame.to_string()
    }).join("\n") + "\n";
    let (drain, gate) = std::sync::mpsc::channel();
    let (ready, reading) = std::sync::mpsc::channel();
    let reader_orch = orch.clone();
    let reader_db = db.clone();
    let reader = tokio::task::spawn_blocking(move || {
        let runtime = crate::backends::claude::claude_runtime(
            &reader_orch,
            &reader_orch.services.emitter,
            "r-j",
            Some("s-j".into()),
            reader_db.clone(),
        );
        cairn_session::backends::claude::ClaudeRuntime::reader_thread(
            &runtime,
            "r-j",
            Some("s-j".into()),
            Some("opus".into()),
            false,
            Box::new(std::io::BufReader::new(ShutdownDrain {
                frames: std::io::Cursor::new(frames.into_bytes()),
                gate: Some(gate),
                ready: Some(ready),
            })),
            None,
            reader_db,
        );
    });
    reading
        .recv_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    if operator_stop {
        let stopping = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::operator_stop_run(
                &stopping,
                "r-j",
                crate::orchestrator::lifecycle::StopOrigin::StopButton,
            )
            .unwrap();
        })
        .await
        .unwrap();
    }
    let stopped = crate::orchestrator::lifecycle::stop_agents_for_host_shutdown(
        &orch,
        std::time::Duration::from_secs(30),
    )
    .await;
    assert_eq!(stopped.stopped, 1);
    assert_eq!(orch.process_state.has_process("r-j"), Some(false));
    // The reader was live before shutdown. Release its buffered frames only
    // after the handle is gone, the specimen's attribution-loss interleaving.
    drain.send(()).unwrap();
    reader.await.unwrap();

    assert_eq!(
        settlement(&db, "turn-j").await,
        if operator_stop {
            "interrupted/user_stop"
        } else {
            "interrupted/host_restart"
        },
    );
    if operator_stop {
        assert_eq!(
            text(&db, "SELECT goal_intent FROM jobs WHERE id=?1", "j")
                .await
                .as_deref(),
            Some("off")
        );
        reconcile(&orch).await;
        assert_eq!(resume(&orch).await.selected, 0);
        assert!(launched_turns(&db, "j").await.is_empty());
        return;
    }
    for kind in [
        "tool_result",
        "user",
        "result:error_during_execution",
        "system:error",
    ] {
        let count = db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE run_id='r-j' AND event_type=?1 AND turn_id='turn-j' AND sequence>1",
            (kind,),
        ).await.unwrap();
        assert_eq!(count, Some(1), "{kind} must belong to the interrupted turn");
    }
    // The old runner settled it BEFORE the next boot, not during its sweep.
    let boot = chrono::Utc::now().timestamp() + 10;
    let (orch, _restarted_backend) = reboot(&orch, prompts.clone());
    let boot_orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        super::reconcile_stale_runs(
            &boot_orch,
            boot_orch.services.emitter.as_ref(),
            boot,
            &RecordingProcessTable::default(),
        );
    })
    .await
    .unwrap();
    let boot_orch = orch.clone();
    let summary = tokio::task::spawn_blocking(move || {
        super::resume_jobs_interrupted_by_restart(&boot_orch, boot)
    })
    .await
    .unwrap();
    assert_eq!((summary.selected, summary.admitted), (1, 1), "{summary:?}");
    assert_eq!(launched_turns(&db, "j").await.len(), 1);
    assert_eq!(resume(&orch).await.selected, 0);
}
/// A successor host shares only durable storage, not the old process registry,
/// launch claims or resume-pass latch.
pub fn reboot(
    predecessor: &Orchestrator,
    prompts: Arc<Mutex<Vec<String>>>,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    reboot_with(predecessor, prompts, Arc::default(), 0, 0, false)
}
/// [`reboot`], also handing back each launch's session start, with the
/// provider refusing its first `refused_starts` starts and then swallowing the
/// input of the next `swallowed_starts`.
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
/// [`reboot`] into a host still inside startup recovery: its launches queue in
/// admission until `mark_startup_recovery_ready`.
pub fn reboot_in_recovery(
    predecessor: &Orchestrator,
    prompts: Arc<Mutex<Vec<String>>>,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
) {
    reboot_with(predecessor, prompts, Arc::default(), 0, 0, true)
}
/// [`reboot_in_recovery`], also handing back each launch's session start, with
/// the provider swallowing the input of its first `swallowed_starts` starts.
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
    let builder = Orchestrator::builder(
        predecessor.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::surface_testing::surface_ports(),
    );
    let orch = if recovery_pending {
        builder.startup_recovery_pending().build()
    } else {
        builder.build()
    };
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
struct ShutdownDrain {
    frames: std::io::Cursor<Vec<u8>>,
    gate: Option<std::sync::mpsc::Receiver<()>>,
    ready: Option<std::sync::mpsc::Sender<()>>,
}
impl std::io::Read for ShutdownDrain {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        if let Some(gate) = self.gate.take() {
            self.ready.take().unwrap().send(()).unwrap();
            gate.recv_timeout(std::time::Duration::from_secs(30))
                .unwrap();
        }
        std::io::Read::read(&mut self.frames, bytes)
    }
}
/// A refusal before minting that the job's state makes permanent (its thread
/// closed after the shutdown) gives the orderly shutdown's obligation up at
/// once, and no later boot, with no process registry left, reopens it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_resume_refused_before_mint_is_not_retried_on_later_boots() {
    let (orch, db, prompts, _backend) = host("shutdown-pre-mint-refusal").await;
    seed_thread_session(&db, "j", "th", "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    let mut handle = RunHandle::test_handle(Some("s-j"), Some("j"));
    handle.begin_turn("turn-j");
    orch.process_state
        .register_process("r-j".into(), handle)
        .unwrap();
    let stopped = crate::orchestrator::lifecycle::stop_agents_for_host_shutdown(
        &orch,
        std::time::Duration::from_secs(30),
    )
    .await;
    assert_eq!(stopped.stopped, 1);
    db.execute("UPDATE threads SET status='closed' WHERE id='th'", ())
        .await
        .unwrap();
    let boot = chrono::Utc::now().timestamp() + 10;
    let (orch, _backend) = reboot(&orch, prompts.clone());
    let restarting = orch.clone();
    let summary = tokio::task::spawn_blocking(move || {
        super::resume_jobs_interrupted_by_restart(&restarting, boot)
    })
    .await
    .unwrap();
    assert_eq!(
        (summary.selected, summary.given_up, summary.admitted),
        (1, 1, 0),
        "{summary:?}"
    );
    assert!(launched_turns(&db, "j").await.is_empty());
    assert_eq!(settlement(&db, "turn-j").await, "interrupted/host_restart");
    assert_eq!(
        ledger(&db, "turn-j").await,
        vec![
            "attempt:1/refused_permanent".to_string(),
            "given_up/its thread is closed".to_string()
        ]
    );
    let (orch, _backend) = reboot(&orch, prompts);
    let summary = tokio::task::spawn_blocking(move || {
        super::resume_jobs_interrupted_by_restart(&orch, boot + 20)
    })
    .await
    .unwrap();
    assert_eq!(summary.selected, 0, "{summary:?}");
}
/// Kill run `r-{job}`'s process for `exit_reason`, off the async runtime.
async fn kill(orch: &Orchestrator, job: &str, exit_reason: &'static str) {
    let orch = orch.clone();
    let run_id = format!("r-{job}");
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::kill_session_with_reason(
            &orch,
            &run_id,
            exit_reason,
            crate::orchestrator::lifecycle::TerminalPolicy::Keep,
        )
    })
    .await
    .unwrap()
    .unwrap();
}
/// cairn/6123: provider-silence recovery killed a turn with a write, a read,
/// and a held `run` call in flight, and nothing answered the first two. The
/// kill now answers each once with what is known, leaves the held call to its
/// wait, and the next launch's prompt carries the answers. A later settlement
/// of the same turn (the reaper finding it) answers nothing twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_process_end_answers_each_cut_off_call_once_and_the_next_launch_hears_them() {
    let (orch, db, prompts, _backend) = host("process-lost-answers").await;
    seed_node_job(&db, "jp", 1, "active").await;
    seed_turn(
        &db,
        "turn-jp",
        "jp",
        Some("r-jp"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_calls(
        &db,
        "jp",
        "turn-jp",
        2,
        serde_json::json!([
            {"id": "toolu_write", "name": "mcp__cairn__write", "input": {
                "changes": [
                    {"target": "file:a.rs", "mode": "create", "payload": {"content": "a"}},
                    {"target": "file:b.rs", "mode": "create", "payload": {"content": "b"}}
                ],
                "commit_msg": "two files"
            }},
            {"id": "toolu_read", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}},
            {"id": "toolu-held", "name": "mcp__cairn__run", "input": {"command": "cargo test"}}
        ]),
    )
    .await;
    seed_held_run_call(&db, "jp", "turn-jp").await;

    kill(&orch, "jp", "provider_silence_recovery").await;

    assert_eq!(
        settlement(&db, "turn-jp").await,
        "interrupted/watchdog_recovery"
    );
    let write = results_for(&db, "toolu_write").await;
    assert_eq!(write.len(), 1, "{write:?}");
    assert_eq!(write[0]["raw"]["reason"], "process_lost");
    assert_eq!(write[0]["raw"]["effect"], "none");
    assert_eq!(write[0]["raw"]["exit_reason"], "provider_silence_recovery");
    let answer = write[0]["toolResult"].as_str().unwrap().to_string();
    let read = results_for(&db, "toolu_read").await;
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0]["raw"]["effect"], "none");
    assert!(
        results_for(&db, "toolu-held")
            .await
            .iter()
            .all(|result| result["raw"]["reason"] != "process_lost"),
        "the held call stays its wait's to answer"
    );

    let again = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::settle_calls_cut_off_by_process_end(
            &again,
            "r-jp",
            "turn-jp",
            crate::runs::reap::STALE_RUN_EXIT_REASON,
        )
    })
    .await
    .unwrap();
    assert_eq!(results_for(&db, "toolu_write").await.len(), 1);
    assert_eq!(results_for(&db, "toolu_read").await.len(), 1);

    let launcher = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &launcher,
            "jp",
            Some(crate::execution::jobs::ResumeMessage::authored("carry on")),
            None,
            None,
        )
    })
    .await
    .unwrap()
    .expect("the continuation launches");
    let prompt = launch_prompts(&db, &prompts, "jp").await;
    assert!(prompt.contains(&answer), "{prompt}");
}
/// A Stop answers the write whose row it can read, and the kill that follows
/// answers the read the Stop leaves open: one result per call, never two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_and_the_kill_after_it_answer_each_call_once() {
    let (orch, db, _prompts, _backend) = host("process-lost-after-stop").await;
    seed_node_job(&db, "js", 1, "active").await;
    seed_turn(
        &db,
        "turn-js",
        "js",
        Some("r-js"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_calls(
        &db,
        "js",
        "turn-js",
        2,
        serde_json::json!([
            {"id": "toolu_todos", "name": "mcp__cairn__write", "input": {"changes": [
                {"target": "cairn:~/todos", "mode": "patch", "payload": {}}
            ]}},
            {"id": "toolu_look", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}}
        ]),
    )
    .await;
    seed_ledger_row(
        &db,
        "js",
        "toolu_todos",
        r#"{"applied":[{"index":0,"target":"cairn:~/todos","mode":"patch"}],"failures":[]}"#,
    )
    .await;

    let stopper = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::stop_active_turn_for_run(
            &stopper,
            "r-js",
            crate::orchestrator::lifecycle::ExternalStop::Operator,
        )
    })
    .await
    .unwrap();
    assert_eq!(results_for(&db, "toolu_todos").await.len(), 1);
    assert!(results_for(&db, "toolu_look").await.is_empty());

    kill(&orch, "js", "user_stop").await;

    let write = results_for(&db, "toolu_todos").await;
    assert_eq!(write.len(), 1, "{write:?}");
    assert_eq!(write[0]["raw"]["reason"], "user_stop_after_write_effect");
    let read = results_for(&db, "toolu_look").await;
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0]["raw"]["reason"], "process_lost");
}
/// A host shutting down leaves its turns' calls to the boot sweep, which
/// answers them as a restart; the shutdown kill writes no process-end answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_kill_leaves_its_calls_to_the_boot_sweep() {
    let (orch, db, _prompts, _backend) = host("process-lost-shutdown").await;
    seed_node_job(&db, "jd", 1, "active").await;
    seed_turn(
        &db,
        "turn-jd",
        "jd",
        Some("r-jd"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    seed_calls(
        &db,
        "jd",
        "turn-jd",
        2,
        serde_json::json!([
            {"id": "toolu_shut", "name": "mcp__cairn__read", "input": {"paths": ["file:a.rs"]}}
        ]),
    )
    .await;

    kill(
        &orch,
        "jd",
        crate::orchestrator::lifecycle::RUNNER_SHUTDOWN_EXIT_REASON,
    )
    .await;

    assert!(results_for(&db, "toolu_shut").await.is_empty());
}
/// Seed job `job` (issue `number`) as an orderly shutdown leaves it: its turn
/// settled `interrupted/host_restart` and its run `exited/runner_shutdown`, the
/// job re-derived to `pending` only when `rederived`.
async fn seed_shutdown_cut(db: &LocalDb, job: &str, number: i64, rederived: bool) {
    seed_node_job(db, job, number, "active").await;
    seed_turn(
        db,
        &format!("turn-{job}"),
        job,
        Some(&format!("r-{job}")),
        1,
        "interrupted",
        "initial",
        Some("host_restart"),
    )
    .await;
    db.execute(
        "UPDATE runs SET status = 'exited', exit_reason = 'runner_shutdown' WHERE job_id = ?1",
        params![job],
    )
    .await
    .unwrap();
    if rederived {
        db.execute(
            "UPDATE jobs SET status = 'pending' WHERE id = ?1",
            params![job],
        )
        .await
        .unwrap();
    }
}
/// Jobs that read `running` with no pending or running turn behind them.
async fn running_with_nothing_behind(db: &LocalDb) -> Vec<String> {
    use cairn_core_base::storage::RowExt as _;
    db.query_all(
        "SELECT j.id FROM jobs j WHERE j.status = 'running'
           AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id
                            AND t.state IN ('pending', 'running'))
         ORDER BY j.id",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}
const RETRY_SECS: i64 = super::RESTART_RESUME_RETRY_SECS;
/// One later pass of the restart-resume obligation, at `now`.
pub async fn tick(orch: &Orchestrator, now: i64) -> super::RestartResumeSummary {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || super::resume_owed_restart_turns(&orch, now))
        .await
        .unwrap()
}
/// Refuse every launch of `job` from here on: its agent cannot be resolved,
/// so the funnel refuses each resume after minting its turn, for a reason that
/// may pass.
async fn refuse_launches(db: &LocalDb, job: &str) {
    db.execute(
        "UPDATE jobs SET agent_config_id = 'no-such-agent' WHERE id = ?1",
        params![job],
    )
    .await
    .unwrap();
}
/// cairn/9067, the 13:50 order. The old runner settled every turn and exited
/// every run, then ended before its shutdown re-derived most of the jobs, so
/// they still read `running` at boot. Boot re-derives them from the cut turn
/// and the finished run, and resumes every one, not only the job the shutdown
/// happened to reach.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shutdown_cut_off_before_rederiving_its_jobs_still_resumes_every_one() {
    let (orch, db, prompts, _backend) = host("shutdown-cut-before-rederive").await;
    for (number, job) in [(1, "j1"), (2, "j2"), (3, "j3")] {
        seed_shutdown_cut(&db, job, number, false).await;
    }
    seed_shutdown_cut(&db, "j4", 4, true).await;
    let (orch, _restarted) = reboot(&orch, prompts.clone());

    reconcile(&orch).await;
    let summary = resume(&orch).await;

    for job in ["j1", "j2", "j3", "j4"] {
        let turns = launched_turns(&db, job).await;
        assert_eq!(
            turns.len(),
            1,
            "{job} gets one continuation: {turns:?} ({summary:?})"
        );
        assert_eq!(launched_runs(&db, job).await, 1, "{job}");
    }
    assert_eq!(summary.admitted, 4, "{summary:?}");
    await_prompts(&prompts, 4).await;
    assert!(
        running_with_nothing_behind(&db).await.is_empty(),
        "no job reads running with nothing behind it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrected_rollout_marker_leaves_only_the_eligible_head_owed() {
    let (orch, db, prompts, _backend) = host("restart-rollout-correction").await;
    for (number, job) in [(1, "fresh"), (2, "succeeded"), (3, "legacy")] {
        seed_shutdown_cut(&db, job, number, true).await;
    }
    seed_turn(
        &db,
        "manual",
        "succeeded",
        Some("r-succeeded"),
        2,
        "complete",
        "message",
        None,
    )
    .await;
    db.execute_script(
        r#"UPDATE turns SET predecessor_id = 'turn-succeeded' WHERE id = 'manual';
           INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                              event_type, data, created_at)
             SELECT 'restart-resume-legacy-' || t.id, t.run_id, t.session_id, t.id, 3, 3,
                    m.label, json_object('eventType', m.label, 'raw', json_object(
                        'reason', 'cut before the restart-resume ledger existed',
                        'permanent', json('true'))), 3
               FROM turns t JOIN (
                 SELECT 'turn-fresh' AS id, 'system:restart_resume_rollout_corrected' AS label
                 UNION ALL SELECT 'turn-succeeded', 'system:restart_resume_rollout_corrected'
                 UNION ALL SELECT 'turn-legacy', 'system:restart_resume_given_up'
               ) m ON t.id = m.id;
           INSERT INTO cut_resume_ledger
              (source_event_id, turn_id, created_at, timestamp, sequence, source_rowid,
               kind, reason, permanent, reported_attempts)
            SELECT id, turn_id, created_at, timestamp, sequence, rowid,
                   'give_up', 'cut before the restart-resume ledger existed', 1, 0
              FROM events WHERE id = 'restart-resume-legacy-turn-legacy';"#,
    )
    .await
    .unwrap();

    let (orch, _backend) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;
    let summary = resume(&orch).await;
    assert_eq!((summary.selected, summary.admitted), (1, 1), "{summary:?}");
    await_prompts(&prompts, 1).await;
    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());

    assert_eq!(launched_turns(&db, "fresh").await.len(), 1);
    assert_eq!(launched_runs(&db, "fresh").await, 1);
    assert!(launched_turns(&db, "succeeded").await.is_empty());
    assert!(launched_turns(&db, "legacy").await.is_empty());
    assert_eq!(turns_after_predecessor(&db, "succeeded").await, ["manual"]);
    assert_eq!(prompts.lock().unwrap().len(), 1);
}

/// cairn/9067, the order the issue asks for: the first attempt at each resume
/// is refused (here the funnel cannot launch the job, as when nothing can
/// place it yet), what was missing arrives, and a later pass, one retry
/// interval on, resumes each job exactly once. Nobody is told anything,
/// because nothing gave up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executors_that_attach_after_the_first_attempt_still_get_every_resume() {
    let (orch, db, prompts, _backend) = host("restart-resume-retried").await;
    seed_shutdown_cut(&db, "j1", 1, true).await;
    seed_shutdown_cut(&db, "j2", 2, true).await;
    refuse_launches(&db, "j1").await;
    refuse_launches(&db, "j2").await;
    let (orch, _restarted) = reboot(&orch, prompts.clone());

    reconcile(&orch).await;
    let first = tick(&orch, BOOT_AT).await;
    assert_eq!((first.selected, first.refused), (2, 2), "{first:?}");
    assert!(prompts.lock().unwrap().is_empty(), "no start took");
    db.execute(
        "UPDATE jobs SET agent_config_id = NULL WHERE id IN ('j1', 'j2')",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        tick(&orch, BOOT_AT + RETRY_SECS - 1).await,
        super::RestartResumeSummary::default(),
        "nothing is retried inside its interval"
    );

    let second = tick(&orch, BOOT_AT + RETRY_SECS).await;
    assert_eq!((second.selected, second.admitted), (2, 2), "{second:?}");
    await_prompts(&prompts, 2).await;
    assert_eq!(
        tick(&orch, BOOT_AT + 2 * RETRY_SECS).await,
        super::RestartResumeSummary::default(),
        "each job resumed exactly once"
    );
    for job in ["j1", "j2"] {
        assert_eq!(
            ledger(&db, &format!("turn-{job}")).await,
            vec![
                "attempt:1/refused_transient".to_string(),
                "attempt:2/admitted".to_string()
            ],
            "{job}"
        );
        assert_eq!(
            launched_runs(&db, job).await,
            1,
            "{job}: a launch refused after minting its turn creates no run"
        );
    }
    assert!(
        unresumed_pushes(&db).await.is_empty(),
        "a resume that took tells nobody"
    );
    assert!(running_with_nothing_behind(&db).await.is_empty());
}
/// cairn/9067: a resume that can never be started is given up with a reason
/// naming what was missing, and exactly one party per job hears: the parent's
/// watchers for each child node (one wake for both), the spawner for a
/// sub-agent task, and the operator for a top-level node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_that_never_places_is_given_up_with_its_reason_and_one_notice() {
    use crate::orchestrator::lifecycle::sweep_unresumed_children;
    let (orch, db, prompts, _backend) = host("restart-resume-given-up").await;
    seed_parent_coordinator(&db, 1).await;
    for (number, job) in [(2, "jc1"), (3, "jc2")] {
        seed_shutdown_cut(&db, job, number, false).await;
        db.execute(
            "UPDATE issues SET parent_issue_id = 'parent' WHERE id = 'i-' || ?1",
            params![job],
        )
        .await
        .unwrap();
    }
    seed_shutdown_cut(&db, "jtop", 4, false).await;
    seed_delegated_task_cut(&db, "jsp", 5, "jt").await;
    for job in ["jc1", "jc2", "jtop", "jt"] {
        refuse_launches(&db, job).await;
    }
    let (orch, _restarted) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;

    let mut given_up = 0;
    for step in 0..=(super::RESTART_RESUME_WINDOW_SECS / RETRY_SECS) {
        let pass = tick(&orch, BOOT_AT + step * RETRY_SECS).await;
        assert_eq!(pass.admitted, 0, "{pass:?}");
        let told = sweep_unresumed_children(&orch).await;
        if given_up + pass.given_up == 0 {
            assert!(told.told.is_empty(), "nobody hears before a give-up");
        }
        given_up += pass.given_up;
    }
    let mut seen = Vec::new();
    for job in ["jc1", "jc2", "jtop", "jt"] {
        seen.push(format!(
            "{job}: {} {:?}",
            status(&db, job).await,
            ledger(&db, &format!("turn-{job}")).await
        ));
    }
    assert_eq!(given_up, 4, "{seen:#?}");
    for job in ["jc1", "jc2", "jtop", "jt"] {
        let entries = ledger(&db, &format!("turn-{job}")).await;
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry.starts_with("attempt:"))
                .count() as i64,
            super::RESTART_RESUME_MAX_ATTEMPTS,
            "{job}: {entries:?}"
        );
        let reason = entries.last().unwrap();
        assert!(
            reason.starts_with("given_up/it could not be started in 10 attempts (last refusal: "),
            "{job}: {reason}"
        );
    }
    for job in ["jc1", "jc2", "jtop", "jt"] {
        assert_eq!(launched_runs(&db, job).await, 0, "{job} never started");
    }
    assert!(running_with_nothing_behind(&db).await.is_empty());

    let pushes = unresumed_pushes(&db).await;
    assert_eq!(pushes.len(), 2, "one fact per child node: {pushes:?}");
    assert!(
        pushes.iter().all(|push| push.0 == "parent-job"),
        "{pushes:?}"
    );
    assert!(
        sweep_unresumed_children(&orch).await.told.is_empty(),
        "and told once"
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM operator_notifications WHERE job_id = 'jtop' AND cause_open = 1",
            (),
        )
        .await
        .unwrap(),
        Some(1),
        "the operator hears about the top-level node"
    );
    match crate::execution::delegation::runtime::operator_park::latest_park(&db, "jt").await {
        Some(crate::execution::delegation::runtime::operator_park::ParkStanding::Parked(park)) => {
            assert!(
                park.stopped()
                    .starts_with("cut off, and Cairn gave up resuming it")
                    && park.stopped().contains("(a host restart cut its turn; "),
                "{}",
                park.stopped()
            )
        }
        other => panic!("the task is parked for its spawner: {other:?}"),
    }
    for job in ["jc1", "jc2", "jt"] {
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM operator_notifications WHERE job_id = ?1 AND cause_open = 1",
                params![job],
            )
            .await
            .unwrap(),
            Some(0),
            "{job} is told through its parent, not the operator"
        );
    }
    assert_eq!(
        tick(&orch, BOOT_AT + 3 * super::RESTART_RESUME_WINDOW_SECS).await,
        super::RestartResumeSummary::default(),
        "a given-up obligation is never attempted again"
    );
}
/// cairn/9106: a handed-over watchdog cut on a child node whose resume can
/// never be started is given up like any restart cut. Its parent hears once,
/// and the node rests Pending: a written output does not complete it on a
/// turn cut off mid-work.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handed_over_watchdog_cut_that_never_places_tells_the_parent_once() {
    use crate::orchestrator::lifecycle::sweep_unresumed_children;
    let (orch, db, prompts, _backend) = host("restart-resume-watchdog-given-up").await;
    seed_parent_coordinator(&db, 1).await;
    seed_dead_watchdog_claim(&db, "jc", 2).await;
    db.execute(
        "UPDATE issues SET parent_issue_id = 'parent' WHERE id = 'i-jc'",
        (),
    )
    .await
    .unwrap();
    refuse_launches(&db, "jc").await;
    let (orch, _restarted) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;

    let mut given_up = 0;
    for step in 0..=(super::RESTART_RESUME_WINDOW_SECS / RETRY_SECS) {
        let pass = tick(&orch, BOOT_AT + step * RETRY_SECS).await;
        assert_eq!(pass.admitted, 0, "{pass:?}");
        let told = sweep_unresumed_children(&orch).await;
        if given_up + pass.given_up == 0 {
            assert!(told.told.is_empty(), "nobody hears before a give-up");
        }
        given_up += pass.given_up;
    }
    assert_eq!(given_up, 1, "{:?}", ledger(&db, "turn-jc").await);
    let pushes = unresumed_pushes(&db).await;
    assert_eq!(pushes.len(), 1, "{pushes:?}");
    assert_eq!(pushes[0].0, "parent-job");
    assert!(
        sweep_unresumed_children(&orch).await.told.is_empty(),
        "and told once"
    );
    assert_eq!(status(&db, "jc").await, "pending");
}
/// Spawner node `spawner` on issue `number`, and its delegated sub-agent task
/// `task`, cut by an orderly shutdown as [`seed_shutdown_cut`] leaves a job.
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
    // A task is node-backed, as the DAG expander mints it: a synthetic agent
    // node in the execution's recipe.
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
/// A refusal the job's own state makes permanent (here its thread was closed
/// after the restart) gives up at once, and nobody is told: the operator
/// closed it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permanent_refusal_gives_up_at_once_and_tells_nobody() {
    let (orch, db, _prompts, _backend) = host("restart-resume-permanent").await;
    seed_thread_session(&db, "jt", "th", "active").await;
    seed_turn(
        &db,
        "turn-jt",
        "jt",
        Some("r-jt"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    reconcile(&orch).await;
    db.execute("UPDATE threads SET status = 'closed' WHERE id = 'th'", ())
        .await
        .unwrap();

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!((pass.selected, pass.given_up), (1, 1), "{pass:?}");
    assert_eq!(
        ledger(&db, "turn-jt").await,
        vec![
            "attempt:1/refused_permanent".to_string(),
            "given_up/its thread is closed".to_string()
        ]
    );
    assert!(launched_turns(&db, "jt").await.is_empty());
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM operator_notifications WHERE job_id = 'jt'",
            ()
        )
        .await
        .unwrap(),
        Some(0),
        "the operator closed it, and is not told again"
    );
    assert_eq!(
        tick(&orch, BOOT_AT + RETRY_SECS).await,
        super::RestartResumeSummary::default()
    );
}
/// The ledger is the obligation's memory, not the process: a later boot
/// continues a resume an earlier boot left open, and never reopens one it gave
/// up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_boot_continues_an_open_obligation_but_never_retries_a_given_up_one() {
    let (orch, db, prompts, _backend) = host("restart-resume-across-boots").await;
    seed_shutdown_cut(&db, "jo", 1, true).await;
    refuse_launches(&db, "jo").await;
    seed_thread_session(&db, "jg", "th", "active").await;
    seed_turn(
        &db,
        "turn-jg",
        "jg",
        Some("r-jg"),
        1,
        "interrupted",
        "initial",
        Some("host_restart"),
    )
    .await;
    db.execute_script(
        "UPDATE runs SET status = 'exited', exit_reason = 'runner_shutdown' WHERE job_id = 'jg';
         UPDATE jobs SET status = 'idle' WHERE id = 'jg';
         UPDATE threads SET status = 'closed' WHERE id = 'th';",
    )
    .await
    .unwrap();
    let (orch, _first) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;
    let first = tick(&orch, BOOT_AT).await;
    assert_eq!((first.refused, first.given_up), (1, 1), "{first:?}");

    // The next host starts with nothing in memory, and the job can now launch.
    db.execute("UPDATE jobs SET agent_config_id = NULL WHERE id = 'jo'", ())
        .await
        .unwrap();
    let (orch, _second) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;
    let second = tick(&orch, BOOT_AT + RETRY_SECS).await;
    assert_eq!((second.selected, second.admitted), (1, 1), "{second:?}");
    assert_eq!(
        ledger(&db, "turn-jo").await,
        vec![
            "attempt:1/refused_transient".to_string(),
            "attempt:2/admitted".to_string()
        ]
    );
    assert_eq!(launched_turns(&db, "jg").await.len(), 0);
    assert_eq!(ledger(&db, "turn-jg").await.len(), 2, "nothing more on jg");
}
/// cairn/9067 at run time: a job reading `running` whose head a restart cut,
/// with nothing live behind it, is re-derived by the unowned-running sweep, so
/// it reads Pending and the restart resume owns it. So is one whose completed
/// turn's re-derivation was owed when the runner stopped. A provider failure
/// on a warm run has a run behind it and is left to the sweep's own policy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_running_job_whose_head_was_cut_by_a_restart_is_rederived_by_the_sweep() {
    let (orch, db, _prompts, _backend) = host("unowned-rederives-cut").await;
    seed_shutdown_cut(&db, "jc", 1, false).await;
    seed_node_job(&db, "jd", 3, "active").await;
    seed_turn(
        &db,
        "turn-jd",
        "jd",
        Some("r-jd"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    db.execute("UPDATE runs SET status = 'exited' WHERE job_id = 'jd'", ())
        .await
        .unwrap();
    seed_node_job(&db, "jf", 2, "active").await;
    seed_turn(
        &db,
        "turn-jf",
        "jf",
        Some("r-jf"),
        1,
        "interrupted",
        "initial",
        Some("provider_failure"),
    )
    .await;
    assert_eq!(status(&db, "jc").await, "running");

    let sweep = {
        let (orch, db) = (orch.clone(), db.clone());
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::sweep_unowned_running_in(&orch, &db, BOOT_AT)
        })
        .await
        .unwrap()
        .unwrap()
    };
    assert_eq!(sweep.rederived, vec!["jc".to_string(), "jd".to_string()]);
    assert_eq!(status(&db, "jc").await, "pending");
    assert_ne!(status(&db, "jd").await, "running");
    assert_eq!(
        status(&db, "jf").await,
        "running",
        "a warm run is behind it"
    );
}
/// A terminalized lease is history, not an owner: a job that carries one from
/// an earlier turn (`target_turn_completed`) and reads `running` with nothing
/// behind it is re-derived. Only the job the stranded-watchdog sweep would
/// continue (its latest lease a reconciliation, with no successor, on its open
/// session) is left to that sweep.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_stranded_sweeps_own_job_is_left_out_of_the_rederivation() {
    let (orch, db, _prompts, _backend) = host("unowned-rederives-past-old-lease").await;
    seed_shutdown_cut(&db, "jo", 1, false).await;
    seed_watchdog_lease(
        &db,
        "jo",
        "turn-jo",
        "terminalized",
        Some("target_turn_completed"),
        1,
    )
    .await;
    seed_node_job(&db, "js", 2, "active").await;
    seed_turn(
        &db,
        "turn-js",
        "js",
        Some("r-js"),
        1,
        "complete",
        "initial",
        None,
    )
    .await;
    db.execute("UPDATE runs SET status = 'exited' WHERE job_id = 'js'", ())
        .await
        .unwrap();
    seed_watchdog_lease(
        &db,
        "js",
        "turn-js",
        "terminalized",
        Some(crate::orchestrator::lifecycle::ALREADY_TERMINAL_RECONCILED_REASON),
        1,
    )
    .await;

    let sweep = {
        let (orch, db) = (orch.clone(), db.clone());
        tokio::task::spawn_blocking(move || {
            crate::orchestrator::lifecycle::sweep_unowned_running_in(&orch, &db, BOOT_AT)
        })
        .await
        .unwrap()
        .unwrap()
    };
    assert_eq!(sweep.rederived, vec!["jo".to_string()]);
    assert_eq!(status(&db, "jo").await, "pending");
    assert_eq!(
        status(&db, "js").await,
        "running",
        "left to the stranded sweep"
    );
}
/// The restart-resume ledger of `turn`, oldest first: `attempt:N/outcome` per
/// attempt and `given_up/reason` for a give-up.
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
/// A boot whose sweep settled a turn and then died before its resume pass
/// leaves a cut with no attempt and an end time before the next boot. It is
/// still owed: the next host attempts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reboot_before_the_first_attempt_keeps_the_obligation() {
    let (orch, db, prompts, _backend) = host("restart-resume-reboot-unattempted").await;
    seed_node_job(&db, "j", 1, "active").await;
    seed_turn(
        &db,
        "turn-j",
        "j",
        Some("r-j"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    reconcile(&orch).await;
    assert_eq!(settlement(&db, "turn-j").await, "interrupted/host_restart");
    // That host died before readiness: its settlement predates the next boot.
    db.execute(
        "UPDATE turns SET ended_at = ended_at - 600 WHERE id = 'turn-j'",
        (),
    )
    .await
    .unwrap();
    let (orch, _next) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;

    let pass = tick(&orch, BOOT_AT).await;
    assert_eq!((pass.selected, pass.admitted), (1, 1), "{pass:?}");
    assert_eq!(
        ledger(&db, "turn-j").await,
        vec!["attempt:1/admitted".to_string()]
    );
}
/// A resume the run queue has no seat for is refused into a resume hold, the
/// production path: the ledger records it `held`, no pass retries it or gives
/// it up while the hold stands, and the queue's release resumes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_with_no_seat_is_held_and_the_queue_resumes_it() {
    let (orch, db, prompts, _backend) = host("restart-resume-held").await;
    seed_shutdown_cut(&db, "jh", 1, true).await;
    let (orch, _restarted) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;
    // Another issue's work holds the one seat. It is in place before the cap
    // drops: the cap change spawns a settle, and one that ran with only the
    // resume's execution in line would seat it for good.
    seed_node_job(&db, "jb", 2, "active").await;
    seed_turn(
        &db,
        "turn-jb",
        "jb",
        Some("r-jb"),
        1,
        "running",
        "initial",
        None,
    )
    .await;
    crate::execution::queue::testing::seed_stored_status(&db).await;
    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(1),
        ..Default::default()
    })
    .unwrap();
    let seated = crate::execution::queue::settle(&orch).await.unwrap();
    assert!(
        seated.runs("exec-jb") && !seated.runs("exec-jh"),
        "{seated:?}"
    );

    let first = tick(&orch, BOOT_AT).await;
    assert_eq!((first.selected, first.held), (1, 1), "{first:?}");
    let entries = ledger(&db, "turn-jh").await;
    assert_eq!(entries.len(), 1, "{entries:?}");
    assert!(entries[0].starts_with("attempt:1/held"), "{entries:?}");
    for step in 1..=(2 * super::RESTART_RESUME_WINDOW_SECS / RETRY_SECS) {
        assert_eq!(
            tick(&orch, BOOT_AT + step * RETRY_SECS).await,
            super::RestartResumeSummary::default(),
            "the hold owns it: nothing retries it or gives it up"
        );
    }
    assert_eq!(ledger(&db, "turn-jh").await.len(), 1);
    assert!(prompts.lock().unwrap().is_empty());

    // The seat frees: the queue's release of the execution's holds (what its
    // settle runs when it seats the execution) launches the resume.
    orch.update_settings(crate::models::UpdateSettings {
        max_concurrent_executions: Some(4),
        ..Default::default()
    })
    .unwrap();
    crate::orchestrator::wakes::resume_queue_held(&orch, "exec-jh")
        .await
        .unwrap();
    await_prompts(&prompts, 1).await;
    assert_eq!(launched_turns(&db, "jh").await.len(), 1);
    assert_eq!(
        tick(&orch, BOOT_AT + 3 * super::RESTART_RESUME_WINDOW_SECS).await,
        super::RestartResumeSummary::default(),
        "the hold's launch discharged the obligation"
    );
}
/// A give-up's notice is durable work: if the host dies after recording the
/// give-up and before the delivery is recorded, a later pass delivers it, and
/// only once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_give_up_whose_notice_was_lost_is_delivered_by_a_later_pass() {
    let (orch, db, prompts, _backend) = host("restart-resume-untold").await;
    seed_shutdown_cut(&db, "jtop", 1, true).await;
    refuse_launches(&db, "jtop").await;
    let (orch, _restarted) = reboot(&orch, prompts.clone());
    reconcile(&orch).await;
    tick(&orch, BOOT_AT).await;
    assert_eq!(drive_past_the_bound(&orch).await, 1);
    let open =
        "SELECT COUNT(*) FROM operator_notifications WHERE job_id = 'jtop' AND cause_open = 1";
    let told = "SELECT COUNT(*) FROM events
                 WHERE turn_id = 'turn-jtop' AND event_type = 'system:restart_resume_told'";
    assert_eq!(db.query_opt_i64(open, ()).await.unwrap(), Some(1));
    assert_eq!(db.query_opt_i64(told, ()).await.unwrap(), Some(1));

    // The host died before delivery and its atomic receipt/audit write.
    db.execute_script(
        "DELETE FROM cut_resume_ledger WHERE turn_id = 'turn-jtop' AND kind = 'receipt';
         DELETE FROM events WHERE turn_id = 'turn-jtop' AND event_type = 'system:restart_resume_told';
         DELETE FROM operator_notifications WHERE job_id = 'jtop';",
    )
    .await
    .unwrap();
    let (orch, _next) = reboot(&orch, prompts.clone());
    let later = BOOT_AT + 2 * super::RESTART_RESUME_WINDOW_SECS;
    assert_eq!(
        tick(&orch, later).await,
        super::RestartResumeSummary::default(),
        "the obligation stays given up"
    );
    assert_eq!(db.query_opt_i64(open, ()).await.unwrap(), Some(1));
    assert_eq!(db.query_opt_i64(told, ()).await.unwrap(), Some(1));
    tick(&orch, later + RETRY_SECS).await;
    assert_eq!(
        db.query_opt_i64(told, ()).await.unwrap(),
        Some(1),
        "delivered once"
    );
}
/// The state a batch item's sandbox refusal leaves once the turn has durably
/// suspended on it: the head turn `yielded` for the permission, the outer batch
/// wait handed over to it, the call's `tool_use` recorded with no result, and
/// the card pending on the predecessor host's run. No process survives.
async fn seed_pending_batch_permission(db: &LocalDb, job: &str, turn: &str, tool_use_id: &str) {
    seed_turn(
        db,
        turn,
        job,
        Some(&format!("r-{job}")),
        1,
        "yielded",
        "initial",
        None,
    )
    .await;
    db.execute(
        "UPDATE turns SET yield_reason = 'permission' WHERE id = ?1",
        params![turn],
    )
    .await
    .unwrap();
    seed_calls(
        db,
        job,
        turn,
        2,
        serde_json::json!([{
            "id": tool_use_id,
            "name": "mcp__cairn__run",
            "input": {"commands": [{"command": "touch /host/guarded"}]}
        }]),
    )
    .await;
    let condition = serde_json::json!({
        "kind": "run_batch",
        "request_id": format!("req-{job}"),
        "commits": false,
        "label": "touch /host/guarded",
        "host": true
    })
    .to_string();
    db.execute(
        "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,kind,state,resolution_json,resolved_at,created_at)
         VALUES('outer-' || ?1, ?1, 'r-' || ?1, 's-' || ?1, ?2, ?3, ?4, NULL, 'run_batch', 'resolved', ?5, 1, 1)",
        params![
            job,
            turn,
            tool_use_id,
            condition,
            crate::runs::durable_suspend::TRANSFERRED_OUTCOME
        ],
    )
    .await
    .unwrap();
    let crossing = serde_json::json!({
        "kind": "shell",
        "verb": "run",
        "descriptor": "touch /host/guarded",
        "summary": "a command the sandbox refused",
        "request": {
            "cwd": "/wt",
            "run_id": format!("r-{job}"),
            "tool": "run",
            "payload": {"commands": [{"command": "touch /host/guarded"}]},
            "tool_use_id": tool_use_id
        }
    })
    .to_string();
    db.execute(
        "INSERT INTO permission_requests(id,run_id,job_id,tool_use_id,tool_name,tool_input,status,created_at,turn_id,uri_segment)
         VALUES('perm-' || ?1, 'r-' || ?1, ?1, ?2, 'run', ?3, 'pending', 1, ?4, 'perm-1')",
        params![job, tool_use_id, crossing, turn],
    )
    .await
    .unwrap();
    cairn_db::stored_status::jobs::seed_from_sources_for_test(db)
        .await
        .unwrap();
}
/// Everything boot could have done to a call a pending permission owns: nothing.
async fn assert_permission_untouched(
    db: &LocalDb,
    job: &str,
    turn: &str,
    tool_use_id: &str,
    at: &str,
) {
    assert_eq!(
        text(
            db,
            "SELECT status FROM permission_requests WHERE id = 'perm-' || ?1",
            job
        )
        .await
        .as_deref(),
        Some("pending"),
        "{at}: the card stays answerable"
    );
    assert_eq!(
        text(
            db,
            "SELECT state || '/' || COALESCE(yield_reason, '-') || '/' || COALESCE(end_reason, '-') FROM turns WHERE id = ?1",
            turn
        )
        .await
        .as_deref(),
        Some("yielded/permission/-"),
        "{at}: the head stays yielded for its permission"
    );
    assert!(
        results_for(db, tool_use_id).await.is_empty(),
        "{at}: boot answers nothing for a call its permission owns"
    );
    assert!(
        launched_turns(db, job).await.is_empty(),
        "{at}: boot mints no competing continuation"
    );
    assert_eq!(launched_runs(db, job).await, 0, "{at}: and starts no run");
    assert_eq!(
        text(db, "SELECT state || '/' || COALESCE(resolution_json, '-') FROM agent_waits WHERE id = 'outer-' || ?1", job)
            .await
            .as_deref(),
        Some(format!(
            "resolved/{}",
            crate::runs::durable_suspend::TRANSFERRED_OUTCOME
        ))
        .as_deref(),
        "{at}: the handed-over batch wait is not reclaimed"
    );
}
/// Plan 9123 step 5: the host restarts while a batch item's sandbox refusal
/// waits on its card, and no process is left to receive an answer. Neither the
/// stale-run sweep, the wait reconciler, the post-readiness resume, nor a DAG
/// advance of the execution answers the call, reruns the command, or launches a
/// continuation: the pending card stays the call's one owner. A denial that
/// arrives afterwards is delivered exactly once, as a failed result for the
/// original call carrying the note, in one started `permission_response`
/// successor on a fresh run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pending_batch_permission_survives_a_restart_and_a_later_denial_resumes_once() {
    use crate::authorization::permission::{
        resolve_permission_request, testing::desktop_approval, PermissionAnswer, PermissionDecision,
    };
    const NOTE: &str = "write it under $TMPDIR instead";
    let (orch, db, prompts, _backend) = host_with("restart-pending-permission", true).await;
    seed_node_job(&db, "jp", 1, "active").await;
    seed_pending_batch_permission(&db, "jp", "turn-jp", "toolu-guarded").await;

    reconcile(&orch).await;
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id = ?1", "r-jp")
            .await
            .as_deref(),
        Some("crashed"),
        "the predecessor host's run is settled"
    );
    assert_permission_untouched(&db, "jp", "turn-jp", "toolu-guarded", "stale-run sweep").await;

    // Before readiness, then after it, in the order startup runs them.
    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    orch.mark_startup_recovery_ready();
    crate::runs::durable_suspend::reconcile(&orch).await;
    assert_permission_untouched(&db, "jp", "turn-jp", "toolu-guarded", "wait reconcile").await;
    let summary = resume(&orch).await;
    assert_eq!(summary.selected, 0, "{summary:?}");
    assert_permission_untouched(&db, "jp", "turn-jp", "toolu-guarded", "restart resume").await;
    let claimed = crate::execution::advancement::advance_execution_with_actions(&orch, "exec-jp")
        .await
        .unwrap();
    assert!(
        claimed.is_empty(),
        "the DAG must not relaunch a job its pending permission owns: {claimed:?}"
    );
    assert_permission_untouched(&db, "jp", "turn-jp", "toolu-guarded", "DAG advance").await;
    assert!(prompts.lock().unwrap().is_empty());

    resolve_permission_request(
        &orch,
        "perm-jp",
        PermissionAnswer::from_operator(PermissionDecision::Deny, desktop_approval())
            .with_note(NOTE),
    )
    .await
    .expect("the card is still answerable after the restart");

    assert_eq!(
        text(
            &db,
            "SELECT status FROM permission_requests WHERE id = ?1",
            "perm-jp"
        )
        .await
        .as_deref(),
        Some("denied")
    );
    let results = results_for(&db, "toolu-guarded").await;
    assert_eq!(
        results.len(),
        1,
        "one result for the refused call: {results:?}"
    );
    assert_eq!(results[0]["isError"], true, "{:?}", results[0]);
    let result_text = results[0]["toolResult"].to_string();
    assert!(
        result_text.contains(NOTE),
        "the denial carries its note: {result_text}"
    );
    let successors = launched_turns(&db, "jp").await;
    assert_eq!(successors.len(), 1, "one continuation: {successors:?}");
    assert_eq!(successors[0].1, "permission_response");
    assert_eq!(
        text(
            &db,
            "SELECT predecessor_id FROM turns WHERE id = ?1",
            &successors[0].0
        )
        .await
        .as_deref(),
        Some("turn-jp")
    );
    await_prompts(&prompts, 1).await;
    assert_eq!(launched_runs(&db, "jp").await, 1, "on one fresh run");
    await_permission_successor_start(&db, &successors[0].0).await;

    // A later boot finds the call answered and its continuation already owned.
    crate::runs::durable_suspend::reconcile(&orch).await;
    assert_eq!(resume(&orch).await.admitted, 0);
    assert_eq!(results_for(&db, "toolu-guarded").await.len(), 1);
    assert_eq!(launched_turns(&db, "jp").await.len(), 1);
    assert_eq!(prompts.lock().unwrap().len(), 1);
}
/// How far the previous host got with an answered batch permission before it
/// died: the answer and its pending `permission_response` successor are
/// recorded, and the call's result either is or is not.
enum AnsweredBeforeRestart {
    /// Denied, with no result stored.
    Denied,
    /// Approved, re-executed, and its real result stored.
    ApprovedWithResult(&'static str),
    /// Approved, with no result: the command may or may not have run.
    ApprovedOutcomeUnknown,
    /// Approved, re-executed, and its result stored, then archived: the row
    /// keeps its `toolUseId` while `toolResult` leaves `data`.
    ApprovedWithArchivedResult,
}
/// Seed the pending card, record `answer` the way the resolver's transaction
/// does (answer plus successor, one commit, before boot), and hand back the
/// successor that transaction minted.
async fn seed_answered_batch_permission(
    db: &LocalDb,
    job: &str,
    tool_use_id: &str,
    answer: &AnsweredBeforeRestart,
    note: &str,
    card: Card,
) -> String {
    let turn = format!("turn-{job}");
    seed_pending_batch_permission(db, job, &turn, tool_use_id).await;
    if let Card::Authority = card {
        authority_card_instead(db, job).await;
    }
    let (status, response) = match answer {
        AnsweredBeforeRestart::Denied => (
            "denied",
            serde_json::json!({"behavior": "deny", "message": note, "deniedBy": "the operator"})
                .to_string(),
        ),
        _ => (
            "allowed",
            serde_json::json!({"behavior": "allow"}).to_string(),
        ),
    };
    let resume = crate::authorization::permission::record_permission_response(
        db,
        &format!("perm-{job}"),
        status,
        &response,
        100,
    )
    .await
    .unwrap();
    assert!(!resume.duplicate);
    let successor = resume
        .successor_turn_id()
        .expect("the answer mints its successor in the same commit")
        .to_string();
    if let AnsweredBeforeRestart::ApprovedWithResult(content) = answer {
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
             VALUES('e-result-' || ?1,'r-' || ?1,'s-' || ?1,?2,3,3,'tool_result',?3,NULL,3)",
            params![
                job,
                turn.as_str(),
                serde_json::json!({
                    "eventType": "tool_result",
                    "sessionId": format!("s-{job}"),
                    "isError": false,
                    "toolUseId": tool_use_id,
                    "toolResult": content,
                })
                .to_string()
            ],
        )
        .await
        .unwrap();
    }
    if let AnsweredBeforeRestart::ApprovedWithArchivedResult = answer {
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
             VALUES('e-result-' || ?1,'r-' || ?1,'s-' || ?1,?2,3,3,'tool_result',?3,NULL,3)",
            params![
                job,
                turn.as_str(),
                serde_json::json!({
                    "eventType": "tool_result",
                    "archived": "zstd",
                    "toolUseId": tool_use_id,
                })
                .to_string()
            ],
        )
        .await
        .unwrap();
    }
    successor
}
/// Which kind of card the call was suspended on.
#[derive(Clone, Copy)]
enum Card {
    /// A fenced run batch, handed over from the outer batch wait.
    Batch,
    /// An authority card raised by the call itself, with no outer wait.
    Authority,
}
/// Turn the seeded batch card into an authority card for the same call: the
/// call's own gate raised it, so no outer batch wait handed it over.
async fn authority_card_instead(db: &LocalDb, job: &str) {
    use cairn_common::authorization::{
        AuthorityAction, AuthorityAudience, AuthorityMutation, AuthorityPlace, AuthorityReason,
        AuthorityRequest, AuthorityScope, ToolKind,
    };
    let detail = crate::authorization::authority_prompt::AuthorityPromptDetail::new(
        "write",
        &AuthorityRequest::new(
            AuthorityScope::new(
                AuthorityPlace::Tool {
                    workspace_id: "default".to_string(),
                    kind: ToolKind::McpServer,
                    canonical_name: "linear".to_string(),
                },
                AuthorityAction::Write,
            ),
            AuthorityMutation::Create,
            "install workspace MCP server 'linear'".to_string(),
        ),
        AuthorityReason::WorkspaceToolCapability,
        Default::default(),
        AuthorityAudience::workspace("default"),
        Default::default(),
    );
    db.execute(
        "UPDATE permission_requests SET tool_name = 'write', tool_input = ?2 WHERE id = 'perm-' || ?1",
        params![job, serde_json::to_string(&detail).unwrap()],
    )
    .await
    .unwrap();
    db.execute(
        "DELETE FROM agent_waits WHERE id = 'outer-' || ?1",
        params![job],
    )
    .await
    .unwrap();
}
/// `state/start_reason/predecessor` of one turn.
async fn turn_shape(db: &LocalDb, turn: &str) -> String {
    text(
        db,
        "SELECT state || '/' || start_reason || '/' || COALESCE(predecessor_id, '-') FROM turns WHERE id = ?1",
        turn,
    )
    .await
    .expect("turn exists")
}
/// Every turn of `job` other than the seeded predecessor.
async fn turns_after_predecessor(db: &LocalDb, job: &str) -> Vec<String> {
    let job = job.to_string();
    db.read(move |conn| {
        let job = job.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM turns WHERE job_id = ?1 AND id != 'turn-' || ?1 ORDER BY sequence",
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
    .unwrap()
}
/// Plan 9123 step 5, answered half: the previous host recorded the answer and
/// its successor, then died before driving it. Boot keeps that exact successor
/// through the stale-run sweep, leaves it alone until readiness, then starts it
/// once with one result for the original call. Returns that result.
async fn assert_answered_permission_recovers_once(
    name: &str,
    answer: AnsweredBeforeRestart,
) -> (serde_json::Value, String) {
    assert_answered_card_recovers_once(name, answer, Card::Batch).await
}
async fn assert_answered_card_recovers_once(
    name: &str,
    answer: AnsweredBeforeRestart,
    card: Card,
) -> (serde_json::Value, String) {
    const NOTE: &str = "write it under $TMPDIR instead";
    let (orch, db, prompts, _backend) = host_with(name, true).await;
    seed_node_job(&db, "ja", 1, "active").await;
    let successor =
        seed_answered_batch_permission(&db, "ja", "toolu-guarded", &answer, NOTE, card).await;
    assert_eq!(
        turn_shape(&db, &successor).await,
        "pending/permission_response/turn-ja"
    );
    let results_before = results_for(&db, "toolu-guarded").await.len();

    reconcile(&orch).await;
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id = ?1", "r-ja")
            .await
            .as_deref(),
        Some("crashed")
    );
    assert_eq!(
        turn_shape(&db, &successor).await,
        "pending/permission_response/turn-ja",
        "the stale-run sweep keeps the answer's exact successor"
    );
    crate::runs::durable_suspend::reconcile(&orch).await;
    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    assert_eq!(
        turn_shape(&db, &successor).await,
        "pending/permission_response/turn-ja",
        "nothing drives the successor before readiness"
    );
    assert_eq!(
        results_for(&db, "toolu-guarded").await.len(),
        results_before
    );
    assert!(prompts.lock().unwrap().is_empty());

    orch.mark_startup_recovery_ready();
    let summary = resume(&orch).await;
    assert_eq!(
        summary.selected, 0,
        "the restart resume must not compete with the answer: {summary:?}"
    );
    await_prompts(&prompts, 1).await;
    assert_eq!(
        turns_after_predecessor(&db, "ja").await,
        vec![successor.clone()],
        "the answer's own successor is the one continuation"
    );
    await_permission_successor_start(&db, &successor).await;
    assert_eq!(launched_runs(&db, "ja").await, 1);
    let results = results_for(&db, "toolu-guarded").await;
    assert_eq!(results.len(), 1, "one result for the call: {results:?}");
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM run_batch_requests", ())
            .await
            .unwrap(),
        Some(0),
        "recovery never re-dispatches the batch"
    );
    assert_eq!(
        text(
            &db,
            "SELECT COALESCE(resume_error, '-') FROM permission_requests WHERE id = ?1",
            "perm-ja"
        )
        .await
        .as_deref(),
        Some("-")
    );

    // A second pass, as a later boot would make, finds nothing owed.
    crate::runs::durable_suspend::reconcile(&orch).await;
    assert_eq!(resume(&orch).await, super::RestartResumeSummary::default());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(results_for(&db, "toolu-guarded").await.len(), 1);
    assert_eq!(turns_after_predecessor(&db, "ja").await, vec![successor]);
    assert_eq!(prompts.lock().unwrap().len(), 1);
    let prompt = prompts.lock().unwrap()[0].clone();
    (results[0].clone(), prompt)
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_denial_recorded_before_a_restart_is_delivered_once_into_its_successor() {
    let (result, _) = assert_answered_permission_recovers_once(
        "restart-answered-denial",
        AnsweredBeforeRestart::Denied,
    )
    .await;
    assert_eq!(result["isError"], true, "{result}");
    let body = result["toolResult"].to_string();
    assert!(body.contains("Denied by the operator"), "{body}");
    assert!(body.contains("write it under $TMPDIR instead"), "{body}");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_approved_result_stored_before_a_restart_is_not_answered_again() {
    const REAL: &str = "the approved batch's real result";
    let (result, _) = assert_answered_permission_recovers_once(
        "restart-answered-with-result",
        AnsweredBeforeRestart::ApprovedWithResult(REAL),
    )
    .await;
    assert_eq!(
        result["toolResult"], REAL,
        "the stored result stands: {result}"
    );
    assert_eq!(result["isError"], false);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_approval_with_no_recorded_outcome_is_reported_unknown_and_not_replayed() {
    let (result, _) = assert_answered_permission_recovers_once(
        "restart-answered-unknown",
        AnsweredBeforeRestart::ApprovedOutcomeUnknown,
    )
    .await;
    assert_eq!(result["isError"], true, "{result}");
    let body = result["toolResult"].to_string();
    assert!(body.contains("outcome is unknown"), "{body}");
    assert!(body.contains("did not rerun"), "{body}");
}
/// An authority card answered after its waiter relinquished, with the host
/// lost before the park let the answer's continuation start: boot keeps the
/// answer's successor and delivers the denial into it, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_authority_denial_recorded_before_a_restart_is_delivered_once() {
    let (result, _) = assert_answered_card_recovers_once(
        "restart-authority-denial",
        AnsweredBeforeRestart::Denied,
        Card::Authority,
    )
    .await;
    assert_eq!(result["isError"], true, "{result}");
    let body = result["toolResult"].to_string();
    assert!(body.contains("Denied by the operator"), "{body}");
    assert!(
        body.contains("install workspace MCP server 'linear'"),
        "{body}"
    );
    assert!(body.contains("write it under $TMPDIR instead"), "{body}");
}
/// The same window for an approval: its row is the provisional allow, and a
/// grant may or may not have been minted, so recovery neither treats it as
/// authority nor replays the act. It reports the outcome unknown, and a retry
/// is gated again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_authority_approval_recorded_before_a_restart_is_reported_unknown_and_not_replayed() {
    let (result, _) = assert_answered_card_recovers_once(
        "restart-authority-unknown",
        AnsweredBeforeRestart::ApprovedOutcomeUnknown,
        Card::Authority,
    )
    .await;
    assert_eq!(result["isError"], true, "{result}");
    let body = result["toolResult"].to_string();
    assert!(body.contains("outcome is unknown"), "{body}");
    assert!(body.contains("did not rerun"), "{body}");
    assert!(body.contains("authority check again"), "{body}");
}
/// The same turn answered an earlier authority card inline, whose call has its
/// result and whose answer minted no successor, before a later call parked
/// and its denial minted one. Boot recovers only the card whose answer owns
/// that successor: the earlier call's result never drives it, and the parked
/// call receives its denial.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_answer_on_the_same_turn_does_not_drive_a_later_calls_successor() {
    const INLINE: &str = "the inline call's own result";
    let (orch, db, prompts, _backend) = host_with("restart-authority-inline-sibling", true).await;
    seed_node_job(&db, "ja", 1, "active").await;
    let successor = seed_answered_batch_permission(
        &db,
        "ja",
        "toolu-guarded",
        &AnsweredBeforeRestart::Denied,
        "write it under $TMPDIR instead",
        Card::Authority,
    )
    .await;
    // The earlier card: answered while the turn was open, so its answer
    // minted nothing, and its call already has its result.
    db.execute(
        "INSERT INTO permission_requests(id,run_id,job_id,tool_use_id,tool_name,tool_input,status,response,created_at,responded_at,turn_id,uri_segment)
         SELECT 'perm-inline', run_id, job_id, 'toolu-inline', tool_name, tool_input, 'allowed',
                '{\"behavior\":\"allow\"}', 1, 50, turn_id, 'perm-0'
         FROM permission_requests WHERE id = 'perm-ja'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('e-inline','r-ja','s-ja','turn-ja',4,4,'tool_result',?1,NULL,4)",
        params![serde_json::json!({
            "eventType": "tool_result",
            "sessionId": "s-ja",
            "isError": false,
            "toolUseId": "toolu-inline",
            "toolResult": INLINE,
        })
        .to_string()],
    )
    .await
    .unwrap();

    reconcile(&orch).await;
    crate::runs::durable_suspend::reconcile(&orch).await;
    orch.mark_startup_recovery_ready();
    resume(&orch).await;
    await_prompts(&prompts, 1).await;
    await_permission_successor_start(&db, &successor).await;
    let results = results_for(&db, "toolu-guarded").await;
    assert_eq!(results.len(), 1, "the parked call is answered: {results:?}");
    let body = results[0]["toolResult"].to_string();
    assert!(body.contains("Denied by the operator"), "{body}");
    assert_eq!(
        results_for(&db, "toolu-inline").await.len(),
        1,
        "the inline call keeps its one result"
    );
    let prompt = prompts.lock().unwrap()[0].clone();
    assert!(
        !prompt.contains(INLINE),
        "the inline call's result does not drive the successor: {prompt}"
    );
}
/// Two calls of one turn parked on authority cards, and the later call was
/// answered first; the earlier call's answer joined the same successor. Boot
/// stores both results before starting that successor once, and hands them
/// over in the order the turn issued the calls, not the order they were
/// answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_calls_sharing_a_successor_are_both_answered_before_it_starts_once() {
    let (orch, db, prompts, _backend) = host_with("restart-authority-two-calls", true).await;
    let successor = seed_two_calls_sharing_a_successor(&db).await;

    reconcile(&orch).await;
    crate::runs::durable_suspend::reconcile(&orch).await;
    orch.mark_startup_recovery_ready();
    resume(&orch).await;
    assert_two_calls_answered_once(&db, &prompts, &successor).await;
}
/// Recovery's second result write fails once and then succeeds: the retry
/// within the pass stores it, and the shared successor starts once with both
/// results.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_write_that_fails_once_is_retried_within_the_pass() {
    let (orch, db, prompts, _backend) = host_with("restart-authority-transient-write", true).await;
    let successor = seed_two_calls_sharing_a_successor(&db).await;
    fail_guarded_result_writes(&db).await;

    reconcile(&orch).await;
    crate::runs::durable_suspend::reconcile(&orch).await;
    orch.mark_startup_recovery_ready();
    // The fault clears while the first retry waits out its 250 ms backoff.
    let clearing = {
        let db = db.clone();
        cairn_common::task::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            db.execute("DROP TRIGGER fail_guarded_result", ())
                .await
                .unwrap();
        })
    };
    let started = std::time::Instant::now();
    resume(&orch).await;
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(250),
        "recovery waited out a backoff, so a write failed and was retried"
    );
    clearing.await.unwrap();
    assert_two_calls_answered_once(&db, &prompts, &successor).await;
}
/// Recovery's second result write keeps failing: the group is settled as
/// failed once, with the reason on both answers, and nothing launches. The
/// first result stays as written and the stored approval is not replayed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_persistent_result_write_failure_settles_the_group_visibly() {
    let (orch, db, prompts, _backend) = host_with("restart-authority-failed-write", true).await;
    let successor = seed_two_calls_sharing_a_successor(&db).await;
    fail_guarded_result_writes(&db).await;

    reconcile(&orch).await;
    crate::runs::durable_suspend::reconcile(&orch).await;
    orch.mark_startup_recovery_ready();
    resume(&orch).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(results_for(&db, "toolu-first").await.len(), 1);
    assert_eq!(results_for(&db, "toolu-guarded").await.len(), 0);
    assert!(
        !turn_shape(&db, &successor).await.starts_with("pending/"),
        "the shared successor is settled, not left pending"
    );
    assert!(prompts.lock().unwrap().is_empty(), "nothing launched");
    assert_eq!(launched_runs(&db, "ja").await, 0);
    for id in ["perm-first", "perm-ja"] {
        let error = text(
            &db,
            "SELECT COALESCE(resume_error, '-') FROM permission_requests WHERE id = ?1",
            id,
        )
        .await
        .unwrap();
        assert!(
            error.contains("could not record the call's result")
                && error.contains("Nothing was rerun"),
            "{id} records why: {error}"
        );
    }
}
/// The result write keeps failing, and so does recording the reason on one of
/// the group's answers: the settlement rolls back whole, so the successor is
/// still pending, neither answer carries a reason, and the next boot selects
/// the group again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settlement_that_cannot_commit_leaves_the_group_for_the_next_boot() {
    let (orch, db, prompts, _backend) = host_with("restart-authority-failed-settle", true).await;
    let successor = seed_two_calls_sharing_a_successor(&db).await;
    fail_guarded_result_writes(&db).await;
    db.execute(
        "CREATE TRIGGER fail_first_refusal BEFORE UPDATE OF resume_error ON permission_requests
         WHEN NEW.id = 'perm-first'
         BEGIN SELECT RAISE(ABORT, 'injected refusal write failure'); END",
        (),
    )
    .await
    .unwrap();

    reconcile(&orch).await;
    crate::runs::durable_suspend::reconcile(&orch).await;
    orch.mark_startup_recovery_ready();
    resume(&orch).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(
        turn_shape(&db, &successor).await,
        "pending/permission_response/turn-ja",
        "the cancel rolled back with the refusal"
    );
    for id in ["perm-first", "perm-ja"] {
        assert_eq!(
            text(
                &db,
                "SELECT COALESCE(resume_error, '-') FROM permission_requests WHERE id = ?1",
                id
            )
            .await
            .as_deref(),
            Some("-"),
            "{id} carries no half-written reason"
        );
    }
    assert!(prompts.lock().unwrap().is_empty(), "nothing launched");

    // With both faults gone, the next pass finds the group and completes it.
    db.execute("DROP TRIGGER fail_first_refusal", ())
        .await
        .unwrap();
    db.execute("DROP TRIGGER fail_guarded_result", ())
        .await
        .unwrap();
    crate::authorization::permission::recover_permission_answers(&orch, orch.boot_at)
        .await
        .unwrap();
    assert_two_calls_answered_once(&db, &prompts, &successor).await;
}
async fn fail_guarded_result_writes(db: &LocalDb) {
    db.execute(
        "CREATE TRIGGER fail_guarded_result BEFORE INSERT ON events
         WHEN NEW.event_type = 'tool_result'
           AND json_extract(NEW.data, '$.toolUseId') = 'toolu-guarded'
         BEGIN SELECT RAISE(ABORT, 'injected result write failure'); END",
        (),
    )
    .await
    .unwrap();
}
/// The earlier call's card and the later call's card share one successor:
/// the later call (`toolu-guarded`) was answered first, and the earlier
/// call's answer (`toolu-first`) joined that successor. Returns it.
async fn seed_two_calls_sharing_a_successor(db: &LocalDb) -> String {
    seed_node_job(db, "ja", 1, "active").await;
    let successor = seed_answered_batch_permission(
        db,
        "ja",
        "toolu-guarded",
        &AnsweredBeforeRestart::Denied,
        "the later call's note",
        Card::Authority,
    )
    .await;
    // The earlier call, issued before the guarded one and answered after it.
    seed_calls(
        db,
        "ja",
        "turn-ja",
        0,
        serde_json::json!([{"id": "toolu-first", "name": "mcp__cairn__write", "input": {}}]),
    )
    .await;
    db.execute(
        "INSERT INTO permission_requests(id,run_id,job_id,tool_use_id,tool_name,tool_input,status,created_at,turn_id,uri_segment)
         SELECT 'perm-first', run_id, job_id, 'toolu-first', tool_name, tool_input, 'pending', 1, turn_id, 'perm-0'
         FROM permission_requests WHERE id = 'perm-ja'",
        (),
    )
    .await
    .unwrap();
    let joined = crate::authorization::permission::record_permission_response(
        db,
        "perm-first",
        "denied",
        &serde_json::json!({
            "behavior": "deny",
            "message": "the earlier call's note",
            "deniedBy": "the operator"
        })
        .to_string(),
        200,
    )
    .await
    .unwrap();
    assert_eq!(
        joined.successor_turn_id(),
        Some(successor.as_str()),
        "the second answer joins the first one's successor"
    );
    successor
}
/// Both calls have one result each, and their shared successor started once
/// with the earlier call's denial ahead of the later call's.
async fn assert_two_calls_answered_once(
    db: &LocalDb,
    prompts: &std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    successor: &str,
) {
    await_prompts(prompts, 1).await;
    await_permission_successor_start(db, successor).await;
    for call in ["toolu-first", "toolu-guarded"] {
        assert_eq!(
            results_for(db, call).await.len(),
            1,
            "{call} has its one result"
        );
    }
    assert_eq!(
        turns_after_predecessor(db, "ja").await,
        vec![successor.to_string()]
    );
    assert_eq!(
        launched_runs(db, "ja").await,
        1,
        "the successor starts once"
    );
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(
        prompts.lock().unwrap().len(),
        1,
        "nothing left for a later boundary"
    );
    let prompt = prompts.lock().unwrap()[0].clone();
    let earlier = prompt
        .find("the earlier call's note")
        .expect("the earlier call's denial reaches the successor");
    let later = prompt
        .find("the later call's note")
        .expect("the later call's denial reaches the successor");
    assert!(earlier < later, "call order, not answer order: {prompt}");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archived_result_stored_before_a_restart_is_not_answered_again() {
    let (result, prompt) = assert_answered_permission_recovers_once(
        "restart-answered-archived",
        AnsweredBeforeRestart::ApprovedWithArchivedResult,
    )
    .await;
    assert_eq!(
        result["archived"], "zstd",
        "the archived result stands as the call's one answer: {result}"
    );
    assert!(
        prompt.contains("has since been archived"),
        "the continuation is told the result exists without a new one: {prompt}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archival_preserves_cut_resume_state_and_delivery_candidates() {
    use cairn_db::storage::cut_resume_ledger::{Transition, OUTAGE_HELD};

    let (orch, db, _prompts, _backend) = host("archived-cut-ledger").await;
    for (number, job) in ["standing", "rollout", "task", "delivered", "legacy"]
        .into_iter()
        .enumerate()
    {
        seed_shutdown_cut(&db, job, number as i64 + 1, true).await;
    }
    db.execute(
        "UPDATE jobs SET parent_job_id = 'standing', uri_segment = id WHERE id IN ('rollout', 'task')",
        (),
    )
    .await
    .unwrap();
    let first = 100;
    let rows = [
        (
            "standing",
            Transition::Attempt {
                ordinal: Some(1),
                outcome: Some("refused_transient".into()),
                reason: Some("placement".into()),
            },
            first,
        ),
        (
            "standing",
            Transition::Attempt {
                ordinal: Some(2),
                outcome: Some("held".into()),
                reason: Some("supply".into()),
            },
            first + 10,
        ),
        (
            "standing",
            Transition::Attempt {
                ordinal: Some(3),
                outcome: Some("refused_transient".into()),
                reason: Some("placement".into()),
            },
            first + 40,
        ),
        (
            "standing",
            Transition::Attempt {
                ordinal: None,
                outcome: Some(OUTAGE_HELD.into()),
                reason: Some("offline".into()),
            },
            first + 55,
        ),
        (
            "standing",
            Transition::GiveUp {
                reason: "bound spent".into(),
                permanent: false,
                reported_attempts: Some(3),
                first_attempt_at: Some(first),
            },
            first + 60,
        ),
        (
            "rollout",
            Transition::GiveUp {
                reason: "rollout".into(),
                permanent: true,
                reported_attempts: Some(0),
                first_attempt_at: None,
            },
            first,
        ),
        (
            "task",
            Transition::Attempt {
                ordinal: Some(1),
                outcome: Some("refused_permanent".into()),
                reason: Some("closed".into()),
            },
            first,
        ),
        (
            "task",
            Transition::GiveUp {
                reason: "closed".into(),
                permanent: true,
                reported_attempts: Some(1),
                first_attempt_at: Some(first),
            },
            first + 1,
        ),
        (
            "delivered",
            Transition::GiveUp {
                reason: "bound spent".into(),
                permanent: false,
                reported_attempts: Some(1),
                first_attempt_at: Some(first),
            },
            first,
        ),
        ("delivered", Transition::Receipt, first + 1),
        (
            "legacy",
            Transition::Attempt {
                ordinal: None,
                outcome: None,
                reason: None,
            },
            first,
        ),
    ];
    for (job, transition, at) in rows {
        let cut = super::cut_turn(&db, job, &format!("turn-{job}"))
            .await
            .unwrap()
            .unwrap();
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::insert_ledger_event(&orch, &cut, transition, at)
        })
        .await
        .unwrap()
        .unwrap();
    }
    let receipt = super::cut_turn(&db, "delivered", "turn-delivered")
        .await
        .unwrap()
        .unwrap();
    let writer = orch.clone();
    tokio::task::spawn_blocking(move || {
        super::insert_ledger_event(&writer, &receipt, Transition::Receipt, first + 10)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(db.query_one(
        "SELECT COUNT(*) FROM events WHERE turn_id = 'turn-delivered' AND event_type = 'system:restart_resume_told'",
        (), |row| cairn_core_base::storage::RowExt::i64(row, 0),
    ).await.unwrap(), 1, "a re-recorded receipt is the same transition");
    let standing = super::resume_ledger(&db, "turn-standing").await.unwrap();
    assert_eq!(standing.attempts, 3);
    assert_eq!(standing.refusal_secs, 25);
    assert_eq!(standing.window_from, None);
    assert_eq!(standing.first_attempt_at, Some(first));
    assert_eq!(standing.last_attempt_at, Some(first + 40));
    assert_eq!(standing.last_refusal.as_deref(), Some("placement"));
    assert_eq!(standing.outage_held.as_deref(), Some("offline"));

    let candidates = |mut rows: Vec<super::UntoldGiveUp>| {
        rows.sort();
        rows
    };
    let before = candidates(super::untold_give_ups(&db).await.unwrap());
    assert_eq!(
        before.iter().map(|row| row.0.as_str()).collect::<Vec<_>>(),
        ["standing", "task"]
    );

    for job in ["standing", "rollout", "task", "delivered", "legacy"] {
        let turn = format!("turn-{job}");
        let before = super::resume_ledger(&db, &turn).await.unwrap();
        assert_eq!(before.legacy_attempt, job == "legacy");
        let archived = cairn_core_base::archival::archive_execution(
            &db,
            cairn_core_base::archival::ArchiveTarget {
                execution_id: format!("exec-{job}"),
                ranges: vec![],
            },
        )
        .await
        .unwrap();
        assert!(archived.zstd > 0, "{turn} must exercise archive rewrite");
        let remaining_full = db.query_one(
            "SELECT COUNT(*) FROM events WHERE turn_id = ?1 AND event_type GLOB 'system:restart_resume_*'
               AND (storage_mode != 'zstd' OR data_blob IS NULL)",
            (turn.clone(),),
            |row| cairn_core_base::storage::RowExt::i64(row, 0),
        ).await.unwrap();
        assert_eq!(remaining_full, 0, "{turn} has unarchived audit rows");
        assert_eq!(
            before,
            super::resume_ledger(&db, &turn).await.unwrap(),
            "{turn}"
        );
    }
    assert_eq!(
        before,
        candidates(super::untold_give_ups(&db).await.unwrap())
    );

    db.execute(
        "INSERT INTO cut_resume_ledger
          (source_event_id, turn_id, created_at, timestamp, sequence, source_rowid, kind, reason)
         VALUES ('unreadable-fixture', 'turn-standing', 99, 99, 0, 0, 'unreadable', 'invalid envelope')",
        (),
    )
    .await
    .unwrap();
    let closed = super::resume_ledger(&db, "turn-standing")
        .await
        .unwrap()
        .given_up
        .unwrap();
    assert!(closed.permanent);
    assert_eq!(closed.reason, "invalid envelope");
    assert_eq!(
        candidates(super::untold_give_ups(&db).await.unwrap()),
        before
            .into_iter()
            .filter(|row| row.0 == "task")
            .collect::<Vec<_>>()
    );

    db.execute_batch(
        "CREATE TRIGGER reject_resume_state BEFORE INSERT ON cut_resume_ledger
           BEGIN SELECT RAISE(ABORT, 'reject test transition'); END;",
    )
    .await
    .unwrap();
    let cut = super::cut_turn(&db, "legacy", "turn-legacy")
        .await
        .unwrap()
        .unwrap();
    let failed = tokio::task::spawn_blocking(move || {
        super::insert_ledger_event(&orch, &cut, Transition::Receipt, first + 5)
    })
    .await
    .unwrap();
    assert!(failed.is_err());
    assert_eq!(db.query_one(
        "SELECT (SELECT COUNT(*) FROM events WHERE turn_id = 'turn-legacy' AND event_type = 'system:restart_resume_told')
              + (SELECT COUNT(*) FROM cut_resume_ledger WHERE turn_id = 'turn-legacy' AND kind = 'receipt')",
        (),
        |row| cairn_core_base::storage::RowExt::i64(row, 0),
    ).await.unwrap(), 0);
}
