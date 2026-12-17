#![cfg_attr(not(test), allow(unused_imports, dead_code))]
//! Message replacement against a real [`Orchestrator`]: the reservation, stop,
//! installation and launch of `replace_operator_delivery`, raced by an operator
//! send and cut by a host crash at each durable stage.
//!
//! The provider is the restart-resume recording backend: every launch's prompt
//! and session start is observed, nothing is spawned, and no checkpoint exists,
//! so each replacement takes the cold path. The edited message is delivered
//! through the production steer write path (queue, claim, `user` event, ledger
//! row), because the recording provider echoes nothing back.
//!
//! The tests here never compose a seed. Those that install a replacement do,
//! through the resource surface, so they live in cairn-resources'
//! `from_core::messages_replacement_lifecycle` and share these fixtures.
//!
//! Each test owns a distinct job id: the replacement fence is process-global.

use std::sync::{Arc, Mutex};

use cairn_db::storage::message_replacements::{self as journal, ReplacementOperation};
pub use cairn_db::storage::message_replacements::{ReplacementConflict, ReplacementStage};
use cairn_db::turso::params;

use crate::agent_process::process::RunHandle;
use crate::messages::queued::Delivery;
use crate::messages::replacement::{
    get_editable_operator_delivery, get_pending_operator_replacement, launch_fenced,
    replace_operator_delivery, ReplaceOutcome, ReplaceRequest,
};
use crate::orchestrator::Orchestrator;
use crate::runs::queries::restart_resume_tests::{
    host_recording, reboot, reboot_recording, resume, seed_node_job, seed_turn,
};
use crate::runs::queries::RestartResumeSummary;
use cairn_core_base::services::testing::CapturingEmitter;
use cairn_core_base::storage::LocalDb;

pub const TYPO: &str = "fix teh bug";
pub const CORRECTED: &str = "fix the bug";
pub const ABANDONED_ANSWER: &str = "answering the typo'd request";

pub fn actor() -> cairn_common::identity::PrincipalRef {
    cairn_common::identity::PrincipalRef::Machine {
        device_id: "operator-fixture".into(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum LifecyclePoint {
    Reserved,
    Installed,
    RecoveryTurnCommitted,
}

pub(crate) struct LifecycleHook {
    job: String,
    point: LifecyclePoint,
    action: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// Run an action once at a durable step, on the operation's own stack.
/// Clones made after arming share the hook; a reboot starts without one.
pub fn hook(
    orch: &mut Orchestrator,
    job: &str,
    point: LifecyclePoint,
    action: impl FnOnce() + Send + 'static,
) {
    orch.replacement_lifecycle_hook = Some(Arc::new(LifecycleHook {
        job: job.into(),
        point,
        action: Mutex::new(Some(Box::new(action))),
    }));
}

pub(crate) fn reach(orch: &Orchestrator, job: &str, point: LifecyclePoint) {
    if let Some(hook) = &orch.replacement_lifecycle_hook {
        if hook.job == job && hook.point == point {
            let action = hook.action.lock().unwrap().take();
            if let Some(action) = action {
                action();
            }
        }
    }
}

#[derive(Debug)]
struct SimulatedHostCrash;

pub fn crash_at(orch: &mut Orchestrator, job: &str, point: LifecyclePoint) {
    hook(orch, job, point, || {
        std::panic::resume_unwind(Box::new(SimulatedHostCrash));
    });
}

fn catch_crash<T>(operation: impl FnOnce() -> T) -> std::thread::Result<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(operation)) {
        Err(panic) if !panic.is::<SimulatedHostCrash>() => std::panic::resume_unwind(panic),
        result => result,
    }
}

pub fn fenced(job: &str) -> bool {
    launch_fenced(job)
}

/// Whether any launch resumed a provider conversation natively.
pub fn any_native_resume(starts: &Mutex<Vec<crate::backends::SessionStart>>) -> bool {
    starts
        .lock()
        .unwrap()
        .iter()
        .any(|start| matches!(start, crate::backends::SessionStart::Resume { .. }))
}

/// Builder job `job` whose first turn completed answering one ledger-backed
/// operator message (the typo), its process still warm.
pub async fn job_with_answered_message(orch: &Orchestrator, db: &LocalDb, job: &str, number: i64) {
    seed_node_job(db, job, number, "active").await;
    let (run, session, turn) = (
        format!("r-{job}"),
        format!("s-{job}"),
        format!("turn-{job}"),
    );
    seed_turn(db, &turn, job, Some(&run), 1, "complete", "initial", None).await;
    answer_operator_message(orch, db, job, &run, &session, &turn).await;
}

/// `job`'s latest operator message (the typo), delivered through the queue and
/// ledger into the completed `turn` of `run` and `session` and answered there;
/// the run's process is left warm.
pub async fn answer_operator_message(
    orch: &Orchestrator,
    db: &LocalDb,
    job: &str,
    run: &str,
    session: &str,
    turn: &str,
) {
    answer_operator_source(
        orch,
        db,
        job,
        run,
        session,
        turn,
        cairn_db::operator_deliveries::OperatorSource {
            text: TYPO.into(),
            generated: String::new(),
            attachment_uris: vec![],
            comment_ranges: None,
        },
    )
    .await;
}

/// Deliver structured source through the same queue, claim, event and ledger seams.
pub async fn answer_operator_source(
    orch: &Orchestrator,
    db: &LocalDb,
    job: &str,
    run: &str,
    session: &str,
    turn: &str,
    source: cairn_db::operator_deliveries::OperatorSource,
) {
    let (_, sequence) = deliver_operator_source(orch, db, job, run, session, turn, source).await;
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('answer-' || ?1,?2,?3,?4,?5 + 1,?6,'assistant',?7,NULL,?6)",
        params![
            job,
            run,
            session,
            turn,
            i64::from(sequence),
            now + 1,
            serde_json::json!({ "content": ABANDONED_ANSWER }).to_string()
        ],
    )
    .await
    .unwrap();

    orch.process_state
        .register_process(
            run.to_string(),
            RunHandle::test_handle(Some(session), Some(job)),
        )
        .unwrap();
    orch.process_state.transition_to_warm(run);
}

/// Record a real operator delivery without synthesizing an answer.
pub async fn deliver_operator_source(
    orch: &Orchestrator,
    db: &LocalDb,
    job: &str,
    run: &str,
    session: &str,
    turn: &str,
    source: cairn_db::operator_deliveries::OperatorSource,
) -> (String, i32) {
    let (sender, job_id) = (orch.clone(), job.to_string());
    let message = tokio::task::spawn_blocking(move || {
        crate::messages::queued::enqueue_idempotent_attributed(
            &sender.db.local,
            &job_id,
            &source.compose(),
            Delivery::Steer,
            &format!("typo-{job_id}"),
            &actor(),
            Some(&source),
        )
    })
    .await
    .unwrap()
    .unwrap();
    crate::messages::queued::claim_all_for_job_async(db, job)
        .await
        .unwrap();
    let event = crate::messages::transcript::insert_queued_user_event(
        orch,
        run,
        Some(session),
        &message,
        false,
    )
    .await
    .expect("the delivery is recorded");
    db.execute(
        "UPDATE events SET turn_id = ?1 WHERE id = ?2",
        params![turn, event.id.as_str()],
    )
    .await
    .unwrap();
    (event.id, event.sequence)
}

pub async fn edit_request(orch: &Orchestrator, job: &str, key: &str) -> ReplaceRequest {
    let (reader, job_id) = (orch.clone(), job.to_string());
    let editable = tokio::task::spawn_blocking(move || {
        get_editable_operator_delivery(&reader, &job_id, &actor())
    })
    .await
    .unwrap()
    .unwrap()
    .expect("the latest operator message is editable by its author");
    assert_eq!(editable.source, TYPO);
    ReplaceRequest {
        actor: actor(),
        job_id: job.into(),
        delivery_id: editable.delivery_id,
        expected_revision: editable.current_revision,
        expected_history_revision: editable.history_revision,
        idempotency_key: key.into(),
        source: CORRECTED.into(),
    }
}

/// Drive a replacement off the async runtime. A panic (an injected host crash)
/// is returned rather than propagated.
pub async fn replace(
    orch: &Orchestrator,
    request: ReplaceRequest,
) -> std::thread::Result<Result<ReplaceOutcome, String>> {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || catch_crash(|| replace_operator_delivery(&orch, request)))
        .await
        .unwrap()
}

/// The boot sweep a restarted host runs before readiness, at `boot_at`.
pub async fn boot_sweep(orch: &Orchestrator, boot_at: i64) {
    let sweeping = orch.clone();
    tokio::task::spawn_blocking(move || {
        crate::runs::queries::reconcile_stale_runs(
            &sweeping,
            sweeping.services.emitter.as_ref(),
            boot_at,
            &crate::agent_process::orphan::RecordingProcessTable::default(),
        )
    })
    .await
    .unwrap();
}

/// Crash the host right after `job`'s replacement installs, then boot a new
/// host over the same database and run its sweep. Returns the new host, its
/// backend guard, and the installed operation; nothing was admitted yet.
pub async fn crash_after_install(
    orch: Orchestrator,
    db: &LocalDb,
    prompts: &Arc<Mutex<Vec<String>>>,
    job: &str,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    ReplacementOperation,
) {
    crash_after_install_with(orch, db, prompts, job, 0).await
}

/// [`crash_after_install`], the new host's provider swallowing the input of
/// its first `swallowed_starts` starts.
async fn crash_after_install_with(
    mut orch: Orchestrator,
    db: &LocalDb,
    prompts: &Arc<Mutex<Vec<String>>>,
    job: &str,
    swallowed_starts: usize,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    ReplacementOperation,
) {
    let request = edit_request(&orch, job, "k").await;
    crash_at(&mut orch, job, LifecyclePoint::Installed);
    assert!(
        replace(&orch, request).await.is_err(),
        "the crash cut the replacement off"
    );
    let installed = operations(db, job).await.remove(0);
    assert_eq!(installed.stage, ReplacementStage::Installed);
    let run = installed.new_run_id.clone().unwrap();
    let turn = installed.new_turn_id.clone().unwrap();
    assert_eq!(
        one_text(db, "SELECT status FROM runs WHERE id = ?1", &run)
            .await
            .as_deref(),
        Some("starting")
    );
    assert_eq!(
        occurrences(&prompts.lock().unwrap(), CORRECTED),
        0,
        "nothing was admitted"
    );
    assert_eq!(
        user_events_with(db, job, CORRECTED).await,
        1,
        "the corrected bubble is visible"
    );

    let (booted, backend, _starts) = reboot_recording(&orch, prompts.clone(), 0, swallowed_starts);
    drop(orch);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    assert_eq!(
        one_text(db, "SELECT status FROM runs WHERE id = ?1", &run)
            .await
            .as_deref(),
        Some("starting"),
        "the boot sweep leaves the claimed run alone"
    );
    assert_eq!(
        one_text(db, "SELECT state FROM turns WHERE id = ?1", &turn)
            .await
            .as_deref(),
        Some("pending")
    );
    (booted, backend, installed)
}

pub async fn operations(db: &LocalDb, job: &str) -> Vec<ReplacementOperation> {
    let job = job.to_string();
    let ids = db
        .read(move |conn| {
            let job = job.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id FROM message_replacements WHERE job_id = ?1 ORDER BY created_at",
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
    let mut out = Vec::new();
    for id in ids {
        out.push(journal::operation(db, &id).await.unwrap().unwrap());
    }
    out
}

pub async fn count(db: &LocalDb, sql: &str, arg: &str) -> i64 {
    db.query_opt_i64(sql, params![arg])
        .await
        .unwrap()
        .unwrap_or(0)
}

pub async fn one_text(db: &LocalDb, sql: &str, arg: &str) -> Option<String> {
    db.query_opt_text(sql, (arg.to_string(),)).await.unwrap()
}

/// A reseeded run opens with its session boundary, then its seed, then (when
/// `trigger` names one) the persisted input carrying that text, and stamps all
/// of them with the run's own creation second, so the chronological order of
/// the opening batch is its sequence order.
pub async fn assert_opening_batch_shares_run_stamp(
    db: &LocalDb,
    run_id: &str,
    trigger: Option<&str>,
) {
    use cairn_core_base::storage::RowExt;
    let created = db
        .query_opt_i64("SELECT created_at FROM runs WHERE id = ?1", params![run_id])
        .await
        .unwrap()
        .expect("the launched run");
    let opening = db
        .query_all(
            "SELECT event_type, created_at, data FROM events WHERE run_id = ?1
               AND event_type IN ('system:session_boundary', 'user:seed', 'user', 'user:continuation')
             ORDER BY sequence",
            params![run_id],
            |row| Ok((row.text(0)?, row.i64(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    let shape: Vec<(&str, i64)> = opening.iter().map(|row| (row.0.as_str(), row.1)).collect();
    assert_eq!(
        shape.first().map(|row| row.0),
        Some("system:session_boundary"),
        "the boundary opens the run: {shape:?}"
    );
    let seed = shape
        .iter()
        .position(|row| row.0 == "user:seed")
        .unwrap_or_else(|| panic!("a reseeded run stores its seed: {shape:?}"));
    if let Some(needle) = trigger {
        let input = opening
            .iter()
            .position(|row| {
                row.0.starts_with("user") && row.0 != "user:seed" && row.2.contains(needle)
            })
            .unwrap_or_else(|| panic!("the trigger {needle:?} is persisted: {shape:?}"));
        assert!(seed < input, "the seed precedes the trigger: {shape:?}");
    }
    assert!(
        shape.iter().all(|row| row.1 == created),
        "run created at {created}: {shape:?}"
    );
}

/// `user` events carrying `needle`, across every run of the job.
pub async fn user_events_with(db: &LocalDb, job: &str, needle: &str) -> i64 {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM events e JOIN runs r ON r.id = e.run_id
         WHERE r.job_id = ?1 AND e.event_type = 'user' AND e.data LIKE '%' || ?2 || '%'",
        params![job, needle],
    )
    .await
    .unwrap()
    .unwrap_or(0)
}

/// Prompts the provider received, once at least `expect` carry `needle` (or a
/// few seconds pass), plus a settle window a second delivery would land in.
pub async fn prompts_with(
    prompts: &Mutex<Vec<String>>,
    needle: &str,
    expect: usize,
) -> Vec<String> {
    for _ in 0..500 {
        if occurrences(&prompts.lock().unwrap(), needle) >= expect {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    prompts.lock().unwrap().clone()
}

pub fn occurrences(prompts: &[String], needle: &str) -> usize {
    prompts
        .iter()
        .filter(|prompt| prompt.contains(needle))
        .count()
}

/// The correction reached the provider exactly once, alone: neither the typo
/// nor the abandoned answer travelled with it, there is one physical corrected
/// event and one installed operation, and the job's history is the successor.
pub async fn assert_delivered_once(
    db: &LocalDb,
    prompts: &Mutex<Vec<String>>,
    job: &str,
    installed: &ReplacementOperation,
) {
    let delivered = prompts_with(prompts, CORRECTED, 1).await;
    assert_eq!(
        occurrences(&delivered, CORRECTED),
        1,
        "one delivery of the correction: {delivered:#?}"
    );
    assert_eq!(
        occurrences(&delivered, TYPO),
        0,
        "the typo never reaches the provider"
    );
    assert_eq!(
        occurrences(&delivered, ABANDONED_ANSWER),
        0,
        "nor the abandoned answer"
    );
    assert_ne!(
        one_text(
            db,
            "SELECT state FROM turns WHERE id = ?1",
            installed.new_turn_id.as_deref().unwrap()
        )
        .await
        .as_deref(),
        Some("pending")
    );
    assert_eq!(
        user_events_with(db, job, CORRECTED).await,
        1,
        "one physical corrected event"
    );
    let operations = operations(db, job).await;
    assert_eq!(
        operations.len(),
        1,
        "recovery never creates another replacement"
    );
    assert_eq!(operations[0].stage, ReplacementStage::Installed);
    assert_eq!(
        one_text(db, "SELECT current_session_id FROM jobs WHERE id = ?1", job)
            .await
            .as_deref(),
        installed.new_session_id.as_deref()
    );
}

/// [`assert_delivered_once`], on the run installation pre-allocated: the launch
/// adopted it rather than inserting another.
pub async fn assert_adopted_once(
    db: &LocalDb,
    prompts: &Mutex<Vec<String>>,
    job: &str,
    installed: &ReplacementOperation,
) {
    assert_delivered_once(db, prompts, job, installed).await;
    let session = installed.new_session_id.as_deref().unwrap();
    let run = installed.new_run_id.as_deref().unwrap();
    assert_eq!(
        count(
            db,
            "SELECT COUNT(*) FROM runs WHERE session_id = ?1",
            session
        )
        .await,
        1,
        "the launch adopts the pre-allocated run rather than inserting another"
    );
    assert_eq!(
        one_text(db, "SELECT id FROM runs WHERE session_id = ?1", session)
            .await
            .as_deref(),
        Some(run)
    );
    assert_ne!(
        one_text(db, "SELECT status FROM runs WHERE id = ?1", run)
            .await
            .as_deref(),
        Some("starting"),
        "the adopted run started"
    );
}

/// The request of the job's first turn: active history before the edited
/// message, so the safe prefix a fresh start is seeded from carries it.
pub const FIRST_REQUEST: &str = "build the feature";

pub use crate::runs::queries::restart_resume_tests::Recorded;

/// [`crash_after_install`], then the next host's launch of the installed turn
/// spawns a provider process and the host dies before writing its input: the
/// turn is running on its adopted run and the provider received nothing.
/// Returns that host.
pub async fn crash_after_install_running(
    orch: Orchestrator,
    db: &LocalDb,
    job: &str,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    ReplacementOperation,
) {
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let (booted, backend, installed) = crash_after_install_with(orch, db, &prompts, job, 1).await;
    resume(&booted).await;
    let turn = installed.new_turn_id.clone().unwrap();
    let mut state = None;
    for _ in 0..500 {
        state = one_text(db, "SELECT state FROM turns WHERE id = ?1", &turn).await;
        if state.as_deref() == Some("running") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(
        state.as_deref(),
        Some("running"),
        "the installed turn is running when the host dies"
    );
    assert!(
        prompts.lock().unwrap().is_empty(),
        "the provider received no input"
    );
    finish_running_launch(&booted, db, installed.new_run_id.as_deref().unwrap()).await;
    (booted, backend, installed)
}

/// A running turn is published before admission becomes active. The next
/// boot would preserve a still-starting launch rather than interrupt its turn.
async fn finish_running_launch(orch: &Orchestrator, db: &LocalDb, run: &str) {
    let lanes = orch.private_lanes.clone();
    tokio::task::spawn_blocking(move || lanes.wait_for_passes())
        .await
        .unwrap();
    assert!(
        !cairn_core_base::storage::pending_launch_run_ids(db)
            .await
            .unwrap()
            .contains(run),
        "the running turn's launch is no longer pending admission"
    );
}

/// Crash `host` and boot its successor over the same database: the stale-run
/// sweep, then the restart pass. The successor's provider refuses its first
/// `refused_starts` starts and records the prompt and start of the rest.
pub async fn crash_and_restart(
    host: Orchestrator,
    refused_starts: usize,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    Recorded<String>,
    Recorded<crate::backends::SessionStart>,
    RestartResumeSummary,
) {
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let (booted, backend, starts) = reboot_recording(&host, prompts.clone(), refused_starts, 0);
    drop(host);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    let summary = resume(&booted).await;
    (booted, backend, prompts, starts, summary)
}

async fn insert_run_event(
    db: &LocalDb,
    run: &str,
    id: String,
    event_type: &str,
    data: serde_json::Value,
    parent_tool_use_id: Option<&str>,
) {
    let now = chrono::Utc::now().timestamp();
    let sequence = 10_000
        + db.query_opt_i64("SELECT COUNT(*) FROM events", ())
            .await
            .unwrap()
            .unwrap_or(0);
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         SELECT ?1, r.id, r.session_id, (SELECT t.id FROM turns t WHERE t.run_id = r.id), ?2, ?3, ?4, ?5, ?6, ?3
           FROM runs r WHERE r.id = ?7",
        params![
            id.as_str(),
            sequence,
            now,
            event_type,
            data.to_string(),
            parent_tool_use_id,
            run
        ],
    )
    .await
    .unwrap();
}

/// Rows on `run` that prove nothing reached the model: what the host writes
/// itself (a synthetic tool result, a result error, a system error, Codex's
/// init), an API error the provider reported as an assistant message, and a
/// subagent's message.
pub async fn host_only_rows(db: &LocalDb, run: &str) {
    let rows: [(&str, serde_json::Value, Option<&str>); 6] = [
        (
            "tool_result",
            serde_json::json!({ "toolUseId": "toolu_host", "content": "synthetic" }),
            None,
        ),
        (
            "result:error",
            serde_json::json!({ "content": "error_during_execution" }),
            None,
        ),
        (
            "system:error",
            serde_json::json!({ "content": "the provider exited" }),
            None,
        ),
        (
            "system:init",
            serde_json::json!({ "content": "thread started" }),
            None,
        ),
        (
            "assistant",
            serde_json::json!({ "content": "API Error: overloaded", "raw": { "is_api_error_message": true } }),
            None,
        ),
        (
            "assistant",
            serde_json::json!({ "content": "a subagent's reply" }),
            Some("toolu_task"),
        ),
    ];
    for (index, (event_type, data, parent)) in rows.into_iter().enumerate() {
        insert_run_event(
            db,
            run,
            format!("host-{run}-{index}"),
            event_type,
            data,
            parent,
        )
        .await;
    }
}

/// The model answered on `run`: a top-level assistant row, and the provider
/// conversation's handle confirmed on its session.
pub async fn model_answer(db: &LocalDb, run: &str) {
    insert_run_event(
        db,
        run,
        format!("answer-{run}"),
        "assistant",
        serde_json::json!({ "content": "the model answered the correction" }),
        None,
    )
    .await;
    db.execute(
        "UPDATE sessions SET backend_id = COALESCE(backend_id, 'handle-' || id)
          WHERE id = (SELECT session_id FROM runs WHERE id = ?1)",
        params![run],
    )
    .await
    .unwrap();
}

/// Correction-recovery turns the job's restarts created.
pub async fn recovery_turns(db: &LocalDb, job: &str) -> i64 {
    count(
        db,
        "SELECT COUNT(*) FROM turns WHERE job_id = ?1 AND start_reason = 'correction_recovery'",
        job,
    )
    .await
}

/// The restart pass recovered `installed`'s correction exactly once, fresh: one
/// new provider start (never a resume) on a session none of `earlier` is,
/// whose prompt carries the safe prefix and the correction once and neither
/// the typo nor the abandoned answer; one physical corrected event, one
/// operation, and the newest correction-recovery turn started on that
/// session. Returns the recovery turn's run.
pub async fn assert_recovered_once(
    db: &LocalDb,
    prompts: &Mutex<Vec<String>>,
    starts: &Mutex<Vec<crate::backends::SessionStart>>,
    job: &str,
    earlier: &[&str],
) -> String {
    let delivered = prompts_with(prompts, CORRECTED, 1).await;
    if delivered.len() != 1 {
        panic!(
            "one launch: {delivered:#?}\n{}",
            recovery_snapshot(db, job).await
        );
    }
    assert_eq!(occurrences(&delivered, CORRECTED), 1, "{delivered:#?}");
    assert_eq!(occurrences(&delivered, TYPO), 0, "the typo never returns");
    assert_eq!(
        occurrences(&delivered, ABANDONED_ANSWER),
        0,
        "nor the abandoned answer"
    );
    assert_eq!(
        occurrences(&delivered, FIRST_REQUEST),
        1,
        "the fresh start is seeded from the safe prefix: {delivered:#?}"
    );
    assert_eq!(starts.lock().unwrap().len(), 1);
    assert!(
        !any_native_resume(starts),
        "a conversation that may hold the correction unanswered is never resumed"
    );
    let session = one_text(db, "SELECT current_session_id FROM jobs WHERE id = ?1", job)
        .await
        .unwrap();
    assert!(
        !earlier.contains(&session.as_str()),
        "recovery rotated onto a successor session"
    );
    let recovery = one_text(
        db,
        "SELECT id || '|' || session_id || '|' || state || '|' || COALESCE(run_id, '') FROM turns t
          WHERE job_id = ?1 AND start_reason = 'correction_recovery'
            AND NOT EXISTS (SELECT 1 FROM turns n WHERE n.predecessor_id = t.id
                              AND n.start_reason = 'correction_recovery')",
        job,
    )
    .await
    .expect("the restart created a correction-recovery turn");
    let fields: Vec<&str> = recovery.split('|').collect();
    assert_eq!(fields[1], session, "the rotation adopted the recovery turn");
    assert_ne!(fields[2], "pending", "the recovery turn started");
    assert_eq!(
        one_text(db, "SELECT session_id FROM runs WHERE id = ?1", fields[3])
            .await
            .as_deref(),
        Some(session.as_str())
    );
    assert_eq!(
        user_events_with(db, job, CORRECTED).await,
        1,
        "one physical corrected event"
    );
    let operations = operations(db, job).await;
    assert_eq!(
        operations.len(),
        1,
        "recovery never creates another replacement"
    );
    assert_eq!(operations[0].stage, ReplacementStage::Installed);
    fields[3].to_string()
}

/// The durable state a failed recovery assertion reports: the job's status and
/// head, every turn, run, admission request and replacement of the job.
pub async fn recovery_snapshot(db: &LocalDb, job: &str) -> String {
    const ROWS: [(&str, &str); 5] = [
        (
            "job",
            "SELECT status || ' head_turn=' || COALESCE(head_turn, '-') || ' current_turn=' || COALESCE(current_turn_id, '-') || ' current_session=' || COALESCE(current_session_id, '-') FROM jobs WHERE id = ?1",
        ),
        (
            "turns",
            "SELECT group_concat(id || ' session=' || session_id || ' seq=' || sequence || ' ' || state || ' start=' || COALESCE(start_reason, '-') || ' end=' || COALESCE(end_reason, '-') || ' run=' || COALESCE(run_id, '-') || ' pred=' || COALESCE(predecessor_id, '-') || ' created=' || created_at || ' ended=' || COALESCE(ended_at, '-') || ' failure=' || COALESCE(failure_reason, '-'), char(10)) FROM turns WHERE job_id = ?1",
        ),
        (
            "runs",
            "SELECT group_concat(id || ' session=' || COALESCE(session_id, '-') || ' ' || status || ' exit=' || COALESCE(exit_reason, '-'), char(10)) FROM runs WHERE job_id = ?1",
        ),
        (
            "admission",
            "SELECT group_concat(r.request_id || ' ' || r.state || ' run=' || p.run_id || ' turn=' || p.turn_id || ' failure=' || COALESCE(r.failure_detail, '-'), char(10)) FROM runtime_admission_requests r JOIN prepared_ordinary_launches p ON p.request_id = r.request_id WHERE p.job_id = ?1",
        ),
        (
            "replacements",
            "SELECT group_concat(id || ' ' || stage || ' turn=' || COALESCE(new_turn_id, '-') || ' run=' || COALESCE(new_run_id, '-'), char(10)) FROM message_replacements WHERE job_id = ?1",
        ),
    ];
    let mut snapshot = String::new();
    for (label, sql) in ROWS {
        let rows = one_text(db, sql, job).await.unwrap_or_else(|| "-".into());
        snapshot.push_str(&format!("{label}:\n{rows}\n"));
    }
    snapshot
}

/// Queue operator `text` for `job`'s next turn, with its ledger source.
pub async fn queue_operator_message(orch: &Orchestrator, job: &str, text: &str) {
    let (sender, job_id, text) = (orch.clone(), job.to_string(), text.to_string());
    tokio::task::spawn_blocking(move || {
        let source = cairn_db::operator_deliveries::OperatorSource {
            text: text.clone(),
            generated: String::new(),
            attachment_uris: vec![],
            comment_ranges: None,
        };
        crate::messages::queued::enqueue_idempotent_attributed(
            &sender.db.local,
            &job_id,
            &source.compose(),
            Delivery::Queue,
            &format!("queued-{job_id}"),
            &actor(),
            Some(&source),
        )
    })
    .await
    .unwrap()
    .unwrap();
}

/// The operator's Stop on `job`.
pub async fn operator_stop(orch: &Orchestrator, job: &str) {
    let (stopper, job_id) = (orch.clone(), job.to_string());
    tokio::task::spawn_blocking(move || {
        crate::orchestrator::lifecycle::operator_stop_job(
            &stopper,
            &job_id,
            crate::orchestrator::lifecycle::StopOrigin::StopButton,
        )
    })
    .await
    .unwrap()
    .unwrap();
}

/// `job`'s replacement installs and the host dies before admitting it. The
/// next host, still inside startup recovery, runs its sweep; its restart pass
/// only follows readiness, so an addressed wake is what launches the installed
/// turn, and that launch waits in admission until readiness. Returns that host,
/// its backend guard and the installed operation.
pub async fn correction_control_queued(
    mut orch: Orchestrator,
    db: &LocalDb,
    prompts: &Arc<Mutex<Vec<String>>>,
    job: &str,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    ReplacementOperation,
) {
    let request = edit_request(&orch, job, "queued").await;
    crash_at(&mut orch, job, LifecyclePoint::Installed);
    assert!(replace(&orch, request).await.is_err());
    let installed = operations(db, job).await.remove(0);
    assert_eq!(installed.stage, ReplacementStage::Installed);
    let (booted, backend) =
        crate::runs::queries::restart_resume_tests::reboot_in_recovery(&orch, prompts.clone());
    drop(orch);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    let (waker, job_id) = (booted.clone(), job.to_string());
    let woken = tokio::task::spawn_blocking(move || {
        crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &waker,
            &job_id,
            None,
            None,
            None,
        )
        .map(|run| run.id)
    })
    .await
    .unwrap();
    assert_eq!(
        woken.as_deref().ok(),
        installed.new_run_id.as_deref(),
        "the wake launches the installed turn on its pre-allocated run: {woken:?}"
    );
    assert_eq!(
        correction_control_queued_launches(db, job).await,
        1,
        "the correction's launch waits in admission"
    );
    assert_eq!(occurrences(&prompts.lock().unwrap(), CORRECTED), 0);
    (booted, backend, installed)
}

/// `job`'s launches waiting in admission.
pub async fn correction_control_queued_launches(db: &LocalDb, job: &str) -> i64 {
    count(
        db,
        "SELECT COUNT(*) FROM runtime_admission_requests r
           JOIN prepared_ordinary_launches p ON p.request_id = r.request_id
          WHERE p.job_id = ?1 AND r.state = 'queued'",
        job,
    )
    .await
}

/// Startup recovery ends: readiness opens and admission promotes what it held.
pub async fn correction_control_ready(orch: &Orchestrator) {
    let ready = orch.clone();
    tokio::task::spawn_blocking(move || {
        ready.mark_startup_recovery_ready();
        crate::execution::jobs::promote_private_lanes_for_test(&ready);
    })
    .await
    .unwrap();
}

/// An edit of `job`'s latest operator message, whose current text is
/// `current`, to `text`.
pub async fn correction_control_edit(
    orch: &Orchestrator,
    job: &str,
    key: &str,
    current: &str,
    text: &str,
) -> ReplaceRequest {
    let (reader, job_id) = (orch.clone(), job.to_string());
    let editable = tokio::task::spawn_blocking(move || {
        get_editable_operator_delivery(&reader, &job_id, &actor())
    })
    .await
    .unwrap()
    .unwrap()
    .expect("the latest operator message is editable by its author");
    assert_eq!(editable.source, current);
    ReplaceRequest {
        actor: actor(),
        job_id: job.into(),
        delivery_id: editable.delivery_id,
        expected_revision: editable.current_revision,
        expected_history_revision: editable.history_revision,
        idempotency_key: key.into(),
        source: text.into(),
    }
}

/// The operator sends `text` to `job` the way a send reaches an idle job: the
/// message is queued with its ledger source, then the job is nudged.
pub async fn correction_control_send(
    orch: &Orchestrator,
    job: &str,
    text: &str,
) -> Result<String, String> {
    let (sender, job_id, text) = (orch.clone(), job.to_string(), text.to_string());
    tokio::task::spawn_blocking(move || {
        let source = cairn_db::operator_deliveries::OperatorSource {
            text,
            generated: String::new(),
            attachment_uris: vec![],
            comment_ranges: None,
        };
        crate::messages::queued::enqueue_idempotent_attributed(
            &sender.db.local,
            &job_id,
            &source.compose(),
            Delivery::Queue,
            &format!("sent-{job_id}"),
            &actor(),
            Some(&source),
        )
        .unwrap();
        crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &sender,
            &job_id,
            None,
            None,
            None,
        )
        .map(|run| run.id)
    })
    .await
    .unwrap()
}

/// The operator's "resume from digest" on `job`: a forced reseed.
pub async fn correction_control_digest_resume(
    orch: &Orchestrator,
    job: &str,
) -> Result<String, String> {
    let (resumer, job_id) = (orch.clone(), job.to_string());
    tokio::task::spawn_blocking(move || {
        crate::execution::jobs::resume_job_from_digest(&resumer, &job_id, None).map(|run| run.id)
    })
    .await
    .unwrap()
}

/// Wakes that carry no restart authority: an Addressed nudge with nothing to
/// deliver, and a System wake carrying a host notice. Returns each launch's
/// run or refusal.
pub async fn correction_control_wakes(
    orch: &Orchestrator,
    job: &str,
) -> Vec<Result<String, String>> {
    let (waker, job_id) = (orch.clone(), job.to_string());
    tokio::task::spawn_blocking(move || {
        [
            (crate::execution::jobs::WakeCause::Addressed, None),
            (
                crate::execution::jobs::WakeCause::System,
                Some("check results landed"),
            ),
        ]
        .into_iter()
        .map(|(cause, message)| {
            let message = message.map(crate::execution::jobs::ResumeMessage::cairn);
            crate::execution::jobs::continue_job_impl(cause, &waker, &job_id, message, None, None)
                .map(|run| run.id)
        })
        .collect()
    })
    .await
    .unwrap()
}

/// What a restart pass must recover from a chain of installed corrections.
pub struct NewestRecovery<'a> {
    /// The newest installed correction.
    pub operation: &'a ReplacementOperation,
    /// The newest correction's text.
    pub text: &'a str,
    /// Texts the newest correction superseded.
    pub superseded: &'a [&'a str],
    /// How many replacement operations the job holds.
    pub installed: usize,
}

/// The restart pass recovered the newest correction exactly once and fresh,
/// and nothing of the superseded texts: one start (never a resume) on a
/// session past the newest correction's, seeded from the safe prefix; each
/// text still one raw event, never stored again; and no operation beyond the
/// installed count.
pub async fn assert_newest_recovered_once(
    db: &LocalDb,
    prompts: &Mutex<Vec<String>>,
    starts: &Mutex<Vec<crate::backends::SessionStart>>,
    job: &str,
    expected: NewestRecovery<'_>,
) {
    let NewestRecovery {
        operation: newest,
        text: newest_text,
        superseded,
        installed,
    } = expected;
    let delivered = prompts_with(prompts, newest_text, 1).await;
    assert_eq!(delivered.len(), 1, "one launch: {delivered:#?}");
    assert_eq!(occurrences(&delivered, newest_text), 1, "{delivered:#?}");
    for text in superseded {
        assert_eq!(
            occurrences(&delivered, text),
            0,
            "a superseded message never returns: {delivered:#?}"
        );
    }
    assert_eq!(occurrences(&delivered, ABANDONED_ANSWER), 0);
    assert_eq!(
        occurrences(&delivered, FIRST_REQUEST),
        1,
        "the fresh start is seeded from the safe prefix: {delivered:#?}"
    );
    assert_eq!(starts.lock().unwrap().len(), 1);
    assert!(!any_native_resume(starts));
    let session = one_text(db, "SELECT current_session_id FROM jobs WHERE id = ?1", job)
        .await
        .unwrap();
    assert_ne!(
        Some(session.as_str()),
        newest.new_session_id.as_deref(),
        "recovery rotated past the newest correction's session"
    );
    assert_eq!(
        one_text(
            db,
            "SELECT session_id || '|' || state FROM turns
              WHERE job_id = ?1 AND start_reason = 'correction_recovery'
              ORDER BY created_at DESC, sequence DESC LIMIT 1",
            job,
        )
        .await
        .and_then(|row| row
            .split_once('|')
            .map(|(s, state)| (s.to_string(), state.to_string())))
        .map(|(s, state)| (s == session, state != "pending")),
        Some((true, true)),
        "the newest correction-recovery turn started on the rotated session"
    );
    for text in std::iter::once(&newest_text).chain(superseded) {
        assert_eq!(
            user_events_with(db, job, text).await,
            1,
            "{text} stays one raw event"
        );
    }
    let operations = operations(db, job).await;
    assert_eq!(
        operations.len(),
        installed,
        "recovery never creates another replacement"
    );
    assert!(operations
        .iter()
        .all(|operation| operation.stage == ReplacementStage::Installed));
}

/// An operator send accepted after reservation, before the head is stopped,
/// fails the edit with its draft and leaves the old history active. The fence
/// keeps the send from launching behind the edit; it is delivered once, by
/// ordinary delivery, after the failed replacement lifts the fence.
#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_send_between_reserve_and_stop_fails_the_edit_and_is_delivered_once() {
    const LATER: &str = "and add a regression test";
    let job = "edit-send";
    let (mut orch, db, prompts, _starts, _backend) =
        host_recording("replacement-send", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let request = edit_request(&orch, job, "k").await;

    let fenced_launch = Arc::new(Mutex::new(None));
    let observed = fenced_launch.clone();
    let sender = orch.clone();
    hook(&mut orch, job, LifecyclePoint::Reserved, move || {
        crate::messages::queued::enqueue_idempotent_attributed(
            &sender.db.local,
            "edit-send",
            LATER,
            Delivery::Queue,
            "later",
            &actor(),
            None,
        )
        .unwrap();
        // The send's own nudge, while the reservation's fence is up.
        *observed.lock().unwrap() = Some(crate::execution::jobs::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &sender,
            "edit-send",
            None,
            None,
            None,
        ));
    });

    let outcome = replace(&orch, request).await.unwrap().unwrap();
    assert_eq!(outcome.stage, ReplacementStage::Failed, "{outcome:?}");
    assert_eq!(outcome.failure_code.as_deref(), Some("send_conflict"));
    assert_eq!(
        outcome.draft.as_deref(),
        Some(CORRECTED),
        "the draft is returned"
    );
    assert!(
        fenced_launch
            .lock()
            .unwrap()
            .as_ref()
            .expect("the send was nudged")
            .is_err(),
        "the send does not launch while the reservation is fenced"
    );
    assert!(!launch_fenced(job));

    let delivered = prompts_with(&prompts, LATER, 1).await;
    assert_eq!(occurrences(&delivered, LATER), 1, "{delivered:#?}");
    assert_eq!(
        occurrences(&delivered, CORRECTED),
        0,
        "the failed draft is never sent"
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            job
        )
        .await
        .as_deref(),
        Some("s-edit-send"),
        "no history switch"
    );
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 0);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM sessions WHERE job_id = ?1", job).await,
        1
    );

    let (reader, job_id) = (orch.clone(), job.to_string());
    let pending = tokio::task::spawn_blocking(move || {
        get_pending_operator_replacement(&reader, &job_id, &actor())
    })
    .await
    .unwrap()
    .unwrap()
    .expect("the failed draft stays recoverable");
    assert_eq!(
        (pending.stage, pending.draft.as_str()),
        (ReplacementStage::Failed, CORRECTED)
    );
}

/// The host dies after reservation, before installation. The next boot fails the
/// operation, keeps its draft recoverable and the old history active, sends
/// nothing on its own, and the message is editable again from scratch.
#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_reserve_before_install_fails_on_boot_and_keeps_the_draft() {
    let job = "edit-crash-reserved";
    let (mut orch, db, prompts, _starts, _backend) =
        host_recording("replacement-crash-reserved", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    let request = edit_request(&orch, job, "k").await;
    crash_at(&mut orch, job, LifecyclePoint::Reserved);

    assert!(replace(&orch, request).await.is_err());
    assert!(
        !launch_fenced(job),
        "the fence is process-local and dies with the host"
    );
    let reserved = operations(&db, job).await.remove(0);
    assert_eq!(reserved.stage, ReplacementStage::Reserved);

    let (booted, _rebooted_backend) = reboot(&orch, prompts.clone());
    drop(orch);
    boot_sweep(&booted, reserved.created_at + 1).await;
    resume(&booted).await;

    let failed = operations(&db, job).await.remove(0);
    assert_eq!(
        (failed.stage, failed.failure_code.as_deref()),
        (ReplacementStage::Failed, Some("restart_before_install"))
    );
    assert_eq!(
        one_text(
            &db,
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            job
        )
        .await
        .as_deref(),
        Some("s-edit-crash-reserved"),
        "the old history stays active"
    );
    assert_eq!(user_events_with(&db, job, CORRECTED).await, 0);
    let delivered = prompts_with(&prompts, CORRECTED, 0).await;
    assert_eq!(
        occurrences(&delivered, CORRECTED),
        0,
        "a reservation is never resent automatically"
    );

    let (reader, job_id) = (booted.clone(), job.to_string());
    let (pending, editable) = tokio::task::spawn_blocking(move || {
        (
            get_pending_operator_replacement(&reader, &job_id, &actor()),
            get_editable_operator_delivery(&reader, &job_id, &actor()),
        )
    })
    .await
    .unwrap();
    let pending = pending.unwrap().expect("the draft survives the restart");
    assert_eq!(pending.draft, CORRECTED);
    assert_eq!(
        editable.unwrap().map(|editable| editable.delivery_id),
        Some(failed.target_delivery_id),
        "a fresh edit can start over"
    );
}

/// A job served by a stateless HTTP backend offers no Edit, and a direct
/// replacement request is refused before anything is reserved: the draft comes
/// back, and no journal row, session, event or ledger row is written.
#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stateless_backend_offers_no_edit_and_refuses_a_direct_replacement() {
    let job = "edit-stateless";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-stateless", false).await;
    job_with_answered_message(&orch, &db, job, 1).await;
    // Editable while Claude serves the session, so only the backend differs.
    let request = edit_request(&orch, job, "k").await;
    db.execute(
        "UPDATE sessions SET backend = 'openrouter' WHERE id = ?1",
        params!["s-edit-stateless"],
    )
    .await
    .unwrap();
    const EVENTS: &str =
        "SELECT COUNT(*) FROM events e JOIN runs r ON r.id = e.run_id WHERE r.job_id = ?1";
    let before = (
        count(&db, EVENTS, job).await,
        count(
            &db,
            "SELECT COUNT(*) FROM operator_deliveries WHERE job_id = ?1",
            job,
        )
        .await,
    );

    let (reader, job_id) = (orch.clone(), job.to_string());
    let editable = tokio::task::spawn_blocking(move || {
        get_editable_operator_delivery(&reader, &job_id, &actor())
    })
    .await
    .unwrap()
    .unwrap();
    assert!(editable.is_none(), "no Edit on a stateless backend");

    let outcome = replace(&orch, request).await.unwrap().unwrap();
    assert_eq!(
        outcome,
        ReplaceOutcome {
            operation_id: None,
            stage: ReplacementStage::Failed,
            failure_code: Some(ReplacementConflict::UnsupportedBackend.code().to_string()),
            draft: Some(CORRECTED.to_string()),
        }
    );
    assert!(operations(&db, job).await.is_empty(), "nothing reserved");
    assert!(!launch_fenced(job));
    assert_eq!(
        (
            count(&db, EVENTS, job).await,
            count(
                &db,
                "SELECT COUNT(*) FROM operator_deliveries WHERE job_id = ?1",
                job,
            )
            .await,
        ),
        before,
        "raw rows are untouched"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM sessions WHERE job_id = ?1", job).await,
        1
    );
    assert_eq!(occurrences(&prompts.lock().unwrap(), CORRECTED), 0);
}

/// The newest correction-recovery turn of `job`, the one no later recovery
/// turn succeeds (whole-second `created_at` ties across rotated sessions,
/// whose `sequence` restarts): `(id, state, end_reason or "-", run_id or "-",
/// session_id)`.
pub async fn recovery_control_newest(db: &LocalDb, job: &str) -> Option<[String; 5]> {
    let row = one_text(
        db,
        "SELECT id || '|' || state || '|' || COALESCE(end_reason, '-') || '|' || COALESCE(run_id, '-') || '|' || session_id
           FROM turns t WHERE job_id = ?1 AND start_reason = 'correction_recovery'
            AND NOT EXISTS (SELECT 1 FROM turns n WHERE n.predecessor_id = t.id
                              AND n.start_reason = 'correction_recovery')",
        job,
    )
    .await?;
    let fields: Vec<String> = row.split('|').map(str::to_string).collect();
    Some(fields.try_into().unwrap())
}

/// Boot a successor of `host` whose restart pass dies the moment it commits
/// `job`'s correction-recovery turn: after the turn exists, before the launch
/// rotates the session, binds a run, or arms the guard that would unwind the
/// turn on failure. Asserts the durable state that crash leaves and returns the
/// dead host (to boot the next one from), its backend guard, and the turn.
pub async fn recovery_control_crash_after_recovery_turn(
    host: Orchestrator,
    db: &LocalDb,
    job: &str,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    String,
) {
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let (mut booted, backend, starts) = reboot_recording(&host, prompts.clone(), 0, 0);
    drop(host);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    let session = one_text(db, "SELECT current_session_id FROM jobs WHERE id = ?1", job)
        .await
        .unwrap();
    const SESSIONS: &str = "SELECT COUNT(*) FROM sessions WHERE job_id = ?1";
    let sessions = count(db, SESSIONS, job).await;
    crash_at(&mut booted, job, LifecyclePoint::RecoveryTurnCommitted);
    let resuming = booted.clone();
    let crashed = tokio::task::spawn_blocking(move || {
        catch_crash(|| {
            crate::runs::queries::resume_jobs_interrupted_by_restart(
                &resuming,
                crate::runs::queries::restart_resume_tests::BOOT_AT,
            )
        })
    })
    .await
    .unwrap();
    assert!(crashed.is_err(), "the crash cut the restart pass off");

    let [turn, state, end_reason, run, turn_session] = recovery_control_newest(db, job)
        .await
        .expect("the restart pass committed a correction-recovery turn");
    assert_eq!(
        (state.as_str(), end_reason.as_str(), run.as_str()),
        ("pending", "-", "-"),
        "the recovery turn is pending and unbound"
    );
    assert_eq!(turn_session, session, "no rotation adopted it");
    assert_eq!(
        one_text(
            db,
            "SELECT current_turn_id || '|' || current_session_id FROM jobs WHERE id = ?1",
            job
        )
        .await,
        Some(format!("{turn}|{session}")),
        "the job's head is the recovery turn, on the session it was created on"
    );
    assert_eq!(
        count(db, SESSIONS, job).await,
        sessions,
        "no successor session was minted"
    );
    assert!(prompts.lock().unwrap().is_empty() && starts.lock().unwrap().is_empty());
    (booted, backend, turn)
}

/// The rotation a recovery launch makes moves its pending head turn onto the
/// successor in the rotation's own transaction. Asked to adopt `stale_turn`,
/// which is not `job`'s pending head, it rolls back whole: no successor
/// session, the job still on its session and head, the predecessor unchanged.
pub async fn recovery_control_assert_adoption_rolls_back(
    db: &LocalDb,
    job: &str,
    stale_turn: &str,
) {
    let session_id = one_text(db, "SELECT current_session_id FROM jobs WHERE id = ?1", job)
        .await
        .unwrap();
    let session = crate::sessions::queries::get(db, &session_id)
        .await
        .unwrap();
    let before = recovery_control_rotation_state(db, job, &session_id, stale_turn).await;
    let silent = CapturingEmitter::new();
    let rotated = crate::sessions::queries::rotate_job_session_with_backend(
        db,
        &session,
        job,
        &session.backend,
        crate::sessions::queries::RotationReason::MessageReplacement,
        Some(crate::sessions::queries::RotationCommit {
            adopt_pending_turn: Some(stale_turn.to_string()),
            ..Default::default()
        }),
        &silent,
    )
    .await;
    assert!(
        rotated
            .as_ref()
            .is_err_and(|error| error.contains("rotation rolled back")),
        "{:?}",
        rotated.map(|session| session.id)
    );
    assert_eq!(
        recovery_control_rotation_state(db, job, &session_id, stale_turn).await,
        before,
        "nothing of the rotation remains"
    );
}

/// What a rotation of `job` off `session` adopting `turn` would change.
async fn recovery_control_rotation_state(
    db: &LocalDb,
    job: &str,
    session: &str,
    turn: &str,
) -> (i64, Option<String>, Option<String>, Option<String>) {
    (
        count(db, "SELECT COUNT(*) FROM sessions WHERE job_id = ?1", job).await,
        one_text(
            db,
            "SELECT current_session_id || '|' || COALESCE(current_turn_id, '-') FROM jobs WHERE id = ?1",
            job,
        )
        .await,
        one_text(
            db,
            "SELECT status || '|' || COALESCE(replaced_by_id, '-') FROM sessions WHERE id = ?1",
            session,
        )
        .await,
        one_text(
            db,
            "SELECT session_id || '|' || state || '|' || sequence FROM turns WHERE id = ?1",
            turn,
        )
        .await,
    )
}

/// Boot a successor of `host` whose provider swallows the input of its first
/// start: the restart pass's recovery launch spawns its process and the host
/// dies before writing the prompt. Returns once that recovery turn is running,
/// with the new host, its backend guard and the recovery turn's session.
pub async fn recovery_control_restart_swallowing(
    host: Orchestrator,
    db: &LocalDb,
    job: &str,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    String,
) {
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let (booted, backend, starts) = reboot_recording(&host, prompts.clone(), 0, 1);
    drop(host);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    let summary = resume(&booted).await;
    assert_eq!(summary.admitted, 1, "{summary:?}");
    let mut newest = None;
    for _ in 0..500 {
        newest = recovery_control_newest(db, job).await;
        if newest.as_ref().is_some_and(|turn| turn[1] == "running") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let [_, state, _, run, session] = newest.expect("a recovery turn exists");
    assert_eq!(
        state, "running",
        "the recovery turn is running when the host dies"
    );
    assert_eq!(
        one_text(db, "SELECT session_id FROM runs WHERE id = ?1", &run)
            .await
            .as_deref(),
        Some(session.as_str())
    );
    assert!(
        prompts.lock().unwrap().is_empty() && starts.lock().unwrap().is_empty(),
        "the provider received no input"
    );
    finish_running_launch(&booted, db, &run).await;
    (booted, backend, session)
}

/// Crash `host` and boot its successor over the same database through the
/// stale-run sweep only, so the interrupted turns are settled and the restart
/// pass has not run yet. Returns the new host, its backend guard, and what its
/// provider records.
pub async fn recovery_control_reboot_swept(
    host: Orchestrator,
) -> (
    Orchestrator,
    crate::orchestrator::session::OrchestratorTestSessionBackend,
    Recorded<String>,
) {
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let (booted, backend, _starts) = reboot_recording(&host, prompts.clone(), 0, 0);
    drop(host);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    (booted, backend, prompts)
}

/// `links` interrupted correction-recovery links that never got a run, each
/// succeeding the last from `from` (on `from`'s session); the newest becomes
/// the job's head. Returns the link ids, oldest first.
pub async fn recovery_control_interrupted_links(
    db: &LocalDb,
    job: &str,
    from: &str,
    links: usize,
) -> Vec<String> {
    let mut ids = Vec::with_capacity(links);
    let mut predecessor = from.to_string();
    for link in 0..links {
        let id = format!("{job}-link-{link}");
        db.execute(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,predecessor_id,created_at,started_at,ended_at,updated_at)
             SELECT ?1, t.session_id, NULL, t.job_id, t.sequence + 1 + ?2, 'cancelled', 'correction_recovery', 'host_restart', ?3,
                    t.created_at, NULL, t.created_at, t.created_at
               FROM turns t WHERE t.id = ?4",
            params![id.as_str(), link as i64, predecessor.as_str(), from],
        )
        .await
        .unwrap();
        predecessor = id.clone();
        ids.push(id);
    }
    db.execute(
        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2",
        params![predecessor.as_str(), job],
    )
    .await
    .unwrap();
    ids
}

/// What the boot restart pass finds resuming `head` of `job`: `current`,
/// `blocked`, `stale` or `none`, or the walk's error (a cycle, the bound).
pub async fn recovery_control_restart_binding(
    db: &LocalDb,
    job: &str,
    head: &str,
) -> Result<&'static str, String> {
    let (job, head) = (job.to_string(), head.to_string());
    db.read(move |conn| {
        let (job, head) = (job.clone(), head.clone());
        Box::pin(async move { journal::correction_for_restart_conn(conn, &job, &head).await })
    })
    .await
    .map(|binding| match binding {
        Some(journal::CorrectionBinding::Current(_)) => "current",
        Some(journal::CorrectionBinding::Blocked) => "blocked",
        Some(journal::CorrectionBinding::Stale) => "stale",
        None => "none",
    })
    .map_err(|error| error.to_string())
}

/// Thread session `job`, of thread `thread-{job}`, that has never run, and the
/// opening `TYPO` a person sent it, delivered as a never-run thread's first
/// message is: its marked `messages` row, then the attention delivery's launch
/// carrying it on its own `user` event, with no push. `verified` attributes it
/// to the operator; otherwise nobody verified the sender. `framing` is text the
/// wake put ahead of what the launch carried. Returns the message id.
pub async fn opening_delivered(
    orch: &Orchestrator,
    db: &LocalDb,
    job: &str,
    verified: bool,
    framing: &str,
) -> String {
    let thread = format!("thread-{job}");
    crate::runs::queries::restart_resume_tests::seed_thread_session(db, job, &thread, "active")
        .await;
    db.execute("DELETE FROM runs WHERE job_id = ?1", params![job])
        .await
        .unwrap();
    db.execute(
        "UPDATE sessions SET backend_id = NULL WHERE job_id = ?1",
        params![job],
    )
    .await
    .unwrap();
    let source = cairn_db::operator_deliveries::OperatorSource {
        text: TYPO.into(),
        generated: String::new(),
        attachment_uris: vec![],
        comment_ranges: None,
    };
    let principal = actor();
    let message = cairn_core_base::messages::insert_operator_thread_message(
        db,
        &thread,
        job,
        "Human",
        &source.compose(),
        verified.then_some((&principal, Some(&source))),
    )
    .await
    .unwrap();
    let carried = format!("{framing}{}", source.compose());
    let mut request = cairn_attention::runtime::DeliveryRequest::new(
        job,
        &carried,
        crate::messages::queued::DeliveryUrgency::Steer,
        crate::execution::jobs::WakeCause::Addressed,
    );
    if verified {
        request.operator_message_id = Some(&message.id);
    } else {
        request.input_message_id = Some(&message.id);
    }
    let outcome = crate::orchestrator::parent_wake::deliver_direct(orch, request).await;
    assert!(
        matches!(
            outcome,
            cairn_attention::runtime::DeliveryOutcome::Launched { .. }
        ),
        "{outcome:?}"
    );
    message.id
}

/// The model answered the opening `delivery` on the turn and run that carried
/// it; the turn completed and its process is warm.
pub async fn opening_answered(
    orch: &Orchestrator,
    db: &LocalDb,
    delivery: &cairn_db::operator_deliveries::OperatorDelivery,
) {
    let turn = delivery
        .turn_id
        .as_deref()
        .expect("the carrier names its turn");
    let session = delivery
        .session_id
        .as_deref()
        .expect("the carrier names its session");
    let now = chrono::Utc::now().timestamp();
    db.execute(
        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
         VALUES('answer-' || ?1,?1,?2,?3,(SELECT MAX(sequence) + 1 FROM events WHERE run_id = ?1),?4,'assistant',?5,NULL,?4)",
        params![
            delivery.run_id.as_str(),
            session,
            turn,
            now + 1,
            serde_json::json!({ "content": ABANDONED_ANSWER }).to_string()
        ],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE sessions SET backend_id = COALESCE(backend_id, 'handle-' || id) WHERE id = ?1",
        params![session],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE turns SET state = 'complete', ended_at = ?2, updated_at = ?2 WHERE id = ?1",
        params![turn, now + 1],
    )
    .await
    .unwrap();
    orch.process_state.transition_to_warm(&delivery.run_id);
}

/// Whether `job`'s latest delivery is editable by the operator fixture.
pub async fn opening_editable(orch: &Orchestrator, job: &str) -> bool {
    let (reader, job_id) = (orch.clone(), job.to_string());
    tokio::task::spawn_blocking(move || get_editable_operator_delivery(&reader, &job_id, &actor()))
        .await
        .unwrap()
        .unwrap()
        .is_some()
}

/// An Unverified person's thread opening holds the latest-input position on
/// its launch, never an edit; an opening the wake framed records nothing, so it
/// is neither editable nor later input, and its framing is kept.
#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unverified_or_framed_thread_opening_is_never_editable() {
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-opening-unedited", false).await;
    let quiet = opening_delivered(&orch, &db, "opening-quiet", false, "").await;
    let latest = cairn_db::operator_deliveries::latest(&db, "opening-quiet")
        .await
        .unwrap()
        .expect("the launch records the unverified opening");
    assert_eq!(latest.id, quiet);
    assert!(cairn_db::operator_deliveries::author_principal(&latest.author_provenance).is_none());
    assert!(!opening_editable(&orch, "opening-quiet").await);

    const PIERCED: &str = "[Interrupt wake pierced mute] ";
    opening_delivered(&orch, &db, "opening-framed", true, PIERCED).await;
    assert!(cairn_db::operator_deliveries::latest(&db, "opening-framed")
        .await
        .unwrap()
        .is_none());
    assert!(!opening_editable(&orch, "opening-framed").await);
    let later = db
        .read(|conn| {
            Box::pin(
                async move { journal::later_operator_input_conn(conn, "opening-framed").await },
            )
        })
        .await
        .unwrap();
    assert!(!later, "a framed opening is not input still waiting");
    assert_eq!(
        user_events_with(&db, "opening-framed", PIERCED.trim()).await,
        1,
        "the framing stays on the one carrying event"
    );
    let sent = prompts_with(&prompts, TYPO, 2).await;
    assert_eq!(
        occurrences(&sent, TYPO),
        2,
        "each opening reached the provider once"
    );
}

/// A thread opening whose launch waits in admission while startup recovery
/// holds it, across a host restart: admission owns the launch's prompt and
/// carrying event, so the opening keeps one event and one ledger row through
/// the restart and readiness, reaches the provider once, and is editable once
/// answered.
#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_thread_opening_held_in_admission_across_a_restart_is_recorded_once() {
    let job = "opening-held";
    let (orch, db, prompts, _starts, _backend) =
        host_recording("replacement-opening-held", true).await;
    let message = opening_delivered(&orch, &db, job, true, "").await;
    let rows = |db: Arc<LocalDb>| async move {
        count(
            &db,
            "SELECT COUNT(*) FROM operator_deliveries WHERE job_id = ?1",
            job,
        )
        .await
    };
    let held = (
        correction_control_queued_launches(&db, job).await,
        user_events_with(&db, job, TYPO).await,
        rows(db.clone()).await,
    );
    assert!(
        prompts.lock().unwrap().is_empty(),
        "nothing before readiness"
    );

    let (booted, _rebooted_backend) =
        crate::runs::queries::restart_resume_tests::reboot_in_recovery(&orch, prompts.clone());
    drop(orch);
    boot_sweep(&booted, chrono::Utc::now().timestamp() + 1).await;
    resume(&booted).await;
    correction_control_ready(&booted).await;
    resume(&booted).await;

    let sent = prompts_with(&prompts, TYPO, 1).await;
    let after = (
        correction_control_queued_launches(&db, job).await,
        user_events_with(&db, job, TYPO).await,
        rows(db.clone()).await,
    );
    assert_eq!(
        (held, occurrences(&sent, TYPO), after),
        ((1, 1, 1), 1, (0, 1, 1)),
        "(queued launches, carrying events, ledger rows) while held; prompts; after readiness"
    );
    let delivery = cairn_db::operator_deliveries::latest(&db, job)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.id, message);
    opening_answered(&booted, &db, &delivery).await;
    assert!(opening_editable(&booted, job).await);
}
