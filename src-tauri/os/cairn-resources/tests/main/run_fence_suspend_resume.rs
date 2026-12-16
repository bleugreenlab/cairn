//! A routed batch's own fence crossing, driven through the real `run` host.
//! Moved from cairn-core `tests/main/run_fence_suspend_resume.rs`: these
//! cases need `cairn_mcp::handlers::run::handle_run`, which sits above the
//! engine.

mod seeded;

use crate::common;

use std::sync::{Arc, Mutex};

use crate::run_fence_suspend_resume_fixtures::{
    delivered_text, operator_approval, stranded_running_turns,
};
use cairn_core::internal::storage::{LocalDb, RowExt};

// ── A routed batch's own fence crossing (cairn/9123) ───────────────────────────
//
// The cases above seed the state a suspension leaves behind. These drive it. A
// real `run` batch from an `ask`-fenced agent is placed on the test machine;
// once its item has run, the machine raises a sandbox denial for it through
// `Fleet::handle_runner_callback` with the batch's live context, as `cairn-exec`
// does after a denied attempt, and reports the item the way `cairn-exec`
// reports that callback's answer. The refusal is injected, so nothing is ever
// actually fenced: the command is a benign `echo` run with no confinement.
//
// The provider is an in-memory process recording every prompt written to it.
// The batch's call reaches `handle_run` stamped model-facing with no
// tool-use id, as every MCP-hosted call does, and is bound through the turn's
// recorded `run` call.
//
// The clock runs for real until the permission exists, then is paused, so the
// relayed inline budget, the park grace and the answer are placed exactly.
// While paused, every wait drives its future against `yield_now` instead of
// sleeping: an idle runtime would let Tokio auto-advance through the 250 ms
// park grace while a database write is in flight.

const ROUTED_RUN: &str = "run-routed";
const ROUTED_JOB: &str = "job-run-routed";
const ROUTED_SESSION: &str = "session-routed";
const ROUTED_TURN: &str = "turn-routed";
const ROUTED_CALL: &str = "toolu-routed-run";
/// The item the machine reports refused. Its output token is not in its
/// command text, so a result carrying it is the command's output.
const GUARDED_COMMAND: &str = "printf 'GUARDED%s\\n' -OUTPUT";
const GUARDED_OUTPUT: &str = "GUARDED-OUTPUT";
/// A sibling in the same batch, which runs once and is never refused.
const SIBLING_COMMAND: &str = "printf 'SIBLING%s\\n' -RAN";
const SIBLING_OUTPUT: &str = "SIBLING-RAN";
const GUARDED_PATH: &str = "/outside/guarded-test-file";
const DENIAL_NOTE: &str = "write it under $TMPDIR instead";
/// `cairn-exec`'s body for an item whose fence callback answered `Suspended`.
const EXECUTOR_SUSPENDED_BODY: &str = "Execution suspended while awaiting a runner fence decision.";

fn routed_batch() -> serde_json::Value {
    serde_json::json!({
        "commands": [{ "command": GUARDED_COMMAND }, { "command": SIBLING_COMMAND }]
    })
}

struct RoutedCrossing {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: cairn_core::internal::orchestrator::Orchestrator,
    cwd: String,
    /// Every prompt written to the provider's stdin.
    delivered: Arc<Mutex<Vec<u8>>>,
    /// Opened when the machine may raise its denial.
    raise: tokio::sync::watch::Sender<bool>,
    /// The latest callback answer the runner gave.
    answered: tokio::sync::watch::Receiver<Option<String>>,
    /// Every batch the machine was granted, in order.
    grants: Arc<Mutex<Vec<common::ScriptedGrant>>>,
}

/// Report item `index` as `cairn-exec` reports this callback answer
/// (`execute_process_item_with_observer`). An approval reruns the item, which
/// for this command reproduces the outcome already in hand.
fn report_as_cairn_exec(
    mut outcome: cairn_common::executor_protocol::CellOutcome,
    index: usize,
    answer: &cairn_common::executor_protocol::RunnerCallbackResult,
) -> cairn_common::executor_protocol::CellOutcome {
    use cairn_common::executor_protocol::{
        CellOutcome, ProcessBatchItemOutcome, RunnerCallbackResult,
    };
    let CellOutcome::Completed { output, .. } = &mut outcome else {
        panic!("the batch did not complete: {outcome:?}");
    };
    let mut items: Vec<ProcessBatchItemOutcome> =
        serde_json::from_str(output).expect("a batch result carries its items");
    let item = &mut items[index];
    match answer {
        RunnerCallbackResult::Allowed => {}
        RunnerCallbackResult::Suspended => {
            item.body = EXECUTOR_SUSPENDED_BODY.into();
            item.succeeded = false;
            item.suspended = true;
            item.exit_code = None;
        }
        RunnerCallbackResult::Rejected { diagnostic }
        | RunnerCallbackResult::Failed { diagnostic } => {
            item.body = diagnostic.clone();
            item.succeeded = false;
            item.suspended = false;
            item.exit_code = None;
        }
        RunnerCallbackResult::Completed => {
            panic!("the runner answered a sandbox denial with Completed")
        }
    }
    *output = serde_json::to_string(&items).unwrap();
    outcome
}

/// An `ask`-fenced agent mid-turn on a warm recording process, whose turn
/// has recorded the `run` call. When `raises`, the machine raises a denial for
/// the guarded item of the first batch holding it, once `raise` opens.
async fn routed_crossing(raises: bool) -> RoutedCrossing {
    use cairn_common::executor_protocol::{
        CrossingAccess, CrossingRerun, RunnerCallback, SandboxDenial,
    };
    let mut agent = crate::mcp_run_execution_fixtures::agent_snapshot();
    agent.fence = Some(cairn_core::models::Fence::Ask);
    let (temp, db, orch, cwd) =
        crate::mcp_run_execution_fixtures::setup_with_agent(ROUTED_RUN, false, agent).await;
    let call = serde_json::json!({
        "toolUses": [{
            "id": ROUTED_CALL,
            "name": "mcp__cairn__run",
            "input": routed_batch(),
        }]
    })
    .to_string()
    .replace('\'', "''");
    db.execute_script(format!(
        "INSERT INTO sessions(id, job_id, status, backend_id, created_at, updated_at)
          VALUES ('{ROUTED_SESSION}','{ROUTED_JOB}','open','handle-1',1,1);
         UPDATE runs SET session_id = '{ROUTED_SESSION}' WHERE id = '{ROUTED_RUN}';
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
          VALUES ('{ROUTED_TURN}','{ROUTED_SESSION}','{ROUTED_RUN}','{ROUTED_JOB}',1,'running','initial',1,1);
         UPDATE jobs SET current_session_id = '{ROUTED_SESSION}', current_turn_id = '{ROUTED_TURN}'
          WHERE id = '{ROUTED_JOB}';
         INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
          VALUES ('event-routed-call','{ROUTED_RUN}','{ROUTED_TURN}',0,1,'assistant','{call}',1);"
    ))
    .await
    .unwrap();
    let delivered =
        common::register_recording_process_for_job(&orch, ROUTED_RUN, ROUTED_SESSION, ROUTED_JOB);
    orch.process_state.begin_turn(ROUTED_RUN, ROUTED_TURN);

    let (raise, raise_rx) = tokio::sync::watch::channel(false);
    let (answer_tx, answered) = tokio::sync::watch::channel(None);
    let answer_tx = Arc::new(answer_tx);
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(raises));
    let grants = Arc::new(Mutex::new(Vec::new()));
    let (machine_orch, machine_cwd, machine_armed, machine_grants) =
        (orch.clone(), cwd.clone(), armed.clone(), grants.clone());
    common::attach_scripted_test_executor(
        &orch,
        Arc::new(move |grant: common::ScriptedGrant, outcome| {
            machine_grants.lock().unwrap().push(grant.clone());
            let guarded = grant
                .commands
                .iter()
                .position(|command| command.contains(GUARDED_COMMAND))
                .filter(|_| machine_armed.swap(false, std::sync::atomic::Ordering::SeqCst));
            let orch = machine_orch.clone();
            let cwd = machine_cwd.clone();
            let mut raise = raise_rx.clone();
            let answer_tx = answer_tx.clone();
            Box::pin(async move {
                let Some(index) = guarded else {
                    return outcome;
                };
                let stream_id = grant.stream_ids[index].clone();
                let _ = raise.wait_for(|open| *open).await;
                let answer = orch
                    .fleet
                    .handle_runner_callback(
                        &orch,
                        RunnerCallback::SandboxDenied {
                            runner_context_id: grant.runner_context_id,
                            stream_id: Some(stream_id),
                            command: GUARDED_COMMAND.into(),
                            cwd,
                            denial: SandboxDenial::Path(GUARDED_PATH.into()),
                            reported_denial: None,
                            rerun: Some(CrossingRerun::Widened {
                                access: CrossingAccess::Write,
                            }),
                        },
                    )
                    .await;
                let outcome = report_as_cairn_exec(outcome, index, &answer);
                answer_tx.send_replace(Some(format!("{answer:?}")));
                outcome
            })
        }),
    );
    RoutedCrossing {
        _temp: temp,
        db,
        orch,
        cwd,
        delivered,
        raise,
        answered,
        grants,
    }
}

impl RoutedCrossing {
    /// The batch's call, as the MCP transport delivers it: model-facing and
    /// without a tool-use id. Only a model-facing call may claim the turn's
    /// recorded `run` invocation; a program's unstamped call never does.
    fn call(&self) -> tokio::task::JoinHandle<String> {
        let mut payload = routed_batch();
        cairn_common::protocol::stamp_callback_origin(
            &mut payload,
            cairn_common::protocol::MODEL_FACING_ORIGIN,
        );
        let request =
            crate::mcp_run_execution_fixtures::request(&self.cwd, Some(ROUTED_RUN), payload);
        self.dispatch(request)
    }

    fn dispatch(
        &self,
        request: cairn_core::internal::callback::types::McpCallbackRequest,
    ) -> tokio::task::JoinHandle<String> {
        let orch = self.orch.clone();
        cairn_common::task::spawn(async move {
            cairn_mcp::handlers::run::handle_run(&orch, &request).await
        })
    }

    async fn permissions(&self) -> Vec<(String, String, Option<String>)> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT id, status, tool_use_id FROM permission_requests
                             WHERE run_id = 'run-routed' ORDER BY created_at, rowid",
                            (),
                        )
                        .await?;
                    let mut permissions = Vec::new();
                    while let Some(row) = rows.next().await? {
                        permissions.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
                    }
                    Ok(permissions)
                })
            })
            .await
            .unwrap()
    }

    async fn permission(&self) -> Option<(String, String, Option<String>)> {
        self.permissions().await.into_iter().next()
    }

    /// The crossing's descriptor: the key a session grant is held under.
    async fn descriptor(&self) -> String {
        self.db
            .query_text(
                "SELECT json_extract(tool_input, '$.descriptor') FROM permission_requests
                 WHERE run_id = 'run-routed'",
                (),
            )
            .await
            .unwrap()
            .expect("the crossing names its descriptor")
    }

    /// `(status, response)` of the crossing's permission.
    async fn permission_response(&self) -> (String, Option<String>) {
        self.db
            .query_one(
                "SELECT status, response FROM permission_requests WHERE run_id = 'run-routed'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
    }

    /// `(state, resolution)` of the batch's outer wait, if it was held.
    async fn outer_wait(&self) -> Option<(String, Option<String>)> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT state, resolution_json FROM agent_waits
                             WHERE run_id = 'run-routed' AND tool_use_id = 'toolu-routed-run'",
                            (),
                        )
                        .await?;
                    rows.next()
                        .await?
                        .map(|row| Ok((row.text(0)?, row.opt_text(1)?)))
                        .transpose()
                })
            })
            .await
            .unwrap()
    }

    /// Every stored tool result for the batch's own call.
    async fn call_results(&self) -> Vec<String> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT data FROM events WHERE run_id = 'run-routed'
                             AND event_type = 'tool_result'
                             AND json_extract(data, '$.toolUseId') = 'toolu-routed-run'",
                            (),
                        )
                        .await?;
                    let mut results = Vec::new();
                    while let Some(row) = rows.next().await? {
                        results.push(row.text(0)?);
                    }
                    Ok(results)
                })
            })
            .await
            .unwrap()
    }

    /// `(id, state, start_reason, end_reason)` of every turn after the
    /// predecessor.
    async fn successors(&self) -> Vec<(String, String, String, Option<String>)> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT id, state, start_reason, end_reason FROM turns
                             WHERE job_id = 'job-run-routed' AND id != 'turn-routed'
                             ORDER BY sequence",
                            (),
                        )
                        .await?;
                    let mut turns = Vec::new();
                    while let Some(row) = rows.next().await? {
                        turns.push((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?));
                    }
                    Ok(turns)
                })
            })
            .await
            .unwrap()
    }

    /// Whether the job continued: the call has a result, a successor started,
    /// and the provider was prompted with `token`.
    async fn continued_with(&self, token: &str) -> bool {
        !self.call_results().await.is_empty()
            && self
                .successors()
                .await
                .iter()
                .any(|(_, state, _, _)| state != "pending" && state != "cancelled")
            && delivered_text(&self.delivered).contains(token)
    }

    /// The commands of every batch granted after the first.
    fn redispatched(&self) -> Vec<Vec<String>> {
        self.grants
            .lock()
            .unwrap()
            .iter()
            .skip(1)
            .map(|grant| grant.commands.clone())
            .collect()
    }

    /// The evidence a failed continuation assertion reports.
    async fn evidence(&self) -> String {
        format!(
            "results {:?}\nsuccessors {:?}\npermissions {:?}\nouter wait {:?}\n\
             redispatched {:?}\nprompt {:?}",
            self.call_results().await,
            self.successors().await,
            self.permissions().await,
            self.outer_wait().await,
            self.redispatched(),
            delivered_text(&self.delivered),
        )
    }
}

/// Wait in real time for `probe`, for at most `bound`.
async fn until_real<Fut: std::future::Future<Output = bool>>(
    bound: std::time::Duration,
    mut probe: impl FnMut() -> Fut,
) -> bool {
    let deadline = std::time::Instant::now() + bound;
    loop {
        if probe().await {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Run `future` to completion on a paused clock without letting the clock
/// auto-advance: the runtime is never idle while it is polled.
async fn drive<T>(future: impl std::future::Future<Output = T>) -> T {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            out = &mut future => return out,
            () = tokio::task::yield_now() => {}
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a driven future did not finish"
        );
    }
}

/// Let the predecessor's park run: past the park grace on the paused clock.
async fn pass_park_grace() {
    tokio::time::advance(
        cairn_core::internal::orchestrator::lifecycle::SUSPEND_HANDOFF_GRACE
            + std::time::Duration::from_millis(1),
    )
    .await;
    for _ in 0..64 {
        drive(tokio::task::yield_now()).await;
    }
}

/// The operator's answer.
#[derive(Clone, Copy, Debug)]
enum Decision {
    Deny,
    AllowOnce,
    AllowSession,
}

impl Decision {
    fn answer(self) -> cairn_core::internal::authorization::permission::PermissionAnswer {
        use cairn_core::internal::authorization::permission::{
            PermissionAnswer, PermissionDecision, PermissionScope,
        };
        match self {
            Self::Deny => {
                PermissionAnswer::from_operator(PermissionDecision::Deny, operator_approval())
                    .with_note(DENIAL_NOTE)
            }
            Self::AllowOnce => {
                PermissionAnswer::from_operator(PermissionDecision::Allow, operator_approval())
                    .with_containment_scope(PermissionScope::Once)
            }
            Self::AllowSession => {
                PermissionAnswer::from_operator(PermissionDecision::Allow, operator_approval())
                    .with_containment_scope(PermissionScope::Session)
            }
        }
    }

    /// What the continued provider must be told.
    fn token(self) -> &'static str {
        match self {
            Self::Deny => DENIAL_NOTE,
            Self::AllowOnce | Self::AllowSession => GUARDED_OUTPUT,
        }
    }
}

/// Where the batch stands when the crossing is raised.
#[derive(Clone, Copy, Debug)]
enum Batch {
    /// Its call is still waiting inline.
    Unheld,
    /// Its call outlived its grace and is held by an outer wait.
    Held,
}

/// When the operator answers, relative to the relayed inline budget.
#[derive(Clone, Copy, Debug)]
enum Answered {
    /// After the budget, before the predecessor parks.
    DuringParkGrace,
    /// After the predecessor parked.
    AfterPark,
}

/// Hold the batch's call: let it outlive a one-millisecond grace so an outer
/// wait owns it, and return that reply.
async fn hold_the_call(crossing: &RoutedCrossing) -> String {
    std::env::set_var("CAIRN_RUN_GRACE_MS", "1");
    let call = crossing.call();
    let finished = until_real(std::time::Duration::from_secs(60), || {
        let finished = call.is_finished();
        async move { finished }
    })
    .await;
    std::env::remove_var("CAIRN_RUN_GRACE_MS");
    assert!(finished, "the held call never replied");
    let reply = crate::mcp_run_execution_fixtures::run_text(&call.await.unwrap());
    assert!(
        reply.contains(crate::mcp_run_execution_fixtures::DURABLE_SUSPEND),
        "the batch outlived its grace and was held: {reply}"
    );
    assert_eq!(
        crossing.outer_wait().await.map(|wait| wait.0).as_deref(),
        Some("pending"),
        "an outer wait holds the batch's call"
    );
    reply
}

/// Raise the crossing on `batch`, let its relayed inline budget expire on a
/// paused clock, and return once the batch has settled on the suspension.
async fn suspend_on_crossing(crossing: &RoutedCrossing, batch: Batch) {
    let call = match batch {
        Batch::Unheld => {
            crossing.raise.send_replace(true);
            Some(crossing.call())
        }
        Batch::Held => {
            hold_the_call(crossing).await;
            crossing.raise.send_replace(true);
            None
        }
    };
    assert!(
        until_real(std::time::Duration::from_secs(60), || async {
            crossing.permission().await.is_some()
        })
        .await,
        "the crossing raised no permission: {}",
        crossing.evidence().await
    );
    let (_, status, tool_use_id) = crossing.permission().await.unwrap();
    assert_eq!(status, "pending");
    assert_eq!(
        tool_use_id.as_deref(),
        Some(ROUTED_CALL),
        "the permission is raised against the batch's own call"
    );
    if call.is_none() {
        assert_eq!(
            crossing.outer_wait().await,
            Some((
                "resolved".to_string(),
                Some(r#"{"outcome":"transferred_to_inner_wait"}"#.to_string())
            )),
            "the permission took the call over from the outer wait"
        );
    }

    tokio::time::pause();
    tokio::time::advance(
        cairn_common::callback_contract::RELAYED_FENCE_WAIT_BUDGET
            + std::time::Duration::from_millis(1),
    )
    .await;
    let mut answered = crossing.answered.clone();
    drive(answered.wait_for(Option::is_some)).await.unwrap();
    assert_eq!(
        crossing.answered.borrow().as_deref(),
        Some("Suspended"),
        "the unanswered crossing hands the item back suspended"
    );
    if let Some(call) = call {
        let reply = drive(call).await.unwrap();
        assert!(
            !reply.contains(DENIAL_NOTE)
                && !reply.contains(EXECUTOR_SUSPENDED_BODY)
                && !reply.contains(SIBLING_OUTPUT),
            "the suspension is transport control, not a result: {reply}"
        );
    }
}

/// The batch suspended on its own crossing and the operator answered it.
/// The original call gets exactly one result and the job continues into one
/// started successor whose prompt carries it. An approval reruns only the
/// approved item; its sibling already ran.
async fn assert_routed_answer_continues(batch: Batch, answered: Answered, decision: Decision) {
    use cairn_core::internal::authorization::permission::resolve_permission_request;
    let label = format!("{batch:?}/{answered:?}/{decision:?}");
    let crossing = routed_crossing(true).await;
    suspend_on_crossing(&crossing, batch).await;
    if matches!(answered, Answered::AfterPark) {
        pass_park_grace().await;
    }
    assert!(
        crossing.call_results().await.is_empty(),
        "{label}: nothing has answered the call before the operator"
    );

    let (request_id, _, _) = crossing.permission().await.unwrap();
    let outcome = drive(resolve_permission_request(
        &crossing.orch,
        &request_id,
        decision.answer(),
    ))
    .await
    .expect("the operator's answer resolves");
    assert!(!outcome.duplicate, "{label}: {outcome:?}");
    if matches!(answered, Answered::DuringParkGrace) {
        pass_park_grace().await;
    }
    tokio::time::resume();

    let continued = until_real(std::time::Duration::from_secs(30), || {
        crossing.continued_with(decision.token())
    })
    .await;
    assert!(
        continued,
        "{label}: the answer must give the original call its result and start its \
         successor:\n{}",
        crossing.evidence().await
    );
    // Settle anything still in flight before counting.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let results = crossing.call_results().await;
    let evidence = crossing.evidence().await;
    assert_eq!(results.len(), 1, "{label}: one result:\n{evidence}");
    assert!(
        results[0].contains(decision.token()) && !results[0].contains(EXECUTOR_SUSPENDED_BODY),
        "{label}: the result is the answer's, never the suspension:\n{evidence}"
    );
    let started: Vec<_> = crossing
        .successors()
        .await
        .into_iter()
        .filter(|(_, state, _, _)| state != "pending" && state != "cancelled")
        .collect();
    assert_eq!(
        started.len(),
        1,
        "{label}: one started successor:\n{evidence}"
    );
    assert!(
        stranded_running_turns(&crossing.orch, &crossing.db)
            .await
            .is_empty(),
        "{label}: no running turn is left unserved:\n{evidence}"
    );
    let redispatched = crossing.redispatched();
    match decision {
        Decision::Deny => assert!(
            redispatched.is_empty(),
            "{label}: a denial dispatches nothing:\n{evidence}"
        ),
        Decision::AllowOnce | Decision::AllowSession => {
            assert_eq!(
                redispatched.len(),
                1,
                "{label}: an approval reruns once:\n{evidence}"
            );
            assert!(
                redispatched[0]
                    .iter()
                    .all(|command| !command.contains(SIBLING_COMMAND)),
                "{label}: the rerun repeats only the approved item, never its sibling:\n{evidence}"
            );
        }
    }
    let descriptor = crossing.descriptor().await;
    let grants = &crossing.orch.containment_grants;
    assert_eq!(
        grants.session_holds_crossing(ROUTED_SESSION, &descriptor),
        matches!(decision, Decision::AllowSession),
        "{label}: only a session approval leaves {descriptor} granted to the run's session"
    );
    assert!(
        !grants.session_holds_crossing("session-other", &descriptor),
        "{label}: no other session holds the grant"
    );
}

/// An inline denial is the batch's own result. The live provider adopts
/// the logical successor without a park or a separate continuation prompt.
#[tokio::test]
async fn a_routed_crossing_denied_inline_is_the_batchs_own_result() {
    use cairn_core::internal::authorization::permission::resolve_permission_request;
    let crossing = routed_crossing(true).await;
    crossing.raise.send_replace(true);
    let call = crossing.call();
    assert!(
        until_real(std::time::Duration::from_secs(60), || async {
            crossing.permission().await.is_some()
        })
        .await,
        "the crossing raised no permission: {}",
        crossing.evidence().await
    );
    let (request_id, _, tool_use_id) = crossing.permission().await.unwrap();
    assert_eq!(tool_use_id.as_deref(), Some(ROUTED_CALL));
    resolve_permission_request(&crossing.orch, &request_id, Decision::Deny.answer())
        .await
        .expect("the operator's denial resolves");

    let reply = crate::mcp_run_execution_fixtures::run_text(&call.await.unwrap());
    assert!(
        reply.contains(DENIAL_NOTE) && reply.contains(SIBLING_OUTPUT),
        "the denial answers the call inline beside its sibling's output: {reply}"
    );
    assert!(
        crossing
            .answered
            .borrow()
            .as_deref()
            .is_some_and(|answer| answer.starts_with("Rejected")),
        "{:?}",
        crossing.answered.borrow()
    );
    let successors = crossing.successors().await;
    let [(id, state, reason, end)] = successors.as_slice() else {
        panic!("expected one inline accounting successor: {successors:?}");
    };
    assert_eq!(state, "running");
    assert_eq!(reason, "permission_response");
    assert!(end.is_none());
    assert_eq!(
        crossing
            .orch
            .process_state
            .get_current_turn_id(ROUTED_RUN)
            .as_deref(),
        Some(id.as_str())
    );
    assert!(delivered_text(&crossing.delivered).is_empty());
    assert!(crossing.call_results().await.is_empty());
    assert!(crossing.redispatched().is_empty());
}

/// Control without any crossing: a held batch that finishes is delivered by
/// its outer wait, once, into one started successor.
#[tokio::test]
async fn a_held_routed_batch_without_a_crossing_is_delivered_once() {
    let crossing = routed_crossing(false).await;
    hold_the_call(&crossing).await;
    let continued = until_real(std::time::Duration::from_secs(60), || {
        crossing.continued_with(SIBLING_OUTPUT)
    })
    .await;
    assert!(
        continued,
        "the held batch's result must be delivered:\n{}",
        crossing.evidence().await
    );
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let results = crossing.call_results().await;
    let evidence = crossing.evidence().await;
    assert_eq!(results.len(), 1, "{evidence}");
    assert!(
        results[0].contains(GUARDED_OUTPUT) && results[0].contains(SIBLING_OUTPUT),
        "{evidence}"
    );
    assert!(crossing.permissions().await.is_empty(), "{evidence}");
    assert!(crossing.redispatched().is_empty(), "{evidence}");
}

/// How the operator's Stop and answer meet inside the predecessor's park grace.
#[derive(Clone, Copy, Debug)]
enum StopRace {
    /// Stop, then a late denial.
    StopThenAnswer,
    /// An approval is accepted, then Stop.
    AnswerThenStop,
}

/// Advance the paused clock by `total` in small steps, driving between them.
async fn settle_paused(total: std::time::Duration) {
    let step = std::time::Duration::from_millis(50);
    let mut advanced = std::time::Duration::ZERO;
    while advanced < total {
        tokio::time::advance(step).await;
        advanced += step;
        for _ in 0..16 {
            drive(tokio::task::yield_now()).await;
        }
    }
}

/// The operator stops the asking run inside its predecessor's park grace.
/// Nothing resumes: no successor starts or is left pending, the provider is
/// not prompted, nothing is re-dispatched and no grant is left behind.
async fn assert_stop_racing_park_grace(race: StopRace) {
    use cairn_core::internal::authorization::permission::resolve_permission_request;
    use cairn_core::internal::orchestrator::lifecycle::{operator_stop_run, StopOrigin};
    let crossing = routed_crossing(true).await;
    suspend_on_crossing(&crossing, Batch::Unheld).await;
    let (request_id, _, _) = crossing.permission().await.unwrap();
    let stop = || {
        operator_stop_run(&crossing.orch, ROUTED_RUN, StopOrigin::StopButton)
            .expect("the operator's stop")
    };
    let decision = match race {
        StopRace::StopThenAnswer => Decision::Deny,
        StopRace::AnswerThenStop => Decision::AllowOnce,
    };
    if matches!(race, StopRace::StopThenAnswer) {
        stop();
    }
    let answer = drive(resolve_permission_request(
        &crossing.orch,
        &request_id,
        decision.answer(),
    ))
    .await;
    if matches!(race, StopRace::AnswerThenStop) {
        stop();
    }
    pass_park_grace().await;
    settle_paused(std::time::Duration::from_secs(2)).await;

    let evidence = format!("{race:?}: answer {answer:?}\n{}", crossing.evidence().await);
    let (status, response) = crossing.permission_response().await;
    match race {
        StopRace::StopThenAnswer => {
            assert_eq!(status, "withdrawn", "{evidence}");
            assert!(
                response
                    .as_deref()
                    .is_some_and(|response| response.contains(r#""cause":"operator_stop""#)),
                "the withdrawal names the operator's stop: {response:?}\n{evidence}"
            );
        }
        StopRace::AnswerThenStop => {
            assert!(answer.is_ok(), "the accepted answer stands:\n{evidence}");
            assert_eq!(status, "allowed", "{evidence}");
        }
    }
    for (id, state, _, end_reason) in crossing.successors().await {
        assert!(
            state == "cancelled" && end_reason.is_some(),
            "successor {id} must be settled with its reason, not started or left \
             pending:\n{evidence}"
        );
    }
    assert!(
        crossing.call_results().await.is_empty()
            && !delivered_text(&crossing.delivered).contains(decision.token()),
        "the stopped provider is not answered:\n{evidence}"
    );
    assert!(
        crossing.redispatched().is_empty(),
        "nothing is executed:\n{evidence}"
    );
    assert!(
        !crossing
            .orch
            .containment_grants
            .session_holds_crossing(ROUTED_SESSION, &crossing.descriptor().await),
        "no grant outlives the stop:\n{evidence}"
    );
}

#[tokio::test]
async fn a_stop_in_park_grace_withdraws_the_crossing_before_a_late_answer() {
    assert_stop_racing_park_grace(StopRace::StopThenAnswer).await;
}

#[tokio::test]
async fn a_stop_after_an_approval_in_park_grace_executes_and_starts_nothing() {
    assert_stop_racing_park_grace(StopRace::AnswerThenStop).await;
}

#[tokio::test]
async fn a_routed_crossing_approved_for_the_session_during_park_grace_reruns_only_its_item() {
    assert_routed_answer_continues(
        Batch::Unheld,
        Answered::DuringParkGrace,
        Decision::AllowSession,
    )
    .await;
}

#[tokio::test]
async fn a_routed_crossing_denied_during_park_grace_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Unheld, Answered::DuringParkGrace, Decision::Deny).await;
}

#[tokio::test]
async fn a_routed_crossing_denied_after_the_park_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Unheld, Answered::AfterPark, Decision::Deny).await;
}

#[tokio::test]
async fn a_held_routed_crossing_denied_during_park_grace_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Held, Answered::DuringParkGrace, Decision::Deny).await;
}

#[tokio::test]
async fn a_held_routed_crossing_denied_after_the_park_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Held, Answered::AfterPark, Decision::Deny).await;
}

#[tokio::test]
async fn a_routed_crossing_approved_once_during_park_grace_reruns_only_its_item() {
    assert_routed_answer_continues(
        Batch::Unheld,
        Answered::DuringParkGrace,
        Decision::AllowOnce,
    )
    .await;
}

#[tokio::test]
async fn a_held_routed_crossing_approved_once_after_the_park_reruns_only_its_item() {
    assert_routed_answer_continues(Batch::Held, Answered::AfterPark, Decision::AllowOnce).await;
}
