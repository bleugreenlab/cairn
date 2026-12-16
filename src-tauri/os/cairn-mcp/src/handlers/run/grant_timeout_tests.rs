//! A grant's binding budget expiring while its durable COMMIT is in flight.
//!
//! The COMMIT's indeterminacy is injected, not reproduced inside the
//! database engine: the bind is held as a pending operation just before its
//! real write, then told whether that write happens, and after a landed write
//! held again before its awaiter observes the outcome.
//!
//! The invariant these protect: a committing row is `running` only while some
//! machine holds its claim, or adoption will settle it. A dropped COMMIT can
//! still commit, so dispatch withdraws the claim at expiry, drains the same
//! bind, and puts back whatever it wrote. A restart between the landed COMMIT
//! and that restore leaves a `running` row whose claiming machine reports it
//! neither holds nor finished it, and boot settles it lost.
//!
//! A real jj store is the expensive part, so the three cases run at the tail
//! of the queued-grant acceptance test on its store and runner
//! ([`verify_grant_timeouts`]) rather than on a fixture of their own; each is
//! its own function named for what it proves.

use super::*;
use cairn_core::internal::runs::batches::control::BindCommitProbe;
use cairn_core::internal::runs::publication::testing::*;

use cairn_common::executor_protocol::{ExecutorMessage, ProcessBatch, ProcessSandboxMode};
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedReceiver;

/// The machine every attempt is pinned to: remote, so a restart's verdict
/// comes from its own report rather than from the colocated executor's rule.
const MACHINE: &str = "grant-timeout-machine";
const FRAME_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

struct Bench {
    fx: Straddle,
    orch: Orchestrator,
    machine: UnboundedReceiver<ExecutorMessage>,
}

/// One queued committing batch, claimed, its bind held at the COMMIT.
struct AtCommit {
    control: Arc<BatchControl>,
    routed: CellRequest,
    /// The base the parked row named before grant.
    provisional: String,
    /// The head the bind resolves: a sibling advanced the branch while the
    /// batch queued.
    bound_head: String,
    entry_id: String,
    probe: BindCommitProbe,
    expire: tokio::sync::oneshot::Sender<()>,
    submitting: tokio::task::JoinHandle<Driven>,
    /// The grant-binding retry's pause, when the real placement loop drives
    /// the batch: fires once it is between attempts, then resumes it.
    retry: Option<(
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    )>,
}

/// What drove the batch to its claim: the production attempt loop, or the
/// dispatcher alone.
enum Driven {
    Placement(Box<BatchAttempts>),
    Dispatch(Box<cairn_core::internal::fleet::ExecutedRequest>),
}

impl Driven {
    fn executed(self) -> cairn_core::internal::fleet::ExecutedRequest {
        match self {
            Driven::Dispatch(executed) => *executed,
            Driven::Placement(_) => panic!("this case drives the dispatcher alone"),
        }
    }
}

fn call() -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".into(),
        run_id: Some("run-feature".into()),
        tool: "run".into(),
        tool_use_id: Some("grant-timeout-call".into()),
        payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"the batch"}),
        origin: None,
    }
}

fn generation(orch: &Orchestrator) -> u64 {
    orch.fleet
        .link_generation(MACHINE)
        .expect("the machine is attached")
}

/// A sibling's commit published to `feature` through the runner's ordinary
/// publication path. The `write` handler itself reaches the resource surface,
/// which cairn-core tests cannot serve, so a sibling commit stands in for it.
async fn sibling_write(orch: &Orchestrator, fx: &mut Straddle, file: &str) -> String {
    let before = fx.bookmark();
    fx.delta.delta_commit = before.clone();
    let (mut request, mut delta) = absorbing_delta(fx, &[(file, "sibling\n")]);
    delta.base_commit = before.clone();
    request.request_id = format!("sibling-{}", Uuid::new_v4());
    request.attempt_id = format!("sibling-attempt-{}", Uuid::new_v4());
    let publication = publish_delta(orch, fx, &request, &delta, &format!("sibling {file}"))
        .await
        .unwrap_or_else(|error| panic!("the sibling `{file}` publishes: {error:?}"));
    let landed = expect_landed(publication);
    let head = fx.bookmark();
    assert_eq!(head, landed.head);
    assert_ne!(head, before);
    assert_eq!(fx.blob(&head, file), "sibling");
    head
}

async fn row(orch: &Orchestrator, request_id: &str) -> detached::DetachedBatch {
    detached::load(&orch.db.local, request_id)
        .await
        .unwrap()
        .expect("the batch's row is durable")
}

async fn settlement_json(orch: &Orchestrator, request_id: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
            (request_id.to_string(),),
        )
        .await
        .unwrap()
}

/// The next frame the machine receives. A `Granted` is never expected here:
/// nothing in these cases may grant before its bind is accepted.
async fn next_frame(machine: &mut UnboundedReceiver<ExecutorMessage>) -> ExecutorMessage {
    tokio::time::timeout(FRAME_WAIT, async {
        loop {
            match machine.recv().await.expect("the machine stays attached") {
                frame @ (ExecutorMessage::Offer { .. } | ExecutorMessage::Lost { .. }) => {
                    break frame
                }
                ExecutorMessage::Granted { .. } => panic!("granted before its bind was accepted"),
                _ => {}
            }
        }
    })
    .await
    .expect("the machine hears from the runner")
}

fn no_grant_sent(machine: &mut UnboundedReceiver<ExecutorMessage>) {
    while let Ok(frame) = machine.try_recv() {
        assert!(
            !matches!(frame, ExecutorMessage::Granted { .. }),
            "an expired bind never reaches Granted"
        );
    }
}

fn batch() -> ProcessBatch {
    ProcessBatch {
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![serde_json::from_value(serde_json::json!({
            "header": "true", "streamId": "stream:0", "program": "",
            "args": ["true"], "timeoutMs": 30000
        }))
        .unwrap()],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    }
}

/// File a committing batch, let a sibling advance the branch while it is
/// parked, place it on the machine, have the machine claim it, and hold its
/// bind at the COMMIT with the binding budget under the test's hand. With
/// `through_placement` the production attempt loop places it, its retry
/// pause under the test's hand too; otherwise the dispatcher alone does.
async fn claim_to_commit(
    bench: &mut Bench,
    name: &str,
    waiting_since: u64,
    through_placement: bool,
) -> AtCommit {
    let Bench { fx, orch, machine } = bench;
    let request_id = format!("grant-timeout-{name}-{}", Uuid::new_v4());
    let control = BatchControl::with_request_id(&request_id, true);
    let call = call();
    let provisional = resolve_provisional_for_batch(
        orch,
        &call,
        &control,
        true,
        CallDeadlines::for_request(tokio::time::Instant::now(), &call),
    )
    .await
    .expect("the batch files parked");
    let parked = row(orch, &request_id).await;
    assert_eq!(parked.state, detached::DetachedState::Parked);
    assert!(!parked.holds_branch);

    let bound_head = sibling_write(orch, &mut *fx, &format!("queued-{name}.rs")).await;
    assert_ne!(bound_head, provisional.commit_id);

    let mut routed = fx.request.clone();
    routed.request_id = request_id.clone();
    routed.attempt_id = Uuid::new_v4().to_string();
    routed.base_commit = provisional.commit_id.clone();
    routed.pinned_executor_id = Some(MACHINE.into());
    routed.timeout_ms = 30_000;
    routed.waiting_since_unix_ms = waiting_since;
    let mut persisted =
        PersistedSettlement::for_test(Some("the batch"), Some(routed.clone()), None)
            .publishing_to_for_test(
                "project",
                &fx.repository,
                fx.store(),
                "feature",
                &provisional.commit_id,
            );
    persisted.set_callback_for_test(&call);
    control.set_persisted(persisted);

    let probe = control.gate_bind_commit_for_test();
    let expire = control.hold_grant_budget_for_test();
    let retry = through_placement.then(|| control.hold_grant_retry_for_test());
    let submitting = if through_placement {
        let mut placement = super::testing::test_placement(true);
        placement.template = routed.clone();
        placement.template.executor = Some(super::testing::named(MACHINE));
        placement.residence = BatchResidence::Detached;
        placement.hermetic_pin = Some(MACHINE.into());
        let resolved = ResolvedRunBatch {
            output_owners: Vec::new(),
            grant_widening: None,
            request: call.clone(),
            run_context: Some(
                cairn_core::internal::callback::run_context::lookup_run_by_id(
                    &orch.db.local,
                    "run-feature",
                )
                .await
                .unwrap(),
            ),
            resolved: vec![super::testing::shell(None)],
            tool_use_id: "grant-timeout-call".into(),
            stop_on_error: true,
            originally_sequential: false,
            execution_residency: None,
            node_scratch: None,
        };
        let (orch, control) = (orch.clone(), control.clone());
        cairn_common::task::spawn(async move {
            Driven::Placement(Box::new(
                place_and_run_batch(&orch, placement, resolved, control).await,
            ))
        })
    } else {
        let (orch, routed, control) = (orch.clone(), routed.clone(), control.clone());
        cairn_common::task::spawn(async move {
            Driven::Dispatch(Box::new(
                orch.fleet
                    .submit_bound_for_test(&orch, routed, batch(), control)
                    .await,
            ))
        })
    };
    let ExecutorMessage::Offer { entry_id, summary } = next_frame(machine).await else {
        panic!("the first frame is the offer");
    };
    assert_eq!(summary.waiting_since_unix_ms, waiting_since);
    orch.fleet.handle_executor_message(
        MACHINE,
        generation(orch),
        ExecutorMessage::Claim {
            entry_id: entry_id.clone(),
        },
    );
    let mut probe = probe;
    tokio::time::timeout(FRAME_WAIT, &mut probe.reached)
        .await
        .expect("the claimed batch reaches its bind's COMMIT")
        .unwrap();
    AtCommit {
        control,
        routed,
        provisional: provisional.commit_id,
        bound_head,
        entry_id,
        probe,
        expire,
        submitting,
        retry,
    }
}

/// Expire the budget while the COMMIT is held, and see the claim withdrawn
/// before the COMMIT has any outcome.
async fn expire_in_flight(bench: &mut Bench, at: AtCommit) -> AtCommit {
    at.expire.send(()).unwrap();
    let ExecutorMessage::Lost { entry_id } = next_frame(&mut bench.machine).await else {
        panic!("expiry withdraws the claim");
    };
    assert_eq!(entry_id, at.entry_id);
    let still = row(&bench.orch, &at.control.request_id).await;
    assert_eq!(
        (still.state, still.holds_branch),
        (detached::DetachedState::Parked, false),
        "the claim was withdrawn while the COMMIT was still in flight"
    );
    AtCommit {
        expire: tokio::sync::oneshot::channel().0,
        ..at
    }
}

/// Hand back the bound grant's durable state once its COMMIT lands.
async fn land(bench: &Bench, at: &mut AtCommit) -> detached::DetachedBatch {
    let gate = std::mem::replace(&mut at.probe.outcome, tokio::sync::oneshot::channel().0);
    gate.send(BindCommit::Lands).unwrap();
    tokio::time::timeout(FRAME_WAIT, &mut at.probe.landed)
        .await
        .expect("the COMMIT lands")
        .unwrap();
    let landed = row(&bench.orch, &at.control.request_id).await;
    assert_eq!(landed.state, detached::DetachedState::Running);
    assert!(
        landed.holds_branch,
        "the landed COMMIT took running authority"
    );
    let bound = landed.settlement.as_ref().expect("the bound settlement");
    assert!(bound.granted_ms.is_some());
    assert_eq!(bound.bound_commit_for_test().unwrap(), at.bound_head);
    landed
}

async fn expiry_while_commit_in_flight_that_lands_restores_parked(
    bench: &mut Bench,
    failed_send: bool,
) {
    let waiting_since = cairn_core::internal::fleet::unix_time_ms() - 60_000;
    let name = if failed_send { "failed-send" } else { "lands" };
    let at = claim_to_commit(bench, name, waiting_since, !failed_send).await;
    let mut at = if failed_send {
        at
    } else {
        expire_in_flight(bench, at).await
    };
    land(bench, &mut at).await;
    if failed_send {
        // Close the actual outbound transport after the durable bind lands,
        // before dispatch can observe it and send Granted.
        bench.machine.close();
    }

    // The dispatcher drains this same bind before restoring anything, and the
    // attempt loop then pauses between attempts, the row parked again.
    let retry = at.retry.take();
    at.probe.observe.send(()).unwrap();
    let resume = if let Some((paused, resume)) = retry {
        tokio::time::timeout(FRAME_WAIT, paused)
            .await
            .expect("the restored batch waits to retry its grant")
            .unwrap();
        Some(resume)
    } else {
        let executed = tokio::time::timeout(FRAME_WAIT, &mut at.submitting)
            .await
            .expect("the failed send answers after cleanup")
            .unwrap()
            .executed();
        assert!(matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: cairn_common::executor_protocol::CellUnavailableReason::ExecutorUnavailable,
                ..
            }
        ));
        None
    };
    no_grant_sent(&mut bench.machine);

    let restored = row(&bench.orch, &at.control.request_id).await;
    assert_eq!(restored.state, detached::DetachedState::Parked);
    assert!(!restored.holds_branch);
    let waiting = restored.waiting_on.clone().unwrap_or_default();
    if !failed_send {
        assert!(waiting.contains("exceeded"), "{waiting}");
    }
    let provisional = restored
        .settlement
        .as_ref()
        .expect("the provisional settlement");
    assert!(provisional.granted_ms.is_none());
    assert_eq!(
        provisional.bound_commit_for_test().unwrap(),
        at.provisional,
        "the restored settlement no longer carries the bound base"
    );
    assert!(!at.control.holds_branch());

    // The branch is free again: a sibling write publishes.
    let sibling = sibling_write(
        &bench.orch,
        &mut bench.fx,
        if failed_send {
            "after-failed-send.rs"
        } else {
            "after-expiry.rs"
        },
    )
    .await;
    if failed_send {
        bench.machine = bench
            .orch
            .fleet
            .attach_reported_remote_for_test(MACHINE, "project");
    }

    // The attempt loop re-enters placement with its next attempt.
    if let Some(resume) = resume {
        resume.send(()).unwrap();
    } else {
        let (orch, control) = (bench.orch.clone(), at.control.clone());
        let mut routed = at.routed.clone();
        routed.attempt_id = Uuid::new_v4().to_string();
        at.submitting = cairn_common::task::spawn(async move {
            Driven::Dispatch(Box::new(
                orch.fleet
                    .submit_bound_for_test(&orch, routed, batch(), control)
                    .await,
            ))
        });
    }
    let ExecutorMessage::Offer { entry_id, summary } = next_frame(&mut bench.machine).await else {
        panic!("the retry is offered");
    };
    assert_ne!(summary.attempt_id, at.routed.attempt_id, "a fresh attempt");
    assert_eq!(
        summary.waiting_since_unix_ms, waiting_since,
        "the retry keeps its original seniority"
    );
    bench.orch.fleet.handle_executor_message(
        MACHINE,
        generation(&bench.orch),
        ExecutorMessage::Claim { entry_id },
    );
    let granted = tokio::time::timeout(FRAME_WAIT, async {
        loop {
            if let ExecutorMessage::Granted { request, .. } = bench
                .machine
                .recv()
                .await
                .expect("the machine stays attached")
            {
                break request;
            }
        }
    })
    .await
    .expect("the retry is granted");
    assert_eq!(
        granted.base_commit, sibling,
        "the retry binds the current head"
    );
    bench.orch.fleet.handle_executor_message(
        MACHINE,
        generation(&bench.orch),
        ExecutorMessage::Result {
            request_id: granted.request_id.clone(),
            attempt_id: granted.attempt_id.clone(),
            outcome: CellOutcome::Unavailable {
                reason: cairn_common::executor_protocol::CellUnavailableReason::Spawn,
                diagnostic: "the granted retry reached its machine".into(),
            },
        },
    );
    let driven = tokio::time::timeout(FRAME_WAIT, at.submitting)
        .await
        .expect("the attempt loop answers with the machine's outcome")
        .unwrap();
    if let Driven::Placement(attempts) = driven {
        assert!(
            matches!(&attempts.placed, PlacedBatch::Cell(outcome, ..)
            if matches!(&**outcome, CellOutcome::Unavailable { diagnostic, .. }
                if diagnostic == "the granted retry reached its machine")),
            "the retry was the attempt the machine answered"
        );
    } else {
        assert!(failed_send);
    }
    assert!(
        at.control.holds_branch(),
        "the accepted retry holds its branch"
    );
    assert!(row(&bench.orch, &at.control.request_id).await.holds_branch);
    retire(&bench.orch, &at.control.request_id).await;
}

/// Answer a case's batch inline so the next case starts with a free branch
/// and the restart sweep sees only its own row.
async fn retire(orch: &Orchestrator, request_id: &str) {
    detached::settle_answered_inline(orch, &orch.db.local, request_id, "succeeded", "answered")
        .await;
    let settled = row(orch, request_id).await;
    assert_eq!(settled.state, detached::DetachedState::Settled);
    assert!(!settled.holds_branch);
}

async fn expiry_while_commit_in_flight_that_never_lands_changes_nothing(bench: &mut Bench) {
    let at = claim_to_commit(
        bench,
        "fails",
        cairn_core::internal::fleet::unix_time_ms() - 1_000,
        false,
    )
    .await;
    let before = (
        row(&bench.orch, &at.control.request_id).await,
        settlement_json(&bench.orch, &at.control.request_id).await,
    );
    let mut at = expire_in_flight(bench, at).await;
    let gate = std::mem::replace(&mut at.probe.outcome, tokio::sync::oneshot::channel().0);
    gate.send(BindCommit::Fails).unwrap();
    let executed = tokio::time::timeout(FRAME_WAIT, at.submitting)
        .await
        .expect("dispatch returns once its drained bind failed")
        .unwrap()
        .executed();
    assert!(executed.grant_binding_retry.is_some(), "the retry proceeds");
    no_grant_sent(&mut bench.machine);
    let after = (
        row(&bench.orch, &at.control.request_id).await,
        settlement_json(&bench.orch, &at.control.request_id).await,
    );
    assert_eq!(
        after.0.state,
        detached::DetachedState::Parked,
        "never running"
    );
    assert_eq!(
        (after.0.holds_branch, &after.0.waiting_on, &after.1),
        (before.0.holds_branch, &before.0.waiting_on, &before.1),
        "a COMMIT that never landed leaves nothing to restore"
    );
    assert!(!at.control.holds_branch());
    retire(&bench.orch, &at.control.request_id).await;
}

async fn restart_after_landed_commit_before_restore_settles_lost(bench: &mut Bench) {
    let at = claim_to_commit(
        bench,
        "restart",
        cairn_core::internal::fleet::unix_time_ms() - 1_000,
        false,
    )
    .await;
    let mut at = expire_in_flight(bench, at).await;
    let landed = land(bench, &mut at).await;
    let request_id = at.control.request_id.clone();
    let placed = landed
        .settlement
        .as_ref()
        .and_then(|settlement| settlement.placed_on.clone())
        .expect("the bound settlement names the machine that claimed it");
    assert_eq!(placed.executor_id, MACHINE);

    // The runner process dies here: its dispatcher never restores the row.
    at.submitting.abort();
    let _ = at.submitting.await;
    drop(at.control);
    assert_eq!(
        row(&bench.orch, &request_id).await.state,
        detached::DetachedState::Running
    );

    // A new runner boots over the same database. Its fleet holds nothing, its
    // queue journal closes the incarnation that claimed the batch, and the
    // claiming machine reconnects and reports that it holds nothing.
    let restarted = Orchestrator::builder(
        bench.orch.db.clone(),
        Arc::new(cairn_core::internal::services::testing::TestServicesBuilder::new().build()),
        bench.fx.home().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bench.fx.jj_bin())
    .build();
    cairn_core::internal::fleet::initialization::load_authoritative(&restarted)
        .expect("restarted resource runner loads fleet admission settings");
    let _machine = restarted
        .fleet
        .attach_reported_remote_for_test(MACHINE, "project");
    let holder = detached::holder_of(&restarted, &request_id, Some(&placed))
        .await
        .unwrap();
    assert!(
        matches!(
            holder,
            detached::Holder::Machine {
                claimed_ms: Some(_),
                ..
            }
        ),
        "the queue journal records the machine's claim: {holder:?}"
    );

    assert_eq!(detached::sweep_unreported(&restarted).await, 1);
    let settled = row(&restarted, &request_id).await;
    assert_eq!(settled.state, detached::DetachedState::Lost);
    assert!(
        !settled.holds_branch,
        "settling it lost releases the branch"
    );
    assert!(
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            &restarted.db.local,
            FEATURE_JOB,
            "feature",
        )
        .await
        .unwrap()
        .is_none()
    );
    sibling_write(&restarted, &mut bench.fx, "after-restart.rs").await;
}

/// The three cases a grant timeout can leave behind, on a store and runner
/// whose `feature` branch has a live publishing owner and no unsettled batch.
pub(crate) async fn verify_grant_timeouts(fx: Straddle, orch: Orchestrator) {
    let machine = orch
        .fleet
        .attach_reported_remote_for_test(MACHINE, "project");
    let mut bench = Bench { fx, orch, machine };
    expiry_while_commit_in_flight_that_lands_restores_parked(&mut bench, false).await;
    expiry_while_commit_in_flight_that_lands_restores_parked(&mut bench, true).await;
    expiry_while_commit_in_flight_that_never_lands_changes_nothing(&mut bench).await;
    restart_after_landed_commit_before_restore_settles_lost(&mut bench).await;
}
