use super::correlation::{batch_identity, batch_label, claim_batch_tool_use_id};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{acquire_store_lock, Orchestrator};
use cairn_core::internal::runs::batches::settlement::BatchAnswer;
use cairn_core::internal::runs::batches::{call_batches, detached, ledger, BatchControl};
use cairn_core::internal::runs::tool_use_correlation::Claim;
use cairn_core::responses::Interruption;
use cairn_core_base::storage::RowExt as _;

pub(crate) const RUN_STOPPED_REASON: &str = "the run that called it was stopped before it answered";

// WHY: a stop only marks the suspension row, so a suspended host batch has to poll for it.
const HOST_BATCH_STOP_POLL: std::time::Duration = std::time::Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Durable {
    Hold,
    Park,
}

pub struct HeldCall {
    pub(super) record: cairn_core::internal::runs::durable_suspend::Record,
    pub(super) db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
}

pub(super) type DurableRecord = (
    cairn_core::internal::runs::durable_suspend::Record,
    std::sync::Arc<cairn_core_base::storage::LocalDb>,
    Option<cairn_core::internal::runs::durable_suspend::ParkHandoff>,
);

const ARM_WAITING: u8 = 0;

const ARM_WRITING: u8 = 1;

const ARM_ABANDONED: u8 = 2;

// WHY: aborting an arming is safe only before its write starts; a write in flight is awaited.
#[derive(Default)]
pub(super) struct ArmGate(std::sync::atomic::AtomicU8);

impl ArmGate {
    fn begin_writing(&self) -> bool {
        self.claim(ARM_WRITING)
    }

    fn abandon(&self) -> bool {
        self.claim(ARM_ABANDONED)
    }

    fn claim(&self, to: u8) -> bool {
        self.0
            .compare_exchange(
                ARM_WAITING,
                to,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
    }
}

pub struct Arming {
    pub(super) gate: std::sync::Arc<ArmGate>,
    pub(super) task: tokio::task::JoinHandle<Result<DurableRecord, &'static str>>,
}

impl Arming {
    pub(super) async fn settle(
        self,
    ) -> Option<Result<Result<DurableRecord, &'static str>, tokio::task::JoinError>> {
        if self.gate.abandon() {
            self.task.abort();
            return None;
        }
        Some(self.task.await)
    }
}

// WHY: base reconciliation revalidates under the same store lock before it moves the
// bookmark, so exactly one side wins.
pub(super) async fn establish_durable_record(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    durable: Durable,
    admit_by: tokio::time::Instant,
    gate: Option<&ArmGate>,
) -> Result<DurableRecord, &'static str> {
    use cairn_core::internal::runs::durable_suspend::{self, Condition, Record};

    if request.run_id.is_none() {
        return Err("it belongs to no agent run");
    }
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| "its run could not be found")?;
    let turn_id = durable_suspend::suspending_turn_id(orch, &db, &ctx.run_id)
        .await
        .ok_or("its turn is no longer active")?;
    // WHY: an MCP-hosted agent's call carries no transport tool-use id, so the transcript claim
    // is its only identity.
    let tool_use_id = match request.tool_use_id.clone() {
        Some(id) => id,
        None => match claim_batch_tool_use_id(
            &db,
            &ctx.run_id,
            &turn_id,
            control.correlation_payload(&request.payload),
        )
        .await
        {
            Claim::One(id) => id,
            Claim::None => {
                log::warn!(
                    "run batch for run {} found no unanswered tool call of its own to record",
                    ctx.run_id
                );
                return Err("it has no `run` tool call of its own to park on");
            }
            Claim::Ambiguous(count) => {
                log::warn!(
                    "run batch for run {} matches {count} indistinguishable open tool calls, so it cannot claim one without risking another call's answer",
                    ctx.run_id
                );
                return Err("several identical open calls in its turn make it ambiguous");
            }
        },
    };
    let session_id = durable_suspend::run_session(&db, &ctx.run_id)
        .await
        .ok()
        .flatten()
        .ok_or("its session could not be found")?;
    let facts = control.facts();
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        session_id,
        turn_id,
        tool_use_id,
        condition: Condition::RunBatch {
            request_id: control.request_id.clone(),
            commits: control.commits,
            label: batch_label(control.runs(&request.payload)),
            host: facts.host,
            identity: batch_identity(control.correlation_payload(&request.payload))
                .map(|identity| identity.to_string()),
            verdict_only: facts.verdict_only,
            settlement: control.persisted_for_record(&orch.fleet).map(Box::new),
            bound: Some(durable_suspend::RunBound::of_payload(
                control.runs(&request.payload),
                control.arrived_ms,
            )),
        },
        deadline: None,
        created: chrono::Utc::now().timestamp_millis(),
    };
    let bracket_guard = acquire_store_lock(
        orch,
        facts.store_lock.as_deref(),
        cairn_core::internal::orchestrator::StoreLockClass::Foreground,
        match durable {
            Durable::Hold => "run batch hold admission",
            Durable::Park => "run batch suspension admission",
        },
        admit_by.saturating_duration_since(tokio::time::Instant::now()),
    )
    .await
    .map_err(|error| {
        log::warn!(
            "failed to enter run batch durable bracket for run {}: {error}",
            ctx.run_id
        );
        "the project store was busy past its answer deadline"
    })?;
    if gate.is_some_and(|gate| !gate.begin_writing()) {
        return Err("its call answered before the record was written");
    }
    let pending = control.hold_before_writing(&orch.fleet);
    let wait_id = record.id.clone();
    let written_to = db.clone();
    let admitted = match durable {
        Durable::Hold => durable_suspend::hold(orch, &db, &record)
            .await
            .map(|()| (record, db, None)),
        Durable::Park => durable_suspend::suspend(orch, &db, &record)
            .await
            .map(|handoff| (record, db, Some(handoff))),
    };
    let admitted = match admitted {
        Ok(admitted) => admitted,
        Err(error) => {
            log::warn!("failed to record run batch for run {}: {error}", ctx.run_id);
            // WHY: a write that reports an error may still have landed; only a read that finds no row
            // proves it did not.
            if let Some(pending) = pending {
                if let Ok(None) = written_to
                    .query_opt_text("SELECT id FROM agent_waits WHERE id=?1", (wait_id,))
                    .await
                {
                    pending.withdraw();
                }
            }
            return Err("its durable record could not be written");
        }
    };
    if let Some(pending) = pending {
        pending.keep();
    }
    // WHY: cancel notes are their own writes and take no admission lock, so they flush after it
    // is released.
    drop(bracket_guard);
    control.flush_admitted_cancel_notes(&admitted.1).await;
    Ok(admitted)
}

pub(super) enum ParkedAnswer {
    Ready(Box<BatchAnswer>),
    Pending(tokio::sync::oneshot::Receiver<BatchAnswer>),
}

pub(super) fn spawn_parked_resolver(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    record: cairn_core::internal::runs::durable_suspend::Record,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    handoff: cairn_core::internal::runs::durable_suspend::ParkHandoff,
    answer: ParkedAnswer,
) {
    use cairn_core::internal::runs::durable_suspend;

    let orch = orch.clone();
    // WHY: the orphan sweeps skip a batch with a live resolver, and this resolver settles a wait
    // converted to a detached batch while parked.
    let live = detached::LiveResolver::claim(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let answer = match answer {
            ParkedAnswer::Ready(answer) => *answer,
            ParkedAnswer::Pending(mut rx) => loop {
                tokio::select! {
                    answer = &mut rx => break answer.unwrap_or_else(|_| BatchAnswer::task_failed()),
                    () = tokio::time::sleep(HOST_BATCH_STOP_POLL), if control.facts().host => {
                        if durable_suspend::was_cancelled(&db, &record.id).await {
                            control.interrupt(Interruption::Cancelled(RUN_STOPPED_REASON.into()));
                            let _ = rx.await;
                            return;
                        }
                    }
                }
            },
        };
        let Some(answer) = control.left_for_next_runner(&orch, answer) else {
            return;
        };
        if !handoff.parked().await {
            log::warn!(
                "run batch suspension {} was never parked; leaving it for startup reconciliation",
                record.id
            );
            return;
        }
        // WHY: the item's permission owns the continuation, so the wait must not resolve with a
        // marker the model could read as a result.
        // WHY: releasing the branch hold here serves the base-advance replay the permission's
        // wait deferred.
        if answer.item_suspended {
            if record.condition.holds_branch() {
                cairn_core::internal::orchestrator::base_advance::on_branch_hold_released(
                    &orch,
                    &record.job_id,
                );
            }
            return;
        }
        // WHY: a withdrawn permission hands the row back, so its release is awaited before settling;
        // otherwise a restart finds the row pending.
        durable_suspend::await_inner_wait_release(&db, &record).await;
        let (verdict, output) = control.detached_settlement(&answer.resume_text);
        durable_suspend::drive_resolution(
            &orch,
            &db,
            &record,
            durable_suspend::Answer::settled_batch(&answer.resume_text, answer.is_error, &verdict),
            false,
        )
        .await;
        control
            .ledger
            .end(ledger::End::Resumed, None, Some(answer.resume_text.len()));
        control.persist_snapshot(&db).await;
        detached::settle_after_park(&orch, &db, &control.request_id, &verdict, &output).await;
    });
}

#[derive(Clone)]
pub struct DetachedRecord {
    pub(super) db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
}

pub const NO_RESUMABLE_CALL: &str =
    "its carrier cannot suspend a nested tool call and resume it in place";

pub(super) const SCRIPT_CANNOT_PARK: &str = "a script or CLI call cannot park an agent turn";

pub(super) const RUNNER_STOPPED_WHILE_RUNNING: &str =
    "this runner stopped while the batch ran on another machine, and the next runner settles it";

pub const TRANSPORT_CLOSED: &str = "its transport closed before it answered";

pub(super) const TURN_SUSPENDED: &str =
    "a sibling call suspended its turn, and its carrier ended this call with it";

pub async fn record_detached(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    reason: &str,
) -> Result<DetachedRecord, String> {
    let _record_guard = control.record_gate.lock().await;
    if let Some(db) = control.recorded_db() {
        return Ok(DetachedRecord { db });
    }
    if request.run_id.is_none() {
        return Err("it belongs to no agent run".into());
    }
    let pending = control.hold_before_writing(&orch.fleet);
    let (ctx, db) = match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
        Ok(found) => found,
        Err(error) => {
            if let Some(pending) = pending {
                pending.withdraw();
            }
            return Err(format!("its run could not be found ({error})"));
        }
    };
    if let Some(existing) = detached::load(&db, &control.request_id).await? {
        if !matches!(
            existing.state,
            detached::DetachedState::Parked | detached::DetachedState::Running
        ) {
            if let Some(pending) = pending {
                pending.withdraw();
            }
            return Err("this batch's durable authority was already retired".into());
        }
        control.row_written(db.clone());
        if let Some(pending) = pending {
            pending.keep();
        }
        return Ok(DetachedRecord { db });
    }
    let waiting_on = control.unplaced();
    let batch = detached::DetachedBatch {
        request_id: control.request_id.clone(),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        label: batch_label(control.runs(&request.payload)),
        identity: batch_identity(control.correlation_payload(&request.payload))
            .map(|identity| identity.to_string()),
        commits: control.commits,
        holds_branch: control.holds_branch(),
        state: match waiting_on {
            Some(_) => detached::DetachedState::Parked,
            None => detached::DetachedState::Running,
        },
        waiting_on: waiting_on.clone(),
        verdict: None,
        output: None,
        commit_id: None,
        reason: reason.to_string(),
        lost_evidence: None,
        created_ms: chrono::Utc::now().timestamp_millis(),
        settled_ms: None,
        notified_ms: None,
        settlement: control.persisted_for_record(&orch.fleet),
        late_report: None,
        published_ms: None,
        notice_undeliverable: None,
        number: control.ledger.number(),
        owner_home: control.owner().and_then(|owner| owner.home),
    };
    if let Err(error) = detached::insert(&db, &batch).await {
        if let Some(pending) = pending {
            if let Ok(None) = detached::load(&db, &control.request_id).await {
                pending.withdraw();
            }
        }
        return Err(error);
    }
    let admitted = control.row_written(db.clone());
    if let Some(pending) = pending {
        pending.keep();
    }
    control.flush_admitted_cancel_notes(&db).await;
    if admitted && waiting_on.is_some() {
        control.mark_row_admitted(&db).await;
    }
    if reason != detached::INLINE_CAPTURE {
        call_batches::announce(orch, &batch.job_id);
    }
    Ok(DetachedRecord { db })
}

pub(super) fn spawn_detached_resolver(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    record: DetachedRecord,
    rx: tokio::sync::oneshot::Receiver<BatchAnswer>,
) {
    let orch = orch.clone();
    let live = detached::LiveResolver::claim(&control.request_id);
    cairn_common::task::spawn(async move {
        let _live = live;
        let answer = rx.await.unwrap_or_else(|_| BatchAnswer::task_failed());
        let Some(answer) = control.left_for_next_runner(&orch, answer) else {
            return;
        };
        let (verdict, output) = control.detached_settlement(&answer.resume_text);
        control.persist_snapshot(&record.db).await;
        detached::settle_and_deliver(&orch, &record.db, &control.request_id, &verdict, &output)
            .await;
    });
}

pub(crate) fn known_own_call(orch: &Orchestrator, request: &McpCallbackRequest) -> bool {
    request.tool_use_id.is_some()
        || request
            .run_id
            .as_deref()
            .is_some_and(|run_id| live_backend(orch, run_id).as_deref() == Some("codex"))
}

pub(super) async fn transcript_records_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    turn_id: Option<String>,
) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let Ok((_, db)) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
    else {
        return false;
    };
    let turn_id = match turn_id {
        Some(turn_id) => turn_id,
        None => {
            match cairn_core::internal::runs::durable_suspend::suspending_turn_id(orch, &db, run_id)
                .await
            {
                Some(turn_id) => turn_id,
                None => return false,
            }
        }
    };
    !matches!(
        claim_batch_tool_use_id(&db, run_id, &turn_id, &request.payload).await,
        Claim::None
    )
}

fn live_backend(orch: &Orchestrator, run_id: &str) -> Option<String> {
    orch.process_state
        .processes
        .lock()
        .ok()
        .and_then(|processes| processes.get(run_id).and_then(|run| run.backend.clone()))
}

// WHY: the shim carries Codex's `callId` too, so only the backend tells whether a park
// resumes in place.
pub(super) async fn cannot_resume_in_place(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> bool {
    let Some(run_id) = request.run_id.as_deref() else {
        return false;
    };
    let backend = match live_backend(orch, run_id) {
        Some(backend) => Some(backend),
        None => match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
            Ok((_, db)) => db
                .query_opt(
                    "SELECT s.backend FROM runs r JOIN sessions s ON s.id = r.session_id WHERE r.id = ?1",
                    cairn_db::turso::params![run_id.to_string()],
                    |row| row.opt_text(0),
                )
                .await
                .ok()
                .flatten()
                .flatten(),
            Err(_) => None,
        },
    };
    backend.as_deref() == Some("codex")
}

pub(super) async fn detach_dropped_call(
    orch: Orchestrator,
    control: std::sync::Arc<BatchControl>,
    request: McpCallbackRequest,
    recorded: Option<DetachedRecord>,
    rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
) {
    let Some(rx) = rx else {
        return;
    };
    let record = match recorded {
        Some(record) => Ok(record),
        None => record_detached(&orch, &request, &control, TRANSPORT_CLOSED).await,
    };
    match record {
        Ok(record) => {
            if let Err(error) =
                detached::detach_inline(&orch, &record.db, &control.request_id, TRANSPORT_CLOSED)
                    .await
            {
                log::warn!("could not record run batch transport loss: {error}");
            }
            log::warn!(
                "run answer lost; batch {} keeps running detached",
                control.request_id
            );
            spawn_detached_resolver(&orch, control, record, rx);
        }
        Err(error) => log::warn!(
            "run answer lost; batch {} could not be recorded as detached ({error}); its result reaches only the log",
            control.request_id
        ),
    }
}

const HELD_DELIVERY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

pub(super) fn retry_held_delivery(orch: &Orchestrator, held: HeldCall) {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(HELD_DELIVERY_RETRY).await;
        if let Err(error) = cairn_core::internal::runs::durable_suspend::deliver_held_inline(
            &orch,
            &held.db,
            &held.record,
        )
        .await
        {
            log::warn!(
                "held run batch {} still could not record its inline answer: {error}",
                held.record.id
            );
        }
    });
}

pub(super) async fn release_steered_hold(orch: &Orchestrator, held: HeldCall) {
    use cairn_core::internal::runs::durable_suspend::release_hold_answered_early;
    let Err(error) = release_hold_answered_early(orch, &held.db, &held.record).await else {
        return;
    };
    log::warn!(
        "held run batch {} answered early but could not settle its row: {error}",
        held.record.id
    );
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        tokio::time::sleep(HELD_DELIVERY_RETRY).await;
        if let Err(error) = release_hold_answered_early(&orch, &held.db, &held.record).await {
            log::warn!(
                "held run batch {} still could not settle its row after answering early: {error}",
                held.record.id
            );
        }
    });
}

pub(super) async fn park_dropped_hold(
    orch: &Orchestrator,
    control: std::sync::Arc<BatchControl>,
    held: HeldCall,
    rx: Option<tokio::sync::oneshot::Receiver<BatchAnswer>>,
) {
    match cairn_core::internal::runs::durable_suspend::convert_hold_to_park(
        orch,
        &held.db,
        &held.record,
    )
    .await
    {
        Ok(handoff) => {
            log::warn!(
                "run answer lost; held batch {} converted to park",
                control.request_id
            );
            if let Some(rx) = rx {
                spawn_parked_resolver(
                    orch,
                    control,
                    held.record,
                    held.db,
                    handoff,
                    ParkedAnswer::Pending(rx),
                );
            }
        }
        Err(error) => log::warn!(
            "run answer lost; held batch {} could not convert to park ({error}); it follows whatever settled its record",
            control.request_id
        ),
    }
}
