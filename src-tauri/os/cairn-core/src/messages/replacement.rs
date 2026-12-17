//! Replace the latest delivered operator message in the same job.
//!
//! One operation moves through three durable stages in `message_replacements`:
//! reserved, installed, failed. The journal owns the single editability
//! predicate (latest ledger delivery, its revision, the job's history revision,
//! no later operator input), and reservation, preparation and installation all
//! ask it again, so they cannot disagree about which message is editable.
//!
//! 1. **Reserve** under the job's launch lock, capturing the canonical head turn.
//!    A repeated request with the same idempotency key answers that operation's
//!    current stage and does nothing else.
//! 2. **Stop** the captured head outside the lock with confirmed call settlement,
//!    then reacquire the lock and require the head, the session and the
//!    reservation to be exactly what was captured. A send that lands meanwhile
//!    has already failed the reservation in the transaction that accepted it;
//!    sends are never queued behind an edit.
//! 3. **Prepare** while reserved: the abandoned suffix, the effects notice, and
//!    the continuation (a verified native rewind, or a cold seed of active
//!    history before the cut). The unsafe-continuation bit is committed before
//!    any native provider mutation. No corrected prompt is dispatched here.
//! 4. **Install** in one transaction (`execution::jobs::replacement::install`),
//!    then launch the installed turn through the ordinary funnel.
//!
//! Failure abandons rather than replays: the operation becomes `failed`, its
//! draft is returned, and the old history stays active. A bit left set by a
//! native preparation makes the next ordinary launch rebuild cold.

use std::sync::Arc;

use cairn_db::storage::message_replacements::{
    self as journal, ReplacementConflict, ReplacementOperation, ReplacementStage, ReserveOutcome,
    ReserveRequest,
};
use cairn_db::turso::params;
use cairn_models::interface::rewind::{
    select_rewind, BoundCheckpoint, BoundaryEvidence, DeliveryPosition, ExchangeOutcome,
    LiveConversation, NativeRewind, ProviderCheckpoint, ProviderPin, RewindProvider,
    RewindSelection,
};
use serde::Serialize;

use crate::execution::jobs::replacement::ReplacementContinuation;
use crate::models::{Event, Session};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};

/// The message the operator may edit now, with its full editable source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EditableDelivery {
    pub delivery_id: String,
    pub event_id: String,
    pub item_ordinal: i64,
    pub current_revision: i64,
    pub history_revision: i64,
    pub source: String,
}

/// The transport constructs this from authenticated operator authority; actor
/// identity is never accepted from the request body.
#[derive(Debug, Clone)]
pub struct ReplaceRequest {
    pub actor: cairn_common::identity::PrincipalRef,
    pub job_id: String,
    pub delivery_id: String,
    pub expected_revision: i64,
    pub expected_history_revision: i64,
    pub idempotency_key: String,
    pub source: String,
}

/// `operation_id` is absent only when the request was refused before any
/// operation was reserved; `draft` is the corrected text on every failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplaceOutcome {
    pub operation_id: Option<String>,
    pub stage: ReplacementStage,
    pub failure_code: Option<String>,
    pub draft: Option<String>,
}

/// Only a complete structured source proves which part was authored text.
pub(crate) fn editable_text(source_payload: &str) -> Option<String> {
    serde_json::from_str::<cairn_db::operator_deliveries::OperatorSource>(source_payload)
        .ok()
        .map(|source| source.text)
}

/// The target's source with only its authored text replaced.
fn replacement_payload(source_payload: &str, text: &str) -> Option<String> {
    let mut source =
        serde_json::from_str::<cairn_db::operator_deliveries::OperatorSource>(source_payload)
            .ok()?;
    source.text = text.to_string();
    serde_json::to_string(&source).ok()
}

fn owning_db(orch: &Orchestrator, job_id: &str) -> Result<Arc<LocalDb>, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())
    })
}

/// The editable message, offered only to the principal who authored it.
pub fn get_editable_operator_delivery(
    orch: &Orchestrator,
    job_id: &str,
    actor: &cairn_common::identity::PrincipalRef,
) -> Result<Option<EditableDelivery>, String> {
    let db = owning_db(orch, job_id)?;
    if !replacement_backend_supported(&db, job_id)? {
        return Ok(None);
    }
    let job_id = job_id.to_string();
    let target = run_db_blocking(move || async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move { journal::editable_target_conn(conn, &job_id).await })
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    Ok(target
        .filter(|target| target.delivery.is_owned_by(actor))
        .and_then(|target| {
            Some(EditableDelivery {
                source: editable_text(&target.delivery.source_payload)?,
                delivery_id: target.delivery.id,
                event_id: target.delivery.event_id,
                item_ordinal: target.delivery.item_ordinal,
                current_revision: target.delivery.current_revision,
                history_revision: target.history.revision,
            })
        }))
}

/// A replacement whose draft the operator can still recover after a reload or
/// restart: reserved (the client polls it with the same key) or failed and not
/// dismissed. `delivery` is the target as submitted, with its original source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingReplacement {
    pub operation_id: String,
    pub idempotency_key: String,
    pub stage: ReplacementStage,
    pub failure_code: Option<String>,
    pub draft: String,
    pub delivery: EditableDelivery,
}

/// Whether `operation` was requested by `actor`: the actor is part of the
/// immutable request the transport authenticated.
fn requested_by(
    operation: &ReplacementOperation,
    actor: &cairn_common::identity::PrincipalRef,
) -> Option<serde_json::Value> {
    let request: serde_json::Value = serde_json::from_str(&operation.request_payload).ok()?;
    (request.get("actor")? == &serde_json::to_value(actor).ok()?).then_some(request)
}

pub fn get_pending_operator_replacement(
    orch: &Orchestrator,
    job_id: &str,
    actor: &cairn_common::identity::PrincipalRef,
) -> Result<Option<PendingReplacement>, String> {
    let db = owning_db(orch, job_id)?;
    let job_id = job_id.to_string();
    let found = run_db_blocking(move || async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let Some(operation) = journal::pending_for_job_conn(conn, &job_id).await? else {
                    return Ok(None);
                };
                let target =
                    cairn_db::operator_deliveries::by_id_conn(conn, &operation.target_delivery_id)
                        .await?;
                Ok(target.map(|target| (operation, target)))
            })
        })
        .await
        .map_err(|error| error.to_string())
    })?;
    let Some((operation, target)) = found else {
        return Ok(None);
    };
    let Some(request) = requested_by(&operation, actor) else {
        return Ok(None);
    };
    let revision = |key: &str| request.get(key).and_then(serde_json::Value::as_i64);
    let (Some(draft), Some(source), Some(current_revision), Some(history_revision)) = (
        editable_text(&operation.replacement_payload),
        editable_text(&target.source_payload),
        revision("expectedRevision"),
        revision("expectedHistoryRevision"),
    ) else {
        return Ok(None);
    };
    Ok(Some(PendingReplacement {
        operation_id: operation.id,
        idempotency_key: operation.idempotency_key,
        stage: operation.stage,
        failure_code: operation.failure_code,
        draft,
        delivery: EditableDelivery {
            delivery_id: target.id,
            event_id: operation.cut_event_id,
            item_ordinal: operation.cut_item_ordinal,
            current_revision,
            history_revision,
            source,
        },
    }))
}

/// Abandon a failed operation's draft. Idempotent; reserved and installed
/// operations, and another principal's, are left untouched.
pub fn dismiss_operator_replacement(
    orch: &Orchestrator,
    job_id: &str,
    operation_id: &str,
    actor: &cairn_common::identity::PrincipalRef,
) -> Result<bool, String> {
    let db = owning_db(orch, job_id)?;
    let Some(operation) = run_db_blocking({
        let db = db.clone();
        let operation_id = operation_id.to_string();
        move || async move {
            journal::operation(&db, &operation_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?
    else {
        return Ok(false);
    };
    if operation.job_id != job_id || requested_by(&operation, actor).is_none() {
        return Ok(false);
    }
    let now = orch.services.clock.now();
    let dismissed = {
        let (db, job_id, operation_id) = (db.clone(), job_id.to_string(), operation_id.to_string());
        run_db_blocking(move || async move {
            db.write(|conn| {
                let (job_id, operation_id) = (job_id.clone(), operation_id.clone());
                Box::pin(async move {
                    journal::dismiss_draft_conn(conn, &job_id, &operation_id, now).await
                })
            })
            .await
            .map_err(|error| error.to_string())
        })?
    };
    if dismissed {
        emit_changed(orch, &db, job_id);
    }
    Ok(dismissed)
}

/// Jobs whose replacement is between reservation and its own launch. While a
/// job is fenced every launch through the ordinary funnel refuses, so neither a
/// send's flush nor an automatic successor can take ownership of the head being
/// stopped, rewound and replaced. Sends are not held anywhere new: they stay in
/// the existing queue (and have already failed the reservation), and the job is
/// flushed when the fence lifts. Process-local, like the launch lock it
/// complements; across a restart the reservation itself is abandoned.
static FENCED_JOBS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

/// Whether `job_id` is fenced by a replacement in progress.
pub(crate) fn launch_fenced(job_id: &str) -> bool {
    FENCED_JOBS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(job_id)
}

/// Lifts its job's fence when dropped, on every exit path.
struct Fence(String);

impl Fence {
    /// Raise the fence. The caller holds the job's launch lock.
    fn raise(job_id: &str) -> Self {
        FENCED_JOBS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(job_id.to_string());
        Self(job_id.to_string())
    }
}

impl Drop for Fence {
    fn drop(&mut self) {
        FENCED_JOBS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.0);
    }
}

/// Why a reserved operation could not install. Each becomes its failure code.
enum Failure {
    Conflict(ReplacementConflict),
    Code(&'static str, String),
}

impl Failure {
    fn code(&self) -> &'static str {
        match self {
            Self::Conflict(conflict) => conflict.code(),
            Self::Code(code, _) => code,
        }
    }
}

fn refused(conflict: ReplacementConflict, draft: &str) -> ReplaceOutcome {
    ReplaceOutcome {
        operation_id: None,
        stage: ReplacementStage::Failed,
        failure_code: Some(conflict.code().to_string()),
        draft: Some(draft.to_string()),
    }
}

fn outcome_of(operation: &ReplacementOperation) -> ReplaceOutcome {
    let failed = operation.stage == ReplacementStage::Failed;
    ReplaceOutcome {
        operation_id: Some(operation.id.clone()),
        stage: operation.stage.clone(),
        failure_code: operation.failure_code.clone(),
        draft: failed
            .then(|| editable_text(&operation.replacement_payload))
            .flatten(),
    }
}

fn emit_changed(orch: &Orchestrator, db: &Arc<LocalDb>, job_id: &str) {
    for table in [
        "message_replacements",
        "job_history_revisions",
        "operator_deliveries",
    ] {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": table, "action": "update", "jobId": job_id}),
        );
    }
    let db = db.clone();
    let job_id = job_id.to_string();
    if let Ok(change) = run_db_blocking(move || async move {
        Ok::<_, String>(crate::notify::job_db_change_for_id(&db, &job_id, "update").await)
    }) {
        let _ = orch.services.emitter.emit("db-change", change);
    }
}

pub fn replace_operator_delivery(
    orch: &Orchestrator,
    request: ReplaceRequest,
) -> Result<ReplaceOutcome, String> {
    let db = owning_db(orch, &request.job_id)?;
    // A repeat of a request already accepted answers its current stage without
    // waiting on the launch lock an in-flight replacement may hold.
    if let Some(prior) = operation_by_key(&db, &request)? {
        return Ok(if prior.request_payload == request_payload(&request) {
            outcome_of(&prior)
        } else {
            refused(ReplacementConflict::IdempotencyMismatch, &request.source)
        });
    }
    if crate::threads::is_dormant_thread_session_sync(&db, &request.job_id) {
        return Err(crate::threads::dormant_thread_refusal());
    }
    let (operation, fence) = match reserve(orch, &db, &request)? {
        (ReserveOutcome::Reserved(operation), Some(fence)) => (operation, fence),
        (ReserveOutcome::Reserved(_), None) => {
            unreachable!("a reservation always raises its fence")
        }
        (ReserveOutcome::Existing(prior), _) => return Ok(outcome_of(&prior)),
        (ReserveOutcome::Conflict(conflict), _) => return Ok(refused(conflict, &request.source)),
    };
    #[cfg(any(test, feature = "test-utils"))]
    super::replacement_lifecycle_tests::reach(
        orch,
        &request.job_id,
        super::replacement_lifecycle_tests::LifecyclePoint::Reserved,
    );
    emit_changed(orch, &db, &request.job_id);
    if let Err(failure) = drive(orch, &db, &operation, &request.source, fence) {
        if let Failure::Code(code, detail) = &failure {
            log::warn!(
                "message replacement {} for job {} failed ({code}): {detail}",
                operation.id,
                request.job_id
            );
        }
        // Never installed: whatever it holds for the successor run stops, and
        // that run's bearer is revoked, since the run will never exist.
        crate::backends::claude_held::discard(orch, &request.job_id, &operation.id);
        let code = failure.code();
        let operation_id = operation.id.clone();
        let fail_db = db.clone();
        run_db_blocking(move || async move {
            fail_db
                .write(|conn| {
                    let operation_id = operation_id.clone();
                    Box::pin(
                        async move { journal::fail_reserved_conn(conn, &operation_id, code).await },
                    )
                })
                .await
                .map_err(|error| error.to_string())
        })?;
    }
    let current = load_operation(&db, &operation.id)?;
    emit_changed(orch, &db, &request.job_id);
    if current.stage == ReplacementStage::Failed {
        deliver_held_input(orch, &db, &request.job_id);
    }
    Ok(outcome_of(&current))
}

/// After a failed replacement lifts its fence, deliver the operator input the
/// fence kept the ordinary flush from launching. An installed replacement
/// needs none: its own launch claimed every queued item.
///
/// The reservation may also have blocked the queued launch of an earlier
/// correction's turn, which admission then withdrew and kept pending, unbound.
/// That turn is relaunched here, through the ordinary funnel under the launch
/// lock, only while it is still the head owning the job's current correction;
/// its launch claims any queued input too, so one launch serves both.
fn deliver_held_input(orch: &Orchestrator, db: &Arc<LocalDb>, job_id: &str) {
    let lock = orch.job_launch_lock(job_id);
    let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    match kept_correction_head(db, job_id) {
        Ok(true) => {
            if let Err(error) =
                crate::execution::jobs::lifecycle::continue_job_launch_locked_for_replacement(
                    orch, job_id, guard,
                )
            {
                log::warn!(
                    "could not relaunch the correction a failed replacement of {job_id} held back: {error}"
                );
            }
            return;
        }
        Ok(false) => drop(guard),
        Err(error) => {
            drop(guard);
            log::warn!(
                "could not read {job_id}'s correction head after a failed replacement: {error}"
            );
        }
    }
    let pending = {
        let db = db.clone();
        let job_id = job_id.to_string();
        run_db_blocking(move || async move {
            db.read(|conn| {
                let job_id = job_id.clone();
                Box::pin(async move { journal::later_operator_input_conn(conn, &job_id).await })
            })
            .await
            .map_err(|error| error.to_string())
        })
    };
    match pending {
        Ok(false) => {}
        Ok(true) => {
            if let Err(error) = crate::execution::jobs::continue_job_impl(
                crate::execution::jobs::WakeCause::Addressed,
                orch,
                job_id,
                None,
                None,
                None,
            ) {
                log::warn!(
                    "could not deliver input held by a failed replacement of {job_id}: {error}"
                );
            }
        }
        Err(error) => {
            log::warn!("could not read input held by a failed replacement of {job_id}: {error}")
        }
    }
}

/// Whether `job_id`'s head is a correction's pending turn no launch holds
/// (withdrawn and kept), still owning the job's current correction.
fn kept_correction_head(db: &Arc<LocalDb>, job_id: &str) -> Result<bool, String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                          WHERE j.id = ?1 AND t.state = 'pending' AND t.run_id IS NULL",
                        params![job_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(false);
                };
                let turn_id = row.text(0)?;
                drop(rows);
                Ok(journal::correction_ownership_conn(conn, &turn_id).await?
                    == journal::CorrectionOwnership::Current)
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

fn request_payload(request: &ReplaceRequest) -> String {
    serde_json::json!({
        "actor": request.actor,
        "deliveryId": request.delivery_id,
        "expectedRevision": request.expected_revision,
        "expectedHistoryRevision": request.expected_history_revision,
        "source": request.source,
    })
    .to_string()
}

fn operation_by_key(
    db: &Arc<LocalDb>,
    request: &ReplaceRequest,
) -> Result<Option<ReplacementOperation>, String> {
    let db = db.clone();
    let (job_id, key) = (request.job_id.clone(), request.idempotency_key.clone());
    run_db_blocking(move || async move {
        let id = db
            .query_opt(
                "SELECT id FROM message_replacements WHERE job_id = ?1 AND idempotency_key = ?2",
                (job_id, key),
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        match id {
            Some(id) => journal::operation(&db, &id)
                .await
                .map_err(|error| error.to_string()),
            None => Ok(None),
        }
    })
}

fn load_operation(db: &Arc<LocalDb>, operation_id: &str) -> Result<ReplacementOperation, String> {
    let db = db.clone();
    let operation_id = operation_id.to_string();
    run_db_blocking(move || async move {
        journal::operation(&db, &operation_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("replacement {operation_id} vanished"))
    })
}

fn head_turn(db: &Arc<LocalDb>, job_id: &str) -> Result<Option<crate::models::Turn>, String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        cairn_core_base::jobs::queries::get_head_turn_for_job(&db, &job_id)
            .await
            .map_err(|error| error.to_string())
    })
}

fn current_session_id(db: &Arc<LocalDb>, job_id: &str) -> Result<Option<String>, String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        db.query_opt(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            (job_id,),
            |row| row.opt_text(0),
        )
        .await
        .map(Option::flatten)
        .map_err(|error| error.to_string())
    })
}

// HTTP replay and pre-dispatch recovery have not established the replacement
// adoption contract. Do not offer an edit that can silently duplicate its input.
fn replacement_backend_supported(db: &Arc<LocalDb>, job_id: &str) -> Result<bool, String> {
    let db = db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        db.query_opt(
            "SELECT s.backend FROM jobs j JOIN sessions s ON s.id = j.current_session_id WHERE j.id = ?1",
            (job_id,),
            |row| row.text(0),
        )
        .await
        .map(|backend| backend.is_some_and(|backend| RewindProvider::from_backend_key(&backend) != RewindProvider::Other))
        .map_err(|error| error.to_string())
    })
}

fn reserve(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    request: &ReplaceRequest,
) -> Result<(ReserveOutcome, Option<Fence>), String> {
    let lock = orch.job_launch_lock(&request.job_id);
    let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if launch_fenced(&request.job_id) {
        return Ok((
            ReserveOutcome::Conflict(ReplacementConflict::AnotherReservation),
            None,
        ));
    }
    if !replacement_backend_supported(db, &request.job_id)? {
        return Ok((
            ReserveOutcome::Conflict(ReplacementConflict::UnsupportedBackend),
            None,
        ));
    }
    let Some(head) = head_turn(db, &request.job_id)? else {
        return Ok((
            ReserveOutcome::Conflict(ReplacementConflict::HeadMoved),
            None,
        ));
    };
    let Some(session_id) = current_session_id(db, &request.job_id)? else {
        return Ok((
            ReserveOutcome::Conflict(ReplacementConflict::HeadMoved),
            None,
        ));
    };
    let outcome = reserve_in(orch, db, request, head, session_id)?;
    // Raised under the same launch lock that admitted the reservation, so no
    // launch can slip between them.
    let fence =
        matches!(outcome, ReserveOutcome::Reserved(_)).then(|| Fence::raise(&request.job_id));
    Ok((outcome, fence))
}

fn reserve_in(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    request: &ReplaceRequest,
    head: crate::models::Turn,
    session_id: String,
) -> Result<ReserveOutcome, String> {
    let db = db.clone();
    let request = request.clone();
    let payload = request_payload(&request);
    let now = orch.services.clock.now();
    run_db_blocking(move || async move {
        db.write(|conn| {
            let request = request.clone();
            let payload = payload.clone();
            let head = head.clone();
            let session_id = session_id.clone();
            Box::pin(async move {
                // The corrected source keeps every structured field of the
                // target; only a target with editable text can be replaced.
                let replacement = match cairn_db::operator_deliveries::latest_conn(
                    conn,
                    &request.job_id,
                )
                .await?
                {
                    Some(target)
                        if target.id == request.delivery_id
                            && !target.is_owned_by(&request.actor) =>
                    {
                        return Ok(ReserveOutcome::Conflict(ReplacementConflict::NotOwner));
                    }
                    Some(target) if target.id == request.delivery_id => {
                        match replacement_payload(&target.source_payload, &request.source) {
                            Some(replacement) => replacement,
                            None => {
                                return Ok(ReserveOutcome::Conflict(
                                    ReplacementConflict::MissingSource,
                                ))
                            }
                        }
                    }
                    // Not the latest: reserve_conn answers an existing key or
                    // reports which predicate failed, writing nothing.
                    _ => String::new(),
                };
                journal::reserve_conn(
                    conn,
                    &ReserveRequest {
                        operation_id: cairn_common::ids::mint_child(&request.job_id),
                        job_id: request.job_id.clone(),
                        idempotency_key: request.idempotency_key.clone(),
                        request_payload: payload,
                        expected_history_revision: request.expected_history_revision,
                        target_delivery_id: request.delivery_id.clone(),
                        target_revision: request.expected_revision,
                        captured_turn_id: head.id.clone(),
                        captured_run_id: head.run_id.clone(),
                        old_session_id: session_id,
                        replacement_payload: replacement,
                        created_at: now,
                    },
                )
                .await
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

fn drive(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    operation: &ReplacementOperation,
    text: &str,
    fence: Fence,
) -> Result<(), Failure> {
    // Stop outside launch authority: stopping takes the lock itself, and no
    // database transaction is held across it.
    if let Some(run_id) = operation.captured_run_id.as_deref() {
        crate::orchestrator::lifecycle::stop_session_with_confirmed_call_settlement(
            orch,
            run_id,
            Some(&operation.captured_turn_id),
        )
        .map_err(|error| Failure::Code("stop_unsettled", error))?;
    }
    let lock = orch.job_launch_lock(&operation.job_id);
    let guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    revalidate(db, operation)?;
    let predecessor = load_session(db, &operation.old_session_id)?;
    // The successor's run exists before installation only as this id, so a
    // process prepared now is attributed to the run that will deliver it.
    let successor_run_id = cairn_common::ids::mint_child(&operation.job_id);
    let correction_id = cairn_common::ids::mint_child(&successor_run_id);
    let continuation = prepare(
        orch,
        db,
        operation,
        &predecessor,
        &successor_run_id,
        &correction_id,
    )?;
    release_predecessor(orch, operation)?;
    let prepared = load_operation(db, &operation.id)
        .map_err(|error| Failure::Code("install_failed", error))?;
    let installed = {
        let db = db.clone();
        let predecessor = predecessor.clone();
        let text = text.to_string();
        let continuation = continuation.clone();
        run_db_blocking(move || async move {
            crate::execution::jobs::replacement::install(
                &db,
                &prepared,
                &predecessor,
                &text,
                &continuation,
                &successor_run_id,
                &correction_id,
            )
            .await
        })
        .map_err(|error| Failure::Code("install_failed", error))?
        .map_err(Failure::Conflict)?
    };
    #[cfg(any(test, feature = "test-utils"))]
    super::replacement_lifecycle_tests::reach(
        orch,
        &operation.job_id,
        super::replacement_lifecycle_tests::LifecyclePoint::Installed,
    );
    emit_changed(orch, db, &operation.job_id);
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "events", "action": "insert", "runId": installed.run_id, "sessionId": installed.session_id}),
    );
    // The launch lock is still held, so lifting the fence admits exactly this
    // launch. Installed is final: a launch failure leaves the pending turn and
    // its run for the ordinary launch paths, never another edit.
    drop(fence);
    if let Err(error) =
        crate::execution::jobs::lifecycle::continue_job_launch_locked_for_replacement(
            orch,
            &operation.job_id,
            guard,
        )
    {
        log::warn!(
            "installed replacement {} (turn {}, event {}) did not launch yet: {error}",
            operation.id,
            installed.turn_id,
            installed.event_id
        );
    }
    Ok(())
}

fn revalidate(db: &Arc<LocalDb>, operation: &ReplacementOperation) -> Result<(), Failure> {
    let current = load_operation(db, &operation.id)
        .map_err(|error| Failure::Code("revalidate_failed", error))?;
    if current.stage != ReplacementStage::Reserved {
        return Err(Failure::Conflict(match current.failure_code.as_deref() {
            Some("send_conflict") => ReplacementConflict::SendConflict,
            _ => ReplacementConflict::NoLongerReserved,
        }));
    }
    let head = head_turn(db, &operation.job_id)
        .map_err(|error| Failure::Code("revalidate_failed", error))?;
    let settled_captured_head = head
        .as_ref()
        .is_some_and(|head| head.id == operation.captured_turn_id && head.state.is_terminal());
    let session = current_session_id(db, &operation.job_id)
        .map_err(|error| Failure::Code("revalidate_failed", error))?;
    if !settled_captured_head || session.as_deref() != Some(operation.old_session_id.as_str()) {
        return Err(Failure::Conflict(ReplacementConflict::HeadMoved));
    }
    Ok(())
}

fn load_session(db: &Arc<LocalDb>, session_id: &str) -> Result<Session, Failure> {
    let db = db.clone();
    let session_id = session_id.to_string();
    run_db_blocking(move || async move {
        crate::sessions::queries::get(&db, &session_id)
            .await
            .map_err(|error| error.to_string())
    })
    .map_err(|error| Failure::Code("session_unavailable", error))
}

/// Everything the operation needs while still reserved, recorded on it before
/// installation. Returns the continuation the installed turn will start with.
/// End the predecessor's warm process: two processes must never hold one
/// provider conversation. Idempotent, so it runs wherever the provider needs
/// it gone (before a Claude rewind opens; after a Codex one reverts).
fn release_predecessor(
    orch: &Orchestrator,
    operation: &ReplacementOperation,
) -> Result<(), Failure> {
    if let Some(run_id) = orch
        .process_state
        .find_process_by_session(&operation.old_session_id)
    {
        if !crate::orchestrator::lifecycle::release_and_stop_process(orch, &run_id) {
            return Err(Failure::Code(
                "process_not_stopped",
                format!("warm process {run_id} did not stop"),
            ));
        }
    }
    Ok(())
}

fn prepare(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    operation: &ReplacementOperation,
    predecessor: &Session,
    successor_run_id: &str,
    correction_id: &str,
) -> Result<ReplacementContinuation, Failure> {
    let history = {
        let db = db.clone();
        let job_id = operation.job_id.clone();
        run_db_blocking(move || async move {
            crate::transcripts::history::load_job_history_reporting(
                &db,
                &job_id,
                crate::transcripts::history::HistoryMode::Active,
            )
            .await
            .map_err(|error| error.to_string())
        })
        .map_err(|error| Failure::Code("history_unavailable", error))?
    };
    let (context_event_id, context_item_ordinal) = history
        .conservative_context_boundary(&operation.cut_event_id, operation.cut_item_ordinal)
        .map_err(|error| Failure::Code("history_unavailable", error.to_string()))?;
    let expanded_cut = context_event_id != operation.cut_event_id
        || context_item_ordinal != operation.cut_item_ordinal;
    let cut = history
        .events
        .iter()
        .position(|event| event.id == context_event_id)
        .ok_or_else(|| {
            Failure::Code(
                "history_unavailable",
                "the target event is not in active history".into(),
            )
        })?;
    let unavailable =
        |error: journal::JournalRejected| Failure::Code("history_unavailable", error.to_string());
    let positions: std::collections::HashMap<_, _> = history
        .events
        .iter()
        .filter(|event| !journal::is_derived_row_id(&event.id, &history.replacements))
        .filter_map(|event| {
            Some((
                event.id.as_str(),
                journal::JournalPosition::of_event(event, &history.run_sequences)?,
            ))
        })
        .collect();
    let context = positions
        .get(context_event_id.as_str())
        .copied()
        .ok_or_else(|| {
            unavailable(journal::JournalRejected::new(
                Some(&operation.id),
                format!("no stored position for context boundary {context_event_id}"),
            ))
        })?;
    let proposal = journal::HistoryReplacement {
        operation_id: operation.id.clone(),
        revision: operation.expected_history_revision + 1,
        cut_event_id: operation.cut_event_id.clone(),
        cut_item_ordinal: operation.cut_item_ordinal,
        context_event_id: context_event_id.clone(),
        abandoned_event_ids: journal::suffix_ids(
            &history.events,
            &history.run_sequences,
            &history.replacements,
            &operation.id,
            context,
        )
        .map_err(unavailable)?,
        replacement_event_id: correction_id.to_string(),
        effects_notice: None,
    };
    journal::place_suffix(&proposal, |id| positions.get(id).copied()).map_err(unavailable)?;
    let abandoned = proposal.abandoned_event_ids;
    let notice = {
        let db = db.clone();
        let job_id = operation.job_id.clone();
        let source = history.events.clone();
        let suffix = abandoned.clone();
        run_db_blocking(move || async move {
            crate::messages::replacement_effects::collect_effects_notice(
                &db, &job_id, &source, &suffix,
            )
            .await
            .map_err(|error| error.to_string())
        })
        .map_err(|error| Failure::Code("effects_unavailable", error))?
    };
    if notice.blocks_admission {
        return Err(Failure::Code(
            "effects_unsettled",
            "owned work from the abandoned response has not settled".into(),
        ));
    }
    // A delivery-bound checkpoint can retain the spanning assistant event.
    // Only the reconstructed earlier prefix represents this conservative cut.
    let selection = if expanded_cut {
        RewindSelection::Cold(cairn_models::interface::rewind::ColdReason::MidTurn)
    } else {
        select_rewind(
            checkpoint(db, operation)?.as_ref(),
            &boundary_evidence(
                db,
                &BoundaryScope {
                    job_id: &operation.job_id,
                    delivery_id: &operation.target_delivery_id,
                    cut_item_ordinal: operation.cut_item_ordinal,
                    captured_turn_id: &operation.captured_turn_id,
                    backend_id: predecessor.backend_id.as_deref(),
                },
                &history,
                cut,
            )?,
            &live_conversation(predecessor),
        )
    };
    let seed = || -> Result<String, Failure> {
        crate::execution::jobs::lifecycle::compose_replacement_reseed(
            orch,
            db,
            &operation.job_id,
            predecessor,
            &context_event_id,
            context_item_ordinal,
            history.events[cut].created_at,
        )
        .map_err(|error| Failure::Code("cold_seed_unavailable", error))
    };
    let cold = |reason: &str| -> Result<ReplacementContinuation, Failure> {
        Ok(ReplacementContinuation::Cold {
            reason: reason.to_string(),
            seed: seed()?,
        })
    };
    use cairn_models::interface::rewind::RewindTakesEffect;
    let continuation = match selection {
        // A revert-on-open rewind needs the predecessor's live provider
        // control. Without one nothing can apply it, and nothing was mutated,
        // so a message whose process has already gone stays editable cold.
        RewindSelection::Native(rewind)
            if rewind.takes_effect() == RewindTakesEffect::OnOpen
                && !operation.captured_run_id.as_deref().is_some_and(|run_id| {
                    orch.process_state
                        .capture_process_identity(run_id)
                        .is_some()
                }) =>
        {
            cold(NATIVE_CONTEXT_UNAVAILABLE)?
        }
        RewindSelection::Native(rewind)
            if rewind.takes_effect() == RewindTakesEffect::OnFirstTurn =>
        {
            // Composed now, while reserved, so a launch that finds the held
            // process gone starts from exactly this prefix.
            let fallback_seed = seed()?;
            release_predecessor(orch, operation)?;
            mark_provider_unsafe(db, &operation.id)?;
            match hold_claude(orch, db, operation, predecessor, &rewind, successor_run_id) {
                Ok(()) => ReplacementContinuation::Held {
                    run_id: successor_run_id.to_string(),
                    rewind,
                    fallback_seed,
                },
                // Opening delivers nothing, so Claude's stored conversation is
                // uncut and the message stays editable cold.
                Err(error) => {
                    log::warn!(
                        "replacement {}: no held Claude process ({error}); replacing cold",
                        operation.id
                    );
                    ReplacementContinuation::Cold {
                        reason: NATIVE_CONTEXT_UNAVAILABLE.to_string(),
                        seed: fallback_seed,
                    }
                }
            }
        }
        RewindSelection::Native(rewind) => {
            let fallback_seed = seed()?;
            mark_provider_unsafe(db, &operation.id)?;
            ReplacementContinuation::Native {
                conversation_id: prepare_native(orch, operation, &rewind)?,
                fallback_seed,
                prepared_boot: orch.boot_at,
            }
        }
        RewindSelection::Cold(reason) => cold(reason.as_str())?,
    };
    let encoded = serde_json::to_string(&continuation)
        .map_err(|error| Failure::Code("prepare_failed", error.to_string()))?;
    let recorded = {
        let db = db.clone();
        let operation_id = operation.id.clone();
        let notice = notice.context();
        run_db_blocking(move || async move {
            db.write(|conn| {
                let (operation_id, abandoned, notice, encoded) = (
                    operation_id.clone(),
                    abandoned.clone(),
                    notice.clone(),
                    encoded.clone(),
                );
                let context_event_id = context_event_id.clone();
                Box::pin(async move {
                    if !journal::record_context_cut_conn(
                        conn,
                        &operation_id,
                        &context_event_id,
                        context_item_ordinal,
                    )
                    .await?
                    {
                        return Ok(false);
                    }
                    journal::record_preparation_conn(
                        conn,
                        &operation_id,
                        &abandoned,
                        notice.as_deref(),
                        &encoded,
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())
        })
        .map_err(|error| Failure::Code("prepare_failed", error))?
    };
    if !recorded {
        return Err(Failure::Conflict(ReplacementConflict::NoLongerReserved));
    }
    Ok(continuation)
}

/// The checkpoint recorded on the target delivery, bound to that delivery.
fn checkpoint(
    db: &Arc<LocalDb>,
    operation: &ReplacementOperation,
) -> Result<Option<BoundCheckpoint>, Failure> {
    let db = db.clone();
    let delivery_id = operation.target_delivery_id.clone();
    let raw = run_db_blocking(move || async move {
        db.query_opt(
            "SELECT provider_checkpoint FROM operator_deliveries WHERE id = ?1",
            (delivery_id,),
            |row| row.opt_text(0),
        )
        .await
        .map(Option::flatten)
        .map_err(|error| error.to_string())
    })
    .map_err(|error| Failure::Code("prepare_failed", error))?;
    // An unreadable checkpoint proves nothing, which selects the cold path.
    Ok(raw
        .and_then(|raw| serde_json::from_str::<ProviderCheckpoint>(&raw).ok())
        .map(|checkpoint| BoundCheckpoint {
            delivery_id: operation.target_delivery_id.clone(),
            checkpoint,
        }))
}

fn live_conversation(predecessor: &Session) -> LiveConversation {
    let provider = RewindProvider::from_backend_key(&predecessor.backend);
    let tools = cairn_models::managed::ManagedTools::for_host();
    let pin = match provider {
        RewindProvider::Claude => ProviderPin::installed(&tools.claude),
        RewindProvider::Codex => ProviderPin::installed(&tools.codex),
        RewindProvider::Antigravity | RewindProvider::Other => None,
    };
    LiveConversation {
        provider,
        conversation_id: predecessor.backend_id.clone(),
        pin,
    }
}

/// What the boundary decision is about: the replaced delivery and the provider
/// conversation it sits in.
struct BoundaryScope<'a> {
    job_id: &'a str,
    delivery_id: &'a str,
    cut_item_ordinal: i64,
    /// The head turn captured at reservation, which may be an automatic
    /// successor with no events yet.
    captured_turn_id: &'a str,
    /// The predecessor session's provider conversation.
    backend_id: Option<&'a str>,
}

/// Records a launch writes into a turn before its input that carry no
/// conversation content: the system prompt, which every launch re-sends
/// whole, and the CLI's init report. Anything else earlier in the turn is
/// input the message followed.
fn is_launch_bookkeeping(event: &Event) -> bool {
    is_launch_bookkeeping_type(&event.event_type)
}

/// Records a launch writes ahead of its input that are not conversation the
/// provider received: the system prompt, the CLI's init, and the session
/// boundary's continuity metadata. They neither put a message mid-turn nor
/// make the history before a replaced message non-empty.
pub fn is_launch_bookkeeping_type(event_type: &str) -> bool {
    matches!(
        event_type,
        "system:prompt" | "system:init" | "system:session_boundary"
    )
}

fn completely_reconstructed(
    reconstruction: &std::collections::HashMap<
        String,
        cairn_core_base::storage::events::Reconstruction,
    >,
    event: &Event,
) -> bool {
    use cairn_core_base::storage::events::Reconstruction;
    matches!(
        reconstruction.get(&event.id),
        Some(Reconstruction::Stored | Reconstruction::Restored | Reconstruction::RestoredLegacy)
    )
}

/// What Cairn's own records say about the boundary, read only within the
/// provider conversation the checkpoint would rewind: the sessions of this job
/// that carried the predecessor's backend conversation id.
fn boundary_evidence(
    db: &Arc<LocalDb>,
    scope: &BoundaryScope<'_>,
    history: &crate::transcripts::history::LoadedJobHistory,
    cut: usize,
) -> Result<BoundaryEvidence, Failure> {
    let events = &history.events;
    let conversation_sessions: std::collections::HashSet<String> = match scope.backend_id {
        Some(backend_id) => {
            let db = db.clone();
            let (job_id, backend_id) = (scope.job_id.to_string(), backend_id.to_string());
            run_db_blocking(move || async move {
                db.query_all(
                    "SELECT id FROM sessions WHERE job_id = ?1 AND backend_id = ?2",
                    (job_id, backend_id),
                    |row| row.text(0),
                )
                .await
                .map_err(|error| error.to_string())
            })
            .map_err(|error| Failure::Code("prepare_failed", error))?
            .into_iter()
            .collect()
        }
        None => Default::default(),
    };
    let in_conversation = |event: &&Event| {
        event
            .session_id
            .as_ref()
            .is_some_and(|session| conversation_sessions.contains(session))
    };
    let target = &events[cut];
    let before: Vec<&Event> = events[..cut].iter().filter(in_conversation).collect();
    let in_target_turn =
        |event: &&&Event| target.turn_id.is_some() && event.turn_id == target.turn_id;
    let position = if scope.cut_item_ordinal > 0
        || before
            .iter()
            .filter(in_target_turn)
            .any(|event| !is_launch_bookkeeping(event))
    {
        DeliveryPosition::MidTurn
    } else if !before.iter().any(|event| event.event_type == "assistant") {
        DeliveryPosition::ConversationStart
    } else {
        DeliveryPosition::TurnOpening
    };
    // The last turn before the target's own: a new run's launch records sit
    // in the target turn ahead of its input.
    let preceding_turn = before
        .iter()
        .rev()
        .filter(|event| !in_target_turn(event))
        .find_map(|event| event.turn_id.clone());
    let exchange_outcome = |turn: &Option<String>| -> Result<ExchangeOutcome, Failure> {
        Ok(match turn {
            Some(turn_id) => {
                let db = db.clone();
                let turn_id = turn_id.clone();
                let state = run_db_blocking(move || async move {
                    db.query_opt("SELECT state FROM turns WHERE id = ?1", (turn_id,), |row| {
                        row.text(0)
                    })
                    .await
                    .map_err(|error| error.to_string())
                })
                .map_err(|error| Failure::Code("prepare_failed", error))?;
                match state.and_then(|state| state.parse::<crate::models::TurnState>().ok()) {
                    Some(crate::models::TurnState::Complete) => ExchangeOutcome::Completed,
                    Some(
                        crate::models::TurnState::Interrupted | crate::models::TurnState::Cancelled,
                    ) => ExchangeOutcome::Interrupted,
                    _ => ExchangeOutcome::Unknown,
                }
            }
            None => ExchangeOutcome::Unknown,
        })
    };
    let preceding_exchange = exchange_outcome(&preceding_turn)?;
    let mut excluded_exchange = exchange_outcome(&target.turn_id)?;
    let mut excluded_turns: std::collections::BTreeSet<String> = events[cut..]
        .iter()
        .filter(in_conversation)
        .filter_map(|event| event.turn_id.clone())
        .collect();
    excluded_turns.insert(scope.captured_turn_id.to_string());
    for turn in excluded_turns {
        let outcome = exchange_outcome(&Some(turn))?;
        if outcome != ExchangeOutcome::Completed {
            excluded_exchange = outcome;
            break;
        }
    }
    let is_tool = |event: &Event| event_has_tool_work(event);
    let in_preceding_turn =
        |event: &&&Event| preceding_turn.is_some() && event.turn_id == preceding_turn;
    let tool_free = !events[cut..].iter().any(is_tool)
        && !before
            .iter()
            .filter(in_preceding_turn)
            .any(|event| is_tool(event));
    let complete = |event: &Event| completely_reconstructed(&history.reconstruction, event);
    let source_complete = events[cut..].iter().all(complete)
        && before
            .iter()
            .filter(|event| in_preceding_turn(event) || in_target_turn(event))
            .all(|event| complete(event));
    Ok(BoundaryEvidence {
        delivery_id: scope.delivery_id.to_string(),
        position,
        preceding_exchange,
        excluded_exchange,
        tool_free,
        source_complete,
    })
}

/// A tool call or result in any of the shapes a transcript stores it: its own
/// `tool_use`/`tool_result` event, or the `toolUses` an assistant event carries.
/// An unreadable payload counts as tool work, which only ever selects cold.
fn event_has_tool_work(event: &Event) -> bool {
    if matches!(event.event_type.as_str(), "tool_use" | "tool_result") {
        return true;
    }
    let Ok(data) = serde_json::from_str::<serde_json::Value>(&event.data) else {
        return true;
    };
    data.get("toolUses")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|uses| !uses.is_empty())
        || data.get("toolUseId").is_some_and(|id| !id.is_null())
        || data
            .get("toolResult")
            .is_some_and(|result| !result.is_null())
}

fn mark_provider_unsafe(db: &Arc<LocalDb>, operation_id: &str) -> Result<(), Failure> {
    let db = db.clone();
    let operation_id = operation_id.to_string();
    run_db_blocking(move || async move {
        db.write(|conn| {
            let operation_id = operation_id.clone();
            Box::pin(async move { journal::mark_provider_unsafe_conn(conn, &operation_id).await })
        })
        .await
        .map_err(|error| error.to_string())
    })
    .map_err(|error| Failure::Code("prepare_failed", error))
}

/// Apply a verified rewind to the provider while the operation is reserved,
/// with no input dispatched. Codex makes the cut durable on its settled live
/// control, so an ordinary resume continues from it. Claude applies the cut
/// only with the first input to a newly opened process; it requires that exact
/// prepared process to survive installation, not an ordinary resume of the tip.
/// The cold reason when a verified native boundary has no live provider
/// control to rewind through.
const NATIVE_CONTEXT_UNAVAILABLE: &str = "native_context_unavailable";

fn prepare_native(
    orch: &Orchestrator,
    operation: &ReplacementOperation,
    rewind: &NativeRewind,
) -> Result<String, Failure> {
    if rewind.takes_effect() == cairn_models::interface::rewind::RewindTakesEffect::OnOpen {
        let run_id = operation.captured_run_id.as_deref().ok_or_else(|| {
            Failure::Code(
                "native_preparation_unavailable",
                "captured run is absent".into(),
            )
        })?;
        return crate::backends::stdin::prepare_rewind(&orch.process_state, run_id, rewind)
            .map_err(|error| Failure::Code("native_preparation_failed", error));
    }
    Err(Failure::Code(
        "native_preparation_unavailable",
        "this rewind requires a prepared process held across installation".into(),
    ))
}

/// Open and hold the Claude process the successor run `run_id` will adopt,
/// positioned at `rewind` and given nothing.
fn hold_claude(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    operation: &ReplacementOperation,
    predecessor: &Session,
    rewind: &NativeRewind,
    run_id: &str,
) -> Result<(), String> {
    let (open, segments) = crate::execution::jobs::replacement::held_open_config(
        orch,
        db,
        operation,
        predecessor,
        rewind,
        run_id,
    )?;
    crate::backends::claude_held::open(
        orch,
        crate::backends::claude_held::HeldKey {
            operation_id: operation.id.clone(),
            job_id: operation.job_id.clone(),
            run_id: run_id.to_string(),
        },
        open,
        segments,
    )
}

#[cfg(test)]
mod boundary_tests {
    use super::*;
    use crate::transcripts::history::{load_job_history_reporting, HistoryMode, LoadedJobHistory};
    use cairn_core_base::storage::events::Reconstruction;
    use cairn_models::interface::rewind::CodexHistoryMode;

    /// Two exchanges in one provider conversation `S`, each in its own run as
    /// a resumed launch writes them: the system prompt and the CLI's init ahead
    /// of the operator's input. `u2` is the replaced delivery.
    async fn opening_fixture(name: &str) -> Arc<LocalDb> {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('j','p','i','running','builder','builder','sess-1','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-1','j','claude','S','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-1','j','sess-1','exited',1,'fresh',1,1),('run-2','j','sess-1','exited',2,'resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at) VALUES
               ('turn-1','sess-1','run-1','j',1,'complete','initial',1,2,2),
               ('turn-2','sess-1','run-2','j',2,'complete','follow_up',3,4,4);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at) VALUES
               ('p1','run-1','sess-1','turn-1',1,10,'system:prompt','{}',NULL,10),
               ('i1','run-1','sess-1','turn-1',2,11,'system:init','{}',NULL,11),
               ('u1','run-1','sess-1','turn-1',3,12,'user','{\"eventType\":\"user\",\"isError\":false,\"content\":\"A\"}',NULL,12),
               ('a1','run-1','sess-1','turn-1',4,13,'assistant','{\"eventType\":\"assistant\",\"isError\":false,\"content\":\"A answer\"}',NULL,13),
               ('p2','run-2','sess-1','turn-2',1,20,'system:prompt','{}',NULL,20),
               ('i2','run-2','sess-1','turn-2',2,21,'system:init','{}',NULL,21),
               ('u2','run-2','sess-1','turn-2',4,23,'user','{\"eventType\":\"user\",\"isError\":false,\"content\":\"B\"}',NULL,23),
               ('a2','run-2','sess-1','turn-2',5,24,'assistant','{\"eventType\":\"assistant\",\"isError\":false,\"content\":\"B answer\"}',NULL,24);",
        )
        .await
        .unwrap();
        Arc::new(db)
    }

    /// The evidence production preparation reads for replacing `u2`, from the
    /// canonical history reader, after `edit` (which stands in for what the
    /// reader would report about an archived event).
    async fn evidence(
        db: &Arc<LocalDb>,
        captured_turn_id: &str,
        edit: impl FnOnce(&mut LoadedJobHistory),
    ) -> BoundaryEvidence {
        let mut history = load_job_history_reporting(db, "j", HistoryMode::Active)
            .await
            .unwrap();
        edit(&mut history);
        let cut = history
            .events
            .iter()
            .position(|event| event.id == "u2")
            .unwrap();
        let (db, captured) = (db.clone(), captured_turn_id.to_string());
        tokio::task::spawn_blocking(move || {
            boundary_evidence(
                &db,
                &BoundaryScope {
                    job_id: "j",
                    delivery_id: "d-b",
                    cut_item_ordinal: 0,
                    captured_turn_id: &captured,
                    backend_id: Some("S"),
                },
                &history,
                cut,
            )
            .map_err(|_| "boundary evidence failed")
            .unwrap()
        })
        .await
        .unwrap()
    }

    fn selections(evidence: &BoundaryEvidence) -> [RewindSelection; 2] {
        let claude_pin = ProviderPin::built(RewindProvider::Claude).expect("Claude has a pin");
        let codex_pin = ProviderPin::built(RewindProvider::Codex).expect("Codex has a pin");
        let select = |checkpoint: ProviderCheckpoint, provider, pin| {
            select_rewind(
                Some(&BoundCheckpoint {
                    delivery_id: "d-b".into(),
                    checkpoint,
                }),
                evidence,
                &LiveConversation {
                    provider,
                    conversation_id: Some("S".into()),
                    pin: Some(pin),
                },
            )
        };
        [
            select(
                ProviderCheckpoint::Claude {
                    pin: claude_pin.clone(),
                    conversation_id: "S".into(),
                    retained_assistant_uuid: "anchor-a".into(),
                },
                RewindProvider::Claude,
                claude_pin,
            ),
            select(
                ProviderCheckpoint::Codex {
                    pin: codex_pin.clone(),
                    thread_id: "S".into(),
                    delivered_turn_id: "provider-turn-b".into(),
                    history_mode: CodexHistoryMode::Paginated,
                },
                RewindProvider::Codex,
                codex_pin,
            ),
        ]
    }

    fn cold(evidence: &BoundaryEvidence) -> Vec<ColdReason> {
        selections(evidence)
            .into_iter()
            .map(|selection| match selection {
                RewindSelection::Cold(reason) => reason,
                RewindSelection::Native(_) => panic!("went native: {evidence:?}"),
            })
            .collect()
    }

    use cairn_models::interface::rewind::ColdReason;

    /// A resumed run's launch records ahead of its input neither make the
    /// message mid-turn nor stand in for the turn before it, so an ordinary
    /// opening after a completed exchange selects each provider's rewind.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_ordinary_opening_after_a_completed_exchange_selects_native() {
        let db = opening_fixture("boundary_opening").await;
        let evidence = evidence(&db, "turn-2", |_| {}).await;
        assert_eq!(
            evidence,
            BoundaryEvidence {
                delivery_id: "d-b".into(),
                position: DeliveryPosition::TurnOpening,
                preceding_exchange: ExchangeOutcome::Completed,
                excluded_exchange: ExchangeOutcome::Completed,
                tool_free: true,
                source_complete: true,
            }
        );
        for selection in selections(&evidence) {
            assert!(
                matches!(selection, RewindSelection::Native(_)),
                "{selection:?}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn input_earlier_in_the_turn_makes_the_message_mid_turn() {
        let db = opening_fixture("boundary_steer").await;
        db.execute_script(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('steer','run-2','sess-1','turn-2',3,22,'user','{\"eventType\":\"user\",\"isError\":false,\"content\":\"first\"}',NULL,22);",
        )
        .await
        .unwrap();
        let evidence = evidence(&db, "turn-2", |_| {}).await;
        assert_eq!(evidence.position, DeliveryPosition::MidTurn);
        assert_eq!(cold(&evidence), [ColdReason::MidTurn; 2]);
    }

    /// A session boundary is launch bookkeeping like the prompt and init: ahead
    /// of a session's first input it leaves that input the conversation's
    /// start, ahead of a later turn's input it leaves that input the turn's
    /// opening, and anything the provider saw between it and the input still
    /// makes the input mid-turn.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_session_boundary_ahead_of_an_input_is_launch_bookkeeping() {
        const BOUNDARY: &str = "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('b2','run-2','sess-1','turn-2',3,22,'system:session_boundary','{}',NULL,22);";
        const FIRST: &str = "DELETE FROM events WHERE turn_id = 'turn-1';
             UPDATE events SET sequence = sequence + 10 WHERE id IN ('u2', 'a2');";
        const ANSWER: &str = "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('early','run-2','sess-1','turn-2',4,22,'assistant','{\"eventType\":\"assistant\",\"isError\":false,\"content\":\"early\"}',NULL,22);";
        for (name, script, position, reason) in [
            (
                "boundary_first",
                format!("{FIRST}{BOUNDARY}"),
                DeliveryPosition::ConversationStart,
                Some(ColdReason::FirstMessage),
            ),
            (
                "boundary_answered",
                format!("{FIRST}{BOUNDARY}{ANSWER}"),
                DeliveryPosition::MidTurn,
                Some(ColdReason::MidTurn),
            ),
            (
                "boundary_resumed",
                BOUNDARY.to_string(),
                DeliveryPosition::TurnOpening,
                None,
            ),
        ] {
            let db = opening_fixture(name).await;
            db.execute_script(&script).await.unwrap();
            let evidence = evidence(&db, "turn-2", |_| {}).await;
            assert_eq!(evidence.position, position, "{name}");
            match reason {
                Some(reason) => assert_eq!(cold(&evidence), [reason; 2], "{name}"),
                None => assert!(
                    selections(&evidence)
                        .iter()
                        .all(|selection| matches!(selection, RewindSelection::Native(_))),
                    "{name}"
                ),
            }
        }
    }

    /// The captured head is an automatic successor the stop interrupted
    /// before it wrote anything: the abandoned suffix is not all completed.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_interrupted_automatic_successor_goes_cold() {
        let db = opening_fixture("boundary_successor").await;
        db.execute_script(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('turn-3','sess-1','run-2','j',3,'interrupted','follow_up',5,6,6);",
        )
        .await
        .unwrap();
        let evidence = evidence(&db, "turn-3", |_| {}).await;
        assert_eq!(evidence.excluded_exchange, ExchangeOutcome::Interrupted);
        assert_eq!(
            cold(&evidence),
            [ColdReason::ExcludedExchangeNotCompleted; 2]
        );
    }

    /// An event the decision reads that was not reconstructed completely
    /// proves nothing; one outside its scope does not matter.
    #[tokio::test(flavor = "multi_thread")]
    async fn incomplete_boundary_source_goes_cold() {
        let db = opening_fixture("boundary_source").await;
        for (event, status) in [
            ("a1", Some(Reconstruction::Degraded)),
            ("i2", Some(Reconstruction::Undecodable)),
            ("a2", Some(Reconstruction::Unverified)),
            ("u2", None),
        ] {
            let evidence = evidence(&db, "turn-2", |history| {
                match status {
                    Some(status) => history.reconstruction.insert(event.into(), status),
                    None => history.reconstruction.remove(event),
                };
            })
            .await;
            assert!(!evidence.source_complete, "{event}");
            assert_eq!(
                cold(&evidence),
                [ColdReason::SourceIncomplete; 2],
                "{event}"
            );
        }
        for status in [Reconstruction::Restored, Reconstruction::RestoredLegacy] {
            let evidence = evidence(&db, "turn-2", |history| {
                history.reconstruction.insert("a1".into(), status);
            })
            .await;
            assert!(evidence.source_complete);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_authored_text_is_replaced_and_structured_fields_survive() {
        let source = r#"{"text":"**typo** [reference](cairn://p/p/1)","generated":"![x](cairn://p/p/1/images/1)","attachmentUris":["cairn://p/p/1/images/1"]}"#;
        assert_eq!(
            editable_text(source).as_deref(),
            Some("**typo** [reference](cairn://p/p/1)")
        );
        let replaced: serde_json::Value =
            serde_json::from_str(&replacement_payload(source, "fixed").unwrap()).unwrap();
        assert_eq!(
            replaced,
            serde_json::json!({"text":"fixed","generated":"![x](cairn://p/p/1/images/1)","attachmentUris":["cairn://p/p/1/images/1"]})
        );
        for uneditable in [
            r#"{"body":"x"}"#,
            r#"{"text":3}"#,
            r#"{"text":"legacy"}"#,
            "plain",
        ] {
            assert!(editable_text(uneditable).is_none());
            assert!(replacement_payload(uneditable, "fixed").is_none());
        }
    }
}
