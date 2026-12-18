//! Results a runner process adopts for `run` batches an earlier one started.
//!
//! An executor retains every result it sends until the runner acknowledges it,
//! and sends all of them again at the start of each new link session. A runner
//! process that restarted holds no in-memory binding for work its predecessor
//! granted, so the fleet offers such a result here instead of settling it
//! ([`cairn_fleet::execution_lifetime::UnboundResult`]). Three rules govern what follows.
//!
//! - **Acknowledge only a durable outcome.** A result nothing durable claims
//!   (no pending `agent_waits` run-batch wait, no running `run_batch_detached`
//!   row) is acknowledged as soon as that is read. A claimed result is recorded
//!   as an adopted row and acknowledged only once its driver has recorded the
//!   settled outcome, because the acknowledgement also ends its machine's pin
//!   on the batch's delta, and the driver may still need that delta uploaded
//!   again. When the rows cannot be read, nothing is acknowledged. A result
//!   never acknowledged is sent again; one acknowledged early is lost.
//! - **Settle exactly once.** One driver claims each adopted row by a
//!   compare-and-set on its state and this process's incarnation, publishes the
//!   batch's commit through the ordinary [`super::settlement::settle_adopted_result`] path,
//!   records the composed result, and delivers it through the wait's own
//!   exactly-once resolution or the detached row's. A row a dead process left
//!   mid-publication is claimed again, and publication finds a landing that
//!   process made by the key it recorded in the store's operation log.
//! - **Judge by evidence, never by the restart.** A wait nothing here can hear
//!   stays parked until its machine says what became of the batch
//!   ([`judge_unheard`]). Only after [`RELEASE_AFTER`] of this process's own
//!   uptime with a machine still unaccounted for is the call released, into a
//!   detached row whose branch hold stands and which the batch's result still
//!   settles when its machine returns.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::{CellOutcome, ReauthorizedTransfer};
use cairn_db::turso::params;

use crate::orchestrator::Orchestrator;
use crate::runs::durable_suspend::{self, Condition, Record};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_fleet::execution_lifetime::{RequestReport, UnboundResult};

use super::{detached, PersistedSettlement, PlacedOn};

/// How long into this process's own uptime a wait whose machine has not
/// reported is held parked before its call is released (tenet 973: a judge
/// cannot measure silence for the time it was not running).
pub(crate) const RELEASE_AFTER: Duration = Duration::from_secs(5 * 60);

/// How long a driver waits for a machine to re-upload a delta.
const REAUTHORIZE_BOUND: Duration = Duration::from_secs(120);

/// How far before its durable row was written a batch's landing is looked
/// for. The row is written before the batch settles, so this only absorbs
/// clock skew between the store's operation log and the database.
const PUBLICATION_LOOKBACK_MS: i64 = 10 * 60 * 1000;

/// This runner process's adoption state.
pub(crate) struct AdoptionState {
    /// Distinct per orchestrator, so a row claimed by any other value was
    /// claimed by a process that has ended.
    incarnation: String,
    booted: Mutex<Instant>,
    /// Results whose rows could not be read yet, retried each sweep.
    undecided: Mutex<Vec<UnboundResult>>,
    /// Requests a driver in this process is settling now.
    driving: Mutex<HashSet<String>>,
}

impl Default for AdoptionState {
    fn default() -> Self {
        Self {
            incarnation: uuid::Uuid::new_v4().to_string(),
            booted: Mutex::new(Instant::now()),
            undecided: Mutex::default(),
            driving: Mutex::default(),
        }
    }
}

impl AdoptionState {
    /// How long this runner process has been up.
    fn uptime(&self) -> Duration {
        self.booted.lock().unwrap().elapsed()
    }

    /// Pretend this process has been up `by` longer than it has.
    #[cfg(test)]
    pub(crate) fn backdate_for_test(&self, by: Duration) {
        let mut booted = self.booted.lock().unwrap();
        *booted = booted.checked_sub(by).unwrap_or(*booted);
    }
}

/// Start taking the fleet's unbound results. Everything that arrived before
/// this was held, unacknowledged, and is decided now.
pub(crate) fn start(orch: &Orchestrator) {
    let (sink, mut results) = tokio::sync::mpsc::unbounded_channel::<UnboundResult>();
    orch.fleet.install_unbound_result_sink(sink);
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        while let Some(result) = results.recv().await {
            adopt(&orch, result).await;
        }
    });
}

/// What a durable row says about a batch whose result arrived unbound.
struct Claim {
    job_id: String,
    /// When the row was written, which bounds the publication lookup.
    created_ms: i64,
    commits: bool,
    settlement: Option<PersistedSettlement>,
}

/// The unsettled durable row that claims `request_id`, if one does: a pending
/// run-batch wait, else a running detached row. A wait already `resolving`
/// holds its answer and is not claimed: that answer is what reaches the call.
/// Nothing claims a batch already settled lost, even while its wait is still
/// pending (a cancel writes the loss before it resumes the call): that batch's
/// branch was released, so its result is reported, never published.
/// Read through `idx_agent_waits_pending_run_batch`, whose predicate this
/// spells exactly.
async fn claim_of(
    c: &cairn_db::storage::TrackedConnection,
    request_id: &str,
) -> DbResult<Option<Claim>> {
    let mut rows = c
        .query(
            "SELECT 1 FROM run_batch_detached WHERE request_id=?1 AND state='lost'",
            params![request_id],
        )
        .await?;
    if rows.next().await?.is_some() {
        return Ok(None);
    }
    drop(rows);
    // A pending inline wait may still carry its filing-time snapshot. The
    // canonical row was rebound before Granted, so it owns restart publication.
    let mut rows = c.query(
        "SELECT job_id,created_ms,commits,settlement_json FROM run_batch_detached WHERE request_id=?1 AND state='running'",
        params![request_id],
    ).await?;
    if let Some(row) = rows.next().await? {
        return Ok(Some(Claim {
            job_id: row.text(0)?,
            created_ms: row.i64(1)?,
            commits: row.i64(2)? != 0,
            settlement: row
                .opt_text(3)?
                .and_then(|json| serde_json::from_str(&json).ok()),
        }));
    }
    drop(rows);
    let mut rows = c
        .query(
            "SELECT job_id,condition_json,created_at FROM agent_waits INDEXED BY idx_agent_waits_pending_run_batch WHERE state = 'pending' AND kind = 'run_batch' AND json_extract(condition_json,'$.request_id')=?1 LIMIT 1",
            params![request_id],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let job_id = row.text(0)?;
        let condition = serde_json::from_str::<Condition>(&row.text(1)?).ok();
        let created_ms = row.i64(2)?;
        let (commits, settlement) = match condition {
            Some(Condition::RunBatch {
                commits,
                settlement,
                ..
            }) => (commits, settlement.map(|settlement| *settlement)),
            _ => (false, None),
        };
        return Ok(Some(Claim {
            job_id,
            created_ms,
            commits,
            settlement,
        }));
    }
    Ok(None)
}

async fn read_claim(db: &LocalDb, request_id: &str) -> Result<Option<Claim>, String> {
    let id = request_id.to_string();
    db.read(move |c| {
        let id = id.clone();
        Box::pin(async move { claim_of(c, &id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

/// What [`adopt`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Adoption {
    /// A durable row claims the batch; the result is recorded, and its driver
    /// acknowledges it once the settled outcome is recorded too.
    Adopted,
    /// A cadence claim owns it; its existing recorder will acknowledge it.
    HeldForCheckLane,
    /// Nothing durable claims it; it is acknowledged and dropped, by name.
    Unclaimed,
    /// The rows could not be read; nothing is acknowledged.
    Undecided,
}

/// Decide what an unbound result is for and record that durably. Only an
/// unclaimed result is acknowledged here; see the module's first rule.
pub(crate) async fn adopt(orch: &Orchestrator, result: UnboundResult) -> Adoption {
    let UnboundResult {
        executor_id,
        machine,
        request_id,
        attempt_id,
        ..
    } = result.clone();
    // Check claims precede run-batch claims: an unavailable store cannot be
    // interpreted as permission to discard the executor's retained result.
    match cairn_core_base::storage::check_lane_adoptions::lookup(
        &orch.db.local,
        &request_id,
        &attempt_id,
    )
    .await
    {
        Ok(Some(claim)) if claim.state == "recorded" || claim.state == "lost" => {
            orch.fleet
                .send_result_ack(&executor_id, &request_id, &attempt_id);
            return Adoption::Unclaimed;
        }
        Ok(Some(_claim))
            if orch
                .fleet
                .adoption_owner(&(request_id.clone(), attempt_id.clone()))
                .is_some() =>
        {
            orch.fleet.hold_check_adoption(result);
            return Adoption::HeldForCheckLane;
        }
        Ok(Some(claim)) => {
            let waiters = match cairn_core_base::storage::check_lane_adoptions::waiters(
                &orch.db.local,
                &request_id,
                &attempt_id,
            )
            .await
            {
                Ok(waiters) => waiters,
                Err(error) => {
                    log::warn!("could not read check consumers for {request_id}: {error}");
                    orch.adoption.undecided.lock().unwrap().push(result);
                    return Adoption::Undecided;
                }
            };
            let checks: Vec<_> = waiters
                .iter()
                .filter(|waiter| waiter.is_cadence_adopter())
                .map(|waiter| waiter.check_name.clone())
                .collect();
            if !checks.is_empty()
                && !orch
                    .fleet
                    .is_check_adoption_reloaded(&(request_id.clone(), attempt_id.clone()))
            {
                // A recovered read cannot resurrect a claim the fleet failed
                // to preload. Use the same loss and repair path as boot.
                if let Err(error) = crate::execution::checks_main::try_lose_adoption(
                    orch,
                    &claim,
                    &checks,
                    "boot preload failed; the fleet cancelled it",
                )
                .await
                {
                    log::warn!("could not settle unloaded cadence claim {request_id}: {error}");
                    orch.adoption.undecided.lock().unwrap().push(result);
                    return Adoption::Undecided;
                }
                orch.fleet
                    .send_result_ack(&executor_id, &request_id, &attempt_id);
                return Adoption::Unclaimed;
            }
            // No live consumer is left (every one withdrew, or the request
            // that owned it was settled and deleted), but the run completed at
            // the sealed coordinates its recording contract names. Record it
            // from that contract; the claim then finishes and the result is
            // acknowledged.
            if checks.is_empty()
                && orch
                    .fleet
                    .check_claim(&(request_id.clone(), attempt_id.clone()))
                    .is_some()
                && crate::execution::checks::recordable_without_adopter(&claim)
            {
                orch.fleet.hold_check_adoption(result);
                let recorder = orch.clone();
                cairn_common::task::spawn(async move {
                    crate::execution::checks::record_unowned_adoption(&recorder, claim).await;
                });
                return Adoption::HeldForCheckLane;
            }
            let evidence = claim
                .evidence
                .clone()
                .filter(|evidence| evidence.starts_with("not adoptable:"))
                .unwrap_or_else(|| {
                    format!(
                        "result arrived for a {} lane, which has no adopter in this build",
                        claim.consumer,
                    )
                });
            let settled = cairn_core_base::storage::check_lane_adoptions::settle_failure(
                &orch.db.local,
                &request_id,
                &attempt_id,
                "lost",
                &evidence,
            )
            .await;
            if let Err(error) = settled {
                log::warn!(
                    "could not settle check claim {request_id} before acknowledgement: {error}"
                );
                orch.adoption.undecided.lock().unwrap().push(result);
                return Adoption::Undecided;
            }
            orch.fleet
                .send_result_ack(&executor_id, &request_id, &attempt_id);
            return Adoption::Unclaimed;
        }
        Err(error) => {
            log::warn!(
                "could not read check claim for {request_id}; result stays on {machine}: {error}"
            );
            orch.adoption.undecided.lock().unwrap().push(result);
            return Adoption::Undecided;
        }
        Ok(None) => {}
    }
    // A batch this process placed is its own path's to settle; its binding is
    // gone because that path already settled or abandoned this attempt.
    if detached::placed_here(&request_id) {
        log::info!(
            "result of request {request_id} attempt {attempt_id} from {machine} arrived after this runner settled its attempt; acknowledged without effect"
        );
        orch.fleet
            .send_result_ack(&executor_id, &request_id, &attempt_id);
        return Adoption::Unclaimed;
    }
    let outcome_json = match serde_json::to_string(&result.outcome) {
        Ok(json) => json,
        Err(error) => {
            log::error!("result of request {request_id} could not be recorded ({error}); it stays on {machine}");
            return Adoption::Undecided;
        }
    };
    let dbs = orch.db.all_dbs().await;
    if dbs.is_empty() {
        orch.adoption.undecided.lock().unwrap().push(result);
        return Adoption::Undecided;
    }
    let mut undecided = false;
    for db in dbs {
        let row = (
            request_id.clone(),
            attempt_id.clone(),
            executor_id.clone(),
            machine.clone(),
            outcome_json.clone(),
        );
        let recorded = db
            .write(|c| {
                let (request_id, attempt_id, executor_id, machine, outcome_json) = row.clone();
                Box::pin(async move {
                    let Some(claim) = claim_of(c, &request_id).await? else {
                        return Ok(None);
                    };
                    c.execute(
                        "INSERT OR IGNORE INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES(?1,?2,?3,?4,?5,?6,'received',?7)",
                        params![
                            request_id.as_str(),
                            attempt_id.as_str(),
                            claim.job_id,
                            executor_id,
                            machine,
                            outcome_json,
                            chrono::Utc::now().timestamp_millis()
                        ],
                    )
                    .await?;
                    let mut rows = c
                        .query(
                            "SELECT state FROM run_batch_adopted_outcomes WHERE request_id=?1 AND attempt_id=?2",
                            params![request_id, attempt_id],
                        )
                        .await?;
                    let state = match rows.next().await? {
                        Some(row) => row.text(0)?,
                        None => "received".to_string(),
                    };
                    Ok(Some(state))
                })
            })
            .await;
        match recorded {
            Ok(Some(state)) => {
                log::info!(
                    "adopted the result of request {request_id} attempt {attempt_id} from {machine} (row {state}), which a batch this runner did not start still waits for"
                );
                // A resend whose earlier acknowledgement was lost. A row not
                // yet delivered is acknowledged by its driver.
                if state == "delivered" {
                    orch.fleet
                        .send_result_ack(&executor_id, &request_id, &attempt_id);
                } else {
                    let owned = orch.clone();
                    cairn_common::task::spawn(async move { drive(&owned, &request_id).await });
                }
                return Adoption::Adopted;
            }
            Ok(None) => {}
            Err(error) => {
                log::warn!("could not read whether a batch claims the result of request {request_id}: {error}");
                undecided = true;
            }
        }
    }
    if undecided {
        orch.adoption.undecided.lock().unwrap().push(result);
        return Adoption::Undecided;
    }
    // A batch already settled lost has told its job that its branch is free,
    // so its result is reported and never published.
    let late = late_report_of(&detached::handle_for(orch, &request_id).await, &result);
    for db in orch.db.all_dbs().await {
        // A receipt-only inline call may have lost its waiter on restart.
        // Its authenticated terminal result still settles the exact writer.
        settle_captures(orch, &db, &request_id, &attempt_id, &result.outcome).await;
        match detached::report_late(orch, &db, &request_id, &late, &result.outcome).await {
            Ok(true) => {
                log::info!(
                    "result of request {request_id} attempt {attempt_id} from {machine} arrived after its batch was settled lost; reported to its job, not published"
                );
                break;
            }
            Ok(false) => {}
            Err(error) => {
                log::warn!("{error}");
                orch.adoption.undecided.lock().unwrap().push(result);
                return Adoption::Undecided;
            }
        }
    }
    log::info!(
        "result of request {request_id} attempt {attempt_id} from {machine}: no unsettled batch claims it (already settled, or never a run batch); acknowledged without effect"
    );
    orch.fleet
        .send_result_ack(&executor_id, &request_id, &attempt_id);
    Adoption::Unclaimed
}

/// What a result that arrives for a lost batch reports: its verdict as the
/// batch's own settlement would state it, and the commit it sealed.
fn late_report_of(handle: &str, result: &UnboundResult) -> detached::LateReport {
    let (_, verdict) =
        super::settlement::compose_adopted_result(handle, &result.outcome, &result.machine, None);
    let commit = match &result.outcome {
        CellOutcome::Completed {
            mutation_delta: Some(delta),
            ..
        } => Some(delta.delta_commit.clone()),
        _ => None,
    };
    detached::LateReport {
        verdict,
        machine: result.machine.clone(),
        received_ms: chrono::Utc::now().timestamp_millis(),
        commit,
        compile_footer: String::new(),
    }
}

/// One `run_batch_adopted_outcomes` row a driver works.
pub struct AdoptedRow {
    pub request_id: String,
    pub attempt_id: String,
    pub executor_id: String,
    pub machine: String,
    pub outcome_json: String,
    pub state: String,
    pub report: Option<String>,
}

const OPEN_ROWS: &str = "SELECT request_id,attempt_id,executor_id,machine,outcome_json,state,report FROM run_batch_adopted_outcomes WHERE state <> 'delivered'";

fn adopted_row(row: &cairn_db::turso::Row) -> DbResult<AdoptedRow> {
    Ok(AdoptedRow {
        request_id: row.text(0)?,
        attempt_id: row.text(1)?,
        executor_id: row.text(2)?,
        machine: row.text(3)?,
        outcome_json: row.text(4)?,
        state: row.text(5)?,
        report: row.opt_text(6)?,
    })
}

/// Whether an adopted, undelivered result exists for this request. A caller
/// that cannot read this must not judge the batch: its driver may be
/// publishing it.
pub(crate) async fn has_open_adoption(db: &LocalDb, request_id: &str) -> DbResult<bool> {
    Ok(db
        .query_opt(
            format!("{OPEN_ROWS} AND request_id=?1 LIMIT 1"),
            params![request_id.to_string()],
            |row| row.text(0),
        )
        .await?
        .is_some())
}

/// Settle every adopted result of one request, exactly once.
pub(crate) async fn drive(orch: &Orchestrator, request_id: &str) {
    if !orch
        .adoption
        .driving
        .lock()
        .unwrap()
        .insert(request_id.to_string())
    {
        return;
    }
    struct Driving<'a>(&'a AdoptionState, String);
    impl Drop for Driving<'_> {
        fn drop(&mut self) {
            self.0.driving.lock().unwrap().remove(&self.1);
        }
    }
    let _driving = Driving(&orch.adoption, request_id.to_string());
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_all(
                format!("{OPEN_ROWS} AND request_id=?1 ORDER BY received_ms"),
                params![request_id.to_string()],
                adopted_row,
            )
            .await;
        let Ok(rows) = rows else { continue };
        for row in rows {
            drive_row(orch, &db, row).await;
        }
    }
}

/// Why a driver stopped short of a settlement.
enum Interrupted {
    /// Try again later from `received`: the machine's link is down, or the
    /// database refused a write.
    Retry(String),
}

async fn drive_row(orch: &Orchestrator, db: &Arc<LocalDb>, row: AdoptedRow) {
    let incarnation = orch.adoption.incarnation.clone();
    if row.state == "published" {
        let text = row.report.clone().unwrap_or_default();
        orch.fleet
            .send_result_ack(&row.executor_id, &row.request_id, &row.attempt_id);
        deliver(orch, db, &row, &detached::verdict_from_text(&text), &text).await;
        return;
    }
    let claimed = db
        .execute(
            "UPDATE run_batch_adopted_outcomes SET state='publishing',claimed_by_incarnation=?3 WHERE request_id=?1 AND attempt_id=?2 AND (state='received' OR (state='publishing' AND COALESCE(claimed_by_incarnation,'')<>?3))",
            params![row.request_id.as_str(), row.attempt_id.as_str(), incarnation.as_str()],
        )
        .await;
    match claimed {
        Ok(1) => {}
        Ok(_) => return,
        Err(error) => {
            log::warn!(
                "could not claim adopted result of request {}: {error}",
                row.request_id
            );
            return;
        }
    }
    let settled = settle(orch, db, &row).await;
    let (text, verdict) = match settled {
        Ok(settled) => settled,
        Err(Interrupted::Retry(why)) => {
            log::info!(
                "adopted result of request {} waits to be settled: {why}",
                row.request_id
            );
            let _ = db
                .execute(
                    "UPDATE run_batch_adopted_outcomes SET state='received',claimed_by_incarnation=NULL WHERE request_id=?1 AND attempt_id=?2 AND state='publishing' AND claimed_by_incarnation=?3",
                    params![row.request_id.as_str(), row.attempt_id.as_str(), incarnation.as_str()],
                )
                .await;
            return;
        }
    };
    let text = match detached::attributed_result(db, &row.request_id, &verdict, &text).await {
        Ok(text) => text,
        Err(error) => {
            log::warn!("{error}");
            let _ = db.execute(
                "UPDATE run_batch_adopted_outcomes SET state='received',claimed_by_incarnation=NULL WHERE request_id=?1 AND attempt_id=?2 AND state='publishing' AND claimed_by_incarnation=?3",
                params![row.request_id.as_str(), row.attempt_id.as_str(), incarnation.as_str()],
            ).await;
            return;
        }
    };
    let recorded = record_settlement(db, &row, &incarnation, &text).await;
    let mut text = text;
    match recorded {
        // The outcome is durable, so its machine may let the result and its
        // delta go.
        Ok(Some(report)) => {
            text = report;
            orch.fleet
                .send_result_ack(&row.executor_id, &row.request_id, &row.attempt_id);
        }
        // Delivered anyway, unacknowledged: the result is in hand, its machine
        // keeps it, and a re-drive finds any landing this made by its key
        // rather than landing it twice.
        Ok(_) => log::warn!(
            "adopted request {} was claimed away while it settled",
            row.request_id
        ),
        Err(error) => log::warn!(
            "could not record the settlement of adopted request {}: {error}",
            row.request_id
        ),
    }
    deliver(orch, db, &row, &verdict, &text).await;
}

/// Seal the report and its first late cancel in one write. Publication may
/// have awaited a delta or store after reading its claim; that snapshot cannot
/// supply the note. Once sealed, later cancels do not rewrite the report.
pub async fn record_settlement(
    db: &LocalDb,
    row: &AdoptedRow,
    incarnation: &str,
    text: &str,
) -> DbResult<Option<String>> {
    let values = (
        row.request_id.clone(),
        row.attempt_id.clone(),
        incarnation.to_string(),
        text.to_string(),
        cairn_core_base::git::commit_report::run_commit_sha(text),
    );
    db.write(move |c| {
        let (request_id, attempt_id, incarnation, text, commit) = values.clone();
        Box::pin(async move {
            let wait_note = durable_suspend::active_run_batch_wait_conn(c, &request_id)
                .await?
                .and_then(|wait| match wait.condition {
                    Condition::RunBatch {
                        settlement: Some(settlement),
                        ..
                    } => settlement.late_cancel,
                    _ => None,
                });
            let mut rows = c.query(
                "UPDATE run_batch_adopted_outcomes SET state='published',
                 report=?3 || COALESCE(char(10) || char(10) || 'Note: ' || COALESCE(?7,
                   (SELECT json_extract(settlement_json,'$.late_cancel')
                    FROM run_batch_detached WHERE request_id=?1)) || '.',''),
                 published_commit=?4,settled_ms=?5
                 WHERE request_id=?1 AND attempt_id=?2 AND state='publishing' AND claimed_by_incarnation=?6
                 RETURNING report",
                params![request_id.as_str(), attempt_id, text, commit.as_deref(),
                    chrono::Utc::now().timestamp_millis(), incarnation, wait_note.as_deref()],
            ).await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.text(0)?)),
                None => Ok(None),
            }
        })
    }).await
}

/// Publish and compose one adopted result.
async fn settle(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &AdoptedRow,
) -> Result<(String, String), Interrupted> {
    let mut outcome = serde_json::from_str::<CellOutcome>(&row.outcome_json).map_err(|error| {
        Interrupted::Retry(format!("its recorded outcome does not decode: {error}"))
    })?;
    let claim = read_claim(db, &row.request_id)
        .await
        .map_err(Interrupted::Retry)?;
    settle_captures(orch, db, &row.request_id, &row.attempt_id, &outcome).await;
    let handle = detached::handle_for(orch, &row.request_id).await;
    let Some(claim) = claim else {
        // Settled by another path while this was adopted (an operator stop, a
        // compaction): compose it for the record, deliver it to nothing.
        return Ok(super::settlement::compose_adopted_result(
            &handle,
            &outcome,
            &row.machine,
            None,
        ));
    };
    let Some(settlement) = claim.settlement.as_ref() else {
        let unpublished = claim.commits.then_some(
            "its durable record predates what Cairn needs to publish it after a restart",
        );
        return Ok(super::settlement::compose_adopted_result(
            &handle,
            &outcome,
            &row.machine,
            unpublished,
        ));
    };
    if settlement.commits() {
        if let Err(reason) = recover_delta(orch, settlement, row, &mut outcome).await? {
            let (mut text, verdict) = super::settlement::compose_adopted_result(
                &handle,
                &outcome,
                &row.machine,
                Some(&reason),
            );
            text.push_str(
                &super::settlement::adopted_compile_footer(orch, Some(settlement), &outcome).await,
            );
            return Ok((text, verdict));
        }
    }
    Ok(super::settlement::settle_adopted_result(
        orch,
        &row.request_id,
        settlement,
        claim.created_ms - PUBLICATION_LOOKBACK_MS,
        outcome,
        &row.machine,
    )
    .await)
}

/// A durable never-claimed outcome can clean up only pending writers.
pub(super) async fn settle_never_dispatched_captures(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
) {
    seal_unreported_captures(
        orch,
        db,
        request_id,
        CaptureProof::Pending,
        "not_dispatched",
        "no executor accepted this batch",
    )
    .await;
}

/// Seal the local relay for a request gone from inventory or whose holder
/// is no longer enrolled. Neither case reports an exit verdict.
pub(super) async fn settle_gone_captures(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    holder: Option<&str>,
    inventoried: bool,
) {
    let note = if inventoried {
        "the executor no longer lists the batch and no stream end was confirmed"
    } else if holder.is_some() {
        "the executor is no longer enrolled and no stream end was confirmed"
    } else {
        return;
    };
    seal_unreported_captures(
        orch,
        db,
        request_id,
        CaptureProof::Gone(holder),
        "interrupted",
        note,
    )
    .await;
}

pub(super) async fn settle_completion_captures(
    orch: &Orchestrator,
    db: &LocalDb,
    completion: &cairn_common::executor_protocol::CellCompletion,
) {
    seal_unreported_captures(
        orch,
        db,
        &completion.request_id,
        CaptureProof::Completion(&completion.attempt_id),
        "batch completed; item exit unavailable",
        "the executor retained only the batch completion, not the item stream end",
    )
    .await;
}

#[derive(Clone, Copy)]
enum CaptureProof<'a> {
    Pending,
    Completion(&'a str),
    // None means that every eligible executor has reported its inventory.
    Gone(Option<&'a str>),
}

async fn seal_unreported_captures(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    proof: CaptureProof<'_>,
    reason: &str,
    note: &str,
) {
    use cairn_core_base::execution_outputs::{
        finish_batch, live_batch_writers, CaptureEnd, CaptureSummary,
    };

    let rows = match live_batch_writers(db, request_id).await {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("could not reconcile output for gone request {request_id}: {error}");
            return;
        }
    };
    for (owner, attempt) in rows {
        match (proof, attempt.as_deref()) {
            (CaptureProof::Pending, Some(_)) => continue,
            (CaptureProof::Completion(expected), found) if found != Some(expected) => continue,
            (CaptureProof::Gone(Some(holder)), Some(attempt_id)) => {
                // A newer placement can name a different host from an older
                // grant that never answered. Only the recorded holder of this
                // writer's own attempt can prove it gone.
                let elected = orch
                    .db
                    .local
                    .query_opt_text(
                        "SELECT executor_id FROM execution_queue
                     WHERE request_id = ?1 AND attempt_id = ?2 AND state = 'claimed'
                       AND executor_id IS NOT NULL
                     ORDER BY created_at DESC, sequence DESC LIMIT 1",
                        (request_id.to_owned(), attempt_id.to_owned()),
                    )
                    .await;
                if !matches!(elected, Ok(Some(executor)) if executor == holder) {
                    continue;
                }
            }
            _ => {}
        }
        let end = CaptureEnd {
            exit_code: None,
            exit_reason: Some(reason.into()),
            summary: Some(CaptureSummary {
                failure: Some(note.into()),
                ..Default::default()
            }),
        };
        if let Err(error) =
            finish_batch(orch.output_access(), &owner, attempt.as_deref(), end).await
        {
            log::warn!("could not reconcile output for gone request {request_id}: {error}");
        }
    }
}

async fn settle_captures(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    attempt_id: &str,
    outcome: &CellOutcome,
) {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    use cairn_core_base::execution_outputs::{
        finish_batch, live_batch_writers, CaptureEnd, CaptureSummary,
    };
    use cairn_uri::OutputOwner;

    let owners = match live_batch_writers(db, request_id).await {
        Ok(owners) if !owners.is_empty() => owners,
        Ok(_) => return,
        Err(error) => {
            log::warn!("could not find adopted output for request {request_id}: {error}");
            return;
        }
    };
    let items = match outcome {
        CellOutcome::Completed { output, .. } => {
            serde_json::from_str::<Vec<ProcessBatchItemOutcome>>(output).ok()
        }
        _ => None,
    };
    for (owner, writer_attempt) in owners {
        if writer_attempt.as_deref() != Some(attempt_id) {
            continue;
        }
        let index = match &owner {
            OutputOwner::NodeBatchItem { item, .. } | OutputOwner::TaskBatchItem { item, .. } => {
                *item as usize
            }
            _ => continue,
        };
        let end = CaptureEnd {
            exit_code: items
                .as_ref()
                .and_then(|items| items.get(index))
                .and_then(|item| item.exit_code),
            exit_reason: Some("adopted".into()),
            summary: Some(CaptureSummary {
                bytes: 0,
                dropped_bytes: 0,
                failure: Some(
                    "the terminal result arrived without a confirmed output stream end".into(),
                ),
                unreported: false,
            }),
        };
        if let Err(error) = finish_batch(orch.output_access(), &owner, Some(attempt_id), end).await
        {
            log::warn!("could not settle adopted output {}: {error}", owner.uri());
        }
    }
}

/// Make an adopted outcome's sealed delta publishable from this process: its
/// staged upload died with the process that received it, so the machine is
/// asked to upload it again under its current link. The inner `Err` is the
/// reason it cannot be published, for the precise report.
async fn recover_delta(
    orch: &Orchestrator,
    settlement: &PersistedSettlement,
    row: &AdoptedRow,
    outcome: &mut CellOutcome,
) -> Result<Result<(), String>, Interrupted> {
    let CellOutcome::Completed {
        mutation_delta: Some(delta),
        ..
    } = outcome
    else {
        return Ok(Ok(()));
    };
    if let Some(receipt) = delta.upload_receipt.as_ref() {
        if orch.object_plane.staged_delta(receipt).is_some() {
            return Ok(Ok(()));
        }
    }
    let Some(mut request) = settlement.routed_request().cloned() else {
        return Ok(Err(
            "its durable record does not name the request it was placed under".into(),
        ));
    };
    let Some(generation) = orch.fleet.link_generation(&row.executor_id) else {
        return Err(Interrupted::Retry(format!(
            "{} is not attached to re-upload its delta",
            row.machine
        )));
    };
    request.attempt_id = row.attempt_id.clone();
    orch.object_plane
        .authorize_request(&request, &row.executor_id, generation);
    let answer = orch
        .fleet
        .reauthorize_transfers(
            &row.executor_id,
            generation,
            &row.request_id,
            &row.attempt_id,
        )
        .map_err(|error| {
            Interrupted::Retry(format!("asking {} for its delta: {error}", row.machine))
        })?;
    let transfers = match tokio::time::timeout(REAUTHORIZE_BOUND, answer).await {
        Ok(Ok(transfers)) => transfers,
        Ok(Err(_)) => {
            return Err(Interrupted::Retry(format!(
                "{}'s link ended before it answered for the delta",
                row.machine
            )))
        }
        Err(_) if orch.fleet.link_generation(&row.executor_id) != Some(generation) => {
            return Err(Interrupted::Retry(format!(
                "{} reconnected while it was asked for the delta",
                row.machine
            )))
        }
        Err(_) => {
            return Ok(Err(format!(
                "{} did not upload its delta again within {} minutes",
                row.machine,
                REAUTHORIZE_BOUND.as_secs() / 60
            )))
        }
    };
    let receipt = transfers
        .into_iter()
        .map(|transfer| match transfer {
            ReauthorizedTransfer::Delta(receipt) => receipt,
        })
        .next();
    match receipt {
        Some(Ok(receipt)) => {
            delta.upload_receipt = Some(receipt);
            Ok(Ok(()))
        }
        Some(Err(reason)) => Ok(Err(format!(
            "{} could not upload it again ({reason})",
            row.machine
        ))),
        None => Ok(Err(format!("{} holds no delta for it", row.machine))),
    }
}

/// Hand a settled result to the wait or the detached row that claims it,
/// through each one's own exactly-once path, then mark the row delivered.
async fn deliver(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    row: &AdoptedRow,
    verdict: &str,
    text: &str,
) {
    deliver_batch_result(orch, db, &row.request_id, verdict, text).await;
    if let Err(error) = db
        .execute(
            "UPDATE run_batch_adopted_outcomes SET state='delivered' WHERE request_id=?1 AND attempt_id=?2",
            params![row.request_id.as_str(), row.attempt_id.as_str()],
        )
        .await
    {
        log::warn!("could not mark adopted request {} delivered: {error}", row.request_id);
    }
}

/// The one door a batch's result takes to whatever still waits for it when
/// the process that started the batch is gone: a parked wait is resolved
/// (and diverted to a notice if its turn has moved on), and a detached row
/// is settled with its notice. Both are compare-and-set, so a second
/// delivery changes nothing.
pub(crate) async fn deliver_batch_result(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    text: &str,
) {
    match durable_suspend::pending_run_batch_wait(db, request_id).await {
        Ok(Some(record)) => {
            // The batch's envelope is gone by now; its verdict is what
            // survives of whether an item failed.
            let is_error = verdict != detached::SUCCEEDED_VERDICT;
            durable_suspend::drive_resolution(
                orch,
                db,
                &record,
                durable_suspend::Answer::new(text, is_error),
                false,
            )
            .await;
            detached::settle_after_park(orch, db, request_id, verdict, text).await;
        }
        Ok(None) => {
            detached::settle_and_deliver(orch, db, request_id, verdict, text).await;
        }
        Err(error) => log::warn!("could not read the wait of run batch {request_id}: {error}"),
    }
}

/// What a host batch's call is told after a restart: it ran inside Cairn.
/// Each restart text takes the batch's `batches/{n}` handle.
pub(crate) fn host_restart_text(handle: &str) -> String {
    format!(
        "Cairn restarted while this batch was running inside Cairn itself, and the batch ended with it. Nothing of it survives; re-run it if the work still matters. Lifecycle: `{handle}`."
    )
}

/// What a batch on the colocated executor is told after a restart: that
/// executor stops with Cairn (tenet 316).
pub(crate) fn local_restart_text(handle: &str, commits: bool) -> String {
    format!(
        "Cairn restarted while this batch was running on `local`, this machine's own executor, which stops with Cairn. Its result did not survive.{} Lifecycle: `{handle}`.",
        if commits {
            " It carried a commit_msg; read `cairn:@/vcs/log?limit=5` before re-running it."
        } else {
            " Re-run it if the work still matters."
        }
    )
}

/// What a batch no reporting machine holds is told. `placed_on` is the
/// machine that claimed it, when one is known: its report alone decided.
pub(crate) fn lost_text(handle: &str, placed_on: Option<&PlacedOn>, commits: bool) -> String {
    let (who, placed) = match placed_on {
        Some(placed) => (
            "the machine it was placed on has",
            format!(" It was placed on {}.", placed.name),
        ),
        None => ("every machine has", String::new()),
    };
    format!(
        "Cairn restarted while this batch was running, and {who} reported since without holding or having finished it.{placed} Its outcome is unknown.{} Lifecycle: `{handle}`.",
        if commits {
            " It carried a commit_msg; read `cairn:@/vcs/log?limit=5` before re-running it."
        } else {
            " Re-run it if the work still matters."
        }
    )
}

/// What a parked call is told when it is released because a machine that
/// could hold its batch has not reported within [`RELEASE_AFTER`] of this
/// process's start.
pub(crate) fn release_text(handle: &str, machines: &[String], commits: bool) -> String {
    let away = match machines {
        [] => "a machine has not reported".to_string(),
        [one] => format!("{one} has not reported"),
        many => format!("{} have not reported", many.join(", ")),
    };
    format!(
        "Cairn restarted while this batch was running, and {away} in the {} minutes since. Nothing was cancelled: when it does, the batch's result settles `{handle}`{}, and reaches this job as a notice. Do not re-run it. That handle reads its whole lifecycle.",
        RELEASE_AFTER.as_secs() / 60,
        if commits {
            " and its commit is published there"
        } else {
            ""
        }
    )
}

/// Settle a parked wait with a text of this process's own: resolve it, then
/// settle the detached row a resolution diverted it into, exactly as a live
/// resolver does. Every such text says the batch ended without its result
/// (lost, cancelled, or gone with a restart), so the call answers as a failed
/// tool result, as a batch the call heard end that way would.
pub(crate) async fn resolve_wait(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    request_id: &str,
    text: &str,
) {
    durable_suspend::drive_resolution(
        orch,
        db,
        record,
        durable_suspend::Answer::new(text, true),
        false,
    )
    .await;
    detached::settle_after_park(
        orch,
        db,
        request_id,
        &detached::verdict_from_text(text),
        text,
    )
    .await;
}

/// Release a parked call whose machine has not reported: its batch becomes a
/// detached row that keeps holding its branch, and the call is told so.
/// `record` was read before this pass awaited its machine; a wait settled since
/// keeps its answer and gets no row.
async fn release_wait(orch: &Orchestrator, db: &LocalDb, record: &Record, text: &str) {
    let record_for_write = record.clone();
    let converted = db
        .write(|c| {
            let record = record_for_write.clone();
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "SELECT 1 FROM agent_waits WHERE id=?1 AND state='pending'",
                        params![record.id.as_str()],
                    )
                    .await?;
                let pending = rows.next().await?.is_some();
                drop(rows);
                if pending {
                    detached::insert_converted(
                        c,
                        &record.id,
                        &record.job_id,
                        &record.run_id,
                        &record.condition,
                        "Cairn restarted while the batch ran, and its machine had not reconnected",
                        chrono::Utc::now().timestamp_millis(),
                    )
                    .await?;
                }
                Ok(pending)
            })
        })
        .await;
    match converted {
        Ok(true) => {}
        Ok(false) => {
            log::info!(
                "wait {} settled before its unheard batch was released; its answer stands",
                record.id
            );
            return;
        }
        Err(error) => {
            // Released only once the batch has a row to settle into.
            log::warn!(
                "could not record wait {} as detached before releasing it: {error}",
                record.id
            );
            return;
        }
    }
    durable_suspend::drive_resolution(orch, db, record, text, false).await;
}

/// Whether this process can hear the batch itself, in which case nothing
/// here judges it.
fn heard_here(orch: &Orchestrator, request_id: &str) -> bool {
    detached::placed_here(request_id)
        || detached::has_live_resolver(request_id)
        || detached::batch_is_live(orch, request_id)
}

/// One pass over every run-batch wait an earlier runner process left parked,
/// judged by what its machine says, and over every adopted result still
/// unsettled. Also names, for every machine's liveness report, the requests
/// those rows still claim.
pub(crate) async fn judge_unheard(orch: &Orchestrator) {
    let undecided = std::mem::take(&mut *orch.adoption.undecided.lock().unwrap());
    for result in undecided {
        adopt(orch, result).await;
    }
    let uptime = orch.adoption.uptime();
    let live = durable_suspend::live_resolvers(orch);
    let mut claimed = HashSet::new();
    for db in orch.db.all_dbs().await {
        if let Ok(rows) = db.query_all(OPEN_ROWS, (), adopted_row).await {
            for row in rows {
                claimed.insert(row.request_id.clone());
                if !heard_here(orch, &row.request_id) {
                    let owned = orch.clone();
                    cairn_common::task::spawn(async move { drive(&owned, &row.request_id).await });
                }
            }
        }
        if let Ok(rows) = detached::all_running(&db).await {
            claimed.extend(
                rows.into_iter()
                    .filter(|batch| !heard_here(orch, &batch.request_id))
                    .map(|batch| batch.request_id),
            );
        }
        let waits = match durable_suspend::pending_run_batch_waits(&db).await {
            Ok(waits) => waits,
            Err(error) => {
                log::warn!("could not read parked run-batch waits: {error}");
                continue;
            }
        };
        for record in waits {
            let Condition::RunBatch {
                request_id,
                commits,
                host,
                settlement,
                ..
            } = &record.condition
            else {
                continue;
            };
            if live.contains(&record.id) || heard_here(orch, request_id) {
                continue;
            }
            // A batch already settled lost (a cancel whose runner stopped
            // before it resumed the call) is answered from that loss, before
            // any machine is asked: its branch was released, whatever its
            // machine still reports.
            match detached::load(&db, request_id).await {
                Ok(Some(batch))
                    if batch.state == detached::DetachedState::Settled
                        && batch.output.is_some() =>
                {
                    deliver_batch_result(
                        orch,
                        &db,
                        request_id,
                        batch.verdict.as_deref().unwrap_or("finished"),
                        batch.output.as_deref().expect("checked above"),
                    )
                    .await;
                    continue;
                }
                Ok(Some(batch)) if batch.state == detached::DetachedState::Lost => {
                    resolve_wait(
                        orch,
                        &db,
                        &record,
                        request_id,
                        &detached::lost_wait_text(&batch),
                    )
                    .await;
                    continue;
                }
                Ok(_) => {}
                Err(error) => {
                    log::warn!(
                        "could not read the detached row of run batch {request_id}: {error}"
                    );
                    continue;
                }
            }
            claimed.insert(request_id.clone());
            let handle = detached::handle_for(orch, request_id).await;
            if *host {
                resolve_wait(orch, &db, &record, request_id, &host_restart_text(&handle)).await;
                continue;
            }
            match has_open_adoption(&db, request_id).await {
                Ok(false) => {}
                Ok(true) => continue,
                Err(error) => {
                    log::warn!("could not read whether run batch {request_id} has an adopted result: {error}");
                    continue;
                }
            }
            let recorded = settlement
                .as_ref()
                .and_then(|settlement| settlement.placed_on.clone());
            if recorded.as_ref().is_some_and(PlacedOn::colocated) {
                resolve_wait(
                    orch,
                    &db,
                    &record,
                    request_id,
                    &local_restart_text(&handle, *commits),
                )
                .await;
                continue;
            }
            // The machine that claimed it, from its record or the journal:
            // its report alone decides, whoever else is away.
            let placed_on = match detached::holder_of(orch, request_id, recorded.as_ref()).await {
                Ok(holder) => holder.placed().cloned(),
                Err(error) => {
                    log::warn!("{error}");
                    continue;
                }
            };
            match orch.fleet.request_report(
                request_id,
                placed_on.as_ref().map(|placed| placed.executor_id.as_str()),
            ) {
                RequestReport::Held { .. } => {}
                RequestReport::Completed(completion) => {
                    settle_completion_captures(orch, &db, &completion).await;
                    let (verdict, output) = detached::completion_result(&completion, *commits);
                    match detached::attributed_result(&db, request_id, &verdict, &output).await {
                        Ok(output) => {
                            deliver_batch_result(orch, &db, request_id, &verdict, &output).await
                        }
                        Err(error) => log::warn!("{error}"),
                    }
                }
                RequestReport::Gone { inventoried } => {
                    // The adoption that commits before its ack and the
                    // machine's next account can cross this pass; asked again
                    // here so a result already adopted is never declared lost.
                    if !matches!(has_open_adoption(&db, request_id).await, Ok(false)) {
                        continue;
                    }
                    settle_gone_captures(
                        orch,
                        &db,
                        request_id,
                        placed_on.as_ref().map(|placed| placed.executor_id.as_str()),
                        inventoried,
                    )
                    .await;
                    resolve_wait(
                        orch,
                        &db,
                        &record,
                        request_id,
                        &lost_text(&handle, placed_on.as_ref(), *commits),
                    )
                    .await;
                }
                RequestReport::Unknown { awaiting } if uptime >= RELEASE_AFTER => {
                    release_wait(
                        orch,
                        &db,
                        &record,
                        &release_text(&handle, &awaiting, *commits),
                    )
                    .await;
                }
                RequestReport::Unknown { .. } => {}
            }
        }
    }
    orch.fleet.set_adopting(claimed);
}

/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod parked_cancel_testing {

    use super::*;

    pub async fn fixture(root: &std::path::Path) -> (Orchestrator, Arc<LocalDb>) {
        let db = Arc::new(
            LocalDb::open_migrated_for_test(root.join("test.db"))
                .await
                .unwrap(),
        );
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
        );
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            root.join("config"),
            crate::surface_testing::surface_ports(),
        )
        .build();
        crate::runs::batches::testing::seed_parkable_run(&orch).await;
        (orch, db)
    }

    /// `condition` parked by the one establishing write, as `run-1`'s call.
    pub async fn park_condition(db: &LocalDb, wait_id: &str, condition: Condition) {
        let record = Record {
            id: wait_id.into(),
            job_id: "job-1".into(),
            run_id: "run-1".into(),
            session_id: "session-1".into(),
            turn_id: "pred-turn".into(),
            tool_use_id: format!("tool-{wait_id}"),
            condition,
            deadline: None,
            created: 1,
        };
        durable_suspend::park_for_test(db, &record).await.unwrap();
    }
}

#[cfg(test)]
mod parked_cancel_tests {
    use super::super::cancel::{cancel_batch, CancelReport};
    use super::super::{BatchControl, DurableCancel};
    pub use super::parked_cancel_testing::*;
    use super::*;
    #[tokio::test]
    async fn an_unenrolled_holder_seals_only_its_local_capture() {
        use cairn_core_base::execution_outputs::{
            accept_batch_attempt, append_batch, read_owner, BatchCapture, OutputState,
        };
        use cairn_uri::OutputOwner;

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        let owner = OutputOwner::NodeBatchItem {
            project: "prj".into(),
            number: 1,
            exec_seq: 1,
            node_id: "builder".into(),
            request_id: "request-unenrolled".into(),
            item: 0,
        };
        let registration = BatchCapture::prepare(
            &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            &owner,
            "p",
            "job-1",
        );
        db.write(move |conn| {
            let registration = registration.clone();
            Box::pin(async move {
                crate::execution::resolution_cleanups::register_output_capture(conn, &registration)
                    .await
            })
        })
        .await
        .unwrap();
        db.execute(
            "INSERT INTO execution_queue
             (event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,
              state,executor_id,constraints_json,scoring_json,horizon_unix_ms,created_at)
             VALUES ('event','entry',1,'runner','request-unenrolled','attempt','p',
                     'claimed','old-holder','{}','{}',0,1)",
            (),
        )
        .await
        .unwrap();
        assert!(
            accept_batch_attempt(orch.output_access(), &owner, "attempt")
                .await
                .unwrap()
        );
        assert!(
            append_batch(orch.output_access(), &owner, "attempt", b"retained tail\n")
                .await
                .unwrap()
                .is_some()
        );

        settle_gone_captures(
            &orch,
            &db,
            "request-unenrolled",
            Some("other-holder"),
            false,
        )
        .await;
        let live = read_owner(orch.output_access(), &owner, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(live.state, OutputState::Live);

        settle_gone_captures(&orch, &db, "request-unenrolled", Some("old-holder"), false).await;
        let settled = read_owner(orch.output_access(), &owner, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, OutputState::Settled);
        assert_eq!(settled.capture, "incomplete");
        assert_eq!(settled.exit_code, None);
        assert_eq!(settled.bytes, b"retained tail\n");
        assert!(settled.capture_note.unwrap().contains("no longer enrolled"));
        assert!(
            append_batch(orch.output_access(), &owner, "attempt", b"late")
                .await
                .unwrap()
                .is_none()
        );
    }

    /// A parked call's pending wait on `request_id`, carrying `settlement`.
    async fn park(db: &LocalDb, wait_id: &str, request_id: &str, settlement: PersistedSettlement) {
        park_condition(db, wait_id, run_batch(request_id, settlement)).await;
    }
    fn run_batch(request_id: &str, settlement: PersistedSettlement) -> Condition {
        Condition::RunBatch {
            request_id: request_id.into(),
            commits: settlement.commits(),
            label: None,
            host: false,
            identity: None,
            verdict_only: false,
            settlement: Some(Box::new(settlement)),
            bound: None,
        }
    }
    /// The machine's answer as a later runner adopts it, claimed for sealing.
    async fn adopted(db: &LocalDb, request_id: &str, outcome: &CellOutcome) -> AdoptedRow {
        let outcome_json = serde_json::to_string(outcome).unwrap();
        db.execute(
            "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms,claimed_by_incarnation)
             VALUES(?1,'attempt-1','job-1','executor','machine',?2,'publishing',1,'incarnation')",
            params![request_id, outcome_json.as_str()],
        )
        .await
        .unwrap();
        AdoptedRow {
            request_id: request_id.into(),
            attempt_id: "attempt-1".into(),
            executor_id: "executor".into(),
            machine: "machine".into(),
            outcome_json,
            state: "publishing".into(),
            report: None,
        }
    }
    fn cancelled_outcome(request_id: &str) -> CellOutcome {
        CellOutcome::Cancelled {
            request_id: request_id.into(),
            attempt_id: "attempt-1".into(),
        }
    }
    /// An adopted batch whose items failed but whose delta landed seals its
    /// failure-first report with the commit its warning line names.
    #[tokio::test]
    async fn an_adopted_failed_batch_records_the_commit_it_landed() {
        let root = tempfile::tempdir().unwrap();
        let (_orch, db) = fixture(root.path()).await;
        let id = "adopted-failed-commit";
        let row = adopted(&db, id, &cancelled_outcome(id)).await;
        let report = "1 of 1 item failed: item 1 exited 1.\n\ngrep: \u{2713} Committed changes (abc1234)\n\n\u{26a0}\u{fe0f} Committed changes (0123abcd4567) +1/-1 — despite item failure";
        let sealed = record_settlement(&db, &row, "incarnation", report)
            .await
            .unwrap()
            .unwrap();
        assert!(sealed.starts_with("1 of 1 item failed"), "{sealed}");
        let commit = db
            .query_opt_text(
                "SELECT published_commit FROM run_batch_adopted_outcomes WHERE request_id=?1",
                params![id],
            )
            .await
            .unwrap();
        assert_eq!(commit.as_deref(), Some("0123abcd4567"));
    }
    /// A cancel against a parked batch whose task is live in this runner is
    /// recorded on its wait too, so a restart before the result settles still
    /// seals it into the adopted report.
    #[tokio::test]
    async fn a_live_parked_publication_cancel_survives_a_restart_into_the_adopted_report() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        let id = "adopted-live-parked-note";
        park(
            &db,
            "wait-live",
            id,
            PersistedSettlement::for_test(None, None, None),
        )
        .await;
        let control = BatchControl::with_request_id(id, true);
        let live = detached::LiveBatch::claim(&control);
        orch.fleet
            .observe_result_upload(id, "attempt-1", Some(1_000_000));
        let report = cancel_batch(&orch, &db, id, "operator", Duration::ZERO).await;
        assert_eq!(report, CancelReport::AlreadySettling);
        let note = control
            .late_cancel_note()
            .expect("the live task holds the note");
        let durable = db
            .query_opt_text(
                "SELECT json_extract(condition_json,'$.settlement.late_cancel') FROM agent_waits WHERE id='wait-live'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(durable.as_deref(), Some(note.as_str()));
        assert!(detached::load(&db, id).await.unwrap().is_none());

        // A second durable snapshot was taken before cancellation, but its
        // insert completed after the cancel's own durable patch (and after
        // the first wait settled: a call has one active wait).
        db.execute(
            "UPDATE agent_waits SET state='resolved' WHERE id='wait-live'",
            (),
        )
        .await
        .unwrap();
        let stale = run_batch(id, PersistedSettlement::for_test(None, None, None));
        park_condition(&db, "wait-stale-snapshot", stale.clone()).await;
        control.persist_cancel_notes(&db).await.unwrap();
        let copied = db.query_opt_text(
            "SELECT json_extract(condition_json,'$.settlement.late_cancel') FROM agent_waits WHERE id='wait-stale-snapshot'",
            (),
        ).await.unwrap();
        assert_eq!(copied.as_deref(), Some(note.as_str()));
        // Converting from the stale snapshot still carries the stored note.
        db.write(|c| {
            let stale = stale.clone();
            Box::pin(async move {
                detached::insert_converted(
                    c,
                    "wait-stale-snapshot",
                    "job-1",
                    "run-1",
                    &stale,
                    "converted from a stale snapshot",
                    2,
                )
                .await
            })
        })
        .await
        .unwrap();
        let converted = detached::load(&db, id).await.unwrap().unwrap();
        assert_eq!(
            converted.settlement.unwrap().late_cancel.as_deref(),
            Some(note.as_str())
        );

        // Cairn restarts before the result settles: no task holds the batch.
        drop(live);
        assert!(detached::live_control(id).is_none());
        let row = adopted(&db, id, &cancelled_outcome(id)).await;
        let sealed = record_settlement(&db, &row, "incarnation", "completed")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sealed, format!("completed\n\nNote: {note}."));
    }
    /// A cancel against a detached batch no task here holds is written into
    /// the row's settlement as well as its reason, first cause kept, and sealed
    /// with the adopted report; once sealed, a later cancel writes nothing.
    #[tokio::test]
    async fn a_detached_publication_cancel_is_sealed_with_its_adopted_report() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        let id = "adopted-detached-note";
        detached::insert(
            &db,
            &detached::DetachedBatch {
                request_id: id.into(),
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                label: Some("the batch".into()),
                identity: None,
                commits: false,
                holds_branch: false,
                state: detached::DetachedState::Running,
                verdict: None,
                output: None,
                commit_id: None,
                reason: "its carrier cannot suspend".into(),
                lost_evidence: None,
                created_ms: 1,
                settled_ms: None,
                notified_ms: None,
                settlement: Some(
                    PersistedSettlement::for_test(None, None, None).publishing_to_for_test(
                        "p",
                        std::path::Path::new("/repo"),
                        std::path::Path::new("/store"),
                        "feature",
                        "bound-head",
                    ),
                ),
                waiting_on: None,
                late_report: None,
                published_ms: None,
                number: None,
                owner_home: None,
            },
        )
        .await
        .unwrap();
        assert!(detached::live_control(id).is_none());
        park(
            &db,
            "stale-inline-snapshot",
            id,
            PersistedSettlement::for_test(None, None, None).publishing_to_for_test(
                "p",
                std::path::Path::new("/repo"),
                std::path::Path::new("/store"),
                "feature",
                "provisional-head",
            ),
        )
        .await;
        let claim = read_claim(&db, id).await.unwrap().unwrap();
        assert_eq!(
            claim.settlement.unwrap().resolution.unwrap().commit_id,
            "bound-head",
            "adoption must not publish against the inline wait's filing-time snapshot"
        );
        orch.fleet
            .observe_result_upload(id, "attempt-1", Some(1_000_000));
        let report = cancel_batch(&orch, &db, id, "first", Duration::ZERO).await;
        assert_eq!(report, CancelReport::AlreadySettling);
        detached::record_publication_cancel(&db, id, "second")
            .await
            .unwrap();
        let batch = detached::load(&db, id).await.unwrap().unwrap();
        let note = batch.settlement.unwrap().late_cancel.unwrap();
        assert!(note.contains("by first,"), "{note}");
        assert!(!note.contains("second"), "{note}");
        assert!(batch.reason.contains(&note), "{}", batch.reason);

        let row = adopted(&db, id, &cancelled_outcome(id)).await;
        let sealed = record_settlement(&db, &row, "incarnation", "completed")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sealed, format!("completed\n\nNote: {note}."));
        db.execute(
            "UPDATE run_batch_detached SET settlement_json=json_remove(settlement_json,'$.late_cancel') WHERE request_id=?1",
            params![id],
        )
        .await
        .unwrap();
        detached::record_publication_cancel(&db, id, "after-seal")
            .await
            .unwrap();
        let unchanged = db
            .query_opt_text(
                "SELECT json_extract(settlement_json,'$.late_cancel') FROM run_batch_detached WHERE request_id=?1",
                params![id],
            )
            .await
            .unwrap();
        assert_eq!(unchanged, None);
    }
    /// A cancel sent to the machine of a batch no task here holds is recorded
    /// on its durable settlement, first principal kept, and the machine's
    /// adopted `Cancelled` answer settles naming who, when, and the discard.
    #[tokio::test]
    async fn a_no_live_mid_command_cancel_names_its_principal_in_the_adopted_result() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        let id = "adopted-mid-command-cancel";
        park(
            &db,
            "wait-cancel",
            id,
            PersistedSettlement::for_test(Some("commit it"), None, None),
        )
        .await;
        let first = DurableCancel {
            by: "operator".into(),
            at_ms: 0,
        };
        detached::record_cancel(&db, id, &first).await.unwrap();
        detached::record_cancel(&db, id, &DurableCancel::now("second"))
            .await
            .unwrap();
        let record = durable_suspend::pending_run_batch_wait(&db, id)
            .await
            .unwrap()
            .unwrap();
        let Condition::RunBatch {
            settlement: Some(settlement),
            ..
        } = record.condition
        else {
            panic!("the existing settlement must remain intact");
        };
        assert_eq!(settlement.cancelled, Some(first));

        let row = adopted(&db, id, &cancelled_outcome(id)).await;
        let Ok((_, _)) = settle(&orch, &db, &row).await else {
            panic!("an adopted cancelled answer settles");
        };
    }
    /// A live batch cancelled mid-command records the same evidence, so a
    /// restart before its machine answers still names the cancel.
    #[tokio::test]
    async fn a_live_mid_command_cancel_is_recorded_on_its_durable_settlement() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        let id = "adopted-live-mid-command";
        park(
            &db,
            "wait-live-cancel",
            id,
            PersistedSettlement::for_test(Some("commit it"), None, None),
        )
        .await;
        let control = BatchControl::with_request_id(id, true);
        let _live = detached::LiveBatch::claim(&control);
        let report = cancel_batch(&orch, &db, id, "operator", Duration::ZERO).await;
        assert_eq!(report, CancelReport::Stopped { settled: false });
        let record = durable_suspend::pending_run_batch_wait(&db, id)
            .await
            .unwrap()
            .unwrap();
        let Condition::RunBatch {
            settlement: Some(settlement),
            ..
        } = record.condition
        else {
            panic!("the existing settlement must remain intact");
        };
        assert_eq!(settlement.cancelled, control.cancelled());
        assert_eq!(settlement.cancelled.unwrap().by, "operator");
        assert_eq!(settlement.late_cancel, None);
    }
}

#[cfg(test)]
mod lifecycle_link_tests {
    use super::*;

    #[test]
    fn every_restart_answer_links_its_request_lifecycle() {
        let placed = PlacedOn {
            executor_id: "exec".into(),
            name: "machine".into(),
        };
        for commits in [false, true] {
            for machines in [vec![], vec!["one".into()], vec!["one".into(), "two".into()]] {
                let handle = "cairn:~/batches/4";
                let answers = [
                    host_restart_text(handle),
                    local_restart_text(handle, commits),
                    lost_text(handle, None, commits),
                    lost_text(handle, Some(&placed), commits),
                    release_text(handle, &machines, commits),
                ];
                for text in answers {
                    assert!(text.contains("`cairn:~/batches/4`"), "{text}");
                    assert!(!text.contains("request"), "{text}");
                }
            }
        }
    }
}
