use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::{
    CellOutcome, ObjectTransferCoordinate, ReauthorizedTransfer,
};
use cairn_db::turso::params;

use crate::orchestrator::Orchestrator;
use crate::runs::durable_suspend::{self, Condition, Record};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_fleet::execution_lifetime::{RequestReport, UnboundResult};

use super::records::CommitLanding;
use super::{detached, PersistedSettlement, PlacedOn};

#[doc(hidden)]
pub const RELEASE_AFTER: Duration = Duration::from_secs(5 * 60);

const REAUTHORIZE_BOUND: Duration = Duration::from_secs(120);

// WHY: The row is written before the batch settles, so this window only absorbs
// clock skew between the store's operation log and the database.
pub(super) const PUBLICATION_LOOKBACK_MS: i64 = 10 * 60 * 1000;

#[doc(hidden)]
pub struct AdoptionState {
    incarnation: String,
    booted: Mutex<Instant>,
    undecided: Mutex<Vec<UnboundResult>>,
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
    fn uptime(&self) -> Duration {
        self.booted.lock().unwrap().elapsed()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn backdate_for_test(&self, by: Duration) {
        let mut booted = self.booted.lock().unwrap();
        *booted = booted.checked_sub(by).unwrap_or(*booted);
    }
}

#[doc(hidden)]
pub fn start(orch: &Orchestrator) {
    let (sink, mut results) = tokio::sync::mpsc::unbounded_channel::<UnboundResult>();
    orch.fleet.install_unbound_result_sink(sink);
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        while let Some(result) = results.recv().await {
            adopt(&orch, result).await;
        }
    });
}

struct Claim {
    job_id: String,
    created_ms: i64,
    commits: bool,
    settlement: Option<PersistedSettlement>,
}

// WHY: The wait query spells `idx_agent_waits_pending_run_batch`'s predicate exactly. A
// cancel writes a batch's loss before it resumes the call, so a lost batch's wait can still
// read pending; its result is reported, never published.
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
    // WHY: A pending inline wait may still carry its filing-time snapshot; the canonical row
    // was rebound before Granted, so it owns restart publication.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Adoption {
    Adopted,
    HeldForCheckLane,
    Unclaimed,
    Undecided,
}

#[doc(hidden)]
pub async fn adopt(orch: &Orchestrator, result: UnboundResult) -> Adoption {
    let UnboundResult {
        executor_id,
        machine,
        request_id,
        attempt_id,
        ..
    } = result.clone();
    // WHY: Check claims precede run-batch claims, and an unreadable store never permits
    // discarding the executor's retained result.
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
    let handle = detached::handle_for(orch, &request_id).await;
    let late = late_report_of(&handle, &result.outcome, &machine);
    for db in orch.db.all_dbs().await {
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

fn late_report_of(handle: &str, outcome: &CellOutcome, machine: &str) -> detached::LateReport {
    let (_, verdict) = super::settlement::compose_adopted_result(handle, outcome, machine, None);
    let (commit, checkout_settlement) = match outcome {
        CellOutcome::Completed {
            mutation_delta,
            metadata,
            ..
        } => (
            mutation_delta
                .as_ref()
                .map(|delta| delta.delta_commit.clone()),
            metadata.checkout_settlement.clone(),
        ),
        _ => (None, None),
    };
    detached::LateReport {
        verdict,
        machine: machine.to_string(),
        received_ms: chrono::Utc::now().timestamp_millis(),
        commit,
        landing: Default::default(),
        checkout_settlement,
        compile_footer: String::new(),
    }
}

pub struct AdoptedRow {
    pub request_id: String,
    pub attempt_id: String,
    pub executor_id: String,
    pub machine: String,
    pub outcome_json: String,
    pub state: String,
    pub report: Option<String>,
    pub verdict: Option<String>,
}

const OPEN_ROWS: &str = "SELECT request_id,attempt_id,executor_id,machine,outcome_json,state,report,verdict FROM run_batch_adopted_outcomes WHERE state <> 'delivered'";

fn adopted_row(row: &cairn_db::turso::Row) -> DbResult<AdoptedRow> {
    Ok(AdoptedRow {
        request_id: row.text(0)?,
        attempt_id: row.text(1)?,
        executor_id: row.text(2)?,
        machine: row.text(3)?,
        outcome_json: row.text(4)?,
        state: row.text(5)?,
        report: row.opt_text(6)?,
        verdict: row.opt_text(7)?,
    })
}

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

enum Interrupted {
    Retry(String),
}

async fn drive_row(orch: &Orchestrator, db: &Arc<LocalDb>, row: AdoptedRow) {
    let incarnation = orch.adoption.incarnation.clone();
    if row.state == "published" {
        let text = row.report.clone().unwrap_or_default();
        orch.fleet
            .send_result_ack(&row.executor_id, &row.request_id, &row.attempt_id);
        // WHY: a row published by a build older than the verdict column holds only its text.
        let verdict = row
            .verdict
            .clone()
            .unwrap_or_else(|| detached::verdict_from_text(&text));
        deliver(orch, db, &row, &verdict, &text).await;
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
    let recorded = record_settlement(db, &row, &incarnation, &verdict, &text).await;
    let mut text = text;
    match recorded {
        Ok(Some(report)) => {
            text = report;
            orch.fleet
                .send_result_ack(&row.executor_id, &row.request_id, &row.attempt_id);
        }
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

// WHY: Publication may have awaited a delta or store after reading its claim, so the first
// late cancel's note is sealed in this same write rather than taken from that snapshot.
pub async fn record_settlement(
    db: &LocalDb,
    row: &AdoptedRow,
    incarnation: &str,
    verdict: &str,
    text: &str,
) -> DbResult<Option<String>> {
    let values = (
        row.request_id.clone(),
        row.attempt_id.clone(),
        incarnation.to_string(),
        text.to_string(),
        cairn_core_base::git::commit_report::run_commit_sha(text),
        verdict.to_string(),
    );
    db.write(move |c| {
        let (request_id, attempt_id, incarnation, text, commit, verdict) = values.clone();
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
                 published_commit=?4,settled_ms=?5,verdict=?8
                 WHERE request_id=?1 AND attempt_id=?2 AND state='publishing' AND claimed_by_incarnation=?6
                 RETURNING report",
                params![request_id.as_str(), attempt_id, text, commit.as_deref(),
                    chrono::Utc::now().timestamp_millis(), incarnation, wait_note.as_deref(), verdict],
            ).await?;
            match rows.next().await? {
                Some(row) => Ok(Some(row.text(0)?)),
                None => Ok(None),
            }
        })
    }).await
}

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
        return Ok(super::settlement::compose_adopted_result(
            &handle,
            &outcome,
            &row.machine,
            None,
        ));
    };
    super::ledger::record_adopted_result(db, &row.request_id, &outcome).await;
    let Some(settlement) = claim.settlement.as_ref() else {
        let unpublished = claim.commits.then_some(super::settlement::Unpublished {
            reason: "its durable record predates what Cairn needs to publish it after a restart",
            landing_known: false,
        });
        return Ok(super::settlement::compose_adopted_result(
            &handle,
            &outcome,
            &row.machine,
            unpublished,
        ));
    };
    let since_ms = claim.created_ms - PUBLICATION_LOOKBACK_MS;
    let sealed = matches!(
        outcome,
        CellOutcome::Completed {
            mutation_delta: Some(_),
            ..
        }
    );
    if settlement.commits() && sealed && !super::settlement::unreadable_output(&outcome) {
        // WHY: A commit an earlier process landed needs no upload, so the branch is read before the
        // machine is asked for one it may no longer hold.
        let landing = settlement.earlier_landing(&row.request_id, since_ms).await;
        if !matches!(landing, CommitLanding::Landed(_)) {
            if let Err(reason) = recover_delta(orch, settlement, row, &mut outcome).await? {
                let (mut text, verdict) = super::settlement::compose_adopted_result(
                    &handle,
                    &outcome,
                    &row.machine,
                    Some(super::settlement::Unpublished {
                        reason: &reason,
                        landing_known: landing.is_not_landed(),
                    }),
                );
                text.push_str(
                    &super::settlement::adopted_compile_footer(orch, Some(settlement), &outcome)
                        .await,
                );
                return Ok((text, verdict));
            }
        }
    }
    Ok(super::settlement::settle_adopted_result(
        orch,
        &row.request_id,
        settlement,
        since_ms,
        outcome,
        &row.machine,
    )
    .await)
}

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
        holder.map_or(
            CaptureProof::GoneFromEveryInventory,
            CaptureProof::GoneFromHolder,
        ),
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
    GoneFromHolder(&'a str),
    GoneFromEveryInventory,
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
            (CaptureProof::GoneFromHolder(holder), Some(attempt_id)) => {
                // WHY: A newer placement can name a different host than an older grant that never
                // answered; only the recorded holder of this writer's own attempt can prove it gone.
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
        let Some(index) = owner.item().map(|item| item as usize) else {
            continue;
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

// WHY: Nothing here is copied into the object plane. The row stays the only authority, so a
// cancel or loss written to it ends the transfer's permission without a second revocation.
pub(crate) async fn authorize_transfer_from_grant(
    orch: &Orchestrator,
    coordinate: &ObjectTransferCoordinate,
    base_commit: &str,
    uploading: bool,
) -> Result<(), String> {
    let unreadable = |error: String| {
        let why = format!(
            "Cairn could not read the batch's durable record to confirm its grant ({error})"
        );
        if uploading {
            format!("{why}; its commit was discarded")
        } else {
            why
        }
    };
    let request_id = coordinate.request_id.as_str();
    for db in orch.db.all_dbs().await {
        let Some(batch) = detached::load(&db, request_id).await.map_err(unreadable)? else {
            continue;
        };
        let answered = db
            .query_opt_text(
                "SELECT attempt_id FROM run_batch_adopted_outcomes WHERE request_id=?1 LIMIT 1",
                params![request_id],
            )
            .await
            .map_err(|error| unreadable(error.to_string()))?;
        let refusal = match answered {
            Some(attempt) => Some(format!(
                "the result of attempt {attempt} had already reached Cairn"
            )),
            None => grant_refusal(orch, &batch, coordinate, base_commit, uploading),
        };
        return match refusal {
            Some(why) if uploading => Err(format!("{why}; its commit was discarded")),
            Some(why) => Err(why),
            None => {
                log::info!(
                    "object authority for request {request_id} attempt {} on executor_id={} generation {} comes from its durable grant: an earlier runner placed it",
                    coordinate.attempt_id,
                    coordinate.executor_id,
                    coordinate.connection_generation,
                );
                Ok(())
            }
        };
    }
    Err(if uploading {
        orch.object_plane.request_refusal_reason(coordinate)
    } else {
        "no durable grant matches this fetch request".into()
    })
}

fn grant_refusal(
    orch: &Orchestrator,
    batch: &detached::DetachedBatch,
    coordinate: &ObjectTransferCoordinate,
    base_commit: &str,
    uploading: bool,
) -> Option<String> {
    let settlement = batch.settlement.as_ref();
    if let Some(cancel) = settlement.and_then(|settlement| settlement.cancelled.as_ref()) {
        return Some(cancel.detail(false, false).trim_end_matches('.').to_owned());
    }
    match batch.state {
        detached::DetachedState::Running => {}
        detached::DetachedState::Lost => {
            return Some(format!(
                "its batch was settled lost ({})",
                batch
                    .lost_evidence
                    .as_deref()
                    .unwrap_or("no evidence was recorded")
            ))
        }
        detached::DetachedState::Settled => {
            return Some(format!(
                "its batch had already settled ({})",
                batch.verdict.as_deref().unwrap_or("no verdict recorded")
            ))
        }
        detached::DetachedState::Parked => {
            return Some("its batch is waiting to be placed, so no attempt is granted".into())
        }
    }
    if batch.published_ms.is_some() {
        return Some("its batch had already published its result".into());
    }
    if uploading && !batch.commits {
        return Some("its batch carries no commit_msg, so it publishes nothing".into());
    }
    let Some((settlement, grant)) =
        settlement.and_then(|settlement| Some((settlement, settlement.grant.as_ref()?)))
    else {
        return Some(
            "Cairn restarted while it ran, and its durable record names no granted attempt".into(),
        );
    };
    if grant.attempt_id != coordinate.attempt_id {
        return Some(format!(
            "attempt {} of its batch was granted in its place",
            grant.attempt_id
        ));
    }
    if grant.executor_id != coordinate.executor_id {
        return Some(format!(
            "its attempt was granted to {}, not to {}",
            orch.fleet.executor_name_for_text(&grant.executor_id),
            orch.fleet.executor_name_for_text(&coordinate.executor_id),
        ));
    }
    if grant.base_commit != base_commit {
        return Some(format!(
            "its attempt was granted on {}, not {base_commit}",
            grant.base_commit
        ));
    }
    if settlement
        .routed_request()
        .is_none_or(|request| request.repository.identity() != coordinate.repository)
    {
        return Some("its transfer names a repository its attempt was not granted".into());
    }
    None
}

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

#[doc(hidden)]
pub async fn deliver_batch_result(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    text: &str,
) {
    match durable_suspend::pending_run_batch_wait(db, request_id).await {
        Ok(Some(record)) => {
            let is_error = verdict != detached::SUCCEEDED_VERDICT;
            durable_suspend::drive_resolution(
                orch,
                db,
                &record,
                durable_suspend::Answer::settled_batch(text, is_error, verdict),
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

#[doc(hidden)]
pub fn host_restart_text(handle: &str) -> String {
    format!(
        "Cairn restarted while this batch was running inside Cairn itself, and the batch ended with it. Nothing of it survives; re-run it if the work still matters. Lifecycle: `{handle}`."
    )
}

#[doc(hidden)]
pub fn local_restart_text(handle: &str, commits: bool) -> String {
    format!(
        "Cairn restarted while this batch was running on `local`, this machine's own executor, which stops with Cairn. Its result did not survive.{} Lifecycle: `{handle}`.",
        if commits {
            " It carried a commit_msg; read `cairn:@/vcs/log?limit=5` before re-running it."
        } else {
            " Re-run it if the work still matters."
        }
    )
}

#[doc(hidden)]
pub fn lost_text(handle: &str, placed_on: Option<&PlacedOn>, commits: bool) -> String {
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

#[doc(hidden)]
pub fn release_text(handle: &str, machines: &[String], commits: bool) -> String {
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

pub(crate) async fn resolve_wait(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    request_id: &str,
    text: &str,
) {
    let verdict = detached::verdict_from_text(text);
    durable_suspend::drive_resolution(
        orch,
        db,
        record,
        durable_suspend::Answer::settled_batch(text, true, &verdict),
        false,
    )
    .await;
    detached::settle_after_park(orch, db, request_id, &verdict, text).await;
}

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
        Ok(true) => super::call_batches::announce(orch, &record.job_id),
        Ok(false) => {
            log::info!(
                "wait {} settled before its unheard batch was released; its answer stands",
                record.id
            );
            return;
        }
        Err(error) => {
            log::warn!(
                "could not record wait {} as detached before releasing it: {error}",
                record.id
            );
            return;
        }
    }
    durable_suspend::drive_resolution(
        orch,
        db,
        record,
        durable_suspend::Answer::running_batch(text),
        false,
    )
    .await;
}

fn heard_here(orch: &Orchestrator, request_id: &str) -> bool {
    detached::placed_here(request_id)
        || detached::has_live_resolver(request_id)
        || detached::batch_is_live(orch, request_id)
}

#[doc(hidden)]
pub async fn judge_unheard(orch: &Orchestrator) {
    // WHY: Startup recovery turns a dead process's inline holds into parks and releases its
    // delivery claims, so a wait answered before it finishes can lose its result.
    let judges_waits = orch.startup_readiness.is_ready();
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
        if let Ok(rows) = detached::all_running(&db).await.inspect_err(|error| {
            log::warn!("could not list live run batches to judge unheard results: {error}")
        }) {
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
            if !judges_waits {
                claimed.insert(request_id.clone());
                continue;
            }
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
                    // WHY: An adoption committing before its ack can cross the machine's next account, so
                    // this asks again; a result already adopted is never declared lost.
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

    pub async fn report_late(
        orch: &Orchestrator,
        db: &LocalDb,
        request_id: &str,
        outcome: &CellOutcome,
    ) -> bool {
        let late = late_report_of(request_id, outcome, "fake executor");
        detached::report_late(orch, db, request_id, &late, outcome)
            .await
            .unwrap()
    }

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
        let owner = OutputOwner::NodeCallItem {
            project: "prj".into(),
            number: 1,
            exec_seq: 1,
            node_id: "builder".into(),
            call: 7,
            item: 0,
        };
        let registration = BatchCapture::prepare(
            &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
            &owner,
            "request-unenrolled",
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
            verdict: None,
        }
    }
    fn cancelled_outcome(request_id: &str) -> CellOutcome {
        CellOutcome::Cancelled {
            request_id: request_id.into(),
            attempt_id: "attempt-1".into(),
        }
    }
    #[tokio::test]
    async fn adopted_settlement_records_the_observed_checkout_before_publication() {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        let id = "adopted-execution-facts";
        let commit = "b313e89820c1bcd0b3cfa35cca3e4522feefda43";
        let result_ms = 1_798_262_900_123_i64;
        park_condition(
            &db,
            "wait-adopted-evidence",
            Condition::RunBatch {
                request_id: id.into(),
                commits: true,
                label: None,
                host: false,
                identity: None,
                verdict_only: false,
                settlement: None,
                bound: None,
            },
        )
        .await;
        db.execute(
            "INSERT INTO run_batch_requests(request_id,job_id,run_id,project_id,received_ms,item_count) VALUES(?1,'job-1','run-1','p',1,1)",
            params![id],
        )
        .await
        .unwrap();
        let outcome = CellOutcome::Completed {
            request_id: id.into(),
            attempt_id: "attempt-1".into(),
            exit_code: Some(0),
            output: serde_json::json!([{
                "header": "shell", "body": "", "succeeded": true, "suspended": false,
                "exitCode": 0, "startedAtUnixMs": 100, "finishedAtUnixMs": 101, "durationMs": 1
            }])
            .to_string(),
            timed_out: false,
            metadata: serde_json::from_value(serde_json::json!({
                "slotId": "cell", "cellEpoch": 1, "startedAtUnixMs": 100,
                "finishedAtUnixMs": result_ms, "checkoutCommit": commit
            }))
            .unwrap(),
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        };
        let row = adopted(&db, id, &outcome).await;
        assert!(settle(&orch, &db, &row).await.is_ok());
        let facts = db
            .query_one(
                "SELECT result_outcome, ran_commit, result_ms FROM run_batch_requests WHERE request_id=?1",
                params![id],
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(facts, ("succeeded".into(), commit.into(), result_ms));
    }

    const RECOVERY_REF: &str = "refs/cairn/stranded/job/attempt-1";

    fn completed_with(
        id: &str,
        body: &str,
        checkout: serde_json::Value,
        delta: Option<&str>,
    ) -> CellOutcome {
        CellOutcome::Completed {
            request_id: id.into(),
            attempt_id: "attempt-1".into(),
            exit_code: Some(0),
            output: serde_json::json!([{
                "header": "shell", "body": body, "succeeded": true, "suspended": false,
                "exitCode": 0, "startedAtUnixMs": 100, "finishedAtUnixMs": 101, "durationMs": 1
            }])
            .to_string(),
            timed_out: false,
            metadata: serde_json::from_value(serde_json::json!({
                "slotId": "cell", "cellEpoch": 1, "startedAtUnixMs": 100,
                "finishedAtUnixMs": 101, "checkoutSettlement": checkout
            }))
            .unwrap(),
            mutation_delta: delta.map(|commit| {
                Box::new(cairn_common::executor_protocol::MutationDelta {
                    base_commit: "b".repeat(40),
                    delta_commit: commit.into(),
                    upload_receipt: None,
                })
            }),
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        }
    }

    fn unsaved_commit() -> serde_json::Value {
        serde_json::json!({
            "publicationFailure": format!(
                "failed to upload sealed mutation delta after execution: disk full. Commit abc keeps a copy on this machine only, at `{RECOVERY_REF}`."
            )
        })
    }

    fn without_settlement_record(id: &str, commits: bool) -> Condition {
        Condition::RunBatch {
            request_id: id.into(),
            commits,
            label: None,
            host: false,
            identity: None,
            verdict_only: false,
            settlement: None,
            bound: None,
        }
    }

    async fn settled_result(
        claim: Option<Condition>,
        id: &str,
        outcome: CellOutcome,
    ) -> (String, String) {
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        if let Some(claim) = claim {
            park_condition(&db, "wait-checkout", claim).await;
        }
        let row = adopted(&db, id, &outcome).await;
        match settle(&orch, &db, &row).await {
            Ok(settled) => settled,
            Err(Interrupted::Retry(why)) => panic!("the result did not settle: {why}"),
        }
    }

    #[tokio::test]
    async fn an_unclaimed_adopted_result_reports_its_checkout_settlement() {
        let id = "checkout-unclaimed";
        let (text, verdict) = settled_result(
            None,
            id,
            completed_with(id, "command output", unsaved_commit(), None),
        )
        .await;
        assert_eq!(verdict, "checkout settlement failed");
        assert!(text.contains("command output"), "{text}");
        assert!(
            text.contains("Checkout publication failed: failed to upload"),
            "{text}"
        );
        assert!(text.contains(RECOVERY_REF), "{text}");

        let (text, verdict) = settled_result(
            None,
            id,
            completed_with(
                id,
                "command output",
                serde_json::json!({"excludedNestedRepositories": ["vendor/nested"]}),
                None,
            ),
        )
        .await;
        assert_eq!(verdict, detached::SUCCEEDED_VERDICT);
        assert!(text.contains("Excluded nested repositories"), "{text}");
        assert!(text.contains("vendor/nested"), "{text}");
    }

    #[tokio::test]
    async fn an_adopted_result_without_a_settlement_record_reports_its_checkout_settlement() {
        let id = "checkout-unrecorded";
        let (text, verdict) = settled_result(
            Some(without_settlement_record(id, false)),
            id,
            completed_with(
                id,
                "command output",
                serde_json::json!({"cleanupFailure": "index.lock exists"}),
                None,
            ),
        )
        .await;
        assert_eq!(verdict, "checkout settlement failed");
        assert!(
            text.contains("Checkout cleanup failed: index.lock exists"),
            "{text}"
        );

        let (text, verdict) = settled_result(
            Some(without_settlement_record(id, true)),
            id,
            completed_with(id, "command output", unsaved_commit(), None),
        )
        .await;
        assert_eq!(verdict, "checkout settlement failed");
        assert!(text.contains("disk full"), "{text}");
        assert!(text.contains(RECOVERY_REF), "{text}");
        assert!(
            !text.contains("predates what Cairn needs"),
            "the executor's failure is the cause: {text}"
        );
    }

    #[tokio::test]
    async fn an_unrecoverable_delta_still_reports_its_checkout_settlement() {
        let id = "checkout-unrecovered";
        let claim = || {
            run_batch(
                id,
                PersistedSettlement::for_test(Some("feat: it"), None, None),
            )
        };
        let sealed = "c".repeat(40);
        let (text, verdict) = settled_result(
            Some(claim()),
            id,
            completed_with(
                id,
                "command output",
                serde_json::json!({
                    "cleanupFailure": "index.lock exists",
                    "excludedNestedRepositories": ["vendor/nested"]
                }),
                Some(&sealed),
            ),
        )
        .await;
        assert_eq!(verdict, "checkout settlement failed");
        assert!(text.contains("does not name the request"), "{text}");
        assert!(
            text.contains("Checkout cleanup failed: index.lock exists"),
            "{text}"
        );
        assert!(text.contains("vendor/nested"), "{text}");

        let (text, verdict) = settled_result(
            Some(claim()),
            id,
            completed_with(
                id,
                "command output",
                serde_json::json!({"excludedNestedRepositories": ["vendor/nested"]}),
                Some(&sealed),
            ),
        )
        .await;
        assert_eq!(
            verdict, "its outcome is unknown",
            "no branch is recorded to look on: {text}"
        );
        assert!(text.contains("vendor/nested"), "{text}");
    }

    #[tokio::test]
    async fn a_replayed_adopted_result_keeps_its_checkout_settlement_verdict() {
        let id = "checkout-replayed";
        for commits in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let (orch, db) = fixture(root.path()).await;
            detached::insert(
                &db,
                &detached::DetachedBatch {
                    job_id: "job-1".into(),
                    run_id: "run-1".into(),
                    commits,
                    ..detached::testing::running(id)
                },
            )
            .await
            .unwrap();
            let outcome = completed_with(id, "command output", unsaved_commit(), None);
            let row = adopted(&db, id, &outcome).await;
            let Ok((text, verdict)) = settle(&orch, &db, &row).await else {
                panic!("the result did not settle");
            };
            assert_eq!(verdict, "checkout settlement failed");
            record_settlement(&db, &row, "incarnation", &verdict, &text)
                .await
                .unwrap()
                .expect("the report is recorded before delivery");

            drive(&orch, id).await;

            let delivered = detached::load(&db, id).await.unwrap().unwrap();
            assert_eq!(delivered.state, detached::DetachedState::Settled);
            assert_eq!(
                delivered.verdict.as_deref(),
                Some("checkout settlement failed")
            );
            assert!(
                delivered.output.as_deref().unwrap().contains(RECOVERY_REF),
                "{delivered:?}"
            );
        }
    }

    fn completed_with_output(id: &str, output: String, delta: Option<&str>) -> CellOutcome {
        let mut outcome = completed_with(id, "", serde_json::json!({}), delta);
        let CellOutcome::Completed { output: slot, .. } = &mut outcome else {
            unreachable!()
        };
        *slot = output;
        outcome
    }

    fn items_exiting(codes: &[i32]) -> String {
        serde_json::Value::from_iter(codes.iter().map(|code| {
            serde_json::json!({
                "header": "shell", "body": "", "succeeded": *code == 0, "suspended": false,
                "exitCode": code, "startedAtUnixMs": 100, "finishedAtUnixMs": 101, "durationMs": 1
            })
        }))
        .to_string()
    }

    async fn row_state(db: &LocalDb, id: &str) -> Option<String> {
        db.query_opt_text(
            "SELECT state FROM run_batch_adopted_outcomes WHERE request_id=?1",
            params![id],
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_result_recorded_before_a_restart_is_delivered_with_its_own_verdict() {
        let id = "replayed-verdict";
        for (codes, expected) in [
            (&[0][..], "succeeded"),
            (&[0, 1][..], "1 of 2 items failed"),
        ] {
            for parked in [false, true] {
                let root = tempfile::tempdir().unwrap();
                let (orch, db) = fixture(root.path()).await;
                if parked {
                    park_condition(&db, "wait-replayed", without_settlement_record(id, false))
                        .await;
                    db.execute(
                        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,predecessor_id,created_at,updated_at) VALUES ('next','session-1','run-1','job-1',2,'yielded','initial','pred-turn',2,2)",
                        (),
                    )
                    .await
                    .unwrap();
                } else {
                    detached::insert(
                        &db,
                        &detached::DetachedBatch {
                            job_id: "job-1".into(),
                            run_id: "run-1".into(),
                            ..detached::testing::running(id)
                        },
                    )
                    .await
                    .unwrap();
                }
                let row = adopted(
                    &db,
                    id,
                    &completed_with_output(id, items_exiting(codes), None),
                )
                .await;
                let Ok((text, verdict)) = settle(&orch, &db, &row).await else {
                    panic!("the result did not settle");
                };
                assert_eq!(verdict, expected);
                record_settlement(&db, &row, "incarnation", &verdict, &text)
                    .await
                    .unwrap()
                    .expect("the report is recorded before delivery");

                drive(&orch, id).await;

                assert_eq!(row_state(&db, id).await.as_deref(), Some("delivered"));
                if parked {
                    let is_error = db
                        .query_opt_i64(
                            "SELECT resolution_is_error FROM agent_waits WHERE id='wait-replayed'",
                            (),
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        is_error,
                        Some((expected != "succeeded") as i64),
                        "{expected}"
                    );
                }
                let delivered = detached::load(&db, id).await.unwrap().unwrap();
                assert_eq!(delivered.verdict.as_deref(), Some(expected));
            }
        }
    }

    #[tokio::test]
    async fn a_row_published_without_a_verdict_is_still_delivered() {
        let id = "published-without-verdict";
        let root = tempfile::tempdir().unwrap();
        let (orch, db) = fixture(root.path()).await;
        detached::insert(
            &db,
            &detached::DetachedBatch {
                job_id: "job-1".into(),
                run_id: "run-1".into(),
                ..detached::testing::running(id)
            },
        )
        .await
        .unwrap();
        adopted(
            &db,
            id,
            &completed_with_output(id, items_exiting(&[0]), None),
        )
        .await;
        db.execute(
            "UPDATE run_batch_adopted_outcomes SET state='published',report='the report' WHERE request_id=?1",
            params![id],
        )
        .await
        .unwrap();

        drive(&orch, id).await;

        assert_eq!(row_state(&db, id).await.as_deref(), Some("delivered"));
        let delivered = detached::load(&db, id).await.unwrap().unwrap();
        assert_eq!(delivered.state, detached::DetachedState::Settled);
        assert_eq!(delivered.output.as_deref(), Some("the report"));
    }

    #[tokio::test]
    async fn an_unreadable_result_never_succeeds_or_denies_a_commit_it_cannot_rule_out() {
        let id = "unreadable";
        let sealed = "c".repeat(40);
        let with_record =
            |message| run_batch(id, PersistedSettlement::for_test(message, None, None));
        for (label, claim, delta) in [
            ("unclaimed", None, None),
            (
                "no commit",
                Some(without_settlement_record(id, false)),
                None,
            ),
            ("no commit, recorded", Some(with_record(None)), None),
            (
                "nothing to commit",
                Some(with_record(Some("feat: it"))),
                None,
            ),
            ("unclaimed commit", None, Some(sealed.as_str())),
            (
                "unrecorded commit",
                Some(without_settlement_record(id, true)),
                Some(sealed.as_str()),
            ),
            (
                "commit with no known branch",
                Some(with_record(Some("feat: it"))),
                Some(sealed.as_str()),
            ),
        ] {
            let (text, verdict) = settled_result(
                claim,
                id,
                completed_with_output(id, "not json".into(), delta),
            )
            .await;
            assert_eq!(verdict, "its outcome is unknown", "{label}: {text}");
            assert!(
                text.contains("result could not be read back"),
                "{label}: {text}"
            );
            assert!(!text.contains("could not be published"), "{label}: {text}");
            assert!(!text.contains("is on the branch"), "{label}: {text}");
            assert_eq!(
                text.contains("committed nothing"),
                delta.is_none(),
                "{label}: {text}"
            );
            assert_eq!(
                text.contains("may have landed") && text.contains("cairn:@/vcs/log"),
                delta.is_some(),
                "{label}: {text}"
            );
        }
    }

    #[tokio::test]
    async fn long_output_gives_way_to_the_checkout_settlement() {
        let id = "checkout-long";
        let limit = cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;
        let nested: Vec<String> = (0..2_000).map(|n| format!("vendor/nested-{n}")).collect();
        let mut crowded = unsaved_commit();
        crowded["excludedNestedRepositories"] = serde_json::json!(nested);
        for body in ["x".repeat(limit), "line of output\n".repeat(limit)] {
            for checkout in [unsaved_commit(), crowded.clone()] {
                for claim in [None, Some(without_settlement_record(id, true))] {
                    let (text, verdict) = settled_result(
                        claim,
                        id,
                        completed_with(id, &body, checkout.clone(), None),
                    )
                    .await;
                    assert_eq!(verdict, "checkout settlement failed");
                    assert!(text.len() <= limit, "{} bytes", text.len());
                    assert!(text.contains("disk full"), "{text}");
                    assert!(text.contains(RECOVERY_REF), "{text}");
                }
            }
        }
    }

    #[tokio::test]
    async fn an_adopted_failed_batch_records_the_commit_it_landed() {
        let root = tempfile::tempdir().unwrap();
        let (_orch, db) = fixture(root.path()).await;
        let id = "adopted-failed-commit";
        let row = adopted(&db, id, &cancelled_outcome(id)).await;
        let report = "1 of 1 item failed: item 1 exited 1.\n\ngrep: \u{2713} Committed changes (abc1234)\n\n\u{26a0}\u{fe0f} Committed changes (0123abcd4567) +1/-1 — despite item failure";
        let sealed = record_settlement(&db, &row, "incarnation", "failed", report)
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

        drop(live);
        assert!(detached::live_control(id).is_none());
        let row = adopted(&db, id, &cancelled_outcome(id)).await;
        let sealed = record_settlement(&db, &row, "incarnation", "succeeded", "completed")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sealed, format!("completed\n\nNote: {note}."));
    }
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
                notice_undeliverable: None,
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
        let sealed = record_settlement(&db, &row, "incarnation", "succeeded", "completed")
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
mod upload_grant_tests {
    use super::super::GrantedAttempt;
    use super::*;
    use crate::runs::publication::testing::identity_request;

    fn granted(request_id: &str) -> (detached::DetachedBatch, ObjectTransferCoordinate) {
        let mut request = identity_request("p", "repository");
        request.request_id = request_id.into();
        let coordinate = ObjectTransferCoordinate {
            repository: request.repository.identity(),
            request_id: request_id.into(),
            attempt_id: "granted".into(),
            executor_id: "exec-a".into(),
            connection_generation: 1,
        };
        let mut settlement = PersistedSettlement::for_test(Some("the batch"), Some(request), None);
        settlement.grant = Some(GrantedAttempt {
            attempt_id: "granted".into(),
            executor_id: "exec-a".into(),
            base_commit: "base".into(),
        });
        let batch = detached::DetachedBatch {
            commits: true,
            lost_evidence: None,
            settlement: Some(settlement),
            ..detached::testing::running(request_id)
        };
        (batch, coordinate)
    }

    #[tokio::test]
    async fn only_the_live_granted_attempt_uploads_after_a_restart() {
        let orch = detached::testing::orch_with_job().await;
        let (batch, coordinate) = granted("row");
        let refusal = |batch: &detached::DetachedBatch, coordinate: &_, base: &str| {
            grant_refusal(&orch, batch, coordinate, base, true)
        };
        assert_eq!(refusal(&batch, &coordinate, "base"), None);
        assert!(refusal(&batch, &coordinate, "other").is_some());

        let mut superseded = coordinate.clone();
        superseded.attempt_id = "earlier".into();
        assert!(refusal(&batch, &superseded, "base")
            .unwrap()
            .contains("attempt granted"));
        let mut elsewhere = coordinate.clone();
        elsewhere.executor_id = "exec-b".into();
        assert!(refusal(&batch, &elsewhere, "base").is_some());
        let mut foreign = coordinate.clone();
        foreign.repository.repository_id = "other".into();
        assert!(refusal(&batch, &foreign, "base").is_some());

        for state in [
            detached::DetachedState::Parked,
            detached::DetachedState::Settled,
            detached::DetachedState::Lost,
        ] {
            let mut ended = batch.clone();
            ended.state = state;
            assert!(refusal(&ended, &coordinate, "base").is_some());
        }
        let mut published = batch.clone();
        published.published_ms = Some(1);
        assert!(refusal(&published, &coordinate, "base").is_some());
        let mut commitless = batch.clone();
        commitless.commits = false;
        assert!(refusal(&commitless, &coordinate, "base").is_some());
        assert_eq!(
            grant_refusal(&orch, &commitless, &coordinate, "base", false),
            None
        );
        let mut ungranted = batch.clone();
        ungranted.settlement.as_mut().unwrap().grant = None;
        assert!(refusal(&ungranted, &coordinate, "base").is_some());

        let mut cancelled = batch.clone();
        cancelled.settlement.as_mut().unwrap().cancelled =
            Some(super::super::DurableCancel::now("operator"));
        assert!(refusal(&cancelled, &coordinate, "base")
            .unwrap()
            .starts_with("cancelled by operator"));
        let mut late = batch;
        late.settlement.as_mut().unwrap().late_cancel = Some("left to publish".into());
        assert_eq!(
            refusal(&late, &coordinate, "base"),
            None,
            "a cancel that lost to publication leaves the commit standing"
        );
    }

    #[tokio::test]
    async fn a_row_never_restores_authority_this_runner_retired_or_a_result_already_used() {
        let orch = detached::testing::orch_with_job().await;
        let db = &orch.db.local;
        for request_id in ["grant-placed-here", "grant-answered"] {
            let (batch, coordinate) = granted(request_id);
            detached::insert(db, &batch).await.unwrap();
            orch.authorizes_object_delta_upload(&coordinate, "base")
                .await
                .unwrap();
            if request_id == "grant-placed-here" {
                drop(detached::LiveBatch::claim_for_test(request_id));
            } else {
                db.execute(
                    "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES(?1,'granted','job','exec-a','exec-a','{}','received',1)",
                    params![request_id],
                )
                .await
                .unwrap();
            }
            assert!(
                orch.authorizes_object_delta_upload(&coordinate, "base")
                    .await
                    .is_err(),
                "{request_id}"
            );
        }
    }

    #[tokio::test]
    async fn placing_again_withdraws_the_recorded_grant() {
        let orch = detached::testing::orch_with_job().await;
        let (batch, coordinate) = granted("grant-replaced");
        detached::insert(&orch.db.local, &batch).await.unwrap();
        let control = super::super::BatchControl::with_request_id("grant-replaced", true);
        control.set_persisted(batch.settlement.unwrap());
        control.row_written(orch.db.local.clone());
        orch.authorizes_object_delta_upload(&coordinate, "base")
            .await
            .unwrap();
        control
            .persist_recorded_settlement(&orch.fleet)
            .await
            .unwrap();
        assert!(orch
            .authorizes_object_delta_upload(&coordinate, "base")
            .await
            .is_err());
    }
}
