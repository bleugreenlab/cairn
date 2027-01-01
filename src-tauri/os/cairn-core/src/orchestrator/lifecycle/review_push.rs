use crate::execution::review_verdicts::replay_invariant_head;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{run_db_blocking, DbError, RowExt};

use super::common::*;

fn issue_for_attention_by_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Option<(
    String,
    crate::orchestrator::attention::IssueAttentionContext,
)> {
    let issue_id = blocking_text_lookup(
        orch,
        job_id,
        "SELECT issue_id FROM jobs WHERE id = ?1",
        TextColumn::Optional,
    )?;
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        let ctx = crate::orchestrator::attention::read_issue_for_attention(&db, &issue_id).await?;
        Ok(Some((issue_id, ctx)))
    })
    .ok()
    .flatten()
}

#[doc(hidden)]
pub async fn record_bounded_rearm_lookup_failure(
    orch: &Orchestrator,
    job_id: &str,
    diagnostic: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let owner = job_id.to_string();
    let output = format!("check wave preparation failed: {diagnostic}");
    db.write(move |conn| {
        let job_id = owner.clone();
        let output = output.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE check_result_cache
                    SET passed=0, exit_code=-1, failure_kind='infrastructure',
                        output_tail=?1, ran_at=(unixepoch() * 1000),
                        infra_failure_streak=MIN(infra_failure_streak + 1, ?2)
                  WHERE job_id=?3
                    AND failure_kind IN ('capacity', 'infrastructure')
                    AND NOT EXISTS (
                      SELECT 1 FROM check_result_cache newer
                       WHERE newer.job_id=check_result_cache.job_id
                         AND newer.check_name=check_result_cache.check_name
                         AND (newer.ran_at > check_result_cache.ran_at
                              OR (newer.ran_at = check_result_cache.ran_at
                                  AND newer.rowid > check_result_cache.rowid))
                    )",
                (
                    output.as_str(),
                    crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND,
                    job_id.as_str(),
                ),
            )
            .await?;
            Ok::<_, cairn_core_base::storage::DbError>(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::check_result_cache_db_change("update", Some(job_id), None, true),
    );
    Ok(())
}

#[derive(Debug)]
pub(super) struct BoundedRearmLookupError {
    job_id: Option<String>,
    message: String,
}

impl std::fmt::Display for BoundedRearmLookupError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

pub(super) fn emit_for_turn_end(orch: &Orchestrator, job_id: &str) {
    let Some((issue_id, ctx)) = issue_for_attention_by_job(orch, job_id) else {
        return;
    };
    let issue_uri = ctx.issue_uri();
    let dbs = orch.db.clone();
    let issue_id_for_fact = issue_id.clone();
    let ctx_for_fact = ctx.clone();
    let job_id_owned = job_id.to_string();
    let idle = run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id_owned)
            .await
            .map_err(|e| e.to_string())?;
        Ok::<_, String>(
            crate::orchestrator::attention::idle_fact_for_issue(
                &db,
                &issue_id_for_fact,
                &ctx_for_fact,
                Some(&job_id_owned),
            )
            .await,
        )
    })
    .ok()
    .flatten();
    let Some(idle) = idle else {
        return;
    };
    orch.emit_attention_event(crate::orchestrator::AttentionEvent {
        issue_id,
        issue_uri,
        fact: idle.fact,
        attention: ctx.attention,
        status: ctx.status,
        updated_at: idle.updated_at,
        route_provenance: None,
    });
}

fn job_ships_a_pr(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT recipe_node_id, execution_id FROM jobs WHERE id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(false);
                };
                let (Some(node_id), Some(execution_id)) = (row.opt_text(0)?, row.opt_text(1)?)
                else {
                    return Ok(false);
                };
                crate::execution::jobs::node_ships_a_pr_conn(conn, &node_id, &execution_id).await
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

#[doc(hidden)]
pub fn spawn_turn_end_checks(orch: &Orchestrator, job_id: &str, turn_id: Option<&str>) {
    arm_review_wave(orch, job_id, WaveTrigger::TurnEnd(turn_id));
}

#[doc(hidden)]
pub fn spawn_review_wave_unless_in_flight(orch: &Orchestrator, job_id: &str) -> bool {
    if orch.turn_end_checks_in_flight(job_id) {
        log::debug!(
            "review wave for job {}: one is already in flight; its release arms any successor",
            &job_id[..job_id.len().min(8)]
        );
        return false;
    }
    arm_review_wave(orch, job_id, WaveTrigger::Recovery);
    true
}

pub(crate) fn arm_reserved_compile_recovery(orch: &Orchestrator, job_id: &str, attempt_id: &str) {
    if !orch.turn_end_checks_in_flight(job_id) {
        arm_review_wave(orch, job_id, WaveTrigger::CompileRecovery(attempt_id));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum WaveTrigger<'a> {
    TurnEnd(Option<&'a str>),
    Recovery,
    CompileRecovery(&'a str),
}

pub(crate) fn arm_turn_end_successor_now(orch: &Orchestrator, job_id: &str) {
    log::info!(
        "turn-end checks for job {}: arming the successor a released wave owed",
        &job_id[..job_id.len().min(8)]
    );
    spawn_review_wave_unless_in_flight(orch, job_id);
}

pub(crate) async fn arm_turn_end_successor(
    orch: &Orchestrator,
    job_id: &str,
    successor: crate::orchestrator::TurnEndSuccessor,
) {
    use crate::orchestrator::TurnEndSuccessor;
    match successor {
        TurnEndSuccessor::None => {}
        TurnEndSuccessor::Arm => arm_turn_end_successor_now(orch, job_id),
        TurnEndSuccessor::IfHeadMoved { sealed } => {
            match crate::execution::cache::resolve_job_logical_head(orch, job_id).await {
                Ok(head) if head == sealed => log::debug!(
                    "turn-end checks for job {}: the owed turn end left the head at {}, which the \
                     released wave checked; no successor",
                    &job_id[..job_id.len().min(8)],
                    &sealed[..sealed.len().min(12)]
                ),
                Ok(_) => arm_turn_end_successor_now(orch, job_id),
                Err(error) => {
                    log::warn!(
                        "turn-end checks for job {}: head unresolved after an owed turn end \
                         ({error:?}); arming the successor rather than risk dropping its review",
                        &job_id[..job_id.len().min(8)]
                    );
                    arm_turn_end_successor_now(orch, job_id);
                }
            }
        }
    }
}

pub(crate) const OWED_SUCCESSOR_REASON: &str =
    "a wave for an earlier head is running; one successor is owed";

fn arm_review_wave(orch: &Orchestrator, job_id: &str, trigger: WaveTrigger<'_>) {
    let Some(slot) = claim_review_wave(orch, job_id, trigger) else {
        return;
    };
    let attempt_id = slot.attempt_id().to_string();
    launch_review_wave(orch, job_id, attempt_id, slot);
}

#[doc(hidden)]
pub fn claim_review_wave(
    orch: &Orchestrator,
    job_id: &str,
    trigger: WaveTrigger<'_>,
) -> Option<crate::orchestrator::TurnEndSlot> {
    let short = &job_id[..job_id.len().min(8)];
    use crate::execution::checks_turn_end::{
        request_recovery_attempt, request_turn_end_attempt, take_prepared_turn_end_attempt,
        PreparedTurnEndAttempt,
    };
    let request = match trigger {
        WaveTrigger::TurnEnd(Some(turn_id)) => {
            match take_prepared_turn_end_attempt(orch, job_id, turn_id) {
                Ok(PreparedTurnEndAttempt::Taken) => Ok(turn_id.to_owned()),
                Ok(PreparedTurnEndAttempt::AlreadyTaken) => return None,
                Ok(PreparedTurnEndAttempt::Missing) => request_turn_end_attempt(orch, job_id),
                Err(error) => Err(error),
            }
        }
        WaveTrigger::TurnEnd(None) => request_turn_end_attempt(orch, job_id),
        WaveTrigger::CompileRecovery(id) => Ok(id.to_owned()),
        WaveTrigger::Recovery => match request_recovery_attempt(orch, job_id) {
            Ok(Some(id)) => Ok(id),
            Ok(None) => return None,
            Err(error) => Err(error),
        },
    };
    let attempt_id = match request {
        Ok(id) => id,
        Err(error) => {
            log::warn!("turn-end checks for job {short}: could not persist arm intent ({error})");
            return None;
        }
    };
    let terminal = |state: &str, reason: &str| {
        if matches!(trigger, WaveTrigger::CompileRecovery(_)) {
            return;
        }
        if let Err(error) = crate::execution::checks_turn_end::transition_turn_end_attempt(
            orch,
            job_id,
            &attempt_id,
            state,
            Some(reason),
        ) {
            log::error!(
                "turn-end checks for job {short}: failed to persist terminal {state}: {error}"
            );
        }
    };
    match job_ships_a_pr(orch, job_id) {
        Ok(true) => {}
        Ok(false) => {
            terminal("skipped", "no downstream PR node in the execution topology");
            log::debug!(
                "turn-end checks for job {short}: skipped, no downstream PR node in the execution topology"
            );
            return None;
        }
        Err(error) => log::warn!(
            "turn-end checks for job {short}: PR topology unresolved ({error}); running the cadence anyway"
        ),
    }
    if let Some(withdrawal) = withdrawn_turn_end_wave(orch, job_id) {
        terminal("withdrawn", &withdrawal);
        log::debug!("turn-end checks for job {short}: skipped, {withdrawal}");
        return None;
    }
    let mut claim = orch.try_begin_turn_end_checks(job_id, &attempt_id);
    for _ in 0..2 {
        if claim.is_ok() {
            break;
        }
        match trigger {
            WaveTrigger::TurnEnd(_) if orch.owe_turn_end_successor(job_id) => {
                terminal("superseded", OWED_SUCCESSOR_REASON);
                log::debug!(
                    "turn-end checks for job {short}: a run is already in flight; it owes one successor"
                );
                return None;
            }
            WaveTrigger::TurnEnd(_) => {
                claim = orch.try_begin_turn_end_checks(job_id, &attempt_id);
            }
            WaveTrigger::Recovery | WaveTrigger::CompileRecovery(_) => break,
        }
    }
    let slot = match claim {
        Ok(slot) => slot,
        Err(_) => {
            terminal(
                "superseded",
                "another turn-end check attempt already owns the slot",
            );
            log::debug!("turn-end checks for job {short}: skipped, a run is already in flight");
            return None;
        }
    };
    if let Err(error) = crate::execution::checks_turn_end::transition_turn_end_attempt(
        orch,
        job_id,
        &attempt_id,
        "claimed",
        None,
    ) {
        log::error!("turn-end checks for job {short}: failed to persist claim: {error}");
        drop(slot);
        return None;
    }
    Some(slot)
}

fn launch_review_wave(
    orch: &Orchestrator,
    job_id: &str,
    attempt_id: String,
    slot: crate::orchestrator::TurnEndSlot,
) {
    let orch_clone = orch.clone();
    let job_id_owned = job_id.to_string();
    let orch_for_failure = orch.clone();
    let job_id_for_failure = job_id.to_string();
    let attempt_for_failure = attempt_id.clone();
    // WHY: Shared execution and check-ref cleanup must outlive a cancelled wave.
    orch.spawn_detached_or(
        crate::execution::checks_turn_end::run_turn_end_checks(orch_clone, job_id_owned, slot),
        move || {
            if let Err(error) = crate::execution::checks_turn_end::transition_turn_end_attempt(
                &orch_for_failure,
                &job_id_for_failure,
                &attempt_for_failure,
                "failed",
                Some("detached runtime construction failed"),
            ) {
                log::error!(
                    "turn-end checks for job {}: detached-runtime failure was not persisted: {}",
                    &job_id_for_failure[..job_id_for_failure.len().min(8)],
                    error
                );
            }
        },
    );
}

fn withdrawn_turn_end_wave(orch: &Orchestrator, job_id: &str) -> Option<String> {
    use crate::execution::checks_turn_end::{turn_end_launchability, WaveLaunchability};
    let orch = orch.clone();
    let job_id = job_id.to_string();
    let launchability = run_db_blocking(move || async move {
        Ok::<_, String>(turn_end_launchability(&orch, &job_id).await)
    });
    match launchability {
        Ok(WaveLaunchability::Withdrawn(withdrawal)) => Some(withdrawal.describe()),
        _ => None,
    }
}

// WHY: Settlement before the wave claims its slot would report its pending lanes as absent.
pub(crate) fn spawn_checks_settled_edge(orch: &Orchestrator, job_id: &str) {
    if !orch.turn_end_checks_in_flight(job_id) {
        orch.pr().merge_inputs_changed(orch, job_id);
    }
    let edge_orch = orch.clone();
    let job_id = job_id.to_string();
    orch.spawn_detached(async move {
        let _ = crate::orchestrator::wakes::route_checks_settled_edge(&edge_orch, &job_id).await;
    });
}

pub async fn evaluate_review_readiness(orch: &Orchestrator, issue_id: &str) {
    let db = match cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id).await {
        Ok(db) => db,
        Err(e) => {
            log::warn!("review readiness: issue db resolve failed: {e}");
            return;
        }
    };
    let producing_job_id = match resolve_producing_job_for_issue(&db, issue_id).await {
        Ok(Some(job_id)) => job_id,
        Ok(None) => return,
        Err(e) => {
            log::warn!("review readiness: producing-job lookup failed: {e}");
            return;
        }
    };
    let settled = match crate::execution::advancement::issue_settled(&db, issue_id).await {
        Ok(settled) => settled,
        Err(e) => {
            log::warn!("review readiness: issue_settled failed: {e}");
            return;
        }
    };
    match cairn_core_base::batch_merge_members::active_for_job(&db, &producing_job_id).await {
        Ok(None) => {}
        Ok(Some(member)) => {
            log::debug!(
                "review readiness: the pull request of job {producing_job_id} is {}; its parent is \
                 told when that ends",
                member.status.as_str()
            );
            return;
        }
        Err(e) => log::warn!("review readiness: batch membership unread: {e}"),
    }
    let ctx = match crate::orchestrator::attention::read_issue_for_attention(&db, issue_id).await {
        Ok(ctx) => ctx,
        Err(e) => {
            log::warn!("review readiness: issue context failed: {e}");
            return;
        }
    };
    if !settled {
        match submission_under_review(&db, &producing_job_id, &ctx.issue_uri()).await {
            Ok(Some(submission)) => {
                crate::orchestrator::wakes::route_handoff_checks_edge(
                    orch,
                    &db,
                    &producing_job_id,
                    &ctx.issue_uri(),
                    Some(&submission),
                )
                .await;
            }
            Ok(None) => {}
            Err(e) => log::warn!("review readiness: submission under review unread: {e}"),
        }
        return;
    }
    let subject = reviewable_ref_and_fingerprint(
        &db,
        &ctx.project_key,
        ctx.number,
        issue_id,
        &producing_job_id,
    )
    .await;
    deliver_review(orch, &db, &producing_job_id, issue_id, &ctx, subject).await;
    crate::orchestrator::wakes::route_handoff_checks_edge(
        orch,
        &db,
        &producing_job_id,
        &ctx.issue_uri(),
        None,
    )
    .await;
}

#[doc(hidden)]
pub const REVIEW_TOLD_SQL: &str = "SELECT 1 FROM delivery_receipts
  WHERE fact_key = ?1 AND +state = 'delivered' LIMIT 1";

fn review_fact_key(key: &str, fingerprint: &str) -> String {
    format!("{key}#{fingerprint}")
}

// WHY: A red lane or wave can resume the builder before the last answer lands, so a reviewer already
// holding this submission is owed its checks while that turn runs.
async fn submission_under_review(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    issue_uri: &str,
) -> Result<Option<String>, String> {
    let Some(current) = cairn_db::storage::pr_submissions::current_for_job(db, job_id)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    let submission_id = current.head.submission_id.clone();
    let announced = announced_submission(db, current).await?;
    let fact_key = review_fact_key(&format!("review:{issue_uri}"), &announced.fingerprint());
    let told = db
        .query_opt_i64(REVIEW_TOLD_SQL, (fact_key,))
        .await
        .map_err(|e| e.to_string())?;
    Ok(told.map(|_| submission_id))
}

#[doc(hidden)]
pub async fn evaluate_resume_gate(orch: &Orchestrator, issue_id: &str, job_id: &str) {
    let db = match cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id).await {
        Ok(db) => db,
        Err(error) => {
            log::warn!("resume gate review: issue db resolve failed: {error}");
            return;
        }
    };
    let ctx = match crate::orchestrator::attention::read_issue_for_attention(&db, issue_id).await {
        Ok(ctx) => ctx,
        Err(error) => {
            log::warn!("resume gate review: issue context failed: {error}");
            return;
        }
    };
    let subject = parked_gate_ref(&db, &ctx.project_key, ctx.number, job_id).await;
    if matches!(subject, Ok(None)) {
        return;
    }
    deliver_review(orch, &db, job_id, issue_id, &ctx, subject).await;
}

async fn deliver_review(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    producing_job_id: &str,
    issue_id: &str,
    ctx: &crate::orchestrator::attention::IssueAttentionContext,
    subject: Result<Option<ReviewableRef>, String>,
) {
    let result = match subject {
        Ok(Some(subject)) => {
            create_review_push_rows(db, producing_job_id, issue_id, ctx, subject).await
        }
        Ok(None) => Ok(Vec::new()),
        Err(error) => Err(error),
    };
    match result {
        Ok(recipients) => {
            orch.notifier.emit_change("attention_pushes");
            wake_review_recipients(orch, &recipients);
        }
        Err(e) => log::warn!(
            "review push creation for job {} failed: {}",
            &producing_job_id[..producing_job_id.len().min(8)],
            e
        ),
    }
}

const REVIEWABLE_ARTIFACT_PREDICATE: &str = "(a.artifact_type = 'create-pr'
         OR (a.confirmed = 0 AND j.parent_job_id IS NULL))
     AND NOT EXISTS (
       SELECT 1 FROM artifacts newer INDEXED BY idx_artifacts_output_job_version
       WHERE newer.job_id = a.job_id
         AND newer.output_name IS a.output_name
         AND newer.version > a.version
     )";

// WHY: Without statistics the planner favors artifact type and fetches workspace-wide history before testing the job.
const REVIEW_ARTIFACTS: &str = "artifacts a INDEXED BY idx_artifacts_job_review";

pub(crate) async fn resolve_producing_job_for_issue(
    db: &cairn_core_base::storage::LocalDb,
    issue_id: &str,
) -> Result<Option<String>, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(&resolve_producing_job_sql(), (issue_id.as_str(),))
                .await?;
            match rows.next().await? {
                Some(row) => Ok::<_, DbError>(Some(row.text(0)?)),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub fn resolve_producing_job_sql() -> String {
    format!(
        "SELECT j.id FROM jobs j
          WHERE j.issue_id = ?1
            AND (
              EXISTS (
                SELECT 1 FROM {REVIEW_ARTIFACTS}
                 WHERE a.job_id = j.id
                   AND {REVIEWABLE_ARTIFACT_PREDICATE}
              )
              OR EXISTS (
                SELECT 1 FROM merge_requests mr
                 WHERE mr.issue_id = ?1
                   AND mr.source_branch = j.branch
                   AND mr.status = 'open'
              )
            )
          ORDER BY
            CASE WHEN {parked} THEN 0
                 WHEN EXISTS (
                   SELECT 1 FROM {REVIEW_ARTIFACTS}
                    WHERE a.job_id = j.id
                      AND {REVIEWABLE_ARTIFACT_PREDICATE}
                 ) THEN 1
                 ELSE 2 END,
            j.created_at DESC
          LIMIT 1",
        parked = cairn_db::parked_on_resume_gate_sql!(),
    )
}

const STARTUP_REARM_PARALLELISM: usize = 4;

pub async fn rearm_review_checks_on_startup(orch: &Orchestrator) -> usize {
    let _ = crate::execution::checks_base_compile::recheck_compile_holds(orch, None, None).await;
    let candidates = match rearm_candidate_jobs(&orch.db.local).await {
        Ok(jobs) => jobs,
        Err(e) => {
            log::warn!("review-checks startup re-arm: candidate lookup failed: {e}");
            return 0;
        }
    };
    let mut issues: Vec<&str> = candidates
        .iter()
        .map(|(_, issue_id)| issue_id.as_str())
        .collect();
    issues.sort_unstable();
    issues.dedup();
    // WHY: Stream adaptors over the borrowed candidates make this future unspawnable.
    for chunk in issues.chunks(STARTUP_REARM_PARALLELISM) {
        futures_util::future::join_all(
            chunk
                .iter()
                .map(|issue_id| evaluate_review_readiness(orch, issue_id)),
        )
        .await;
    }

    let mut interrupted: Vec<&str> = Vec::new();
    for chunk in candidates.chunks(STARTUP_REARM_PARALLELISM) {
        let owed = futures_util::future::join_all(
            chunk
                .iter()
                .map(|(job_id, _)| wave_interrupted_by_restart(orch, job_id)),
        )
        .await;
        interrupted.extend(
            chunk
                .iter()
                .zip(owed)
                .filter(|(_, owed)| *owed)
                .map(|((job_id, _), _)| job_id.as_str()),
        );
    }
    let dormant = bounded_rearm_candidates(&orch.db)
        .await
        .unwrap_or_else(|error| {
            log::warn!("review-checks startup re-arm: dormant lane lookup failed: {error}");
            Vec::new()
        });
    let mut due: Vec<&BoundedRearmCandidate> = Vec::new();
    for chunk in dormant.chunks(STARTUP_REARM_PARALLELISM) {
        let answers = futures_util::future::join_all(
            chunk
                .iter()
                .map(|candidate| bounded_candidate_is_due(orch, candidate)),
        )
        .await;
        for (candidate, answer) in chunk.iter().zip(answers) {
            match answer {
                Ok(true) => due.push(candidate),
                Ok(false) => {}
                Err(error) => log::warn!(
                    "review-checks startup re-arm: dormant lane {} of job {} could not be \
                     evaluated: {error}",
                    candidate.check_name,
                    short_job(&candidate.job_id)
                ),
            }
        }
    }
    let interrupted_count = interrupted.len();
    let mut waves: Vec<&str> = interrupted;
    waves.extend(due.iter().map(|candidate| candidate.job_id.as_str()));
    waves.sort_unstable();
    waves.dedup();
    waves.retain(|job_id| !orch.turn_end_checks_in_flight(job_id));
    for candidate in due
        .iter()
        .filter(|candidate| waves.contains(&candidate.job_id.as_str()))
    {
        if let Err(error) =
            release_head_suppression_on_fact_change(orch, &candidate.job_id, &candidate.check_name)
                .await
        {
            log::warn!(
                "review-checks startup re-arm: could not release the head counter of {} for job \
                 {}: {error}",
                candidate.check_name,
                short_job(&candidate.job_id)
            );
        }
    }
    for job_id in &waves {
        spawn_review_wave_unless_in_flight(orch, job_id);
    }
    log::info!(
        "review-checks startup re-arm: re-derived the review wake for {} settled job(s); \
         re-spawned {} turn-end wave(s) for {interrupted_count} wave(s) the restart \
         interrupted and {} dormant lane(s) due on a changed fact",
        candidates.len(),
        waves.len(),
        due.len()
    );
    waves.len()
}

fn short_job(job_id: &str) -> &str {
    &job_id[..job_id.len().min(8)]
}

async fn wave_interrupted_by_restart(orch: &Orchestrator, job_id: &str) -> bool {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return false;
    };
    matches!(
        crate::execution::checks_turn_end::current_turn_end_attempt(&db, job_id).await,
        Ok(Some(attempt))
            if crate::execution::checks_turn_end::attempt_interrupted_by_restart(
                &attempt.state,
                attempt.reason.as_deref(),
            )
    )
}

pub async fn rearm_one_bounded_failed_review(orch: &Orchestrator) -> bool {
    let Some(candidate) = (match bounded_rearm_candidate(orch).await {
        Ok(candidate) => candidate,
        Err(error) => {
            log::warn!("review-checks bounded re-arm: candidate lookup failed: {error}");
            let Some(job_id) = error.job_id.as_deref() else {
                return false;
            };
            if let Err(record_error) =
                record_bounded_rearm_lookup_failure(orch, job_id, &error.message).await
            {
                log::warn!(
                    "review-checks bounded re-arm: failed to surface candidate lookup failure: {record_error}"
                );
            }
            return false;
        }
    }) else {
        return false;
    };

    log::info!(
        "review-checks bounded re-arm: re-spawning one dormant wave for job {}: the fact that \
         failed its {} lane ({}) has changed",
        short_job(&candidate.job_id),
        candidate.check_name,
        candidate.failure_kind
    );
    if let Err(error) =
        release_head_suppression_on_fact_change(orch, &candidate.job_id, &candidate.check_name)
            .await
    {
        log::warn!(
            "review-checks bounded re-arm: failed to release the head counter of {} for job {}: \
             {error}",
            candidate.check_name,
            short_job(&candidate.job_id)
        );
        return false;
    }
    spawn_review_wave_unless_in_flight(orch, &candidate.job_id)
}

#[doc(hidden)]
pub const DORMANT_INFRA_RETRY_COOLDOWN_SECONDS: i64 = 5 * 60;

pub(super) async fn release_head_suppression_on_fact_change(
    orch: &Orchestrator,
    job_id: &str,
    check_name: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    db.execute(
        "UPDATE check_result_cache
            SET infra_failure_streak = 0, infra_escalated_at = NULL
          WHERE job_id = ?1 AND check_name = ?2
            AND failure_kind IN ('capacity', 'infrastructure')
            AND infra_failure_streak > 0
            AND environment_fingerprint NOT LIKE ?3
            AND environment_fingerprint NOT LIKE ?4",
        (
            job_id,
            check_name,
            format!("{}%", crate::execution::cache::INFRA_FLEET_SCOPE_PREFIX),
            format!("{}%", crate::execution::cache::infra_env_scope("")),
        ),
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct BoundedRearmCandidate {
    #[doc(hidden)]
    pub job_id: String,
    pub(super) tree_hash: String,
    pub(super) input_hash: String,
    #[doc(hidden)]
    pub ran_at: i64,
    pub(super) check_name: String,
    pub(super) failure_kind: String,
    pub(super) environment_fingerprint: String,
}

pub(super) async fn bounded_rearm_candidate(
    orch: &Orchestrator,
) -> Result<Option<BoundedRearmCandidate>, BoundedRearmLookupError> {
    let candidates = bounded_rearm_candidates(&orch.db)
        .await
        .map_err(|message| BoundedRearmLookupError {
            job_id: None,
            message,
        })?;
    for candidate in candidates {
        if orch.turn_end_checks_in_flight(&candidate.job_id) {
            continue;
        }
        let matches = bounded_candidate_is_due(orch, &candidate)
            .await
            .map_err(|message| BoundedRearmLookupError {
                job_id: Some(candidate.job_id.clone()),
                message,
            })?;
        if matches {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

#[doc(hidden)]
pub async fn bounded_rearm_candidates(
    dbs: &cairn_core_base::db::DbState,
) -> Result<Vec<BoundedRearmCandidate>, String> {
    let mut candidates = Vec::new();
    for db in dbs.all_dbs().await {
        candidates.extend(bounded_rearm_candidates_in_db(&db).await?);
    }
    candidates.sort_by(|left, right| {
        left.ran_at
            .cmp(&right.ran_at)
            .then_with(|| left.job_id.cmp(&right.job_id))
    });
    Ok(candidates)
}

// WHY: The planner lacks statistics; CROSS JOIN keeps the search rooted in unresolved issues.
#[doc(hidden)]
pub const BOUNDED_REARM_CANDIDATES_SQL: &str = concat!(
    "WITH live_job AS (
                        SELECT j.id AS job_id, j.issue_id AS issue_id, j.branch AS branch
                          FROM issues i
                         CROSS JOIN jobs j ON j.issue_id = i.id
                         WHERE i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")
                      ),
                      latest AS (
                        SELECT lj.job_id AS job_id, lj.issue_id AS issue_id,
                               lj.branch AS branch, c.tree_hash AS tree_hash,
                               c.input_hash AS input_hash, c.check_name AS check_name,
                               c.ran_at AS ran_at, c.failure_kind AS failure_kind,
                               COALESCE(c.environment_fingerprint, '') AS environment_fingerprint,
                               ROW_NUMBER() OVER (
                                 PARTITION BY c.job_id, c.check_name
                                 ORDER BY c.ran_at DESC, c.rowid DESC
                               ) AS recency
                          FROM live_job lj
                         CROSS JOIN check_result_cache c ON c.job_id = lj.job_id
                      )
                      SELECT job_id, tree_hash, input_hash, ran_at, check_name, failure_kind,
                             environment_fingerprint
                        FROM latest
                       WHERE recency = 1
                         AND failure_kind IN ('capacity', 'infrastructure', 'not_placeable',
                                              'config_unreadable', 'unknown_executor_name')
                         AND ran_at <= (unixepoch() - ?1) * 1000
                         AND (
                           SELECT t.state FROM turns t
                            WHERE t.job_id = latest.job_id
                            ORDER BY t.sequence DESC
                            LIMIT 1
                         ) = 'complete'
                         AND (
                           EXISTS (
                             SELECT 1 FROM artifacts a
                              WHERE a.job_id = latest.job_id
                                AND a.artifact_type = 'create-pr'
                           )
                           OR EXISTS (
                             SELECT 1 FROM merge_requests mr
                              WHERE mr.issue_id = latest.issue_id
                                AND mr.source_branch = latest.branch
                                AND mr.status = 'open'
                           )
                         )
                       ORDER BY ran_at, job_id"
);

async fn bounded_rearm_candidates_in_db(
    db: &cairn_core_base::storage::LocalDb,
) -> Result<Vec<BoundedRearmCandidate>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    BOUNDED_REARM_CANDIDATES_SQL,
                    (DORMANT_INFRA_RETRY_COOLDOWN_SECONDS,),
                )
                .await?;
            let mut candidates = Vec::new();
            while let Some(row) = rows.next().await? {
                candidates.push(BoundedRearmCandidate {
                    job_id: row.text(0)?,
                    tree_hash: row.text(1)?,
                    input_hash: row.text(2)?,
                    ran_at: row.i64(3)?,
                    check_name: row.text(4)?,
                    failure_kind: row.text(5)?,
                    environment_fingerprint: row.text(6)?,
                });
            }
            Ok::<_, DbError>(candidates)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) async fn bounded_candidate_is_due(
    orch: &Orchestrator,
    candidate: &BoundedRearmCandidate,
) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &candidate.job_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(coords) =
        crate::execution::checks_turn_end::resolve_job_coords(&db, &candidate.job_id).await?
    else {
        return Ok(false);
    };
    let repo_root = std::path::PathBuf::from(&coords.repository_path);
    let config = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        &coords.project_id,
    )
    .await?;
    let store_dir = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo_root);
    let logical_repository = if cairn_core_base::jj::is_jj_dir(&store_dir) {
        store_dir
    } else {
        repo_root.clone()
    };
    let sealed_commit =
        match cairn_vcs::resolve_coordinate(&logical_repository, &coords.branch).await {
            Ok(commit) => commit,
            Err(error) => {
                log::warn!(
                    "review-checks bounded re-arm: branch for job {} is unresolved ({error})",
                    &candidate.job_id[..candidate.job_id.len().min(8)]
                );
                return Ok(false);
            }
        };
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let current_tree = {
        let logical_repository = logical_repository.clone();
        let sealed_commit = sealed_commit.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::logical_tree_hash(&jj, &logical_repository, &sealed_commit)
        })
        .await
        .map_err(|error| format!("capacity re-arm tree-hash task failed: {error}"))?
        .map_err(|error| error.to_string())?
    };
    if current_tree != candidate.tree_hash {
        return Ok(false);
    }
    let loaded = crate::execution::checks::load_checks_contract_at_commit(
        &db,
        &orch.config_dir,
        &coords.project_id,
        &repo_root,
        &sealed_commit,
    )
    .await;
    let check = loaded
        .as_ref()
        .and_then(|loaded| loaded.contract.checks.get(&candidate.check_name));
    if candidate.failure_kind == cairn_checks::failure::CheckFailureKind::ConfigUnreadable.as_str()
    {
        return Ok(check.is_some()
            && (loaded
                .as_ref()
                .is_some_and(|loaded| loaded.workspace_policy.is_some())
                || config
                    .live_config(&orch.config_dir)
                    .and_then(|live| live.execution_policy())
                    .is_ok()));
    }
    if candidate.failure_kind
        == cairn_checks::failure::CheckFailureKind::UnknownExecutorName.as_str()
    {
        return Ok(check.is_some_and(|check| {
            cairn_checks::check_placement::unknown_executor_name_warning(
                &orch.fleet,
                check.executor.as_ref(),
            )
            .is_none()
        }));
    }
    if candidate.failure_kind == cairn_checks::failure::CheckFailureKind::NotPlaceable.as_str() {
        return Ok(check.is_some_and(|check| {
            orch.fleet
                .unplaceable_reason(
                    check.executor.as_ref(),
                    &crate::execution::check_identity::verdict_platforms(check),
                    &cairn_checks::run::wire::declared_cross_verdict_targets(check),
                )
                .is_none()
        }));
    }
    let Some(check) = check else {
        return Ok(false);
    };
    let question = crate::execution::checks_turn_end::review_check_placement_question(Some(check));
    let workspace_policy = loaded
        .as_ref()
        .and_then(|loaded| loaded.workspace_policy.as_ref());
    let capacity =
        candidate.failure_kind == cairn_checks::failure::CheckFailureKind::Capacity.as_str();
    let occupancy = capacity
        .then(|| {
            cairn_checks::run::placement::review_placement_occupancy(
                orch,
                &coords.project_id,
                &coords.repository_path,
                workspace_policy,
                &question,
            )
        })
        .transpose()?;
    let scopes = crate::execution::checks_turn_end::review_infra_scopes(
        orch,
        &coords.project_id,
        &candidate.job_id,
        &sealed_commit,
        &coords.repository_path,
        workspace_policy,
        &[question],
    )
    .await
    .pop()
    .expect("one scope set per placement question");
    if scopes.fleet.as_deref() == Some(candidate.environment_fingerprint.as_str()) {
        return Ok(false);
    }
    let current_facts = scopes.placement_facts();
    let (failure, held) = {
        let project_id = coords.project_id.clone();
        let check_name = candidate.check_name.clone();
        let input_hash = candidate.input_hash.clone();
        let failure_kind = candidate.failure_kind.clone();
        let current_facts = current_facts.clone();
        db.read(move |conn| {
            let project_id = project_id.clone();
            let check_name = check_name.clone();
            let input_hash = input_hash.clone();
            let failure_kind = failure_kind.clone();
            let current_facts = current_facts.clone();
            Box::pin(async move {
                let failure = crate::execution::lane_breaker::newest_review_failure_conn(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    &failure_kind,
                )
                .await?;
                let held = crate::execution::lane_breaker::lane_trip_conn(
                    conn,
                    &project_id,
                    &check_name,
                    &input_hash,
                    Some(&current_facts),
                )
                .await?
                .is_some();
                Ok::<_, cairn_core_base::storage::DbError>((failure, held))
            })
        })
        .await
        .map_err(|error| error.to_string())?
    };
    if held {
        return Ok(false);
    }
    let Some(failure) = failure else {
        return Ok(occupancy.as_ref().is_some_and(capacity_relief_is_due));
    };
    if failure.answered_since {
        return Ok(true);
    }
    if let Some(occupancy) = occupancy.as_ref() {
        if failure.substrate_shape
            != Some(cairn_checks::failure::SubstrateFailureShape::CommandPreempted)
        {
            return Ok(capacity_relief_is_due(occupancy));
        }
    }
    Ok(failure
        .placement_facts
        .is_some_and(|facts| facts != current_facts))
}

#[doc(hidden)]
pub fn capacity_relief_is_due(occupancy: &cairn_fleet::occupancy::MachineOccupancy) -> bool {
    match occupancy {
        cairn_fleet::occupancy::MachineOccupancy::Idle => true,
        cairn_fleet::occupancy::MachineOccupancy::Predicted(forecast) => forecast.relief_ms == 0,
        cairn_fleet::occupancy::MachineOccupancy::Unforecastable => false,
    }
}

async fn rearm_candidate_jobs(
    db: &cairn_core_base::storage::LocalDb,
) -> Result<Vec<(String, String)>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query(&rearm_candidate_jobs_sql(), ()).await?;
            let mut ids = Vec::new();
            while let Some(row) = rows.next().await? {
                ids.push((row.text(0)?, row.text(1)?));
            }
            Ok::<_, DbError>(ids)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

// WHY: CROSS JOIN keeps the statistics-free planner from driving this lookup over all jobs.
#[doc(hidden)]
pub fn rearm_candidate_jobs_sql() -> String {
    format!(
        "SELECT j.id, j.issue_id FROM issues i
          CROSS JOIN jobs j INDEXED BY idx_jobs_issue_id ON j.issue_id = i.id
          WHERE i.status NOT IN ({resolved})
            AND (
              EXISTS (
                SELECT 1 FROM turn_end_check_attempts a
                 WHERE a.id = j.turn_end_check_attempt_id AND a.id = j.current_turn_id
                   AND {restart_interrupted}
              )
              OR (
                j.status IN ('idle', 'complete', 'failed', 'blocked', 'cancelled')
                AND (
                  EXISTS (
                    SELECT 1 FROM {REVIEW_ARTIFACTS}
                     WHERE a.job_id = j.id
                       AND {REVIEWABLE_ARTIFACT_PREDICATE}
                  )
                  OR EXISTS (
                    SELECT 1 FROM merge_requests mr
                     WHERE mr.issue_id = j.issue_id
                       AND mr.source_branch = j.branch
                       AND mr.status = 'open'
                  )
                )
              )
              OR (
                {parked}
                AND EXISTS (
                  SELECT 1 FROM {REVIEW_ARTIFACTS}
                   WHERE a.job_id = j.id
                     AND {REVIEWABLE_ARTIFACT_PREDICATE}
                )
              )
            )",
        resolved = cairn_db::resolved_issue_statuses_sql!(),
        parked = cairn_db::parked_on_resume_gate_sql!(),
        restart_interrupted =
            crate::execution::checks_turn_end::attempt_interrupted_by_restart_sql("a"),
    )
}

pub async fn create_review_push_for_pr_open(
    orch: &Orchestrator,
    issue_id: &str,
    source_branch: &str,
) {
    log::debug!(
        "PR-open review: evaluating readiness for issue {} (branch {})",
        &issue_id[..issue_id.len().min(8)],
        source_branch,
    );
    evaluate_review_readiness(orch, issue_id).await;
}

async fn create_review_push_rows(
    db: &cairn_core_base::storage::LocalDb,
    producing_job_id: &str,
    issue_id: &str,
    ctx: &crate::orchestrator::attention::IssueAttentionContext,
    subject: ReviewableRef,
) -> Result<Vec<String>, String> {
    let issue_uri = ctx.issue_uri();
    let ReviewableRef {
        content_ref,
        fingerprint,
        written_by_job_id,
        output_name,
        awaits_confirmation,
    } = subject;
    if awaits_confirmation && operator_only_review_gate(db, issue_id).await? {
        return Ok(Vec::new());
    }
    let key = format!("review:{issue_uri}");
    log::debug!(
        "review push: job={} content_ref={} fp={}",
        &producing_job_id[..producing_job_id.len().min(8)],
        content_ref,
        fingerprint,
    );
    let mut excluded = vec![producing_job_id.to_string()];
    if let Some(writer) = written_by_job_id.filter(|writer| writer != producing_job_id) {
        if changes_since_last_review_are_all_own(
            db,
            producing_job_id,
            output_name.as_deref(),
            &writer,
            &key,
        )
        .await?
        {
            excluded.push(writer);
        }
    }
    let ride_along_jobs = messaged_in_the_changing_turn(db, producing_job_id, &key).await?;
    use cairn_attention::push::Wake;
    let mut audience = cairn_attention::wakes::FactAudience::new("review", Wake::Wake, Wake::Wake);
    audience.source = Some(cairn_attention::wakes::SourceRef::issue(&issue_uri));
    audience.exclude.jobs = excluded;
    audience.ride_along_jobs = ride_along_jobs;
    let push = cairn_attention::delivery::AudiencePush {
        fact_key: review_fact_key(&key, &fingerprint),
        content: cairn_attention::delivery::PushContent::Fixed(content_ref),
        boundary: cairn_attention::push::Boundary::Event,
        key,
        fingerprint: Some(fingerprint),
        guard: cairn_attention::delivery::PushGuard::UnresolvedIssue(issue_id.to_string()),
    };
    Ok(cairn_attention::delivery::push_to_audience(
        std::sync::Arc::new(crate::attention_host::CoreRecipients),
        db,
        &audience,
        &push,
    )
    .await?
    .into_iter()
    .filter(|delivery| delivery.fresh && delivery.wake.wakes_idle())
    .map(|delivery| delivery.job_id)
    .collect())
}

async fn operator_only_review_gate(
    db: &cairn_core_base::storage::LocalDb,
    issue_id: &str,
) -> Result<bool, String> {
    let issue_id = issue_id.to_string();
    db.read(move |conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let (owner, _) =
                crate::execution::checkpoints::gate_owner_conn(conn, &issue_id).await?;
            Ok(matches!(owner, cairn_attention::wakes::GateOwner::Operator))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

const SAME_PRINCIPAL: &str = "SELECT ?1 UNION SELECT j2.id FROM jobs j1
     JOIN jobs j2 ON j2.thread_id = j1.thread_id
     WHERE j1.id = ?1 AND j1.thread_id IS NOT NULL";

async fn messaged_in_the_changing_turn(
    db: &cairn_core_base::storage::LocalDb,
    producing_job_id: &str,
    key: &str,
) -> Result<Vec<String>, String> {
    let (job_id, key) = (producing_job_id.to_string(), key.to_string());
    db.read(move |conn| {
        let (job_id, key) = (job_id.clone(), key.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT DISTINCT mr.recipient_job_id
                       FROM runs r
                       JOIN messages m ON m.sender_run_id = r.id
                       JOIN message_recipients mr ON mr.message_id = m.id
                      WHERE r.job_id = ?1
                        AND m.channel_type = 'direct'
                        AND mr.recipient_job_id IS NOT NULL
                        AND mr.recipient_job_id != ?1
                        AND COALESCE(mr.wake, 'wake') != 'passive'
                        AND m.created_at >= (SELECT MAX(t.started_at) FROM turns t
                                              WHERE t.job_id = ?1)",
                    (job_id.as_str(),),
                )
                .await?;
            let mut messaged = Vec::new();
            while let Some(row) = rows.next().await? {
                messaged.push(row.text(0)?);
            }
            drop(rows);
            let mut riding_along = Vec::new();
            for recipient in messaged {
                let mut rows = conn
                    .query(
                        &format!(
                            "SELECT delivered_event_id IS NOT NULL FROM attention_pushes
                              WHERE key = ?2 AND recipient IN ({SAME_PRINCIPAL})
                              ORDER BY created_at DESC, rowid DESC
                              LIMIT 1"
                        ),
                        (recipient.as_str(), key.as_str()),
                    )
                    .await?;
                let last_review_delivered = match rows.next().await? {
                    Some(row) => row.i64(0)? != 0,
                    None => false,
                };
                if last_review_delivered {
                    riding_along.push(recipient);
                }
            }
            Ok::<_, DbError>(riding_along)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn changes_since_last_review_are_all_own(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    output_name: Option<&str>,
    writer: &str,
    key: &str,
) -> Result<bool, String> {
    let (job_id, output_name, writer, key) = (
        job_id.to_string(),
        output_name.map(str::to_string),
        writer.to_string(),
        key.to_string(),
    );
    db.read(move |conn| {
        let (job_id, output_name, writer, key) = (
            job_id.clone(),
            output_name.clone(),
            writer.clone(),
            key.clone(),
        );
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT fingerprint FROM attention_pushes
                          WHERE key = ?2 AND recipient IN ({SAME_PRINCIPAL})
                          ORDER BY created_at DESC, rowid DESC
                          LIMIT 1"
                    ),
                    (writer.as_str(), key.as_str()),
                )
                .await?;
            let last_shown = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            drop(rows);
            let shown_version = last_shown
                .as_deref()
                .and_then(artifact_fingerprint_version)
                .unwrap_or(0);
            let mut rows = conn
                .query(
                    &format!(
                        "SELECT 1 FROM artifacts
                          WHERE job_id = ?2 AND output_name IS ?3 AND version > ?4
                            AND (written_by_job_id IS NULL
                                 OR written_by_job_id NOT IN ({SAME_PRINCIPAL}))
                          LIMIT 1"
                    ),
                    cairn_db::turso::params![
                        writer.as_str(),
                        job_id.as_str(),
                        output_name.as_deref(),
                        shown_version
                    ],
                )
                .await?;
            Ok::<_, DbError>(rows.next().await?.is_none())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

fn artifact_fingerprint_version(fingerprint: &str) -> Option<i64> {
    fingerprint
        .strip_prefix("artifact:")?
        .split(':')
        .next()?
        .parse()
        .ok()
}

fn wake_review_recipients(orch: &Orchestrator, recipients: &[String]) {
    for recipient in recipients {
        if let Err(e) = crate::messages::delivery::nudge_job_for_urgency(
            orch,
            recipient,
            crate::messages::queued::DeliveryUrgency::Steer,
        ) {
            log::warn!(
                "review push wake for {} failed: {}",
                &recipient[..recipient.len().min(8)],
                e
            );
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ReviewableRef {
    #[doc(hidden)]
    pub content_ref: String,
    #[doc(hidden)]
    pub fingerprint: String,
    pub(crate) written_by_job_id: Option<String>,
    pub(crate) output_name: Option<String>,
    pub(crate) awaits_confirmation: bool,
}

async fn reviewable_ref_and_fingerprint(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
    job_id: &str,
) -> Result<Option<ReviewableRef>, String> {
    if let Some(parked) = parked_gate_ref(db, project_key, number, job_id).await? {
        return Ok(Some(parked));
    }
    if cairn_db::storage::pr_submissions::job_is_gated(db, job_id)
        .await
        .map_err(|e| e.to_string())?
    {
        return submitted_review_ref(db, project_key, number, issue_id, job_id).await;
    }
    if let Some(source_branch) = job_branch(db, job_id).await? {
        if let Some((content_ref, fingerprint)) =
            open_pr_review_arm(db, project_key, number, issue_id, &source_branch, job_id).await?
        {
            return Ok(Some(ReviewableRef {
                content_ref,
                fingerprint,
                written_by_job_id: None,
                output_name: None,
                awaits_confirmation: false,
            }));
        }
    }
    review_artifact_ref(db, project_key, number, job_id).await
}

async fn submitted_review_ref(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
    job_id: &str,
) -> Result<Option<ReviewableRef>, String> {
    use cairn_db::storage::pr_submissions;
    let Some(current) = pr_submissions::current_for_job(db, job_id)
        .await
        .map_err(|e| e.to_string())?
    else {
        return Ok(None);
    };
    let announced = announced_submission(db, current).await?;
    let content_ref = match open_pr_review_arm(
        db,
        project_key,
        number,
        issue_id,
        &announced.head.branch,
        job_id,
    )
    .await?
    {
        Some((content_ref, _)) => content_ref,
        None => return Ok(None),
    };
    Ok(Some(ReviewableRef {
        content_ref,
        fingerprint: announced.fingerprint(),
        written_by_job_id: None,
        output_name: None,
        awaits_confirmation: false,
    }))
}

pub(crate) async fn announced_submission(
    db: &cairn_core_base::storage::LocalDb,
    current: cairn_db::storage::pr_submissions::Submission,
) -> Result<cairn_db::storage::pr_submissions::Submission, String> {
    let mut announced = current;
    for _ in 0..64 {
        let Some(from) = announced.carried_from.clone() else {
            break;
        };
        let previous = db
            .read(move |conn| {
                let from = from.clone();
                Box::pin(
                    async move { cairn_db::storage::pr_submissions::get_conn(conn, &from).await },
                )
            })
            .await
            .map_err(|e| e.to_string())?;
        match previous {
            Some(previous) => announced = previous,
            None => break,
        }
    }
    Ok(announced)
}

async fn job_branch(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<Option<String>, String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT branch FROM jobs WHERE id = ?1", (job_id.as_str(),))
                .await?;
            match rows.next().await? {
                Some(row) => Ok::<_, DbError>(row.opt_text(0)?),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn open_pr_review_arm(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    number: i32,
    issue_id: &str,
    source_branch: &str,
    builder_job_id: &str,
) -> Result<Option<(String, String)>, String> {
    let issue_id = issue_id.to_string();
    let source_branch = source_branch.to_string();
    let builder_job_id = builder_job_id.to_string();
    #[allow(clippy::type_complexity)]
    let resolved: Option<(
        String,
        Option<i64>,
        Option<i64>,
        Option<String>,
        Option<i64>,
        Option<String>,
        Option<String>,
        String,
    )> = db
        .read(|conn| {
            let issue_id = issue_id.clone();
            let source_branch = source_branch.clone();
            let builder_job_id = builder_job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT mr.id, mr.additions, mr.deletions, mr.head_sha,
                                e.seq, j.uri_segment, parent.uri_segment, mr.project_id
                         FROM merge_requests mr
                         LEFT JOIN jobs j ON j.id = ?3
                         LEFT JOIN executions e ON j.execution_id = e.id
                         LEFT JOIN jobs parent ON j.parent_job_id = parent.id
                         WHERE mr.issue_id = ?1 AND mr.source_branch = ?2
                           AND mr.status = 'open'
                         ORDER BY mr.updated_at DESC
                         LIMIT 1",
                        (
                            issue_id.as_str(),
                            source_branch.as_str(),
                            builder_job_id.as_str(),
                        ),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok::<_, DbError>(Some((
                        row.text(0)?,
                        row.opt_i64(1)?,
                        row.opt_i64(2)?,
                        row.opt_text(3)?,
                        row.opt_i64(4)?,
                        row.opt_text(5)?,
                        row.opt_text(6)?,
                        row.text(7)?,
                    ))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    let Some((mr_id, additions, deletions, head_sha, seq, uri_segment, parent_segment, project_id)) =
        resolved
    else {
        return Ok(None);
    };
    let reviewed_head = match head_sha {
        Some(head) => Some(replay_invariant_head(db, &project_id, &source_branch, &head).await?),
        None => None,
    };
    let content_ref = match (seq, uri_segment) {
        (Some(seq), Some(node)) => match parent_segment {
            Some(parent) => cairn_uri::build_task_artifact_uri_named(
                project_key,
                number,
                seq as i32,
                &parent,
                &node,
                None,
            ),
            None => cairn_uri::build_node_artifact_uri_named(
                project_key,
                number,
                seq as i32,
                &node,
                None,
            ),
        },
        _ => format!("cairn://p/{project_key}/{number}"),
    };
    let fingerprint = match reviewed_head {
        Some(sha) => format!("sha:{sha}"),
        None => {
            let fmt = |n: Option<i64>| n.map(|v| v.to_string()).unwrap_or_else(|| "-".into());
            format!("pr:{mr_id}:{}:{}", fmt(additions), fmt(deletions))
        }
    };
    Ok(Some((content_ref, fingerprint)))
}

#[doc(hidden)]
pub async fn review_artifact_ref(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    number: i32,
    job_id: &str,
) -> Result<Option<ReviewableRef>, String> {
    artifact_ref(db, project_key, number, job_id, review_artifact_ref_sql()).await
}

async fn parked_gate_ref(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    number: i32,
    job_id: &str,
) -> Result<Option<ReviewableRef>, String> {
    artifact_ref(db, project_key, number, job_id, parked_gate_ref_sql()).await
}

async fn artifact_ref(
    db: &cairn_core_base::storage::LocalDb,
    project_key: &str,
    number: i32,
    job_id: &str,
    sql: String,
) -> Result<Option<ReviewableRef>, String> {
    let job_id = job_id.to_string();
    #[allow(clippy::type_complexity)]
    let resolved: Option<(
        i64,
        String,
        Option<String>,
        Option<String>,
        i64,
        i64,
        Option<String>,
        bool,
    )> = db
        .read(|conn| {
            let (job_id, sql) = (job_id.clone(), sql.clone());
            Box::pin(async move {
                let mut rows = conn.query(&sql, (job_id.as_str(),)).await?;
                match rows.next().await? {
                    Some(row) => Ok::<_, DbError>(Some((
                        row.i64(0)?,
                        row.text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                        row.i64(4)?,
                        row.i64(5)?,
                        row.opt_text(6)?,
                        row.i64(7)? != 0,
                    ))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(resolved.map(
        |(
            seq,
            node,
            parent_segment,
            output_name,
            version,
            updated_at,
            written_by_job_id,
            awaits_confirmation,
        )| {
            let uri = match parent_segment {
                Some(parent) => cairn_uri::build_task_artifact_uri_named(
                    project_key,
                    number,
                    seq as i32,
                    &parent,
                    &node,
                    output_name.as_deref(),
                ),
                None => cairn_uri::build_node_artifact_uri_named(
                    project_key,
                    number,
                    seq as i32,
                    &node,
                    output_name.as_deref(),
                ),
            };
            ReviewableRef {
                content_ref: uri,
                fingerprint: format!("artifact:{version}:{updated_at}"),
                written_by_job_id,
                output_name,
                awaits_confirmation,
            }
        },
    ))
}

#[doc(hidden)]
pub async fn job_has_handed_off(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> Result<bool, String> {
    db.query_opt(handed_off_sql(), (job_id.to_string(),), |_| Ok(()))
        .await
        .map(|row| row.is_some())
        .map_err(|error| error.to_string())
}

pub(super) fn handed_off_sql() -> String {
    format!(
        "SELECT 1 FROM {REVIEW_ARTIFACTS}
           JOIN jobs j ON a.job_id = j.id
          WHERE a.job_id = ?1
            AND a.artifact_type = 'create-pr'
            AND {REVIEWABLE_ARTIFACT_PREDICATE}
          LIMIT 1"
    )
}

#[doc(hidden)]
pub fn review_artifact_ref_sql() -> String {
    format!(
        "{select}
          WHERE a.job_id = ?1
            AND {REVIEWABLE_ARTIFACT_PREDICATE}
          ORDER BY a.version DESC
          LIMIT 1",
        select = review_artifact_ref_select(),
    )
}

#[doc(hidden)]
pub fn parked_gate_ref_sql() -> String {
    format!(
        "{select}
          WHERE a.job_id = ?1
            AND {REVIEWABLE_ARTIFACT_PREDICATE}
            AND a.confirmed = 0 AND a.resumes_producer = 1
            AND {parked}
            AND EXISTS (
              SELECT 1 FROM agent_waits w
               WHERE w.job_id = a.job_id AND w.predecessor_turn_id = j.current_turn_id AND {pending_gate}
                 AND json_extract(w.condition_json, '$.output_name') = a.output_name
                 AND json_extract(w.condition_json, '$.version') = a.version
            )
          ORDER BY a.version DESC
          LIMIT 1",
        select = review_artifact_ref_select(),
        parked = cairn_db::parked_on_resume_gate_sql!(),
        pending_gate = cairn_db::pending_artifact_gate_sql!(),
    )
}

fn review_artifact_ref_select() -> String {
    format!(
        "SELECT e.seq, j.uri_segment, parent.uri_segment, a.output_name, a.version, a.updated_at,
                a.written_by_job_id, (a.artifact_type != 'create-pr' AND a.confirmed = 0)
           FROM {REVIEW_ARTIFACTS}
           JOIN jobs j ON a.job_id = j.id
           JOIN executions e ON j.execution_id = e.id
           LEFT JOIN jobs parent ON j.parent_job_id = parent.id"
    )
}
