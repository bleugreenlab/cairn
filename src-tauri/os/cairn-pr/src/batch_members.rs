use cairn_core::execution::batched_merge::{batched_merge_settings, landing_route, LandingRoute};
use cairn_core::execution::checks::{handoff, requests};
use cairn_core::execution::checks_status::current_base_conflict;
use cairn_core::execution::queue::batched::{
    enroll_when_dormant, rebatch_when_dormant, seat_kept_by, Enrolment,
};
use cairn_core::execution::review_verdicts::{head_move, HeadMove};
use cairn_core::internal::orchestrator::{lifecycle, parent_wake, Orchestrator};
use cairn_core::models::PendingMergeState;
use cairn_core_base::batch_merge_members::{
    self as members, BatchMember, Ending, MemberStatus, MAX_BOUNCES,
};
use cairn_core_base::merge_intents::{MergeIntent, MergeIntentState};
use cairn_core_base::merge_requests::conflict_notice::{owner_notice, NoticeDelivery};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::storage::pr_submissions;

use crate::armed_merge::{
    live_readiness, notify_armer, policy_refusal, readiness, ArmedMergeStatus, CancelOutcome,
    ForgeLag, MergeCancellation, Readiness,
};

pub(crate) struct Pull {
    pub(crate) status: String,
    pub(crate) head: String,
    pub(crate) project_id: String,
    pub(crate) branch: String,
    issue_id: Option<String>,
}

pub(crate) async fn pull(db: &LocalDb, mr_id: &str) -> Result<Option<Pull>, String> {
    db.query_opt(
        "SELECT status, COALESCE(head_sha, ''), project_id, source_branch, issue_id
         FROM merge_requests WHERE id = ?1",
        (mr_id.to_owned(),),
        |row| {
            Ok(Pull {
                status: row.text(0)?,
                head: row.text(1)?,
                project_id: row.text(2)?,
                branch: row.text(3)?,
                issue_id: row.opt_text(4)?,
            })
        },
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn is_batch(db: &LocalDb, pull: &Pull) -> Result<bool, String> {
    match pull.issue_id.as_deref() {
        Some(issue) => members::is_batch_issue(db, issue).await,
        None => Ok(false),
    }
}

pub(crate) async fn enrols(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<bool, String> {
    match landing_route(orch, db, &intent.job_id).await {
        Ok(route) => Ok(route == LandingRoute::Member),
        // WHY: readiness may have left this head's batch suites to a batch on an earlier, readable
        // route, so only a head that declares none can land without knowing the setting.
        Err(error) => {
            if handoff::declares_batch_suites(orch, &intent.job_id, &intent.request.head_sha)
                .await?
            {
                Err(error)
            } else {
                log::warn!(
                    "Armed merge {}: landing directly, because whether its project batches merges \
                     is unreadable: {error}",
                    intent.request.merge_request_id
                );
                Ok(false)
            }
        }
    }
}

pub(crate) const TURN_END: &str = "the builder's work to end before joining a batch";

pub(crate) async fn enroll(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<ArmedMergeStatus, String> {
    match enroll_when_dormant(orch, db, intent).await? {
        Enrolment::Enrolled => {
            joined(orch, db, &intent.job_id).await;
            let member = members::get(db, &intent.request.id)
                .await?
                .ok_or_else(|| "The new batch membership could not be read back".to_owned())?;
            status(orch, db, &member).await
        }
        Enrolment::Busy => Ok(ArmedMergeStatus::armed(
            &intent.request.head_sha,
            vec![TURN_END.into()],
        )),
        Enrolment::Refused => Err(
            "The pull request changed while it was joining a batch; it will be judged again".into(),
        ),
    }
}

async fn joined(orch: &Orchestrator, db: &LocalDb, job_id: &str) {
    if let Err(error) = requests::withdraw_unplaced_own_requests(orch, db, job_id).await {
        log::warn!("Batched PR of {job_id}: its unplaced checks were not withdrawn: {error}");
    }
    changed(orch, db, job_id).await;
}

async fn changed(orch: &Orchestrator, db: &LocalDb, job_id: &str) {
    crate::armed_merge::announce(orch, db, job_id).await;
    crate::batch_coordinator::kick(orch, job_id);
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        if let Err(error) = cairn_core::execution::queue::settle(&orch).await {
            log::warn!("Queue settle after a batch membership changed: {error}");
        }
    });
}

pub(crate) async fn status(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
) -> Result<ArmedMergeStatus, String> {
    let (state, waiting_on) = match member.status {
        MemberStatus::Batched => (PendingMergeState::Batched, vec!["a batch".to_owned()]),
        MemberStatus::Sealed => (
            PendingMergeState::Sealed,
            vec!["its batch to land".to_owned()],
        ),
        MemberStatus::Rebasing => {
            let waiting = match repair_step(orch, db, member, None).await {
                Ok(Step::Wait(waiting)) => waiting,
                Ok(Step::Rebatch(_)) => vec!["rejoining the batch".into()],
                Ok(Step::Conflict { .. }) => vec!["another conflict repair".into()],
                Ok(Step::Escalate(reason)) => vec![format!("leaving the batch: {reason}")],
                Err(error) => vec![format!("readiness evidence: {error}")],
            };
            (PendingMergeState::Rebasing, waiting)
        }
        MemberStatus::Merged | MemberStatus::Ejected | MemberStatus::Cancelled => {
            return Err("This batch membership has ended".into())
        }
    };
    let batch_issue = members::pending_merge(db, &member.request.merge_request_id)
        .await?
        .and_then(|pending| pending.batch_issue);
    let seat_kept_by = match (&member.execution_id, member.status.holds_launches()) {
        (Some(execution), true) => seat_kept_by(db, execution).await?,
        _ => Vec::new(),
    };
    Ok(ArmedMergeStatus {
        state,
        head_sha: member.request.head_sha.clone(),
        waiting_on,
        bounce_count: member.bounce_count,
        batch_issue,
        seat_kept_by,
    })
}

pub(crate) async fn reconcile(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
) -> Result<Option<String>, String> {
    let mut standing = None;
    for member in members::outstanding(db, mr_id).await? {
        standing = match member.status {
            MemberStatus::Batched | MemberStatus::Sealed | MemberStatus::Rebasing => {
                advance(orch, db, &member).await?
            }
            MemberStatus::Merged | MemberStatus::Ejected | MemberStatus::Cancelled => {
                settle_ended(orch, db, &member).await?;
                standing
            }
        };
    }
    Ok(standing)
}

async fn advance(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
) -> Result<Option<String>, String> {
    let pinned = &member.request.head_sha;
    let Some(pull) = pull(db, &member.request.merge_request_id).await? else {
        return Ok(None);
    };
    if pull.status != "open" {
        let ending = if pull.status == "merged" {
            Ending::Merged
        } else {
            Ending::Cancelled
        };
        let outcome = format!("The pull request for `{pinned}` is {}.", pull.status);
        return leave(orch, db, member, ending, outcome).await.map(Some);
    }
    if member.status != MemberStatus::Sealed {
        if let Some(refusal) =
            Box::pin(policy_refusal(orch, &member.job_id, &member.request)).await?
        {
            let outcome = format!("The pull request for `{pinned}` left its batch: {refusal}");
            return leave(orch, db, member, Ending::Cancelled, outcome)
                .await
                .map(Some);
        }
    }
    match member.status {
        MemberStatus::Batched => {
            if !batched_merge_settings(orch, &pull.project_id)
                .await?
                .enabled
            {
                if members::return_to_intent(db, member).await? {
                    refile_lanes(orch, &member.job_id).await;
                    changed(orch, db, &member.job_id).await;
                    return Ok(None);
                }
                return Err("The batch membership changed while batching was turned off".into());
            }
            if pull.head != *pinned {
                match head_move(db, &pull.project_id, &pull.branch, pinned, &pull.head).await? {
                    HeadMove::Identical | HeadMove::Regenerated => {
                        members::repin(db, member, &pull.head).await?;
                        crate::armed_merge::announce(orch, db, &member.job_id).await;
                    }
                    HeadMove::Unproven => {}
                    HeadMove::Changed => {
                        let outcome = format!(
                            "The pull request left its batch: its change moved from `{pinned}` to `{}`.",
                            pull.head
                        );
                        return leave(orch, db, member, Ending::Cancelled, outcome)
                            .await
                            .map(Some);
                    }
                }
                let member = reread(db, member).await?;
                return status(orch, db, &member).await.map(render);
            }
            if let Some(conflict) = current_base_conflict(orch, &member.job_id).await {
                return rebase(orch, db, member, &pull, &conflict).await.map(Some);
            }
            status(orch, db, member).await.map(render)
        }
        MemberStatus::Rebasing => {
            tell_builder(orch, db, member, &pull, None).await;
            match repair_step(orch, db, member, Some(ForgeLag::Waits)).await? {
                Step::Wait(_) => status(orch, db, member).await.map(render),
                Step::Escalate(reason) => {
                    let outcome = format!(
                        "The pull request for `{}` left its batch: {reason}.",
                        pull.head
                    );
                    leave(orch, db, member, Ending::Cancelled, outcome)
                        .await
                        .map(Some)
                }
                Step::Conflict { text } => rebase(orch, db, member, &pull, &text).await.map(Some),
                Step::Rebatch(head) => {
                    match rebatch_when_dormant(orch, db, member, &head).await? {
                        Enrolment::Enrolled => joined(orch, db, &member.job_id).await,
                        Enrolment::Busy | Enrolment::Refused => {}
                    }
                    let member = reread(db, member).await?;
                    status(orch, db, &member).await.map(render)
                }
            }
        }
        _ => status(orch, db, member).await.map(render),
    }
}

fn render(status: ArmedMergeStatus) -> Option<String> {
    Some(status.to_string())
}

async fn reread(db: &LocalDb, member: &BatchMember) -> Result<BatchMember, String> {
    members::get(db, &member.request.id)
        .await?
        .ok_or_else(|| "The batch membership no longer exists".to_owned())
}

enum Step {
    Wait(Vec<String>),
    Escalate(String),
    Conflict { text: String },
    Rebatch(String),
}

async fn repair_step(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
    forge: Option<ForgeLag>,
) -> Result<Step, String> {
    let waiting = |what: &str| Ok(Step::Wait(vec![what.to_owned()]));
    let pull = pull(db, &member.request.merge_request_id)
        .await?
        .ok_or_else(|| "The pull request no longer exists".to_owned())?;
    let repair = members::repair(db, member).await?;
    if repair.asked {
        return Ok(Step::Escalate(
            "its builder asked a question while repairing a conflict".into(),
        ));
    }
    if repair.unhanded {
        return Ok(Step::Escalate(
            "its builder stopped without submitting its conflict repair".into(),
        ));
    }
    if repair.working {
        return waiting("the builder's conflict repair");
    }
    let submitted = if pr_submissions::job_is_gated(db, &member.job_id)
        .await
        .map_err(|error| error.to_string())?
    {
        pr_submissions::current_for_job(db, &member.job_id)
            .await
            .map_err(|error| error.to_string())?
            .map(|submission| submission.head.head_oid)
    } else {
        Some(pull.head.clone())
    };
    let live = cairn_core::execution::cache::resolve_job_logical_head(orch, &member.job_id)
        .await
        .map_err(|error| error.to_string())?;
    if live != pull.head || submitted.as_deref() != Some(pull.head.as_str()) {
        return waiting("the builder to submit its conflict repair");
    }
    let conflict = current_base_conflict(orch, &member.job_id).await;
    if pull.head == member.request.head_sha {
        if !repair.turned || repair.waiting {
            let undeliverable = owner_notice(db, &pull.project_id, &pull.branch)
                .await?
                .is_some_and(|notice| notice.delivery == NoticeDelivery::Undeliverable);
            return if undeliverable {
                Ok(Step::Escalate(
                    "its builder cannot be resumed to repair a conflict".into(),
                ))
            } else {
                waiting("the builder's conflict repair")
            };
        }
        if conflict.is_some() {
            return Ok(Step::Escalate(
                "its builder ended its turn with the conflict unresolved".into(),
            ));
        }
    } else if let Some(text) = conflict {
        return Ok(Step::Conflict { text });
    }
    let mut request = member.request.clone();
    request.head_sha = pull.head.clone();
    let candidate = MergeIntent {
        request,
        job_id: member.job_id.clone(),
        state: MergeIntentState::Armed,
        outcome: None,
        settled_at: None,
        notified: false,
    };
    let judged = match forge {
        Some(lag) => live_readiness(orch, db, &candidate, lag).await?,
        None => readiness(orch, db, &candidate).await?,
    };
    Ok(match judged {
        Readiness::Ready => Step::Rebatch(pull.head),
        Readiness::Waiting(waiting) => Step::Wait(waiting),
        Readiness::Disarm(reason) => Step::Escalate(reason),
    })
}

pub async fn begin_rebasing(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_id: &str,
    conflict: &str,
) -> Result<String, String> {
    let lock = crate::armed_merge::intent_lock(mr_id);
    let _guard = lock.lock().await;
    let member = members::active(db, mr_id)
        .await?
        .filter(|member| member.status == MemberStatus::Batched)
        .ok_or_else(|| "This pull request is not waiting in a batch".to_owned())?;
    let pull = pull(db, mr_id)
        .await?
        .ok_or_else(|| "The pull request no longer exists".to_owned())?;
    rebase(orch, db, &member, &pull, conflict).await
}

async fn rebase(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
    pull: &Pull,
    conflict: &str,
) -> Result<String, String> {
    if member.bounce_count >= MAX_BOUNCES {
        let outcome = format!(
            "The pull request for `{}` left its batch: it conflicts with its base again after \
             {MAX_BOUNCES} repairs.\n\n{conflict}",
            pull.head
        );
        return leave(orch, db, member, Ending::Cancelled, outcome).await;
    }
    if !members::begin_rebasing(db, member, &pull.head).await? {
        return Err("The batch membership changed before its conflict repair began".into());
    }
    let member = reread(db, member).await?;
    tell_builder(orch, db, &member, pull, Some(conflict)).await;
    changed(orch, db, &member.job_id).await;
    status(orch, db, &member)
        .await
        .map(|status| status.to_string())
}

// WHY: the transition commits before its notice, and a member under repair wakes nobody else, so
// reconciliation sends the notice again until the builder has worked; its id admits one per bounce.
async fn tell_builder(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
    pull: &Pull,
    conflict: Option<&str>,
) {
    let told = async {
        let repair = members::repair(db, member).await?;
        if repair.working || repair.turned || pull.head != member.request.head_sha {
            return Ok(());
        }
        // WHY: an open conflict episode whose notice was not yet read already wakes the builder.
        if owner_notice(db, &pull.project_id, &pull.branch)
            .await?
            .is_some_and(|notice| notice.delivery != NoticeDelivery::Delivered)
        {
            return Ok(());
        }
        let detail = match conflict {
            Some(conflict) => Some(conflict.to_owned()),
            None => current_base_conflict(orch, &member.job_id).await,
        };
        let mut text = "Your pull request was waiting in a merge batch and now conflicts with its \
                        base. Resolve it through `cairn:~/rebase` and submit the new head; it then \
                        rejoins the batch without another arming."
            .to_owned();
        if let Some(detail) = detail {
            text.push_str("\n\n");
            text.push_str(&detail);
        }
        parent_wake::deliver_system_notice(
            orch,
            &member.job_id,
            &format!(
                "batch-conflict:{}:{}",
                member.request.id, member.bounce_count
            ),
            &text,
        )
        .await
    }
    .await;
    if let Err::<(), String>(error) = told {
        log::warn!(
            "Conflict repair notice for {}, sent again at the next reconciliation: {error}",
            member.job_id
        );
    }
}

async fn leave(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
    ending: Ending,
    outcome: String,
) -> Result<String, String> {
    if !members::end(db, member, &ending, &outcome).await? {
        return Err("The batch membership changed before it could end".into());
    }
    let ended = reread(db, member).await?;
    if let Err(error) = settle_ended(orch, db, &ended).await {
        log::warn!("Batch membership {} notice: {error}", ended.request.id);
    }
    Ok(outcome)
}

async fn settle_ended(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
) -> Result<(), String> {
    let Some(outcome) = member.outcome.as_deref() else {
        return Ok(());
    };
    let pull = pull(db, &member.request.merge_request_id).await?;
    if let Some(pull) = pull.filter(|pull| pull.status == "open") {
        refile_lanes(orch, &member.job_id).await;
        if let Some(issue) = pull.issue_id.as_deref() {
            lifecycle::evaluate_review_readiness(orch, issue).await;
        }
    }
    notify_armer(orch, &member.request, outcome).await?;
    members::mark_notified(db, &member.request.id).await?;
    changed(orch, db, &member.job_id).await;
    Ok(())
}

// WHY: a carry files no lanes while the execution is held, so a pull request that leaves its batch
// on a carried head may have none.
async fn refile_lanes(orch: &Orchestrator, job_id: &str) {
    match handoff::arm_on_pr_artifact(orch, job_id).await {
        Ok(armed) => log::info!("Checks owed by {job_id}: {}", armed.summary()),
        Err(error) => log::warn!("Checks owed by {job_id}: {error}"),
    }
}

pub(crate) async fn cancel(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
    reason: Option<&str>,
) -> Result<MergeCancellation, String> {
    let _held = match &member.batch_issue_id {
        Some(issue) if member.status == MemberStatus::Sealed => {
            match crate::batch_coordinator::guard::hold_unlanded(db, issue).await? {
                Some(held) => Some(held),
                None => {
                    return Ok(MergeCancellation::nothing(
                        "The batch holding this pull request has already merged.",
                    ))
                }
            }
        }
        _ => None,
    };
    let head = &member.request.head_sha;
    let (ending, mut reply) = match reason {
        Some(reason) => (
            Ending::Ejected {
                reason: reason.to_owned(),
            },
            format!("The pull request for `{head}` was ejected from its batch: {reason}"),
        ),
        None => (
            Ending::Cancelled,
            format!("The pull request for `{head}` was taken out of its batch."),
        ),
    };
    let outcome = if member.status == MemberStatus::Sealed {
        reply.push_str(
            " Its commit is still on the batch branch, and the batch waits until it is removed.",
        );
        CancelOutcome::LeftOnBatchBranch
    } else {
        CancelOutcome::Cancelled
    };
    let reply = leave(orch, db, member, ending, reply).await?;
    Ok(MergeCancellation { outcome, reply })
}
