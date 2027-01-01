use cairn_core::execution::teardown::{cleanup_issue_jobs, TeardownReason, TeardownScope};
use cairn_core::internal::orchestrator::landing::checkout::CheckoutReconciliation;
pub(super) use cairn_core::internal::orchestrator::landing::checkout::{
    reconcile_project_checkout, resolve_project_default_branch,
};
use cairn_core::internal::orchestrator::landing::file_history::{
    capture_landed_files, LandedRange,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::merge_requests::checkout::assert_main_checkout_clean_for_default_merge;
use cairn_core_base::merge_requests::landing_journal::LandingMark;
pub(super) use cairn_core_base::merge_requests::landing_journal::{
    journal_merge_attempt_event, journal_merge_attempt_terminal, journal_policy_gate_event,
    JournalEntry, MergeAttemptJournal,
};
pub(super) use cairn_core_base::merge_requests::landing_policy::{
    enforce_human_base_merge_policy, judge_base_merge, load_base_merge_authority,
    load_stored_base_merge_policy, unsettled_approval_refusal, BaseMergeGate,
    RESERVED_FOR_OPERATOR,
};

pub use cairn_core_base::merge_requests::resolution::{
    parse_merge_precondition, MergePrecondition,
};

async fn journal_merge_attempt_outcome(
    db: &LocalDb,
    attempt: MergeAttemptJournal<'_>,
    result: &Result<String, String>,
    success_detail: Option<&str>,
) -> Result<(), String> {
    let (state, detail) = match result {
        Ok(_) => ("succeeded", success_detail),
        Err(error) => ("failed", Some(error.as_str())),
    };
    journal_merge_attempt_terminal(db, attempt, state, detail).await
}

use cairn_core_base::storage::LocalDb;
use cairn_db::models::{BaseMergeAuthority, HumanBaseMergePolicyReadState};
use cairn_db::turso::params;
use std::path::Path;
use std::sync::Arc;

use super::default_landing::{DefaultLanding, PublishedLanding};
use super::landing_record::journal_accepted_publication;
use super::refresh::refresh_pr_for_job;
use super::resolution::{capture_landing_resolution, resolve_pinned_landing, Landed};
use cairn_core_base::merge_requests::context::{resolve_merge_mr_context_for_job, MergeMrContext};

pub async fn reconcile_after_merge(
    orch: Orchestrator,
    db: Arc<LocalDb>,
    ctx: MergeMrContext,
    landed: Option<LandedRange>,
    checkout_reconciliation: CheckoutReconciliation,
    resolved_generation: Option<i64>,
) {
    let owner_id = ctx.mr.job_id.clone();
    let repo_path = ctx.mr.repo_path.clone();
    let default_branch = ctx.default_branch.clone();
    let target_branch = ctx.target_branch.clone();
    let issue_id = ctx.issue_id.clone();

    log::info!(
        "Starting post-merge reconciliation for owner {} (target branch '{}')",
        owner_id,
        target_branch
    );

    if ctx.mr.is_local {
        reconcile_project_checkout(
            &orch,
            &ctx.project_id,
            &repo_path,
            &default_branch,
            &target_branch,
            checkout_reconciliation,
            true,
        )
        .await;
    }

    match landed {
        Some(range) => capture_landed_files(&orch, &db, &owner_id, &repo_path, range).await,
        None => log::warn!("The landing for owner {owner_id} journaled no range; no file capture"),
    }

    if let (Some(issue_id), Some(generation)) = (issue_id.as_deref(), resolved_generation) {
        if let Err(e) = cleanup_issue_jobs(
            &orch,
            TeardownScope::Issue {
                issue_id: issue_id.to_string(),
                generation,
            },
            TeardownReason::Discarded,
        )
        .await
        {
            log::warn!("Worktree teardown after merge failed: {}", e);
        }
    }

    let _ = refresh_pr_for_job(&orch, &owner_id).await;

    log::info!("Post-merge reconciliation completed for owner {}", owner_id);
}

fn effective_merge_method(merge_context: &MergeMrContext, merge_method: Option<String>) -> String {
    let force_merge = merge_context.is_workspace;
    if force_merge {
        "merge".to_string()
    } else {
        merge_method.unwrap_or_else(|| "squash".to_string())
    }
}

fn default_landing_method(
    ctx: &MergeMrContext,
    resolved_default: &str,
    merge_method: Option<String>,
    sync_issue: bool,
) -> Result<String, String> {
    use super::default_landing::UPSTREAM_MERGE_METHOD;
    if !is_remote_default_landing(ctx, resolved_default) {
        return Ok(effective_merge_method(ctx, merge_method));
    }
    let (source, target) = (&ctx.source_branch, &ctx.target_branch);
    match merge_method.as_deref() {
        None | Some("squash") | Some(UPSTREAM_MERGE_METHOD) if sync_issue => {
            Ok(UPSTREAM_MERGE_METHOD.to_string())
        }
        None | Some("squash") => Ok("squash".to_string()),
        Some(UPSTREAM_MERGE_METHOD) => Err(format!(
            "Refusing to merge `{source}` into `{target}` with method `{UPSTREAM_MERGE_METHOD}`: \
             it is only for the project's Sync with upstream issue. `{target}` was not \
             advanced."
        )),
        Some(other) if sync_issue => Err(format!(
            "Refusing to merge `{source}` into `{target}` with method `{other}`: this is the \
             project's Sync with upstream issue, whose pull request lands as one merge with \
             upstream. `{target}` was not advanced."
        )),
        Some(other) => Err(format!(
            "Refusing to merge `{source}` into `{target}` with method `{other}`: a pull \
             request lands on the default branch as one squash commit, so only \
             `squash` is available. \
             `{target}` was not advanced."
        )),
    }
}

fn is_remote_default_landing(ctx: &MergeMrContext, resolved_default: &str) -> bool {
    ctx.mr.github_pr_number.is_some()
        && !ctx.mr.is_local
        && !ctx.is_workspace
        && ctx.target_branch == resolved_default
}

tokio::task_local! {
    static OPERATOR_NOTICES: std::sync::Mutex<Vec<String>>;
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeReply {
    pub reply: String,
    pub notices: Vec<String>,
}

fn tell_operator(notice: &str) {
    let _ = OPERATOR_NOTICES.try_with(|notices| {
        notices
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(notice.to_string())
    });
}

pub(super) fn landing_resolution(landing: &DefaultLanding) -> Landed<'_> {
    let publication = landing
        .published
        .as_ref()
        .map(|published| &published.publication);
    Landed {
        commit: landing.landed_commit.as_deref(),
        source: publication
            .map(|publication| publication.source_after.as_str())
            .or(landing.landed_commit.as_deref()),
        consumed_source: publication.map(|publication| publication.source_before.as_str()),
        resolved_at: None,
    }
}

fn short_oid(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

#[derive(Debug, PartialEq, Eq)]
enum HeadRefusal {
    Refused(String),
    Unread(String),
}

async fn submitted_landing_head(
    orch: &Orchestrator,
    db: &LocalDb,
    producer_job_id: &str,
    project_id: &str,
    mr_id: &str,
) -> Option<Result<String, HeadRefusal>> {
    use cairn_db::storage::pr_submissions;
    match pr_submissions::job_is_gated(db, producer_job_id).await {
        Ok(true) => {}
        Ok(false) => return None,
        Err(error) => {
            return Some(Err(HeadRefusal::Unread(format!(
                "whether this change has a submitted head could not be read ({error})"
            ))))
        }
    }
    let current = match pr_submissions::current_for_job(db, producer_job_id).await {
        Ok(Some(current)) => current,
        Ok(None) => {
            return Some(Err(HeadRefusal::Refused(
                "no head of this change has been submitted for review; the producer writes \
                 create-pr to submit its committed head"
                    .to_string(),
            )))
        }
        Err(error) => {
            return Some(Err(HeadRefusal::Unread(format!(
                "the submitted head could not be read ({error})"
            ))))
        }
    };
    let head = current.head.head_oid;
    let cached = db
        .query_opt_text(
            "SELECT head_sha FROM merge_requests WHERE id = ?1",
            (mr_id.to_string(),),
        )
        .await
        .ok()
        .flatten();
    let unsubmitted = |what: &str, at: &str| {
        Err(HeadRefusal::Refused(format!(
            "{what} is `{}`, not the submitted head `{}` (generation {}); the producer writes \
             create-pr to submit the head it means to land",
            short_oid(at),
            short_oid(&head),
            current.head.generation
        )))
    };
    if let Some(cached) = cached.filter(|cached| *cached != head) {
        return Some(unsubmitted("the pull request's head", &cached));
    }
    match cairn_core::execution::cache::resolve_job_logical_head(orch, producer_job_id).await {
        Ok(logical) if logical != head => return Some(unsubmitted("the branch's head", &logical)),
        Ok(_) => {}
        Err(error) => {
            return Some(Err(HeadRefusal::Unread(format!(
                "the branch's head could not be read to compare with the submitted head ({error})"
            ))))
        }
    }
    let lanes = match cairn_core::execution::checks_status::node_check_statuses(
        orch,
        producer_job_id,
    )
    .await
    {
        Some(lanes) => lanes,
        None => {
            return Some(Err(HeadRefusal::Unread(
                "the check ledger could not be read, so the submitted head's gate checks are \
                 unproven"
                    .to_string(),
            )))
        }
    };
    let incidents = match cairn_core::execution::lane_classification::incidents_for_reds(
        db, project_id, &lanes,
    )
    .await
    {
        Ok(incidents) => incidents,
        Err(error) => return Some(Err(HeadRefusal::Unread(error))),
    };
    let refusals = super::readiness::submitted_gate_refusals(&lanes, &head, &incidents);
    Some(if refusals.is_empty() {
        Ok(head)
    } else {
        Err(HeadRefusal::Refused(refusals.join("; ")))
    })
}

async fn read_landing_policy(
    db: &LocalDb,
    context: &MergeMrContext,
    resolved_default: &str,
    merged_by: Option<&super::PrResolutionAttribution>,
) -> Result<(String, HumanBaseMergePolicyReadState, BaseMergeGate), String> {
    let stored = load_stored_base_merge_policy(db, &context.project_id).await?;
    let authority = load_base_merge_authority(db, &context.project_id).await?;
    let policy = HumanBaseMergePolicyReadState::from_stored(&stored);
    let gate = judge_base_merge(
        &policy,
        authority,
        merged_by,
        context.target_branch == resolved_default,
    );
    Ok((stored, policy, gate))
}

pub(super) async fn reserved_for_operator(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    target: Option<&str>,
) -> bool {
    match load_base_merge_authority(db, project_id).await {
        Ok(BaseMergeAuthority::Agents) => false,
        Ok(BaseMergeAuthority::Operator) => {
            match resolve_project_default_branch(orch, project_id, "").await {
                Ok(default) => target.is_none_or(|target| target == default),
                Err(_) => true,
            }
        }
        Err(_) => true,
    }
}

fn deferred_policy_holds(gate: &BaseMergeGate) -> Result<(), String> {
    match gate {
        BaseMergeGate::Unavailable(refusal) => Err(refusal.clone()),
        BaseMergeGate::ReservedForOperator => Err(RESERVED_FOR_OPERATOR.to_string()),
        BaseMergeGate::RequiresHumanApproval { .. } => Err(
            "This target requires human approval. Use action: \"merge\" to start the approval flow."
                .to_string(),
        ),
        BaseMergeGate::NotApplicable | BaseMergeGate::Disabled => Ok(()),
    }
}

pub async fn refuse_deferred_merge_policy(
    orch: &Orchestrator,
    job_id: &str,
    armed_by: Option<&super::PrResolutionAttribution>,
) -> Result<(), String> {
    match deferred_merge_refusal(orch, job_id, armed_by).await? {
        Some(refusal) => Err(refusal),
        None => Ok(()),
    }
}

pub(crate) async fn deferred_merge_refusal(
    orch: &Orchestrator,
    job_id: &str,
    armed_by: Option<&super::PrResolutionAttribution>,
) -> Result<Option<String>, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let context = resolve_merge_mr_context_for_job(&db, job_id).await?;
    let default =
        resolve_project_default_branch(orch, &context.project_id, &context.default_branch).await?;
    let (_, _, gate) = read_landing_policy(&db, &context, &default, armed_by).await?;
    Ok(deferred_policy_holds(&gate).err())
}

async fn expected_merge_head_holds(
    db: &LocalDb,
    context: &MergeMrContext,
    (mr_id, head): (&str, &str),
) -> Result<(), String> {
    if context.mr.mr_id != mr_id {
        return Err("The pull request that was armed for merging was replaced.".to_string());
    }
    let matching = db
        .query_opt_i64(
            "SELECT 1 FROM merge_requests WHERE id = ?1 AND status = 'open' AND head_sha = ?2",
            params![mr_id, head],
        )
        .await
        .map_err(|error| format!("The armed pull request's head could not be verified: {error}"))?;
    if matching.is_none() {
        return Err(format!(
            "The pull request is no longer open at the armed head `{}`.",
            short_oid(head)
        ));
    }
    Ok(())
}

async fn refuse_active_agent_review(db: &LocalDb, context: &MergeMrContext) -> Result<(), String> {
    use cairn_core::execution::review_verdicts::{review_readiness, ReviewReadiness};
    use cairn_core_base::storage::RowExt;

    let Some((execution, head)) = db
        .query_opt(
            "SELECT j.execution_id, mr.head_sha
               FROM merge_requests mr JOIN jobs j ON j.id = mr.job_id
              WHERE mr.id = ?1 AND mr.status = 'open'
                AND j.execution_id IS NOT NULL AND mr.head_sha IS NOT NULL AND mr.head_sha != ''",
            params![context.mr.mr_id.as_str()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| {
            format!("The submitted head's review target could not be read: {error}")
        })?
    else {
        return Ok(());
    };
    if matches!(
        review_readiness(
            db,
            &execution,
            &context.project_id,
            &context.source_branch,
            &head
        )
        .await?,
        ReviewReadiness::Active
    ) {
        return Err(
            "Review is still running on the submitted head. Use action: \"merge_when_ready\" to merge after review and checks."
                .to_string(),
        );
    }
    Ok(())
}

pub async fn merge_pr_for_operator(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
) -> Result<MergeReply, String> {
    OPERATOR_NOTICES
        .scope(std::sync::Mutex::new(Vec::new()), async {
            let reply = merge_pr_for_job(orch, job_id, merge_method, attribution, None).await?;
            let notices = OPERATOR_NOTICES.with(|notices| {
                std::mem::take(
                    &mut *notices
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()),
                )
            });
            Ok(MergeReply { reply, notices })
        })
        .await
}

pub async fn merge_pr_for_job_preserving_run(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
    response_run_id: Option<&str>,
    expected: Option<(&str, &str)>,
) -> Result<String, String> {
    cairn_core::execution::pacing::refuse_paced_actor(orch, response_run_id).await?;
    crate::merge_response::preserve_merge_response(
        orch,
        response_run_id,
        merge_pr_with_expected_head(
            orch,
            job_id,
            merge_method,
            attribution,
            precondition,
            expected,
        ),
    )
    .await
}

pub async fn merge_pr_for_job(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
) -> Result<String, String> {
    merge_pr_with_expected_head(orch, job_id, merge_method, attribution, precondition, None).await
}

async fn merge_pr_with_expected_head(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
    expected: Option<(&str, &str)>,
) -> Result<String, String> {
    let attempt = super::merge_metrics::MergeAttempt::begin(job_id);
    let result = super::merge_metrics::measured(
        Arc::clone(&attempt),
        cairn_platform::stack::off_frame(|| {
            merge_pr_for_job_measured(
                orch,
                job_id,
                merge_method,
                attribution,
                precondition,
                expected,
            )
        }),
    )
    .await;
    attempt.finish(&result);
    result
}

async fn merge_pr_for_job_measured(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
    expected: Option<(&str, &str)>,
) -> Result<String, String> {
    let gates = super::merge_metrics::time(super::merge_metrics::Phase::Gates);
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let merge_context = resolve_merge_mr_context_for_job(&db, job_id).await?;
    let _landing = LandingMark::enter(&merge_context.mr.job_id);
    super::merge_metrics::identify(
        &merge_context.mr.mr_id,
        merge_context.mr.github_pr_number,
        &merge_context.source_branch,
        &merge_context.target_branch,
    );
    if let Some(landed) =
        super::lost_merge::settle_earlier_merge(orch, &db, &merge_context.mr.mr_id).await?
    {
        return Ok(landed);
    }
    use cairn_core::internal::orchestrator::base_advance::regenerate;
    let (project_id, source) = (&merge_context.project_id, &merge_context.source_branch);
    let barrier =
        cairn_core::runs::batches::held::pr_commit_barrier(orch, project_id, source).await;
    barrier.refuse_merge()?;
    let mut gates = Some(gates);
    let merged_head = std::sync::Mutex::new(None::<String>);
    let (landing_db, merged_head_ref): (&LocalDb, _) = (&db, &merged_head);
    let producer = merge_context.mr.job_id.as_str();
    let head_before = cairn_core::execution::cache::resolve_job_logical_head(orch, producer)
        .await
        .ok();
    let landing = regenerate::land_after_regenerations(&db, project_id, source, || {
        let timer = gates
            .take()
            .unwrap_or_else(|| super::merge_metrics::time(super::merge_metrics::Phase::Gates));
        // WHY: boxed as a trait object because, nested unboxed in the regeneration wait, the
        // landing future exceeds the trait solver's recursion limit (E0275).
        let landing: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<String, String>> + Send + '_>,
        > = Box::pin(merge_pr_for_job_past_barrier(
            orch,
            job_id,
            merge_method.clone(),
            attribution.clone(),
            precondition,
            expected,
            timer,
        ));
        let judged: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<String, String>> + Send + '_>,
        > = Box::pin(async move {
            let head = regenerate::merging_head(orch, landing_db, project_id, source).await;
            *merged_head_ref
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = head;
            landing.await
        });
        judged
    })
    .await;
    if !matches!(landing, Ok((Ok(_), _))) {
        follow_refused_carry(orch, producer, head_before.as_deref()).await;
    }
    let (result, waited) = landing?;
    let merged_head = merged_head
        .into_inner()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let notes = regenerate::merge_notes(
        orch,
        &db,
        project_id,
        source,
        &merge_context.target_branch,
        merged_head.as_deref(),
        &merge_context.mr.job_id,
    )
    .await;
    if result.is_err() {
        super::lost_merge::recover_when_the_answer_is_overdue(
            orch,
            &db,
            &merge_context.mr.mr_id,
            job_id,
        )
        .await;
    }
    if result.is_ok() {
        for notice in notes.iter().filter_map(|note| note.operator.as_deref()) {
            tell_operator(notice);
        }
    }
    let annotate = |text: String| {
        let mut out = waited.join("\n");
        if !out.is_empty() {
            out.push_str("\n\n");
        }
        out.push_str(&text);
        for note in &notes {
            out.push_str(&format!("\n\n⚠️ {}", note.agent));
        }
        out
    };
    result
        .map(|reply| barrier.prefix(annotate(reply)))
        .map_err(|error| barrier.prefix(annotate(error)))
}

// WHY: A landing's own preparation leaves publishing and submitting its carry to the landing, so a
// refused one would strand the branch on a head nobody submitted.
async fn follow_refused_carry(orch: &Orchestrator, producer: &str, head_before: Option<&str>) {
    let Some(before) = head_before else {
        return;
    };
    match cairn_core::execution::cache::resolve_job_logical_head(orch, producer).await {
        Ok(after) if after != before => {
            cairn_core::internal::orchestrator::base_advance::on_branch_hold_released(
                orch, producer,
            );
        }
        Ok(_) => {}
        Err(error) => {
            log::warn!("refused landing of job {producer}: its head is unread ({error})")
        }
    }
}

async fn merge_pr_for_job_past_barrier(
    orch: &Orchestrator,
    job_id: &str,
    merge_method: Option<String>,
    attribution: Option<super::PrResolutionAttribution>,
    precondition: Option<MergePrecondition>,
    expected: Option<(&str, &str)>,
    gates: super::merge_metrics::PhaseTimer,
) -> Result<String, String> {
    let replies_with_lanes = attribution
        .as_ref()
        .is_some_and(|attribution| attribution.actor_kind == "agent");
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let merge_context = resolve_merge_mr_context_for_job(&db, job_id).await?;
    if let Some(expected) = expected {
        expected_merge_head_holds(&db, &merge_context, expected).await?;
    }
    let resolved_default = resolve_project_default_branch(
        orch,
        &merge_context.project_id,
        &merge_context.default_branch,
    )
    .await?;
    let (stored_policy, policy, gate) =
        read_landing_policy(&db, &merge_context, &resolved_default, attribution.as_ref()).await?;
    if gate == BaseMergeGate::ReservedForOperator {
        let (state, detail) = gate.journal();
        journal_policy_gate_event(
            &db,
            &cairn_core_base::merge_requests::context::LandingSubject::from(&merge_context),
            state,
            &stored_policy,
            attribution.as_ref(),
            detail,
        )
        .await?;
        return Err(RESERVED_FOR_OPERATOR.to_string());
    }
    if replies_with_lanes && expected.is_none() {
        refuse_active_agent_review(&db, &merge_context).await?;
    }
    let _batch = crate::batch_coordinator::guard::admit_landing(
        orch,
        &db,
        &merge_context,
        attribution.as_ref(),
        expected.is_some(),
    )
    .await?;
    let resolution_context = capture_landing_resolution(&db, &merge_context).await?;
    let repo_path = merge_context.mr.repo_path.clone();

    let merge_started = std::time::Instant::now();

    let gate_started = std::time::Instant::now();
    if let Some((mr_id, _)) = expected {
        deferred_policy_holds(&gate)?;
        crate::armed_merge::require_ready(orch, &db, mr_id).await?;
    }
    let (journal_state, detail) = gate.journal();
    let attempt_id = journal_policy_gate_event(
        &db,
        &cairn_core_base::merge_requests::context::LandingSubject::from(&merge_context),
        journal_state,
        &stored_policy,
        attribution.as_ref(),
        detail,
    )
    .await?;
    super::merge_metrics::journaled(&attempt_id);

    let pin_bump = match precondition {
        None => None,
        Some(MergePrecondition::PinBump) => {
            let inputs = super::pin_bump::collect_inputs(
                orch,
                &db,
                &merge_context,
                &resolved_default,
                policy.clone(),
            )
            .await;
            match super::pin_bump::evaluate(&inputs) {
                Ok(evidence) => Some(evidence),
                Err(refusal) => {
                    journal_merge_attempt_terminal(
                        &db,
                        MergeAttemptJournal {
                            attempt_id: &attempt_id,
                            project_id: &merge_context.project_id,
                            merge_request_id: Some(&merge_context.mr.mr_id),
                            job_id,
                            target_ref: &merge_context.target_branch,
                            source_ref: &merge_context.source_branch,
                            policy_json: &stored_policy,
                        },
                        "violation",
                        Some(&format!("pinBump: {refusal}")),
                    )
                    .await?;
                    return Err(format!(
                        "Refusing to merge `{}` as a pin bump: {refusal}",
                        merge_context.source_branch
                    ));
                }
            }
        }
    };
    let verified_head = pin_bump
        .as_ref()
        .map(|evidence| evidence.head_commit.clone());
    let mut submitted_head = expected.map(|(_, head)| head.to_string());
    if replies_with_lanes || expected.is_some() {
        if let Some(submitted) = submitted_landing_head(
            orch,
            &db,
            &merge_context.mr.job_id,
            &merge_context.project_id,
            &merge_context.mr.mr_id,
        )
        .await
        {
            let refusal = match submitted {
                Err(refusal) => Some(refusal),
                Ok(head)
                    if submitted_head
                        .as_ref()
                        .is_some_and(|expected| *expected != head) =>
                {
                    Some(HeadRefusal::Refused(
                        "the submitted head no longer matches the armed head".to_string(),
                    ))
                }
                Ok(head) => {
                    submitted_head = Some(head);
                    None
                }
            };
            if let Some(refusal) = refusal {
                let (journaled, refusal) = match refusal {
                    HeadRefusal::Refused(refusal) => ("violation", refusal),
                    HeadRefusal::Unread(unread) => {
                        if let Some((mr_id, _)) = expected {
                            crate::armed_merge::release_unjudged(&db, mr_id).await;
                        }
                        ("failed", unread)
                    }
                };
                journal_merge_attempt_terminal(
                    &db,
                    MergeAttemptJournal {
                        attempt_id: &attempt_id,
                        project_id: &merge_context.project_id,
                        merge_request_id: Some(&merge_context.mr.mr_id),
                        job_id,
                        target_ref: &merge_context.target_branch,
                        source_ref: &merge_context.source_branch,
                        policy_json: &stored_policy,
                    },
                    journaled,
                    Some(&format!("submission: {refusal}")),
                )
                .await?;
                return Err(format!(
                    "Refusing to merge `{}`: {refusal}.",
                    merge_context.source_branch
                ));
            }
        }
    }
    let pin_bump_detail = pin_bump.as_ref().map(ToString::to_string);
    let approval_enrollment = match gate {
        BaseMergeGate::Unavailable(refusal) => return Err(refusal),
        BaseMergeGate::ReservedForOperator => return Err(RESERVED_FOR_OPERATOR.to_string()),
        BaseMergeGate::RequiresHumanApproval { enrollment_id } => Some(enrollment_id),
        BaseMergeGate::NotApplicable | BaseMergeGate::Disabled => None,
    };
    let mr_description = if approval_enrollment.is_some() {
        db.query_opt_text(
            "SELECT body FROM merge_requests WHERE id = ?1",
            (merge_context.mr.mr_id.clone(),),
        )
        .await
        .ok()
        .flatten()
    } else {
        None
    };

    let journal_project_id = merge_context.project_id.clone();
    let journal_merge_request_id = merge_context.mr.mr_id.clone();
    let journal_target_ref = merge_context.target_branch.clone();
    let journal_source_ref = merge_context.source_branch.clone();
    if approval_enrollment.is_some() {
        if let Some(previous) =
            super::human_approval::unsettled_attempt_for(&db, &merge_context.mr.mr_id).await?
        {
            let refusal = unsettled_approval_refusal(&previous);
            journal_merge_attempt_terminal(
                &db,
                MergeAttemptJournal {
                    attempt_id: &attempt_id,
                    project_id: &journal_project_id,
                    merge_request_id: Some(&journal_merge_request_id),
                    job_id,
                    target_ref: &journal_target_ref,
                    source_ref: &journal_source_ref,
                    policy_json: &stored_policy,
                },
                "failed",
                Some(&refusal),
            )
            .await?;
            return Err(refusal);
        }
    }
    let mut config_notice: Option<String> = None;
    let mut published: Option<PublishedLanding> = None;
    let mut settles_github = false;
    let mut ceremony_started = false;
    let merge_result = async {
        let db = db.clone();
    if merge_context.mr.is_local && merge_context.target_branch == resolved_default {
        assert_main_checkout_clean_for_default_merge(
            &*orch.services.git,
            &repo_path,
            &resolved_default,
        )?;
    }
    let fold_started = std::time::Instant::now();
    // WHY: folds and base-advance reconciles on one store must not run jj operations
    // concurrently; the landings take the store lock themselves, and this function holds none.
    let merge_store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    super::merge_metrics::route(
        match (
            merge_context.target_branch == resolved_default,
            merge_context.mr.is_local,
            approval_enrollment.is_some(),
        ) {
            (false, _, _) => "child",
            (true, true, false) => "store",
            (true, true, true) => "store-approval",
            (true, false, false) if merge_context.is_workspace => "origin",
            (true, false, false) => "github",
            (true, false, true) => "origin-approval",
        },
    );
    drop(gates);
    let (merged_commit, landed) = if merge_context.target_branch == resolved_default {
        let sync_issue = match merge_context.issue_id.as_deref() {
            Some(issue) => {
                cairn_core::internal::orchestrator::upstream_merge::is_sync_issue(
                    &db,
                    &merge_context.project_id,
                    issue,
                )
                .await?
            }
            None => false,
        };
        let method = default_landing_method(
            &merge_context,
            &resolved_default,
            merge_method.clone(),
            sync_issue,
        )?;
        let landed = match approval_enrollment.as_deref() {
            Some(enrollment_id) => {
                ceremony_started = true;
                let (landed, notice) = cairn_platform::stack::off_frame(|| {
                    super::default_landing::land_on_default_with_approval(
                        orch,
                        job_id,
                        &merge_context,
                        &method,
                        super::default_landing::ApprovalGate {
                            db: &db,
                            enrollment_id,
                            description: mr_description.clone(),
                            attempt: MergeAttemptJournal {
                                attempt_id: &attempt_id,
                                project_id: &journal_project_id,
                                merge_request_id: Some(&journal_merge_request_id),
                                job_id,
                                target_ref: &journal_target_ref,
                                source_ref: &journal_source_ref,
                                    policy_json: &stored_policy,
                            },
                            submitted_head: submitted_head.as_deref(),
                        },
                    )
                })
                .await?;
                if let Some(notice) = notice {
                    config_notice = merge_journal_detail(&[config_notice.as_deref(), Some(&notice)]);
                }
                landed
            }
            None => {
                let subject = cairn_core_base::merge_requests::context::LandingSubject::from(&merge_context);
                let journal = MergeAttemptJournal {
                    attempt_id: &attempt_id,
                    project_id: &journal_project_id,
                    merge_request_id: Some(&journal_merge_request_id),
                    job_id,
                    target_ref: &journal_target_ref,
                    source_ref: &journal_source_ref,
                    policy_json: &stored_policy,
                };
                cairn_platform::stack::off_frame(|| {
                    super::default_landing::land_on_default(
                        orch,
                        job_id,
                        &subject,
                        &method,
                        Some(super::default_landing::HeadPins {
                            verified: verified_head.as_deref(),
                            submitted: submitted_head.as_deref(),
                        }),
                        &journal,
                    )
                })
                .await?
            }
        };
        if let Some(notice) = landed.config_notice.as_deref() {
            config_notice = merge_journal_detail(&[config_notice.as_deref(), Some(notice)]);
        }
        log::info!(
            "merge_pr_for_job[{job_id}]: merge gates and the default-branch landing took {:?}",
            gate_started.elapsed()
        );
        published = landed.published.clone();
        settles_github = !merge_context.mr.is_local;
        let commit = landed
            .landed_commit
            .clone()
            .ok_or_else(|| "the store fold reported no landed commit".to_string())?;
        (commit, landed)
    } else {
        log::info!(
            "merge_pr_for_job[{job_id}]: merge gates took {:?}",
            gate_started.elapsed()
        );
        let landed = super::child_landing::land_on_integration(
            orch,
            job_id,
            &db,
            &merge_context,
            &MergeAttemptJournal {
                attempt_id: &attempt_id,
                project_id: &journal_project_id,
                merge_request_id: Some(&journal_merge_request_id),
                job_id,
                target_ref: &journal_target_ref,
                source_ref: &journal_source_ref,
                policy_json: &stored_policy,
            },
            submitted_head.as_deref(),
        )
        .await?;
        published = landed.published.clone();
        settles_github = !merge_context.mr.is_local;
        let commit = landed
            .landed_commit
            .clone()
            .ok_or_else(|| "the child landing reported no landed commit".to_string())?;
        (commit, landed)
    };
    if let Some(reservation) = landed.reservation.as_deref() {
        reservation.landed(&merged_commit);
        reservation.step("recording the landing");
    }
    let mut landing = Some(landed);
    log::info!(
        "merge_pr_for_job[{job_id}]: the landing (preparation, validation and publication) took \
         {:?}",
        fold_started.elapsed()
    );
    let _bookkeeping = super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);

    let recording_pending = published.as_ref().and_then(|landing| landing.recording_pending.as_deref());
    if let Some(error) = recording_pending {
        config_notice = merge_journal_detail(&[
            config_notice.as_deref(),
            Some(&format!("Merge landed on origin; local recording pending: {error}. Do not retry the merge; publication-intent recovery will finish recording it.")),
        ]);
    }
    {
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        if !cairn_core_base::jj::bookmark_landed_in(
            &jj,
            &merge_store,
            &merge_context.source_branch,
            &merge_context.target_branch,
        ) && recording_pending.is_none() {
            return Err(format!(
                "Merge postcondition failed: after folding `{source}` into `{target}`, the target bookmark does not contain the source tip and no accepted origin publication proves a landing. Refusing to mark the PR merged — no commits were lost and the source branch is intact; retry the merge.",
                source = merge_context.source_branch,
                target = merge_context.target_branch,
            ));
        }
    }
    // WHY: recorded before the bookkeeping below, which can fail, because the write that asked
    // for this merge has already applied it.
    cairn_core::internal::callback::delivery::note_effect_landed(None, Some(&merged_commit));
    super::merge_metrics::landed(&merged_commit);
    if let Some(landed) = landing.as_ref() {
        super::default_landing::record_allocations(orch, &db, &merge_context, landed).await;
    }

    match cairn_core::internal::orchestrator::catch_up::mode_for_project(
        orch, &merge_context.project_id, &merge_store, &merge_context.source_branch,
    ).await {
        Ok(Some(mode)) => cairn_core::internal::orchestrator::catch_up::record_landing_merged(
            orch, &mode, &merge_store, &merge_context.target_branch, Some(&merged_commit),
        ).await,
        Ok(None) => {},
        Err(error) => log::warn!("landing accepted but catch-up event lookup failed: {error}"),
    }
    if merge_context.target_branch == resolved_default {
        let repository = cairn_common::executor_protocol::RepositoryIdentity {
            project_id: merge_context.project_id.clone(),
            repository_id: merge_context.project_id.clone(),
            object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
        };
        orch.replicate_object_commit(&repository, &merged_commit);
    }
    cairn_core::internal::orchestrator::catch_up::end_on_landing(
        orch, &db, &merge_context.project_id, &repo_path, &merge_context.source_branch,
    ).await;
    let resolve_started = std::time::Instant::now();
    let settlement_uri = cairn_core::issues::status::settlement_uri_for_job(&db, job_id).await;
    // WHY: the resolution releases the reservation once the merge request is claimed; from then
    // the row or the executing publication intent denies writers, so cleanup holds no target.
    let reservation = landing.as_mut().and_then(|landed| landed.reservation.take());
    // WHY: read before settlement resolves the merged issue, which may be the incident it repairs.
    let repairs_main = match (replies_with_lanes, merge_context.issue_id.as_deref()) {
        (true, Some(issue_id)) => repairs_open_main_incident(&db, issue_id).await,
        _ => false,
    };
    let judged_source = landing.as_ref().and_then(|landed| landed.judged_source.clone());
    let settlement = resolve_pinned_landing(
        orch,
        job_id,
        resolution_context.with_judged_source(judged_source),
        attribution,
        landing
            .as_ref()
            .map(landing_resolution)
            .unwrap_or_default(),
        reservation,
    )
    .await
    .unwrap_or_else(|error| cairn_core::issues::status::SettlementReport::pending(
        settlement_uri, cairn_core::transitions::Resolution::Merged, error,
    ));
    log::info!(
        "merge_pr_for_job[{job_id}]: resolve_pr_node took {:?}",
        resolve_started.elapsed()
    );
    let lanes_paragraph = if replies_with_lanes {
        let checks = cairn_core_base::jobs::queries::home_uri_for_job(&db, job_id)
            .await
            .ok()
            .flatten()
            .map(|node| format!("{node}/checks"));
        let lanes = settlement.lanes.as_ref().ok_or(if settlement.has_pending() {
            "the merge's resolution did not complete; its settlement is above"
        } else {
            "the merge's resolution recorded no lanes"
        });
        Some(super::merge_lanes::merge_lanes_paragraph(
            lanes,
            &super::merge_lanes::MergeLaneContext {
                checks: checks.as_deref(),
                repairs_main,
                target: &merge_context.target_branch,
                landed_commit: Some(&merged_commit),
            },
        ))
    } else {
        None
    };
    let headline = format!(
        "PR merged successfully: `{}` received `{}`.",
        merge_context.target_branch,
        super::resolution::short_head(&merged_commit)
    );

    cairn_common::task::spawn(reconcile_after_merge(
        orch.clone(),
        db,
        merge_context,
        published.as_ref().map(LandedRange::of),
        CheckoutReconciliation::RepairLocalFold,
        settlement.generation,
    ));

    log::info!(
        "merge_pr_for_job[{job_id}]: synchronous merge path took {:?} (downstream reconcile deferred)",
        merge_started.elapsed()
    );
        let mut reply = format!("{headline}\n\n{settlement}");
        if let Some(paragraph) = lanes_paragraph {
            reply.truncate(reply.trim_end().len());
            reply.push_str("\n\n");
            reply.push_str(&paragraph);
        }
        Ok(with_merge_notice(reply, config_notice.as_deref()))
    }
    .await;
    let journals_base = approval_enrollment.is_none() || !ceremony_started;

    if merge_result.is_ok() && settles_github {
        let _settle = super::merge_metrics::time(super::merge_metrics::Phase::Settle);
        super::landing_record::settle_github_best_effort(orch, job_id).await;
    }
    let _journal = super::merge_metrics::time(super::merge_metrics::Phase::Bookkeeping);
    let reply = journal_merge_outcomes(
        &db,
        MergeAttemptJournal {
            attempt_id: &attempt_id,
            project_id: &journal_project_id,
            merge_request_id: Some(&journal_merge_request_id),
            job_id,
            target_ref: &journal_target_ref,
            source_ref: &journal_source_ref,
            policy_json: &stored_policy,
        },
        published,
        merge_result,
        merge_journal_detail(&[pin_bump_detail.as_deref(), config_notice.as_deref()]),
        journals_base,
    )
    .await;
    if reply.is_ok() {
        super::batch_promotion::promote_landed_batches(orch, &db, Some(&journal_merge_request_id))
            .await;
    }
    reply
}

async fn journal_merge_outcomes(
    db: &LocalDb,
    attempt: MergeAttemptJournal<'_>,
    published: Option<PublishedLanding>,
    merge_result: Result<String, String>,
    success_detail: Option<String>,
    journals_base: bool,
) -> Result<String, String> {
    let publication = match (&published, &merge_result) {
        (Some(published), Ok(_)) if published.recording_pending.is_some() => Err(format!(
            "origin accepted the landing; local recording pending: {}",
            published
                .recording_pending
                .as_deref()
                .expect("matched pending recording")
        )),
        (Some(published), Ok(_)) => {
            journal_accepted_publication(
                db,
                &MergeAttemptJournal {
                    attempt_id: &published.attempt_id,
                    ..attempt
                },
                &published.publication,
                success_detail.clone(),
            )
            .await
        }
        _ => Ok(()),
    };
    drop(published);
    let base = if journals_base {
        journal_merge_attempt_outcome(db, attempt, &merge_result, success_detail.as_deref()).await
    } else {
        Ok(())
    };
    match merge_result {
        Ok(mut reply) => {
            for error in [publication.err(), base.err()].into_iter().flatten() {
                log::error!("Merge landed; journal cleanup pending: {error}");
                reply.push_str(&format!("\n\n⚠️ Merge landed; cleanup pending: {error}"));
            }
            Ok(reply)
        }
        Err(error) => {
            if let Err(journal_error) = base {
                log::error!("Failed to journal refused merge: {journal_error}");
            }
            Err(error)
        }
    }
}

pub(super) async fn landing_record(db: &LocalDb, merge_request_id: &str) -> Option<String> {
    db.query_opt_text(
        "SELECT detail FROM merge_attempt_events
          WHERE merge_request_id = ?1 AND state = 'succeeded'
            AND challenge_id IS NULL AND detail IS NOT NULL
          ORDER BY created_at DESC, rowid DESC
          LIMIT 1",
        params![merge_request_id],
    )
    .await
    .ok()
    .flatten()
}

fn merge_journal_detail(details: &[Option<&str>]) -> Option<String> {
    let details: Vec<&str> = details.iter().flatten().copied().collect();
    (!details.is_empty()).then(|| details.join("; "))
}

async fn repairs_open_main_incident(db: &LocalDb, issue_id: &str) -> bool {
    db.query_opt_i64(
        concat!(
            "SELECT 1 FROM main_incidents m JOIN issues i ON i.id = m.issue_id
              WHERE (m.issue_id = ?1
                     OR m.issue_id = (SELECT parent_issue_id FROM issues WHERE id = ?1))
                AND i.closed_at IS NULL AND i.merged_at IS NULL AND i.done_at IS NULL
                AND i.status NOT IN (",
            cairn_db::resolved_issue_statuses_sql!(),
            ")
              LIMIT 1"
        ),
        params![issue_id],
    )
    .await
    .ok()
    .flatten()
    .is_some()
}

fn with_merge_notice(reply: String, notice: Option<&str>) -> String {
    match notice {
        Some(notice) => {
            tell_operator(notice);
            format!("{reply}\n\n⚠️ {notice}")
        }
        None => reply,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::merge_requests::context::MrContext;
    use cairn_core_base::merge_requests::testing::merge_journal_test_db;
    use cairn_core_base::storage::RowExt;

    async fn journal_rows(
        db: &LocalDb,
        attempt_id: &str,
    ) -> Vec<(i64, String, String, Option<String>)> {
        db.read(|conn| {
            let attempt_id = attempt_id.to_string();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT sequence, event_id, state, detail
                         FROM merge_attempt_events
                         WHERE attempt_id = ?1
                         ORDER BY sequence",
                        (attempt_id,),
                    )
                    .await?;
                let mut events = Vec::new();
                while let Some(row) = rows.next().await? {
                    events.push((row.i64(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?));
                }
                Ok(events)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn allowed_merge_attempts_append_terminal_outcomes_with_the_same_attempt_id() {
        let db = merge_journal_test_db().await;
        let context = merge_context(false);
        let policy = r#"{"version":1,"state":"disabled"}"#;

        for result in [
            Ok("merged".to_string()),
            Err("merge failed at the landing boundary".to_string()),
        ] {
            let attempt_id = journal_policy_gate_event(
                &db,
                &cairn_core_base::merge_requests::context::LandingSubject::from(&context),
                "policy_disabled",
                policy,
                None,
                None,
            )
            .await
            .unwrap();
            journal_merge_attempt_outcome(
                &db,
                MergeAttemptJournal {
                    attempt_id: &attempt_id,
                    project_id: "project",
                    merge_request_id: Some("mr"),
                    job_id: "job",
                    target_ref: "main",
                    source_ref: "feature",
                    policy_json: policy,
                },
                &result,
                None,
            )
            .await
            .unwrap();

            let rows = journal_rows(&db, &attempt_id).await;
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].0, 0);
            assert_eq!(rows[0].2, "policy_disabled");
            assert_eq!(rows[1].0, 1);
            assert_ne!(rows[0].1, rows[1].1, "events have immutable identities");
            match &result {
                Ok(_) => {
                    assert_eq!(rows[1].2, "succeeded");
                    assert_eq!(rows[1].3, None);
                }
                Err(error) => {
                    assert_eq!(rows[1].2, "failed");
                    assert_eq!(rows[1].3.as_deref(), Some(error.as_str()));
                }
            }

            let update = db
                .execute(
                    "UPDATE merge_attempt_events SET state = 'failed'
                     WHERE attempt_id = ?1 AND sequence = 0",
                    (attempt_id.as_str(),),
                )
                .await;
            assert!(
                update.is_err(),
                "the journal must reject mutation of an appended event"
            );
            assert_eq!(journal_rows(&db, &attempt_id).await, rows);
        }
    }

    const DISABLED: &str = r#"{"version":1,"state":"disabled"}"#;

    fn attempt_journal(attempt_id: &str) -> MergeAttemptJournal<'_> {
        MergeAttemptJournal {
            attempt_id,
            project_id: "project",
            merge_request_id: Some("mr"),
            job_id: "job",
            target_ref: "main",
            source_ref: "feature",
            policy_json: DISABLED,
        }
    }

    async fn landed_attempt(db: &LocalDb, landing: &str) -> (String, PublishedLanding) {
        let attempt_id = journal_policy_gate_event(
            db,
            &cairn_core_base::merge_requests::context::LandingSubject::from(&merge_context(false)),
            "policy_disabled",
            DISABLED,
            None,
            None,
        )
        .await
        .unwrap();
        let publication = super::super::landing_record::Publication {
            target_branch: "main".into(),
            expected_old: "t".repeat(40),
            target_before: "t".repeat(40),
            landing_commit: landing.to_string(),
            landing_tree: "e".repeat(40),
            source_branch: "feature".into(),
            source_before: "h".repeat(40),
            source_after: landing.to_string(),
            shape: super::super::landing_record::PublicationShape::Squash,
            merge_parent: None,
        };
        let publication_id = format!("{attempt_id}-publication-1");
        super::super::landing_record::journal_publication_intent(
            db,
            &attempt_journal(&publication_id),
            &publication,
            None,
        )
        .await
        .unwrap();
        let published = PublishedLanding {
            publication,
            _driving: super::super::default_landing::PublicationInFlight::enter(
                db,
                &publication_id,
            )
            .unwrap(),
            attempt_id: publication_id,
            recording_pending: None,
        };
        db.execute(
            "UPDATE merge_requests SET status = 'merged', merged_commit = ?1 WHERE id = 'mr'",
            params![landing],
        )
        .await
        .unwrap();
        (attempt_id, published)
    }

    async fn settle_by_recovery(db: &LocalDb, publication_id: &str, landed: &str) {
        journal_merge_attempt_event(
            db,
            &attempt_journal(publication_id),
            2,
            "succeeded",
            &JournalEntry {
                detail: Some(
                    serde_json::json!({"reconciled": true, "landedCommit": landed}).to_string(),
                ),
                ..JournalEntry::default()
            },
        )
        .await
        .unwrap();
    }

    fn states(rows: &[(i64, String, String, Option<String>)]) -> Vec<(i64, &str)> {
        rows.iter()
            .map(|(sequence, _, state, _)| (*sequence, state.as_str()))
            .collect()
    }

    #[tokio::test]
    async fn a_landed_merge_journals_its_publication_then_its_attempt() {
        let db = merge_journal_test_db().await;
        let landing = "l".repeat(40);
        let (attempt_id, published) = landed_attempt(&db, &landing).await;
        let publication_id = published.attempt_id.clone();

        let reply = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await;

        assert_eq!(reply, Ok("PR merged successfully".to_string()));
        let publication_rows = journal_rows(&db, &publication_id).await;
        assert_eq!(
            states(&publication_rows),
            [(1, "executing"), (2, "succeeded")]
        );
        assert_eq!(publication_rows[1].3, None);
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
        assert!(
            super::super::default_landing::PublicationInFlight::enter(&db, &publication_id).is_ok(),
            "the publication is no longer driven once its outcome is journaled"
        );
    }

    #[tokio::test]
    async fn an_accepted_origin_landing_with_pending_recording_keeps_its_intent() {
        let db = merge_journal_test_db().await;
        let landing = "l".repeat(40);
        let (attempt_id, mut published) = landed_attempt(&db, &landing).await;
        let publication_id = published.attempt_id.clone();
        published.recording_pending = Some("store recording unavailable".to_string());
        let reply = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await
        .expect("accepted origin landing cannot become a refusal");
        assert!(reply.contains("store recording unavailable"), "{reply}");
        assert_eq!(
            states(&journal_rows(&db, &publication_id).await),
            [(1, "executing")]
        );
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
        assert!(
            super::super::default_landing::PublicationInFlight::enter(&db, &publication_id).is_ok()
        );
    }

    #[tokio::test]
    async fn a_publication_recovery_already_settled_as_this_landing_does_not_fail_the_merge() {
        let db = merge_journal_test_db().await;
        let landing = "l".repeat(40);
        let (attempt_id, published) = landed_attempt(&db, &landing).await;
        let publication_id = published.attempt_id.clone();
        settle_by_recovery(&db, &publication_id, &landing).await;
        let settled = journal_rows(&db, &publication_id).await;

        let reply = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await;

        assert_eq!(reply, Ok("PR merged successfully".to_string()));
        assert_eq!(
            journal_rows(&db, &publication_id).await,
            settled,
            "recovery's outcome stands"
        );
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
    }

    #[tokio::test]
    async fn a_publication_settled_as_a_different_landing_is_surfaced() {
        let db = merge_journal_test_db().await;
        let (landing, other) = ("l".repeat(40), "m".repeat(40));
        let (attempt_id, published) = landed_attempt(&db, &landing).await;
        settle_by_recovery(&db, &published.attempt_id, &other).await;

        let error = journal_merge_outcomes(
            &db,
            attempt_journal(&attempt_id),
            Some(published),
            Ok("PR merged successfully".to_string()),
            None,
            true,
        )
        .await
        .expect("journal disagreement cannot undo a landed merge");

        assert!(error.contains(&landing), "{error}");
        assert!(error.contains(&other), "{error}");
        assert_eq!(
            states(&journal_rows(&db, &attempt_id).await),
            [(0, "policy_disabled"), (1, "succeeded")]
        );
    }

    #[tokio::test]
    async fn policy_refusal_is_a_truthful_terminal_sequence_zero_event() {
        let db = merge_journal_test_db().await;
        let context = merge_context(false);
        let policy = r#"{"version":2,"state":"enabled"}"#;
        let detail = "stored policy unavailable";

        let attempt_id = journal_policy_gate_event(
            &db,
            &cairn_core_base::merge_requests::context::LandingSubject::from(&context),
            "policy_unavailable",
            policy,
            None,
            Some(detail),
        )
        .await
        .unwrap();

        let rows = journal_rows(&db, &attempt_id).await;
        assert_eq!(
            rows,
            vec![(
                0,
                attempt_id,
                "policy_unavailable".to_string(),
                Some(detail.to_string()),
            )],
            "a refusal is terminal at the gate and must not claim execution"
        );
    }

    #[test]
    fn human_base_merge_policy_gates_only_the_actual_base_crossing() {
        let disabled =
            HumanBaseMergePolicyReadState::from_stored(r#"{"version":1,"state":"disabled"}"#);
        assert_eq!(
            enforce_human_base_merge_policy(&disabled, true),
            BaseMergeGate::Disabled
        );

        let enabled = HumanBaseMergePolicyReadState::from_stored(
            r#"{"version":1,"state":"enabled","approval_enrollment_id":"cae_1"}"#,
        );
        assert_eq!(
            enforce_human_base_merge_policy(&enabled, true),
            BaseMergeGate::RequiresHumanApproval {
                enrollment_id: "cae_1".to_string()
            }
        );
        assert_eq!(
            enforce_human_base_merge_policy(&enabled, false),
            BaseMergeGate::NotApplicable
        );

        for stored in [
            r#"{"version":1,"state":"enabled"}"#,
            r#"{"version":2,"state":"enabled"}"#,
        ] {
            let unavailable = HumanBaseMergePolicyReadState::from_stored(stored);
            let BaseMergeGate::Unavailable(refusal) =
                enforce_human_base_merge_policy(&unavailable, true)
            else {
                panic!("{stored} must refuse");
            };
            assert!(refusal.contains("policy is unavailable"), "{refusal}");
            assert_eq!(
                enforce_human_base_merge_policy(&unavailable, false),
                BaseMergeGate::NotApplicable
            );
        }
    }

    fn merge_context(is_workspace: bool) -> MergeMrContext {
        MergeMrContext {
            mr: MrContext {
                mr_id: "mr".to_string(),
                pr_url: String::new(),
                github_pr_number: None,
                repo_path: "/tmp/repo".to_string(),
                job_id: "job".to_string(),
                is_local: false,
                project_id: "project".to_string(),
                issue_id: None,
            },
            issue_id: Some("issue".to_string()),
            default_branch: "main".to_string(),
            project_id: "project".to_string(),
            target_branch: "main".to_string(),
            source_branch: "feature".to_string(),
            title: "PR".to_string(),
            is_workspace,
        }
    }

    #[test]
    fn effective_merge_method_defaults_squash_and_only_forces_merge_for_workspace() {
        assert_eq!(
            effective_merge_method(&merge_context(false), Some("merge".to_string())),
            "merge"
        );
    }

    #[test]
    #[allow(clippy::single_element_loop)]
    fn a_remote_default_landing_takes_only_squash_and_refuses_other_methods_by_name() {
        let mut remote = merge_context(false);
        remote.mr.github_pr_number = Some(7);
        assert_eq!(
            default_landing_method(&remote, "main", None, false).unwrap(),
            "squash"
        );
        for method in ["merge", "upstream-merge"] {
            let refused = default_landing_method(&remote, "main", Some(method.to_string()), false)
                .expect_err("a non-squash remote default landing is refused");
            assert!(refused.contains(method), "{refused}");
        }

        for asked in [None, Some("squash"), Some("upstream-merge")] {
            assert_eq!(
                default_landing_method(&remote, "main", asked.map(str::to_string), true).unwrap(),
                "upstream-merge"
            );
        }
        default_landing_method(&remote, "main", Some("merge".to_string()), true)
            .expect_err("the sync issue's pull request takes no other method");

        let mut local = merge_context(false);
        local.mr.is_local = true;
        assert_eq!(
            default_landing_method(&local, "main", None, false).unwrap(),
            "squash"
        );
        let mut local_ws = merge_context(true);
        local_ws.mr.is_local = true;
        assert_eq!(
            default_landing_method(&local_ws, "main", Some("squash".to_string()), false).unwrap(),
            "merge",
            "a workspace PR forces a preserve landing even when squash is requested"
        );
    }

    #[test]
    fn is_remote_default_landing_only_for_remote_default_branch_pr() {
        let mut ctx = merge_context(false);
        ctx.mr.github_pr_number = Some(7);
        assert!(is_remote_default_landing(&ctx, "main"));

        let mut local = ctx.clone();
        local.mr.github_pr_number = None;
        assert!(!is_remote_default_landing(&local, "main"));
        let mut is_local = ctx.clone();
        is_local.mr.is_local = true;
        assert!(!is_remote_default_landing(&is_local, "main"));

        let mut child = ctx.clone();
        child.target_branch = "agent/cairn-1-coordinator-0".to_string();
        assert!(!is_remote_default_landing(&child, "main"));

        let mut workspace = ctx.clone();
        workspace.is_workspace = true;
        assert!(!is_remote_default_landing(&workspace, "main"));

        let mut staging = ctx.clone();
        staging.target_branch = "staging".to_string();
        assert!(is_remote_default_landing(&staging, "staging"));
        assert!(!is_remote_default_landing(&staging, "main"));
    }

    #[test]
    fn main_checkout_dirty_gate_allows_only_regenerable_lockfile_churn() {
        use cairn_core_base::services::testing::MockGitClient;

        let mut clean = MockGitClient::new();
        clean.expect_status().returning(|_| Ok(String::new()));
        assert!(assert_main_checkout_clean_for_default_merge(&clean, "/repo", "main").is_ok());

        let mut lockfile_only = MockGitClient::new();
        lockfile_only
            .expect_status()
            .returning(|_| Ok(" M src-tauri/Cargo.lock".to_string()));
        assert!(
            assert_main_checkout_clean_for_default_merge(&lockfile_only, "/repo", "main").is_ok()
        );

        let mut real_edit = MockGitClient::new();
        real_edit
            .expect_status()
            .returning(|_| Ok(" M src-tauri/Cargo.lock\n M src/lib.rs".to_string()));
        let error =
            assert_main_checkout_clean_for_default_merge(&real_edit, "/repo", "main").unwrap_err();
        assert!(error.contains("src/lib.rs"), "{error}");
        assert!(!error.contains("src-tauri/Cargo.lock"), "{error}");
    }

    #[tokio::test]
    async fn a_submitted_head_declaring_no_checks_lands_and_an_unreadable_contract_refuses() {
        use cairn_core::internal::execution::checks_status::projection_testing::{
            submitted_node, HeadConfig, UNPARSEABLE_CONFIG,
        };
        for (config, lands) in [
            (HeadConfig::InTree(None), true),
            (HeadConfig::Workspace(None), true),
            (HeadConfig::InTree(Some(UNPARSEABLE_CONFIG)), false),
        ] {
            let Some(node) = submitted_node(config).await else {
                return;
            };
            let expected = if lands {
                Ok(node.head.clone())
            } else {
                Err(HeadRefusal::Unread(
                    "the check ledger could not be read, so the submitted head's gate checks are \
                     unproven"
                        .to_string(),
                ))
            };
            assert_eq!(
                submitted_landing_head(&node.orch, &node.db, "job-a", "project-a", "mr-a").await,
                Some(expected)
            );
        }
    }
}
