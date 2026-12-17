//! Approval-gated execution and recovery for PR landings.

use std::sync::Arc;

use cairn_core::github::api;
use cairn_core::github::credentials::get_owner_repo;
use cairn_core::internal::orchestrator::landing::record::{comment_on_issue, insert_allocations};
use cairn_core::internal::orchestrator::landing::request_branch::LANDING_RESERVATION_WAIT;
use cairn_core::internal::orchestrator::landing::store_merge::prepared_landing_holds;
use cairn_core::internal::orchestrator::{BranchReservation, Orchestrator};
use cairn_core::merge_requests::context::{LandingSubject, MergeMrContext};
use cairn_core::merge_requests::landing_journal::PublicationOutcome;
use cairn_core::security::broker::github::installation_authority;
use cairn_core_base::landing::Publication;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

use super::human_approval::{
    self, approval_strategy, gate_checks, Ceremony, Execution, LandedShape, LandingEvidence,
    LandingWorld, Observation, SystemClock,
};
use super::merge::MergeAttemptJournal;

pub(super) use cairn_core::internal::orchestrator::landing::transaction::*;
#[cfg(test)]
pub(super) use cairn_core::merge_requests::landing_journal::PublicationInFlight;
pub(super) use cairn_core::merge_requests::landing_journal::PublishedLanding;

// ─── The approval-gated landing ────────────────────────────────────────────────────────

/// What an approval-gated landing needs beyond an ordinary one.
pub(super) struct ApprovalGate<'a> {
    pub db: &'a LocalDb,
    pub enrollment_id: &'a str,
    pub description: Option<String>,
    pub attempt: MergeAttemptJournal<'a>,
    /// The submitted head the source must be before preparation, for a
    /// submission-gated agent merge.
    pub submitted_head: Option<&'a str>,
}

/// Land on the default branch only on the selected phone's approval of exactly
/// this act. The full prepare-and-prospect loop runs, but the landing executes
/// once: an approval binds one act, so a moved coordinate ends the attempt
/// rather than retrying it. Returns a notice when the landing could not yet be
/// proven to the approvals service.
pub(super) async fn land_on_default_with_approval(
    orch: &Orchestrator,
    job_id: &str,
    merge_context: &MergeMrContext,
    method: &str,
    gate: ApprovalGate<'_>,
) -> Result<(DefaultLanding, Option<String>), String> {
    let journal = human_approval::AttemptJournal::new(gate.db, gate.attempt, 1);
    let credential = match cairn_core_base::api::runner_credential() {
        Ok(credential) => credential,
        Err(error) => {
            journal
                .append(
                    cairn_common::approvals::ApprovalOutcome::PolicyUnavailable,
                    super::merge::JournalEntry {
                        detail: Some(error.clone()),
                        ..Default::default()
                    },
                )
                .await?;
            return Err(format!(
                "Refusing to merge into the project base branch: the approval phone cannot be \
                 asked because this runner has no approvals credential ({error})."
            ));
        }
    };
    let client = cairn_core::approvals_client::ApprovalsClient::new(
        &*orch.services.http,
        orch.approval_keys.clone(),
        orch.runtime_admission_api_config(),
        credential,
    );
    let mut world =
        match GatedLanding::new(orch, job_id, merge_context, method, gate.attempt.attempt_id) {
            Ok(world) => GatedLanding {
                submitted_head: gate.submitted_head.map(str::to_string),
                ..world
            },
            Err(refusal) => {
                journal
                    .append(
                        cairn_common::approvals::ApprovalOutcome::Failed,
                        super::merge::JournalEntry {
                            detail: Some(refusal.clone()),
                            ..Default::default()
                        },
                    )
                    .await?;
                return Err(refusal);
            }
        };
    let ceremony = Ceremony {
        client: &client,
        journal: &journal,
        clock: &SystemClock,
        enrollment_id: gate.enrollment_id,
        project_id: &merge_context.project_id,
        attempt_id: gate.attempt.attempt_id,
        job_id,
        title: Some(merge_context.title.clone()),
        description: gate.description,
    };
    let approved = ceremony.run(&mut world).await?;
    let notice = (!approved.proven).then(|| {
        "The merge landed, but whether it is exactly the approved merge is not yet proven; the \
         approval stays unsettled until Cairn reconciles it."
            .to_string()
    });
    Ok((approved.landing, notice))
}

/// The default-branch landing as the approval ceremony drives it.
struct GatedLanding<'a> {
    orch: &'a Orchestrator,
    job_id: &'a str,
    merge_context: LandingSubject,
    method: &'a str,
    store: Store,
    owner: String,
    repo: String,
    prospect: Option<Prospect>,
    /// Whether the observed merge result's diff is previewable, for the
    /// adoption metric; `None` when it could not be judged.
    preview_relevant: Option<bool>,
    /// The configuration notice judged on the observed merge result.
    config_notice: Option<String>,
    /// The approval attempt, which names the landing pin.
    attempt_id: &'a str,
    /// The submitted head the source must be before preparation. Checked at
    /// observation; execution rebuilds from the observed preparation and
    /// requires the approved tree, so it lands the same source.
    submitted_head: Option<String>,
}

impl<'a> GatedLanding<'a> {
    fn new(
        orch: &'a Orchestrator,
        job_id: &'a str,
        merge_context: &'a MergeMrContext,
        method: &'a str,
        attempt_id: &'a str,
    ) -> Result<Self, String> {
        if method == UPSTREAM_MERGE_METHOD {
            return Err(format!(
                "Refusing to merge `{}` into the project base branch: it is the project's Sync \
                 with upstream pull request, which lands as a two-parent merge with upstream, \
                 and the approval ceremony does not yet support merge-shaped landings. Nothing \
                 was asked or landed.",
                merge_context.source_branch
            ));
        }
        let (owner, repo) = get_owner_repo(&merge_context.mr.repo_path).map_err(|error| {
            format!(
                "Refusing to merge into the project base branch: approval needs the project's \
                 GitHub repository, and it could not be resolved ({error})."
            )
        })?;
        Ok(Self {
            orch,
            job_id,
            merge_context: LandingSubject::from(merge_context),
            method,
            store: store_of(orch, &LandingSubject::from(merge_context)),
            owner,
            repo,
            prospect: None,
            preview_relevant: None,
            config_notice: None,
            attempt_id,
            submitted_head: None,
        })
    }

    fn remote(&self) -> bool {
        !self.merge_context.is_local
    }
}

/// The approval route of a landing published to origin by a leased
/// fast-forward of its target, whose evidence is origin's target history.
const ORIGIN_ROUTE: &str = "origin";

impl LandingWorld for GatedLanding<'_> {
    type Landing = DefaultLanding;

    fn route(&self) -> &'static str {
        if self.remote() {
            ORIGIN_ROUTE
        } else {
            "store"
        }
    }

    async fn observe(&mut self) -> Result<Observation, String> {
        let source = self.merge_context.source_branch.as_str();
        let target = self.merge_context.target_branch.as_str();
        // Held only while preparing: the approval wait that follows may take
        // minutes, and `execute` reserves again and compares.
        let reservation = self
            .orch
            .reserve_branches(
                &self.store.path,
                &[source, target],
                &format!("approval prospect for {source}"),
                LANDING_RESERVATION_WAIT,
            )
            .await?;
        let reservation = Arc::new(reservation);
        // Protect only this computation. Approval waiting retains neither a
        // reclamation lease nor writer authority; execute computes again.
        let _lease = object_lease(&self.store, &self.merge_context)?;
        let mut prospect = None;
        for attempt in 0..MAX_LANDING_ATTEMPTS {
            super::merge_metrics::landing_attempt();
            // Origin is read up front: a lease refused after the approval
            // voids the approval itself, which costs far more than a fetch.
            match prepare_prospect(
                self.orch,
                self.job_id,
                &self.merge_context,
                self.method,
                &self.store,
                &reservation,
                OriginRead::Fetch,
            )
            .await?
            {
                Built::Ready(ready) => {
                    submitted_head_holds(
                        source,
                        &ready.prepared.head_before,
                        self.submitted_head.as_deref(),
                    )?;
                    prospect = Some(*ready);
                    break;
                }
                Built::Moved(moved) => log::info!(
                    "approval landing: the prepared coordinate of `{source}` moved (attempt {}): \
                     {moved}",
                    attempt + 1
                ),
                Built::BaseMoved(why) => return Err(why),
            }
        }
        drop(reservation);
        let prospect = prospect.ok_or_else(|| {
            format!(
                "`{source}` or its target kept moving while the landing was prepared, \
                 {MAX_LANDING_ATTEMPTS} times; nothing was asked or landed"
            )
        })?;
        self.preview_relevant =
            validate_prospect(self.orch, &self.store, &self.merge_context, &prospect).await?;
        // Judged on the merge result the approval binds; execute lands exactly
        // that tree or refuses.
        self.config_notice =
            cairn_core::internal::orchestrator::landing::config_preflight::preflight_landing_config(
                self.orch,
                &self.merge_context,
                &prospect.prepared.base_commit,
                &prospect.merge.commit_id,
            )
            .await?;
        let strategy = approval_strategy(self.method, false)?;
        // Everything below runs with no store lock held.
        let auth = installation_authority(&self.orch.db.local, &self.owner).await?;
        let repository =
            api::fetch_repository(&*self.orch.services.http, &auth, &self.owner, &self.repo)
                .await
                .map_err(|error| format!("the repository could not be read: {error}"))?;
        let (source_tip, target_tip) = (
            prospect.prepared.head_after.clone(),
            prospect.prepared.base_commit.clone(),
        );
        let source_message = jj_log(
            &self.store,
            &source_tip,
            "description",
            "jj log description",
        )?;
        let count = jj_log(
            &self.store,
            &format!("{target_tip}..{source_tip}"),
            "commit_id ++ \"\\n\"",
            "jj log source range",
        )?
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();
        let source_commit_count = u32::try_from(count)
            .ok()
            .filter(|count| *count >= 1)
            .ok_or_else(|| {
                format!("`{source}` has no commits to merge that the base does not already hold")
            })?;
        let merge_base_oid = cairn_core_base::jj::revset_commit_checked(
            &self.store.jj,
            &self.store.path,
            &format!("heads(::{target_tip} & ::{source_tip})"),
        )?;
        let statuses =
            cairn_core::execution::checks_status::node_check_statuses(self.orch, self.job_id).await;
        let observation = Observation {
            repository_id: repository.id.to_string(),
            repository_name: repository.full_name,
            target_ref: format!("refs/heads/{}", self.merge_context.target_branch),
            target_oid: target_tip,
            source_ref: format!("refs/heads/{source}"),
            source_oid: source_tip.clone(),
            source_message,
            source_commit_count,
            merge_base_oid,
            // Approval binds the tree. Execution recomputes detached objects
            // after the wait, without retaining a reclamation lease through it.
            candidate_oid: None,
            result_tree_oid: prospect.merge.tree_hash.clone(),
            strategy,
            // Nothing deletes the source branch: worktree teardown owns it.
            deletes_branch: false,
            checks: gate_checks(statuses.as_deref(), &source_tip),
        };
        self.prospect = Some(prospect);
        Ok(observation)
    }

    async fn execute(&mut self, approved: &Observation) -> Execution<DefaultLanding> {
        let config_notice = self.config_notice.take();
        let Some(prospect) = self.prospect.take() else {
            return Execution::Refused("the landing was never observed".to_string());
        };
        let source = self.merge_context.source_branch.as_str();
        let target = self.merge_context.target_branch.as_str();
        let store = &self.store;
        let reservation = match self
            .orch
            .reserve_branches(
                &store.path,
                &[source, target],
                &format!("approved landing {source} on {target}"),
                LANDING_RESERVATION_WAIT,
            )
            .await
        {
            Ok(reservation) => reservation,
            Err(error) => return Execution::Refused(error),
        };
        let reservation = Arc::new(reservation);
        let _lease = match object_lease(store, &self.merge_context) {
            Ok(lease) => lease,
            Err(error) => return Execution::Refused(error),
        };
        // ── The final comparison and the local landing, under the store lock ──
        let wait = super::merge_metrics::time(super::merge_metrics::Phase::LockWait);
        let guard = self
            .orch
            .acquire_jj_store_lock(
                &store.path,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                format!("approved landing {source} on {target}"),
            )
            .await;
        drop(wait);
        // The approval binds the prepared coordinate: it must still hold in
        // full (source, target and the relationship). Origin's target is held
        // to it by the publication's lease.
        let moved = coordinate_moved(store, &self.merge_context, &prospect.prepared);
        let holds = match prepared_landing_holds(
            self.orch,
            &self.merge_context,
            &prospect.prepared,
            &guard,
        )
        .await
        {
            Ok(holds) => holds,
            Err(error) => return Execution::Refused(error),
        };
        if moved.is_some()
            || !holds
            || approved.source_oid != prospect.prepared.head_after
            || approved.target_oid != prospect.prepared.base_commit
        {
            return Execution::BoundStateChanged {
                observed: serde_json::json!({
                    "sourceOid": cairn_core_base::jj::bookmark_commit(&store.jj, &store.path, source),
                    "targetOid": cairn_core_base::jj::bookmark_commit(&store.jj, &store.path, target),
                    "moved": moved,
                }),
            };
        }
        // The approval wait owns no reclamation lease. Recompute from the
        // still-exact prepared source, on another unpublished index, rather
        // than depending on an unattached object surviving that wait.
        let prospect = match build_prospect(
            self.orch,
            &self.merge_context,
            self.method,
            store,
            prospect.prepared.clone(),
            &guard,
            &reservation,
        )
        .await
        {
            Ok(Built::Ready(prospect)) if prospect.merge.tree_hash == approved.result_tree_oid => {
                prospect
            }
            Ok(Built::Ready(prospect)) => {
                return Execution::BoundStateChanged {
                    observed: serde_json::json!({ "resultTreeOid": prospect.merge.tree_hash }),
                }
            }
            Ok(Built::Moved(moved) | Built::BaseMoved(moved)) => {
                return Execution::BoundStateChanged {
                    observed: serde_json::json!({ "moved": moved }),
                }
            }
            Err(error) => return Execution::Refused(error),
        };
        let head = approved.source_oid.clone();
        let commit = prospect.merge.commit_id.clone();
        let publication = Publication {
            target_branch: target.to_string(),
            expected_old: approved.target_oid.clone(),
            target_before: approved.target_oid.clone(),
            landing_commit: commit.clone(),
            landing_tree: approved.result_tree_oid.clone(),
            source_branch: source.to_string(),
            source_before: prospect.prepared.head_after.clone(),
            source_after: commit.clone(),
            shape: publication_shape(self.method),
            merge_parent: None,
        };
        let db = match cairn_core_base::routing::owning_db_for_project(
            &self.orch.db,
            &self.merge_context.project_id,
        )
        .await
        {
            Ok(db) => db,
            Err(error) => {
                return Execution::Refused(error.to_string());
            }
        };
        let publication_id = format!("{}-publication-1", self.attempt_id);
        let policy = match db.query_opt_text(
            "SELECT policy_json FROM merge_attempt_events WHERE attempt_id = ?1 ORDER BY sequence LIMIT 1",
            params![self.attempt_id],
        ).await {
            Ok(Some(policy)) => policy,
            Ok(None) => { return Execution::Refused("approval policy event is missing".to_string()); }
            Err(error) => { return Execution::Refused(error.to_string()); }
        };
        let publication_journal = MergeAttemptJournal {
            attempt_id: &publication_id,
            project_id: &self.merge_context.project_id,
            merge_request_id: self.merge_context.merge_request_id(),
            job_id: self.job_id,
            target_ref: target,
            source_ref: source,
            policy_json: &policy,
        };
        let published = match super::landing_record::begin_landing_publication(
            &db,
            &publication_journal,
            publication.clone(),
            !self.remote(),
            self.preview_relevant,
        )
        .await
        {
            Ok(published) => published,
            Err(error) => {
                return Execution::Refused(error);
            }
        };
        let landed = |commit: String,
                      reservation: Arc<BranchReservation>,
                      recording_pending: Option<String>| Execution::Landed {
            commit: commit.clone(),
            approved_head: head.clone(),
            landing: DefaultLanding {
                landed_commit: Some(commit),
                judged_source: Some(prospect.prepared.head_before.clone()),
                plan: prospect.plan.clone(),
                config_notice: config_notice.clone(),
                published: Some(PublishedLanding {
                    recording_pending,
                    ..published.clone()
                }),
                reservation: Some(reservation),
            },
        };
        if !self.remote() {
            // The durable intent precedes the first live coordinate change.
            let moves = [
                (target, approved.target_oid.as_str(), commit.as_str()),
                (
                    source,
                    prospect.prepared.head_after.as_str(),
                    commit.as_str(),
                ),
            ];
            let installed = guard.blocking_phase("install local landing", || {
                advance_landing_bookmarks(store, &moves)
            });
            if let Err(error) = installed {
                return Execution::Refused(error);
            }
            let heads = landed_heads(target, &commit, source, &prospect.prepared.head_after);
            if let Err(error) =
                project_landing_heads(&db, &self.merge_context.project_id, &heads).await
            {
                log::warn!("approval landing: {error}");
            }
            if let Err(error) =
                repoint_landed_children(self.orch, &self.merge_context, &guard).await
            {
                log::warn!("approval landing: {error}");
            }
            return landed(commit, reservation, None);
        }
        // Pin the immutable candidate; both live refs still name preparation.
        let repo_path = self.merge_context.repo_path.as_str();
        if let Err(error) = pin_landing(repo_path, self.attempt_id, &commit) {
            return Execution::Refused(error);
        }
        // The exact publication intent also keeps recording failure recoverable
        // after the ceremony itself has truthfully settled the transport.
        if let Err(error) = reservation_covers(&reservation, store, &self.merge_context) {
            unpin_landing(repo_path, self.attempt_id);
            return Execution::Refused(error);
        }
        let (guard, publish) = publish_released(
            self.orch,
            store,
            &self.merge_context,
            guard,
            &reservation,
            &publication,
            PublishRefs::Target,
        )
        .await;
        // The store holds the outcome now; nothing below restores operations.
        // Only an unknown outcome keeps the pin, for recovery.
        if !matches!(publish, Publish::Unknown(_)) {
            unpin_landing(repo_path, self.attempt_id);
        }
        let execution = match publish {
            Publish::Accepted { unconfirmed } => {
                if let Some(error) = unconfirmed.as_deref() {
                    log::warn!(
                        "approval landing: origin accepted {commit} for `{target}`, but \
                         recording it in the store did not complete: {error}"
                    );
                }
                landed(commit, reservation, unconfirmed)
            }
            Publish::TargetMoved { observed, error } => {
                let _ = super::landing_record::journal_publication_outcome(
                    &db,
                    &publication_journal,
                    &publication,
                    &PublicationOutcome::TargetMoved {
                        observed: observed.clone(),
                    },
                )
                .await;
                log::info!("approval landing: {error}");
                Execution::BoundStateChanged {
                    observed: serde_json::json!({ "targetOid": observed }),
                }
            }
            Publish::Refused(error) => {
                let _ = super::landing_record::journal_publication_outcome(
                    &db,
                    &publication_journal,
                    &publication,
                    &PublicationOutcome::Refused(error.clone()),
                )
                .await;
                Execution::Refused(error)
            }
            Publish::Unknown(reason) => Execution::Unknown {
                reason,
                approved_head: Some(head),
            },
        };
        drop(guard);
        execution
    }

    async fn landed_shape(&self, commit: &str) -> Result<LandedShape, String> {
        if !self.remote() {
            return store_commit_shape(&self.store, commit);
        }
        let auth = installation_authority(&self.orch.db.local, &self.owner).await?;
        let shape = api::fetch_commit_shape(
            &*self.orch.services.http,
            &auth,
            &self.owner,
            &self.repo,
            commit,
        )
        .await?;
        Ok(LandedShape {
            parents: shape.parents,
            tree: shape.tree,
        })
    }
}

/// Reconcile every approved merge whose outcome was never settled: prove it
/// landed, find definitive evidence it did not, or leave it `indeterminate`.
/// Runs at startup and on a slow timer; an attempt still running in this
/// process is left to the call driving it.
pub async fn reconcile_approved_merges(orch: &Orchestrator) {
    let db = &orch.db.local;
    let attempts = match human_approval::unsettled_attempts(db).await {
        Ok(attempts) => attempts,
        Err(error) => {
            log::warn!("approval reconciliation: {error}");
            return;
        }
    };
    if attempts.is_empty() {
        return;
    }
    let credential = match cairn_core_base::api::runner_credential() {
        Ok(credential) => credential,
        Err(error) => {
            log::warn!(
                "approval reconciliation: {} unsettled approved merge(s) wait: {error}",
                attempts.len()
            );
            return;
        }
    };
    let client = cairn_core::approvals_client::ApprovalsClient::new(
        &*orch.services.http,
        orch.approval_keys.clone(),
        orch.runtime_admission_api_config(),
        credential,
    );
    for attempt in attempts {
        let evidence = landing_evidence(orch, &attempt).await;
        match human_approval::settle_attempt(db, &client, &attempt, &evidence).await {
            Ok(Some(outcome)) => log::info!(
                "approval reconciliation: merge attempt {} settled as {outcome:?}",
                attempt.attempt_id
            ),
            Ok(None) => {}
            Err(error) => log::warn!(
                "approval reconciliation: merge attempt {}: {error}",
                attempt.attempt_id
            ),
        }
    }
}

async fn landing_evidence(
    orch: &Orchestrator,
    attempt: &human_approval::UnsettledAttempt,
) -> LandingEvidence {
    if attempt.mutation_issued == Some(false) {
        return LandingEvidence::DefinitelyNotLanded(
            "the attempt recorded that no mutation was issued".to_string(),
        );
    }
    let context = match cairn_core::merge_requests::context::resolve_merge_mr_context_for_job(
        &orch.db.local,
        &attempt.job_id,
    )
    .await
    {
        Ok(context) => context,
        Err(error) => return LandingEvidence::Unknown(error),
    };
    if attempt.route == ORIGIN_ROUTE {
        // Published by a leased fast-forward: GitHub's merged flag says
        // nothing about it. Origin's target history is the evidence.
        return super::landing_record::remote_target_evidence(
            orch,
            &context.mr.repo_path,
            &context.target_branch,
            &attempt.intent.target_oid,
            attempt.intent.result_tree_oid.as_deref(),
        )
        .await;
    }
    // Attempts made before landings left GitHub's merge API.
    if attempt.route == "github" {
        let Some(pr_number) = context.mr.github_pr_number else {
            return LandingEvidence::Unknown("the pull request has no number".to_string());
        };
        let Ok((owner, repo)) = get_owner_repo(&context.mr.repo_path) else {
            return LandingEvidence::Unknown("the repository is unresolvable".to_string());
        };
        let auth = match installation_authority(&orch.db.local, &owner).await {
            Ok(auth) => auth,
            Err(error) => return LandingEvidence::Unknown(error),
        };
        let http = &*orch.services.http;
        let state = match api::fetch_pr_merge_state(http, &auth, &owner, &repo, pr_number).await {
            Ok(state) => state,
            Err(error) => return LandingEvidence::Unknown(error),
        };
        let pr = human_approval::PullRequestState {
            merged: state.merged,
            closed: state.state == "closed",
            head: Some(state.head.sha),
            merge_commit: state.merge_commit_sha,
        };
        let commit = match human_approval::github_attribution(&pr, attempt.bound_head()) {
            Ok(commit) => commit,
            Err(evidence) => return evidence,
        };
        return match api::fetch_commit_shape(http, &auth, &owner, &repo, &commit).await {
            Ok(shape) => LandingEvidence::Landed {
                commit,
                shape: LandedShape {
                    parents: shape.parents,
                    tree: shape.tree,
                },
            },
            Err(error) => LandingEvidence::Unknown(error),
        };
    }
    // The store fold runs in this process under the store lock and its jj
    // operation is atomic, so once no call is driving it the target either
    // advanced with this attempt's fold or did not.
    let store = store_of(orch, &LandingSubject::from(&context));
    let Some(tip) =
        cairn_core_base::jj::bookmark_commit(&store.jj, &store.path, &context.target_branch)
    else {
        return LandingEvidence::Unknown("the target bookmark is unreadable".to_string());
    };
    human_approval::store_evidence(&tip, &attempt.intent, |commit| {
        store_commit_shape(&store, commit)
    })
}

/// Record what a landing bound: one `landing_allocations` row per value, and a
/// comment on the issue saying what the branch landed as. Written only after
/// the landing succeeded; a failure is logged and never undoes the landing,
/// whose commit already says what it bound.
pub(super) async fn record_allocations(
    orch: &Orchestrator,
    db: &LocalDb,
    merge_context: &MergeMrContext,
    landed: &DefaultLanding,
) {
    if landed.plan.allocations.is_empty() {
        return;
    }
    insert_allocations(
        orch,
        &merge_context.project_id,
        merge_context.issue_id.as_deref(),
        &merge_context.source_branch,
        landed.landed_commit.as_deref(),
        &landed.plan,
    )
    .await;
    if let Some(issue_id) = merge_context.issue_id.as_deref() {
        let content = format!("Landed as {}.", landed.plan.summary());
        comment_on_issue(orch, db, issue_id, &content).await;
    }
}
