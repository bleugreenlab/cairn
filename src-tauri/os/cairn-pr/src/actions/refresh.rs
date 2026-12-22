use crate::publication::{
    classify_heads, probe_unbound_publication, publication_summary, short_commit, DiscoveredPr,
    HeadComparison, Publication, UnboundProbe, UNVERIFIED_VERDICT_NOTE,
};
use cairn_core::github::api;
use cairn_core::github::credentials::get_owner_repo_for_pr;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::merge_requests::helpers::{
    compute_checks_status, fetch_checks_via_api, fetch_pr_via_api, ParsedPrDetails,
};
#[cfg(test)]
use cairn_core::merge_requests::snapshot::{
    heads_differ_reason, HeadDivergence, RESOLVED_FRESHNESS_SECS,
};
use cairn_core::merge_requests::snapshot::{
    ConflictObservation, LandingFollowUp, ObservedResolution, PrSnapshot, UnboundFacts,
    UNRESOLVED_FRESHNESS_SECS,
};
use cairn_core::models::{Check, CheckState, MergeableState, PrCache, PrState};
use cairn_core::security::broker::github::installation_authority;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use super::resolution::{
    provenance_links, render_resolution_provenance, resolve_observed_pr_node,
    resolve_recorded_pr_node,
};
use cairn_core::merge_requests::conflict::{
    conflict_recovery_hint, format_conflicted_commits, unknown_conflict_note, SourceConflicts,
    StoreView,
};
use cairn_core::merge_requests::context::{
    db_error, load_mr_branches, resolve_mr_context_for_job, try_resolve_mr_context_for_job,
    MrContext, PrNodeResolution,
};

fn published_mergeable(
    github: MergeableState,
    diverged: bool,
    conflicts: &SourceConflicts,
) -> MergeableState {
    if diverged {
        return MergeableState::Unknown;
    }
    match conflicts {
        SourceConflicts::Unknown(_) => MergeableState::Unknown,
        _ if conflicts.tip_conflicted() => MergeableState::Conflicting,
        _ => github,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ProbePair {
    PullRequest { source: String, base: String },
    DivergedBranch { head: String, base: String },
    Unreadable(String),
}

fn probe_pair(
    heads: &HeadComparison,
    store_base: Option<String>,
    source_branch: &str,
    target_branch: &str,
) -> ProbePair {
    match (heads, store_base) {
        (HeadComparison::Equal(source), Some(base)) => ProbePair::PullRequest {
            source: source.clone(),
            base,
        },
        (HeadComparison::Divergent(divergence), Some(base)) => ProbePair::DivergedBranch {
            head: divergence.branch_head.clone(),
            base,
        },
        (HeadComparison::Unknown, _) => ProbePair::Unreadable(format!(
            "source and base pair not readable: GitHub reported no head for this pull \
             request, or the branch store could not read `{source_branch}`"
        )),
        (_, None) => ProbePair::Unreadable(format!(
            "source and base pair not readable: the branch store holds no readable \
             `{target_branch}` bookmark to probe against"
        )),
    }
}

fn settle_exact_pair(
    provider: MergeableState,
    provider_base: Option<&str>,
    base: &str,
    target_branch: &str,
    probe: &cairn_core::merge_requests::conflict_probe::CachedProbe,
) -> (MergeableState, SourceConflicts) {
    use cairn_core::merge_requests::conflict_probe::ProbeOutcome;
    let conflicts = probe.source_conflicts();
    if probe.outcome == ProbeOutcome::Conflicting {
        return (MergeableState::Conflicting, conflicts);
    }
    if provider_judged_base(provider_base, base) {
        return (provider, conflicts);
    }
    match probe.outcome {
        ProbeOutcome::Clean => (MergeableState::Mergeable, conflicts),
        _ if conflicts.unknown().is_some() => (provider, conflicts),
        _ => (
            provider,
            SourceConflicts::Unknown(provider_base_reason(
                provider_base,
                base,
                target_branch,
                probe.detail.as_deref(),
            )),
        ),
    }
}

// WHY: GitHub's `base.sha` moves only with the pull request, so its mergeable bit
// describes this pair only when it judged the same base.
fn provider_judged_base(provider_base: Option<&str>, base: &str) -> bool {
    provider_base == Some(base)
}

fn provider_base_reason(
    provider_base: Option<&str>,
    base: &str,
    target_branch: &str,
    detail: Option<&str>,
) -> String {
    let judged = match provider_base {
        Some(sha) => format!("judged this pull request against {}", short_commit(sha)),
        None => "reported no base for this pull request".to_string(),
    };
    format!(
        "provider base unknown: GitHub {judged}, not `{target_branch}` at {}, and the store's \
         own probe of that pair did not conclude ({})",
        short_commit(base),
        detail.unwrap_or("no detail was recorded"),
    )
}

#[derive(Debug, PartialEq, Eq)]
struct PersistedProjection {
    title: Option<String>,
    body: Option<String>,
    additions: Option<i32>,
    deletions: Option<i32>,
    changed_files: Option<i64>,
    checks_status: Option<String>,
    checks_json: Option<String>,
    github_state: Option<String>,
    github_review: Option<String>,
    github_mergeable: Option<String>,
    // WHY: the desktop reads `github_fetched_at = 0` as never populated, so an
    // unfetched row is written even when every other field matches.
    ever_fetched: bool,
}

async fn load_persisted_projection(
    db: &LocalDb,
    mr_id: &str,
) -> Option<(PersistedProjection, i64)> {
    let mr_id = mr_id.to_string();
    db.read(|conn| {
        let mr_id = mr_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT title, body, additions, deletions, checks_status, checks_json,
                            github_state, github_review, github_mergeable, github_fetched_at,
                            changed_files
                       FROM merge_requests WHERE id = ?1 LIMIT 1",
                    params![mr_id.as_str()],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let fetched_at = row.opt_i64(9)?.unwrap_or_default();
            Ok(Some((
                PersistedProjection {
                    title: row.opt_text(0)?,
                    body: row.opt_text(1)?,
                    additions: row.opt_i64(2)?.map(|v| v as i32),
                    deletions: row.opt_i64(3)?.map(|v| v as i32),
                    checks_status: row.opt_text(4)?,
                    checks_json: row.opt_text(5)?,
                    github_state: row.opt_text(6)?,
                    github_review: row.opt_text(7)?,
                    github_mergeable: row.opt_text(8)?,
                    changed_files: row.opt_i64(10)?,
                    ever_fetched: fetched_at > 0,
                },
                fetched_at,
            )))
        })
    })
    .await
    .ok()
    .flatten()
}

struct CacheWrite {
    changed: bool,
    fetched_at: i64,
}

async fn update_merge_request_github_cache(
    db: &LocalDb,
    mr_id: &str,
    pr_details: &ParsedPrDetails,
    checks: &[Check],
    checks_status: &Option<cairn_core::models::ChecksStatus>,
    now: i64,
) -> Result<CacheWrite, String> {
    let incoming = PersistedProjection {
        title: Some(
            pr_details
                .title
                .clone()
                .unwrap_or_else(|| "Untitled".to_string()),
        ),
        body: pr_details.body.clone(),
        additions: pr_details.additions,
        deletions: pr_details.deletions,
        changed_files: pr_details.changed_files,
        checks_status: checks_status.as_ref().map(|status| status.to_string()),
        checks_json: Some(serde_json::to_string(checks).unwrap_or_default()),
        github_state: Some(pr_details.state.to_string()),
        github_review: pr_details
            .review_decision
            .as_ref()
            .map(|decision| decision.to_string()),
        github_mergeable: Some(pr_details.mergeable.to_string()),
        ever_fetched: true,
    };
    if let Some((persisted, fetched_at)) = load_persisted_projection(db, mr_id).await {
        if persisted == incoming {
            return Ok(CacheWrite {
                changed: false,
                fetched_at,
            });
        }
    }

    let mr_id = mr_id.to_string();
    let title = pr_details.title.clone();
    let body = pr_details.body.clone();
    let additions = pr_details.additions;
    let deletions = pr_details.deletions;
    let changed_files = pr_details.changed_files;
    let checks_json = serde_json::to_string(checks).unwrap_or_default();
    let state = pr_details.state.to_string();
    let review_decision = pr_details
        .review_decision
        .as_ref()
        .map(|decision| decision.to_string());
    let mergeable = pr_details.mergeable.to_string();
    let checks_status = checks_status.as_ref().map(|status| status.to_string());

    db.write(|conn| {
        let mr_id = mr_id.clone();
        let title = title.clone();
        let body = body.clone();
        let checks_json = checks_json.clone();
        let state = state.clone();
        let review_decision = review_decision.clone();
        let mergeable = mergeable.clone();
        let checks_status = checks_status.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE merge_requests
                 SET title = ?1, body = ?2, additions = ?3, deletions = ?4,
                     checks_status = ?5, checks_json = ?6, github_state = ?7,
                     github_review = ?8, github_mergeable = ?9,
                     github_fetched_at = ?10, updated_at = ?10, changed_files = ?11
                 WHERE id = ?12",
                params![
                    title.as_deref().unwrap_or("Untitled"),
                    body.as_deref(),
                    additions,
                    deletions,
                    checks_status.as_deref(),
                    checks_json.as_str(),
                    state.as_str(),
                    review_decision.as_deref(),
                    mergeable.as_str(),
                    now,
                    changed_files,
                    mr_id.as_str()
                ],
            )
            .await?;
            let _ = cairn_db::stored_status::notifications::pr_row_summarized(conn, &mr_id).await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to update merge request", e))?;
    Ok(CacheWrite {
        changed: true,
        fetched_at: now,
    })
}

fn emit_merge_request_change(
    orch: &Orchestrator,
    mr_context: &MrContext,
    action: &str,
    status: Option<&str>,
) {
    let _ = orch.services.emitter.emit(
        "db-change",
        cairn_core::internal::notify::merge_request_db_change_ids(
            action,
            Some(&mr_context.mr_id),
            Some(&mr_context.job_id),
            mr_context.issue_id.as_deref(),
            &mr_context.project_id,
            status,
        ),
    );
}

fn compare_heads(view: &StoreView, source_branch: &str, pr_head_sha: &str) -> HeadComparison {
    let branch_head = if pr_head_sha.is_empty() {
        None
    } else {
        view.bookmark_commit(source_branch)
    };
    classify_heads(pr_head_sha, branch_head, |branch_head| {
        view.descends_from(branch_head, pr_head_sha)
    })
}

async fn bind_discovered_pr(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_context: &MrContext,
    discovered: &DiscoveredPr,
) -> Result<(), String> {
    let mr_id = mr_context.mr_id.to_string();
    let url = discovered.url.clone();
    let state = discovered.state.clone();
    let number = i64::from(discovered.number);
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let mr_id = mr_id.clone();
        let url = url.clone();
        let state = state.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE merge_requests
                 SET github_pr_number = ?1, github_pr_url = ?2, github_state = ?3, updated_at = ?4
                 WHERE id = ?5",
                params![number, url.as_str(), state.as_str(), now, mr_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| db_error("Failed to bind the discovered pull request", e))?;
    emit_merge_request_change(orch, mr_context, "update", None);
    Ok(())
}

async fn adopt_discovered_binding(
    orch: &Orchestrator,
    db: &LocalDb,
    mr_context: &MrContext,
    publication: Option<&Publication>,
) -> Option<(i32, String)> {
    let Some(Publication::Bound(discovered)) = publication else {
        return None;
    };
    let mr_id = &mr_context.mr_id;
    match bind_discovered_pr(orch, db, mr_context, discovered).await {
        Ok(()) => {
            log::info!(
                "Re-bound merge request {mr_id} to pull request #{} ({}) found by head branch",
                discovered.number,
                discovered.url
            );
            orch.invalidate_pr_refresh(&mr_context.job_id, "pull-request-bound");
            Some((discovered.number, discovered.url.clone()))
        }
        Err(error) => {
            log::error!("Failed to re-bind merge request {mr_id}: {error}");
            None
        }
    }
}

fn effective_state(recorded_status: Option<&str>, github: PrState) -> PrState {
    if recorded_status == Some("merged") {
        PrState::Merged
    } else {
        github
    }
}

fn observe_resolution(
    mr_context: &MrContext,
    pr_details: &ParsedPrDetails,
    branches: Option<&(String, String)>,
    recorded: Option<&str>,
) -> Option<ObservedResolution> {
    let resolution = match pr_details.state {
        PrState::Merged => PrNodeResolution::Merge,
        PrState::Closed => PrNodeResolution::Close,
        PrState::Open | PrState::Unpublished => return None,
    };
    let recorded = recorded?;
    let can_settle = match resolution {
        PrNodeResolution::Merge => true,
        PrNodeResolution::Close => recorded != "merged",
    };
    can_settle.then(|| ObservedResolution {
        owner_id: mr_context.job_id.clone(),
        resolution,
        merged_commit: pr_details.merge_commit.clone(),
        merged_source: matches!(resolution, PrNodeResolution::Merge)
            .then(|| pr_details.head_sha.clone())
            .filter(|head| !head.is_empty()),
        project_id: mr_context.project_id.clone(),
        target_branch: branches.map(|(_, target)| target.clone()),
        resolved_at: pr_details.resolved_at,
        github_prose: pr_details
            .title
            .clone()
            .map(|title| super::resolution::GitHubProse {
                title,
                body: pr_details.body.clone(),
            }),
    })
}

async fn settle_observed_resolution(orch: &Orchestrator, snapshot: &PrSnapshot) {
    let Some(observed) = snapshot.observed.as_ref() else {
        return;
    };
    match resolve_observed_pr_node(
        orch,
        &observed.owner_id,
        observed.resolution,
        super::Landed {
            commit: observed.merged_commit.as_deref(),
            source: observed.merged_source.as_deref(),
            consumed_source: observed.merged_source.as_deref(),
            resolved_at: observed.resolved_at,
        },
        observed.github_prose.clone(),
    )
    .await
    {
        Ok(true) => {
            log::info!(
                "Resolved PR for owner {} as {:?} on GitHub's word: Cairn did not perform it",
                observed.owner_id,
                observed.resolution
            );
            if let (PrNodeResolution::Merge, Some(target)) =
                (observed.resolution, observed.target_branch.clone())
            {
                let project_id = observed.project_id.clone();
                let orch = orch.clone();
                cairn_common::task::spawn(async move {
                    cairn_core::internal::orchestrator::base_branch_sync::sync(
                        &orch,
                        &project_id,
                        &target,
                    )
                    .await;
                });
            }
        }
        Ok(false) => {}
        Err(error) => log::error!(
            "GitHub reports the PR for owner {} {:?}d, but resolving it failed: {error}",
            observed.owner_id,
            observed.resolution
        ),
    }
}

async fn settle_landing_follow_up(orch: &Orchestrator, job_id: &str, snapshot: &PrSnapshot) {
    match snapshot.landing_follow_up {
        None => {}
        Some(LandingFollowUp::SettleGitHub) => {
            super::landing_record::settle_github_best_effort(orch, job_id).await;
        }
        Some(LandingFollowUp::Recover) => {
            let db = match cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await {
                Ok(db) => db,
                Err(error) => {
                    log::warn!("landing recovery for {job_id}: {error}");
                    return;
                }
            };
            match super::landing_record::reconcile_landing_for(orch, &db, &snapshot.cache.id).await
            {
                Ok(outcomes) if !outcomes.is_empty() => {
                    orch.invalidate_pr_refresh(job_id, "landing-recovered");
                }
                Ok(_) => {}
                Err(error) => log::warn!("landing recovery for {job_id}: {error}"),
            }
        }
    }
}

struct OpenPull {
    owner_id: String,
    number: i32,
    pr_url: String,
    repo_path: String,
}

async fn open_pulls_into(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Vec<OpenPull>, String> {
    let (project_id, branch) = (project_id.to_string(), branch.to_string());
    db.read(|conn| {
        let (project_id, branch) = (project_id.clone(), branch.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT mr.job_id, mr.github_pr_number, COALESCE(mr.github_pr_url, ''),
                            p.repo_path
                       FROM merge_requests mr
                       JOIN projects p ON p.id = mr.project_id
                      WHERE mr.project_id = ?1 AND mr.target_branch = ?2
                        AND mr.status = 'open' AND mr.job_id IS NOT NULL
                        AND mr.github_pr_number > 0 AND COALESCE(mr.is_local, 0) = 0",
                    params![project_id.as_str(), branch.as_str()],
                )
                .await?;
            let mut pulls = Vec::new();
            while let Some(row) = rows.next().await? {
                pulls.push(OpenPull {
                    owner_id: row.text(0)?,
                    number: row.i64(1)? as i32,
                    pr_url: row.text(2)?,
                    repo_path: row.text(3)?,
                });
            }
            Ok(pulls)
        })
    })
    .await
    .map_err(|e| db_error("Failed to load the branch's open pull requests", e))
}

pub async fn observe_external_resolutions(orch: &Orchestrator, project_id: &str, branch: &str) {
    let pulls = match cairn_core_base::routing::owning_db_for_project(&orch.db, project_id).await {
        Ok(db) => open_pulls_into(&db, project_id, branch).await,
        Err(error) => Err(error.to_string()),
    };
    let pulls = match pulls {
        Ok(pulls) if pulls.is_empty() => return,
        Ok(pulls) => pulls,
        Err(error) => {
            log::warn!(
                "Could not look for external merges into `{branch}` of project {project_id}: {error}"
            );
            return;
        }
    };
    let mut by_repo: std::collections::BTreeMap<(String, String), Vec<OpenPull>> =
        Default::default();
    for pull in pulls {
        match get_owner_repo_for_pr(&pull.pr_url, &pull.repo_path) {
            Ok(repo) => by_repo.entry(repo).or_default().push(pull),
            Err(error) => log::warn!(
                "Could not name the repository of PR #{} into `{branch}` of project \
                 {project_id}: {error}",
                pull.number
            ),
        }
    }
    for ((owner, repo), pulls) in by_repo {
        let listed = match installation_authority(&orch.db.local, &owner).await {
            Ok(auth) => {
                api::list_closed_pulls(&*orch.services.http, &auth, &owner, &repo, branch).await
            }
            Err(error) => Err(error),
        };
        let listed = match listed {
            Ok(listed) => listed,
            Err(error) => {
                log::warn!(
                    "Could not list closed pull requests into `{branch}` of {owner}/{repo} \
                     (project {project_id}): {error}"
                );
                continue;
            }
        };
        for pull in pulls {
            if !listed.iter().any(|entry| entry.number == pull.number) {
                continue;
            }
            if let Err(error) =
                pr_snapshot_for_job(orch, &pull.owner_id, Some(Instant::now())).await
            {
                log::warn!(
                    "Could not refresh PR #{} of {owner}/{repo}, which GitHub lists as closed \
                     (project {project_id}, `{branch}`): {error}",
                    pull.number
                );
            }
        }
    }
}

async fn withdrawal_action(db: &LocalDb, mr: &MrContext, uri: &str) -> Option<String> {
    use cairn_core::internal::orchestrator::merge_queue::ingress::{
        matching_active_entry, EntryMatch,
    };
    use cairn_db::storage::merge_queue::{assess_withdrawal, Withdrawal};

    let issue_id = mr.issue_id.as_deref()?;
    let (source, _) = load_mr_branches(db, &mr.mr_id).await.ok()??;
    let entry = matching_active_entry(db, &mr.project_id, issue_id, EntryMatch::Branch(&source))
        .await
        .ok()??;
    match assess_withdrawal(db, &entry.id).await.ok()? {
        Withdrawal::Withdrawn { .. } => Some(format!(
            "\n- [withdraw]({uri}): patch with action:\"withdraw\" to release the branch freeze without closing the PR."
        )),
        Withdrawal::Publishing { batch_id } => Some(format!(
            "\n- Withdrawal unavailable: publication was already admitted for batch {batch_id}."
        )),
        Withdrawal::AlreadyInactive(_) | Withdrawal::Unknown => None,
    }
}

async fn queued_entry_for_mr(
    db: &cairn_db::storage::LocalDb,
    mr_id: &str,
) -> Option<cairn_db::storage::merge_queue::QueueEntry> {
    let issue_id = db
        .query_opt_text(
            "SELECT issue_id FROM merge_requests WHERE id = ?1",
            (mr_id.to_string(),),
        )
        .await
        .ok()
        .flatten()?;
    cairn_db::storage::merge_queue::active_entry_for_issue(db, &issue_id)
        .await
        .ok()
        .flatten()
}

pub async fn pr_snapshot_for_job(
    orch: &Orchestrator,
    job_id: &str,
    refresh_demanded_at: Option<Instant>,
) -> Result<Arc<PrSnapshot>, String> {
    let cache = orch.pr_refresh_cache();
    if refresh_demanded_at.is_none() {
        // WHY: every mounted reader sees a snapshot expire at the same instant, so the
        // decision to advance is made under the lock that advances it.
        let now = chrono::Utc::now().timestamp();
        cache.invalidate_stale(job_id, "freshness-window-elapsed", |snapshot| {
            snapshot.is_expired(now)
        });
    }

    let failure: Mutex<Option<String>> = Mutex::new(None);
    let compute = || async {
        match compute_pr_snapshot(orch, job_id).await {
            Ok(snapshot) => Some(Arc::new(snapshot)),
            Err(error) => {
                if let Ok(mut slot) = failure.lock() {
                    *slot = Some(error);
                }
                None
            }
        }
    };
    let snapshot = match refresh_demanded_at {
        Some(demanded_at) => cache.refresh_or_compute(job_id, demanded_at, compute).await,
        None => cache.get_or_compute(job_id, compute).await,
    };

    match snapshot {
        Some(snapshot) => {
            if let Some(observation) = &snapshot.conflict_observation {
                observation.settle(orch, job_id).await;
            }
            settle_observed_resolution(orch, &snapshot).await;
            // WHY: a terminal row can outlive a crash before its cascade, and a local landing
            // has no GitHub observation to replay it.
            if snapshot.observed.is_none() {
                let resolution = match snapshot.cache.state {
                    PrState::Merged => Some(PrNodeResolution::Merge),
                    PrState::Closed if snapshot.unbound.is_some() => Some(PrNodeResolution::Close),
                    _ => None,
                };
                let owed = match resolution {
                    Some(_) => super::resolution::recorded_resolution_owed(orch, job_id)
                        .await
                        .unwrap_or_else(|error| {
                            log::warn!(
                                "Could not read what the recorded PR resolution of {job_id} owes: {error}"
                            );
                            false
                        }),
                    None => false,
                };
                if let (Some(resolution), true) = (resolution, owed) {
                    if let Err(error) = resolve_recorded_pr_node(
                        orch,
                        job_id,
                        resolution,
                        super::resolution::HoldWait::IfFree,
                    )
                    .await
                    {
                        log::warn!("Recorded PR settlement pending for {job_id}: {error}");
                    }
                }
            }
            settle_landing_follow_up(orch, job_id, &snapshot).await;
            Ok(snapshot)
        }
        None => Err(failure
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .unwrap_or_else(|| "Failed to refresh the pull request".to_string())),
    }
}

async fn compute_pr_snapshot(orch: &Orchestrator, job_id: &str) -> Result<PrSnapshot, String> {
    let read_at = chrono::Utc::now().timestamp();
    // WHY: a team job's `merge_requests` row lives in its replica while
    // `github_credentials` stays private, so the two reads route to different databases.
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let mr_context = resolve_mr_context_for_job(&db, job_id).await?;
    let mr_id = mr_context.mr_id.clone();
    let mut pr_url = mr_context.pr_url.clone();
    let repo_path = mr_context.repo_path.clone();

    let pr_number = match mr_context.github_pr_number {
        Some(number) => number,
        None => {
            let unbound = refresh_unbound_pr_for_job(orch, &db, job_id, &mr_context).await?;
            match adopt_discovered_binding(orch, &db, &mr_context, unbound.publication.as_ref())
                .await
            {
                Some((number, url)) => {
                    pr_url = url;
                    number
                }
                None => {
                    let now = chrono::Utc::now().timestamp();
                    let branches = unbound
                        .cache
                        .source_branch
                        .clone()
                        .zip(unbound.cache.target_branch.clone());
                    return Ok(PrSnapshot {
                        expires_at: PrSnapshot::expiry(&unbound.cache, now),
                        branches,
                        conflict_observation: unbound.conflict_observation,
                        cache: unbound.cache,
                        unbound: Some(UnboundFacts {
                            publication: unbound.publication,
                            source_branch: unbound.source_branch,
                            failure: unbound.failure,
                        }),
                        heads: HeadComparison::Unknown,
                        conflict: SourceConflicts::Unknown(
                            "no pull request is bound, so its source was not probed".to_string(),
                        ),
                        github_head: None,
                        github_changed_files: None,
                        read_at,
                        observed: None,
                        landing_follow_up: None,
                    });
                }
            }
        }
    };

    let (owner, repo) = get_owner_repo_for_pr(&pr_url, &repo_path)?;
    let auth = installation_authority(&orch.db.local, &owner).await?;

    // WHY: read before the fetch, so a head-moved judgement never applies to an entry
    // checked in while the fetch was in flight.
    let queued = queued_entry_for_mr(&db, &mr_id).await;
    let http = &*orch.services.http;
    let mut pr_details = fetch_pr_via_api(http, &auth, &owner, &repo, pr_number).await?;
    let branches = load_mr_branches(&db, &mr_id).await.ok().flatten();
    let observation_ticket = if let Some((source, _)) = &branches {
        cairn_core::internal::orchestrator::conflict_wake::begin(
            &db,
            &mr_context.project_id,
            source,
        )
        .await
        .ok()
    } else {
        None
    };
    if let (Some((source_branch, _)), PrState::Open, Some(entry)) =
        (branches.as_ref(), &pr_details.state, queued.as_ref())
    {
        if entry.branch == *source_branch && entry.head_sha != pr_details.head_sha {
            use cairn_core::internal::orchestrator::merge_queue::check_in;
            match check_in::withdraw(
                orch,
                &mr_context.project_id,
                &entry.id,
                cairn_db::storage::merge_queue::WithdrawReason::HeadMoved,
            )
            .await
            {
                Ok(withdrawal) => log::info!(
                    "merge queue: PR #{pr_number}'s head moved to {} off entry {} ({}): \
                     {withdrawal:?}",
                    pr_details.head_sha,
                    entry.id,
                    entry.head_sha
                ),
                Err(error) => log::info!(
                    "merge queue: withdrawing entry {} after its head moved failed: {error}",
                    entry.id
                ),
            }
        }
    }
    let view = StoreView::capture(&orch.jj_binary_path, &orch.config_dir, &repo_path);
    let mut conflict_observation = None;
    let (heads, conflict) = match branches.as_ref() {
        Some((source_branch, target_branch)) if matches!(pr_details.state, PrState::Open) => {
            let heads = compare_heads(&view, source_branch, &pr_details.head_sha);
            let pair = probe_pair(
                &heads,
                view.bookmark_commit(target_branch),
                source_branch,
                target_branch,
            );
            let conflict = match pair {
                ProbePair::PullRequest { source, base } => {
                    match cairn_core::merge_requests::conflict_probe::cached_probe(
                        &db,
                        &mr_context.project_id,
                        source_branch,
                        &source,
                        &base,
                        &view,
                    )
                    .await
                    {
                        Ok(probe) => {
                            let provider_conflicting =
                                provider_judged_base(pr_details.base_sha.as_deref(), &base)
                                    && pr_details.mergeable == MergeableState::Conflicting;
                            let (mergeable, conflicts) = settle_exact_pair(
                                pr_details.mergeable.clone(),
                                pr_details.base_sha.as_deref(),
                                &base,
                                target_branch,
                                &probe,
                            );
                            pr_details.mergeable = mergeable;
                            conflict_observation = Some(ConflictObservation {
                                project_id: mr_context.project_id.clone(),
                                repo_path: repo_path.clone(),
                                branch: source_branch.clone(),
                                target: target_branch.clone(),
                                source,
                                base,
                                probe,
                                provider_conflicting,
                                ticket: observation_ticket.unwrap_or(0),
                                verified: tokio::sync::OnceCell::new(),
                                verification_runs: Default::default(),
                            });
                            conflicts
                        }
                        Err(error) => SourceConflicts::Unknown(error),
                    }
                }
                ProbePair::DivergedBranch { head, base } => {
                    match cairn_core::merge_requests::conflict_probe::cached_probe(
                        &db,
                        &mr_context.project_id,
                        source_branch,
                        &head,
                        &base,
                        &view,
                    )
                    .await
                    {
                        Ok(probe) => probe.source_conflicts(),
                        Err(error) => SourceConflicts::Unknown(error),
                    }
                }
                ProbePair::Unreadable(reason) => SourceConflicts::Unknown(reason),
            };
            (heads, conflict)
        }
        _ => (
            HeadComparison::Unknown,
            SourceConflicts::Unknown(
                "No open pull request with a recorded source and target branch.".into(),
            ),
        ),
    };
    let divergence = heads.divergence();
    if let (Some(divergence), Some((source_branch, _))) = (divergence, branches.as_ref()) {
        log::warn!(
            "Pull request #{pr_number} describes {} while `{source_branch}` holds {}; its \
             mergeability and checks are not verdicts on the current change",
            divergence.pr_head,
            divergence.branch_head
        );
    }
    if branches.is_some() {
        pr_details.mergeable = published_mergeable(
            pr_details.mergeable.clone(),
            divergence.is_some(),
            &conflict,
        );
    }
    let checks = fetch_checks_via_api(http, &auth, &owner, &repo, &pr_details.head_sha)
        .await
        .unwrap_or_default();
    let checks_status = compute_checks_status(&checks);

    let now = chrono::Utc::now().timestamp();
    let write =
        update_merge_request_github_cache(&db, &mr_id, &pr_details, &checks, &checks_status, now)
            .await?;
    let recorded = db
        .query_opt_text(
            "SELECT status FROM merge_requests WHERE id = ?1",
            params![mr_id.as_str()],
        )
        .await
        .ok()
        .flatten();
    if write.changed {
        emit_merge_request_change(orch, &mr_context, "update", recorded.as_deref());
    }
    // WHY: an unsettled landing may already be on the target, so GitHub reporting
    // closed is not evidence of a close without merge.
    let unsettled_landing = recorded.as_deref() == Some("open")
        && cairn_core::merge_requests::landing_journal::has_unsettled_landing(&db, &mr_id).await;
    let observed = if unsettled_landing {
        None
    } else {
        observe_resolution(
            &mr_context,
            &pr_details,
            branches.as_ref(),
            recorded.as_deref(),
        )
    };
    let landing_follow_up =
        LandingFollowUp::of(recorded.as_deref(), &pr_details.state, unsettled_landing);

    let cache = PrCache {
        id: mr_id.clone(),
        job_id: Some(mr_context.job_id.clone()),
        project_id: Some(mr_context.project_id.clone()),
        pr_number: Some(pr_number),
        pr_url: pr_url.clone(),
        title: pr_details.title.clone(),
        body: pr_details.body.clone(),
        state: effective_state(recorded.as_deref(), pr_details.state.clone()),
        is_draft: pr_details.is_draft,
        review_decision: pr_details.review_decision.clone(),
        mergeable: pr_details.mergeable.clone(),
        additions: pr_details.additions,
        deletions: pr_details.deletions,
        checks_status: checks_status.clone(),
        checks: checks.clone(),
        fetched_at: write.fetched_at,
        updated_at: write.fetched_at,
        is_local: mr_context.is_local,
        source_branch: branches.as_ref().map(|(source, _)| source.clone()),
        target_branch: branches.as_ref().map(|(_, target)| target.clone()),
        conflict_wake: None,
    };

    let expires_at = match landing_follow_up {
        Some(_) => Some(now + UNRESOLVED_FRESHNESS_SECS),
        None => PrSnapshot::expiry(&cache, now),
    };
    Ok(PrSnapshot {
        conflict_observation,
        expires_at,
        cache,
        unbound: None,
        branches,
        heads,
        conflict,
        github_head: Some(pr_details.head_sha),
        github_changed_files: pr_details.changed_files,
        read_at,
        observed,
        landing_follow_up,
    })
}

async fn hydrate_conflict_wake(orch: &Orchestrator, job_id: &str, cache: &mut PrCache) {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return;
    };
    let Ok(context) = resolve_mr_context_for_job(&db, job_id).await else {
        return;
    };
    if let Some(branch) = cache.source_branch.as_deref() {
        cache.conflict_wake = cairn_core::internal::orchestrator::conflict_wake::status(
            &db,
            &context.project_id,
            branch,
        )
        .await
        .ok()
        .flatten();
    }
}

pub async fn refresh_pr_for_job(orch: &Orchestrator, job_id: &str) -> Result<PrCache, String> {
    let mut cache = pr_snapshot_for_job(orch, job_id, None).await?.cache.clone();
    hydrate_conflict_wake(orch, job_id, &mut cache).await;
    Ok(cache)
}

// WHY: `demanded_at` is stamped where the request arrived; a later stamp lets
// scheduling split one burst of presses into several refreshes.
pub async fn refresh_pr_for_job_live(
    orch: &Orchestrator,
    job_id: &str,
    demanded_at: Instant,
) -> Result<PrCache, String> {
    let mut cache = pr_snapshot_for_job(orch, job_id, Some(demanded_at))
        .await?
        .cache
        .clone();
    hydrate_conflict_wake(orch, job_id, &mut cache).await;
    Ok(cache)
}

struct UnboundPr {
    conflict_observation: Option<ConflictObservation>,
    cache: PrCache,
    publication: Option<Publication>,
    source_branch: String,
    failure: Option<String>,
}

fn verdict_is_licensed(
    publication: &Publication,
    origin_tip: Option<&str>,
    source_commit: Option<&str>,
) -> bool {
    match publication {
        Publication::LocalOnly => true,
        Publication::NoPullRequest => match (origin_tip, source_commit) {
            (Some(origin), Some(store)) => origin == store,
            _ => false,
        },
        Publication::BranchAbsent | Publication::Unknown { .. } | Publication::Bound(_) => false,
    }
}

async fn last_publication_failure(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    db.query_opt_text(
        "SELECT error_message FROM action_runs
         WHERE parent_job_id = ?1
           AND status = 'failed'
           AND action_config_id IN ('builtin:pr', 'builtin:create_pr')
         ORDER BY completed_at DESC, created_at DESC
         LIMIT 1",
        params![job_id.as_str()],
    )
    .await
    .ok()
    .flatten()
    .filter(|text| !text.trim().is_empty())
}

async fn refresh_unbound_pr_for_job(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    mr_context: &MrContext,
) -> Result<UnboundPr, String> {
    let mr_id = mr_context.mr_id.clone();
    let repo_path = mr_context.repo_path.clone();
    let (title, body, status, source_branch, target_branch, additions, deletions, updated_at) = db
        .read(|conn| {
            let mr_id = mr_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT title, body, status, source_branch, target_branch, additions, deletions, updated_at
                         FROM merge_requests WHERE id = ?1 LIMIT 1",
                        params![mr_id.as_str()],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| DbError::internal("merge request not found"))?;
                Ok((
                    row.opt_text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.opt_i64(5)?.map(|v| v as i32),
                    row.opt_i64(6)?.map(|v| v as i32),
                    row.i64(7)?,
                ))
            })
        })
        .await
        .map_err(|e| db_error("Failed to load local PR", e))?;

    let open = status == "open";

    let probe = if open {
        let (probe_git, probe_repo, probe_branch, has_remote) = (
            orch.services.git.clone(),
            repo_path.clone(),
            source_branch.clone(),
            !mr_context.is_local,
        );
        Some(
            tokio::task::spawn_blocking(move || {
                probe_unbound_publication(
                    &*probe_git,
                    Path::new(&probe_repo),
                    &probe_branch,
                    has_remote,
                )
            })
            .await
            .unwrap_or_else(|error| UnboundProbe {
                publication: Publication::Unknown {
                    reason: format!("the publication probe did not finish: {error}"),
                },
                origin_tip: None,
            }),
        )
    } else {
        None
    };

    let observation_ticket = cairn_core::internal::orchestrator::conflict_wake::begin(
        db,
        &mr_context.project_id,
        &source_branch,
    )
    .await
    .ok();
    let view = StoreView::capture(&orch.jj_binary_path, &orch.config_dir, &repo_path);
    let source_commit = view.bookmark_commit(&source_branch);
    let target_commit = view.bookmark_commit(&target_branch);
    let licensed = probe.as_ref().is_some_and(|probe| {
        verdict_is_licensed(
            &probe.publication,
            probe.origin_tip.as_deref(),
            source_commit.as_deref(),
        )
    });
    let (additions, deletions) = if open && licensed {
        let diff = match resolve_pr_change_job(db, &mr_context.mr_id).await {
            Ok(job_id) => read_store_diff(orch, db, &job_id, false).await,
            Err(error) => Err(error),
        };
        match diff {
            Ok(diff) => (Some(diff.total_additions), Some(diff.total_deletions)),
            Err(error) => {
                log::debug!("Could not measure unbound PR: {error}");
                (None, None)
            }
        }
    } else if open {
        (None, None)
    } else {
        (additions, deletions)
    };
    let mut conflict_observation = None;
    let mut mergeable = MergeableState::Unknown;
    if open && licensed {
        if let (Some(source), Some(base)) = (source_commit.as_deref(), target_commit.as_deref()) {
            match cairn_core::merge_requests::conflict_probe::cached_probe(
                db,
                &mr_context.project_id,
                &source_branch,
                source,
                base,
                &view,
            )
            .await
            {
                Ok(evidence) => {
                    mergeable = match evidence.outcome {
                        cairn_core::merge_requests::conflict_probe::ProbeOutcome::Clean => {
                            MergeableState::Mergeable
                        }
                        cairn_core::merge_requests::conflict_probe::ProbeOutcome::Conflicting => {
                            MergeableState::Conflicting
                        }
                        cairn_core::merge_requests::conflict_probe::ProbeOutcome::Unknown => {
                            MergeableState::Unknown
                        }
                    };
                    conflict_observation = Some(ConflictObservation {
                        project_id: mr_context.project_id.clone(),
                        repo_path: repo_path.clone(),
                        branch: source_branch.clone(),
                        target: target_branch.clone(),
                        source: source.into(),
                        base: base.into(),
                        probe: evidence,
                        provider_conflicting: false,
                        ticket: observation_ticket.unwrap_or(0),
                        verified: tokio::sync::OnceCell::new(),
                        verification_runs: Default::default(),
                    });
                }
                Err(error) => {
                    log::warn!("Local PR conflict probe failed: {error}");
                    mergeable = MergeableState::Unknown;
                }
            }
        }
    }
    let now = chrono::Utc::now().timestamp();
    let mergeable_str = mergeable.to_string();
    let unchanged = load_persisted_projection(db, &mr_id)
        .await
        .is_some_and(|(persisted, _)| {
            persisted.ever_fetched
                && persisted.github_mergeable.as_deref() == Some(mergeable_str.as_str())
                && persisted.additions == additions
                && persisted.deletions == deletions
        });
    if !unchanged {
        db.write(|conn| {
            let mr_id = mr_id.clone();
            let mergeable_str = mergeable_str.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE merge_requests
                     SET github_mergeable = ?1, github_fetched_at = ?2, updated_at = ?2,
                         additions = ?3, deletions = ?4
                     WHERE id = ?5",
                    params![
                        mergeable_str.as_str(),
                        now,
                        additions,
                        deletions,
                        mr_id.as_str()
                    ],
                )
                .await?;
                let _ =
                    cairn_db::stored_status::notifications::pr_row_summarized(conn, &mr_id).await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| db_error("Failed to update local PR cache", e))?;

        emit_merge_request_change(orch, mr_context, "update", Some(status.as_str()));
    }

    let publication = probe.map(|probe| probe.publication);
    let state = match status.as_str() {
        "merged" => PrState::Merged,
        "closed" => PrState::Closed,
        _ => match publication {
            Some(Publication::LocalOnly) => PrState::Open,
            _ => PrState::Unpublished,
        },
    };
    let failure = if matches!(state, PrState::Unpublished) {
        last_publication_failure(db, &mr_context.job_id).await
    } else {
        None
    };

    Ok(UnboundPr {
        conflict_observation,
        cache: PrCache {
            id: mr_id,
            job_id: Some(job_id.to_string()),
            project_id: Some(mr_context.project_id.clone()),
            pr_number: None,
            pr_url: String::new(),
            title,
            body,
            state,
            is_draft: false,
            review_decision: None,
            mergeable,
            additions,
            deletions,
            checks_status: None,
            checks: Vec::new(),
            fetched_at: now,
            updated_at,
            is_local: mr_context.is_local,
            source_branch: Some(source_branch.clone()),
            target_branch: Some(target_branch),
            conflict_wake: None,
        },
        publication,
        source_branch,
        failure,
    })
}

fn checked_line(read_at: i64, now: i64) -> String {
    let at = chrono::DateTime::from_timestamp(read_at, 0)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| read_at.to_string());
    let age_ms = u64::try_from(now.saturating_sub(read_at))
        .unwrap_or(0)
        .saturating_mul(1_000);
    format!(
        "Checked: {at} ({} ago)\n",
        cairn_core_base::duration::human_duration(age_ms)
    )
}

fn render_unbound_section(
    cache: &PrCache,
    unbound: &UnboundFacts,
    read_at: i64,
    now: i64,
    artifact_uri: &str,
    artifact_body: Option<&str>,
) -> String {
    let local_only = matches!(unbound.publication, Some(Publication::LocalOnly));
    let mut out = if local_only {
        String::from("## Local PR\n\n")
    } else {
        String::from("## Pull Request\n\n")
    };
    out.push_str(cache.title.as_deref().unwrap_or("Untitled"));
    out.push('\n');
    out.push_str(&format!("State: {}\n", cache.state));
    if let Some(publication) = unbound.publication.as_ref() {
        out.push_str(&checked_line(read_at, now));
        out.push_str(&publication_summary(publication, &unbound.source_branch));
        out.push('\n');
    }
    match (cache.additions, cache.deletions) {
        (Some(_), Some(_)) => {
            out.push_str(&format!("Mergeable: {}\n", cache.mergeable));
        }
        _ if matches!(cache.state, PrState::Open | PrState::Unpublished) => {
            out.push_str(UNVERIFIED_VERDICT_NOTE);
            out.push('\n');
        }
        _ => {}
    }
    if let Some(failure) = unbound.failure.as_deref() {
        out.push_str(&format!(
            "\n### The last attempt to open this pull request failed\n\n```\n{}\n```\n",
            failure.trim()
        ));
    }
    if let Some(body) = cache.body.as_deref().filter(|body| {
        !body.trim().is_empty()
            && artifact_body.is_none_or(|artifact| body.trim() != artifact.trim())
    }) {
        out.push_str("\n### Live PR description\n\n");
        out.push_str(body);
        out.push('\n');
    }
    match cache.state {
        PrState::Open => out.push_str(&format!(
            "\n## actions\n- [merge]({uri}): patch with action:\"merge\" (optional method, default squash; optional precondition:\"pinBump\" lands only a verified upstream tool-pin bump). {MERGE_PRACTICE}\n- [close]({uri}): patch with action:\"close\" to abandon this change: it closes the PR, resolves the issue as closed and retires its branch, stopping the issue's live work; the commits stay recoverable from the PR's GitHub ref (refs/pull/N/head), and continuing takes a successor issue. No route sets a PR aside while keeping its issue: every close resolves it.\n- [refresh]({uri}): patch with action:\"refresh\".",
            uri = artifact_uri
        )),
        PrState::Unpublished => out.push_str(&format!(
            "\n## actions\n- [refresh]({uri}): patch with action:\"refresh\" to re-check GitHub and bind the pull request if one now exists.\n- [close]({uri}): patch with action:\"close\" to abandon this change: it resolves the issue as closed, stopping its live work, and retires its branch, which is then the only copy of its commits; continuing takes a successor issue.",
            uri = artifact_uri
        )),
        PrState::Merged | PrState::Closed => {}
    }
    out
}

async fn resolve_pr_change_job(db: &LocalDb, mr_id: &str) -> Result<String, String> {
    cairn_core::merge_requests::context::create_pr_artifact_job_for_merge_request(db, mr_id)
        .await?
        .ok_or_else(|| "the merge request has no change node".to_string())
}

async fn read_store_diff(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    diff_full: bool,
) -> Result<Arc<cairn_core_base::diff::NodeDiff>, String> {
    cairn_core_base::diff::node_cached_diff(
        db,
        job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
        diff_full,
    )
    .await?
    .ok_or_else(|| "no live or archived range".to_string())
}

fn binary_file_sizes(file: &cairn_codec::diff::NodeDiffFile) -> String {
    let size = |bytes: Option<u64>| match bytes {
        None => "absent".to_string(),
        Some(bytes) if bytes < 1024 => format!("{bytes} B"),
        Some(bytes) => format!("{:.1} KiB", bytes as f64 / 1024.0),
    };
    format!("binary, {} → {}", size(file.old_size), size(file.new_size))
}

fn render_store_files(
    out: &mut String,
    diff: &Result<Arc<cairn_core_base::diff::NodeDiff>, String>,
    diff_uri: Option<&str>,
    diff_full: bool,
) {
    let diff = match diff {
        Ok(diff) => diff,
        Err(error) => {
            let link = diff_uri.map_or_else(String::new, |uri| format!("; read `{uri}`"));
            out.push_str(&format!("\nFiles: unavailable — {error}{link}\n"));
            return;
        }
    };
    let link = diff_uri.map_or_else(String::new, |uri| format!("; the same rows as `{uri}`"));
    out.push_str(&format!(
        "\n### Files ({} changed, +{} -{}; branch head {} against fork point {} with {}{link})\n\n",
        diff.files.len(),
        diff.total_additions,
        diff.total_deletions,
        short_commit(&diff.tip_sha),
        short_commit(&diff.base_sha),
        diff.integration_target,
    ));
    for file in &diff.files {
        let binary = if file.binary {
            format!(" ({})", binary_file_sizes(file))
        } else {
            String::new()
        };
        out.push_str(&format!(
            "- {} (+{} -{}) {}{binary}\n",
            file.path, file.additions, file.deletions, file.status,
        ));
    }
    if diff_full {
        out.push_str("\n### Diff\n\n");
        for file in &diff.files {
            out.push_str(&format!("#### {}\n\n", file.path));
            if file.binary {
                out.push_str(&format!("{}\n\n", binary_file_sizes(file)));
            }
            out.push_str(&format!(
                "```diff\n{}\n```\n\n",
                file.patch.trim_end_matches('\n')
            ));
        }
    } else {
        out.push_str("\nFull patch: append `?diff=full` to this URI.\n");
    }
}

fn check_icon(state: &CheckState) -> &'static str {
    match state {
        CheckState::Success => "✓",
        CheckState::Failure => "✗",
        CheckState::Pending => "◐",
        CheckState::Skipped => "⊘",
        CheckState::Cancelled => "⊗",
    }
}

pub async fn render_live_pr_section(
    orch: &Orchestrator,
    job_id: &str,
    artifact_uri: &str,
    diff_full: bool,
    artifact_body: Option<&str>,
) -> Option<String> {
    let db = match cairn_core_base::routing::routing_db_for_id(&orch.db, job_id).await {
        Ok(db) => db,
        Err(_) => return None,
    };
    let mr_context = match try_resolve_mr_context_for_job(&db, job_id).await {
        Ok(Some(ctx)) => ctx,
        Ok(None) => {
            let url = cairn_core::merge_requests::context::historical_artifact_pr_url(&db, job_id)
                .await
                .ok()
                .flatten()?;
            return Some(format!("## Pull Request\n\n[Open pull request]({url})\n\nThis execution no longer owns the pull request.\n"));
        }
        Err(e) => return Some(format!("## Pull Request\n\n(failed to resolve PR: {e})\n")),
    };

    // WHY: the node surface addresses the `pr` action run, which owns no
    // `merge_requests` row of its own.
    let snapshot = pr_snapshot_for_job(orch, &mr_context.job_id, None).await;
    let (diff, node) = match resolve_pr_change_job(&db, &mr_context.mr_id).await {
        Ok(change_job) => (
            read_store_diff(orch, &db, &change_job, diff_full).await,
            cairn_core::messages::delivery::node_uri_for_job(&db, &change_job).await,
        ),
        Err(error) => (Err(error), None),
    };
    let diff_uri = node.as_deref().map(|uri| format!("{uri}/diff"));
    let snapshot = match snapshot {
        Ok(snapshot) => snapshot,
        Err(error) => {
            let mut out = format!("## Pull Request\n\n(failed to refresh: {error})\n");
            render_store_files(&mut out, &diff, diff_uri.as_deref(), diff_full);
            if let Some(action) = withdrawal_action(&db, &mr_context, artifact_uri).await {
                out.push_str("\n## actions\n");
                out.push_str(&action);
            }
            return Some(out);
        }
    };
    let mut hydrated_cache = snapshot.cache.clone();
    hydrate_conflict_wake(orch, &mr_context.job_id, &mut hydrated_cache).await;
    let cache = &hydrated_cache;
    let now = chrono::Utc::now().timestamp();
    if let Some(unbound) = snapshot.unbound.as_ref() {
        let mut out = render_unbound_section(
            cache,
            unbound,
            snapshot.read_at,
            now,
            artifact_uri,
            artifact_body,
        );
        if let Some(action) = withdrawal_action(&db, &mr_context, artifact_uri).await {
            out.push_str(&action);
            out.push('\n');
        }
        if let Some(note) = snapshot
            .conflict_observation
            .as_ref()
            .and_then(|observation| observation.probe.inconclusive_note())
        {
            out.push_str(&format!("\n\n{note}\n"));
        }
        if let Ok(diff) = &diff {
            out.push_str(&format!(
                "\nChanges: +{} -{}\n",
                diff.total_additions, diff.total_deletions
            ));
        }
        render_store_files(&mut out, &diff, diff_uri.as_deref(), diff_full);
        return Some(out);
    }
    let pr_number = cache.pr_number.unwrap_or_default();
    let header = format!("## Pull Request\n\nPR #{}: {}\n", pr_number, cache.pr_url);

    let source_branches = snapshot.branches.clone();
    let divergence = snapshot.heads.divergence();
    let source_conflict = &snapshot.conflict;
    let checks = &cache.checks;
    let checks_status = &cache.checks_status;

    let mut out = header;
    if let Some(note) = snapshot
        .conflict_observation
        .as_ref()
        .and_then(|observation| observation.probe.inconclusive_note())
    {
        out.push_str(&format!("\n{note}\n"));
    }
    out.push_str(&format!(
        "State: {}{}\n",
        cache.state,
        if cache.is_draft { " (draft)" } else { "" }
    ));
    out.push_str(&checked_line(snapshot.read_at, now));
    let expected_action = match cache.state {
        PrState::Merged => Some("merge"),
        PrState::Closed => Some("close"),
        _ => None,
    };
    let attribution = super::latest_resolution_attribution(&db, &mr_context.mr_id).await;
    if let Some(attribution) =
        attribution.filter(|event| expected_action.is_some_and(|expected| event.action == expected))
    {
        let links = provenance_links(&db, &mr_context.job_id, &attribution.lane_snapshot).await;
        out.push_str(&render_resolution_provenance(&attribution, &links));
        if attribution.action == "merge" {
            if let Some(record) = super::merge::landing_record(&db, &mr_context.mr_id).await {
                out.push_str(&format!("Landed with: {record}\n"));
            }
        }
    }
    if let Some(sealed) = super::resolution::render_sealed_record(
        &db,
        &mr_context.mr_id,
        cache.pr_number,
        &cache.state,
    )
    .await
    {
        out.push_str(&sealed);
    }
    if let Some(review) = &cache.review_decision {
        out.push_str(&format!("Review: {}\n", review));
    }
    out.push_str(&format!("Mergeable: {}\n", cache.mergeable));
    if let Some(status) = checks_status {
        out.push_str(&format!("Checks: {}\n", status));
    }
    if let (Some(divergence), Some((src, _))) = (divergence, &source_branches) {
        out.push('\n');
        out.push_str(&divergence.note(src));
        out.push('\n');
    }
    if let Some((src, _)) = &source_branches {
        if let Some(warning) =
            cairn_core::runs::batches::held::held_warning(orch, &mr_context.project_id, src).await
        {
            out.push('\n');
            out.push_str(&warning);
            out.push('\n');
        }
        if let Some(note) =
            cairn_core::internal::orchestrator::base_advance::regenerate::pull_request_note(
                orch,
                &db,
                &mr_context.project_id,
                src,
            )
            .await
        {
            out.push('\n');
            out.push_str(&note);
            out.push('\n');
        }
    }
    if let Ok(diff) = &diff {
        let stale = if source_conflict.tip_conflicted() {
            " (stale — branch tip carries conflicts; resolve before trusting)"
        } else {
            ""
        };
        out.push_str(&format!(
            "Changes: +{} -{}{stale}\n",
            diff.total_additions, diff.total_deletions
        ));
        if let Some(head) = snapshot
            .github_head
            .as_deref()
            .filter(|head| !head.is_empty())
        {
            if head == diff.tip_sha {
                if let (Some(count), Some(additions), Some(deletions)) = (
                    snapshot.github_changed_files,
                    cache.additions,
                    cache.deletions,
                ) {
                    if (count, additions, deletions)
                        != (
                            diff.files.len() as i64,
                            diff.total_additions,
                            diff.total_deletions,
                        )
                    {
                        out.push_str(&format!(
                            "GitHub reports {count} files, +{additions} -{deletions} for head {}\n",
                            short_commit(head)
                        ));
                    }
                }
            } else if matches!(cache.state, PrState::Open) {
                out.push_str("The Files list describes the branch head in the store, not GitHub's published head.\n");
            }
        }
    }
    if let (Some(reason), Some(_), PrState::Open | PrState::Unpublished) =
        (source_conflict.unknown(), &source_branches, &cache.state)
    {
        out.push('\n');
        out.push_str(&unknown_conflict_note(reason));
        out.push('\n');
    }
    if let (Some(report), Some((src, tgt))) = (source_conflict.report(), &source_branches) {
        if report.tip_conflicted {
            out.push_str("\n⛔ Conflicted history — cannot merge:\n");
            out.push_str(&format_conflicted_commits(&report.commits));
            out.push('\n');
            out.push_str(&conflict_recovery_hint(src.as_str(), Some(tgt.as_str())));
            out.push('\n');
        } else {
            out.push_str(
                "\n♻️ Auto-recoverable history — the branch tip is clean; these conflicted intermediate commits are flattened automatically at merge:\n",
            );
            out.push_str(&format_conflicted_commits(&report.commits));
            out.push('\n');
        }
    }

    if let Some(body) = cache.body.as_deref().filter(|body| {
        !body.trim().is_empty()
            && artifact_body.is_none_or(|artifact| body.trim() != artifact.trim())
    }) {
        out.push_str("\n### Live PR description\n\n");
        out.push_str(body);
        out.push('\n');
    }

    if !checks.is_empty() {
        out.push_str("\n### Checks\n\n");
        for c in checks {
            out.push_str(&format!("- [{}] {}\n", check_icon(&c.state), c.name));
        }
    }

    if let Some(section) = cairn_core::execution::checks_turn_end::render_turn_end_checks_section(
        orch,
        job_id,
        cairn_core::execution::checks_turn_end::PlacementDetail::Summary,
    )
    .await
    {
        out.push_str(&section);
    }

    render_store_files(&mut out, &diff, diff_uri.as_deref(), diff_full);

    if let Some(note) = cache.conflict_wake.as_deref() {
        out.push_str(&format!("\n{note}\n"));
    }

    if matches!(cache.state, PrState::Open) {
        out.push_str(&open_pr_actions(artifact_uri, divergence.is_some()));
        if let Some(action) = withdrawal_action(&db, &mr_context, artifact_uri).await {
            out.push_str(&action);
        }
    }

    Some(out)
}

const MERGE_PRACTICE: &str = "An agent merges a head only once each branch lane that applies to the change has a verdict on it (tenet 1529): wait with run({commands:[{waitFor:{kind:\"checks\",ref:\"<node>/checks\",on:\"settled\"}}]}) first; a fix for a main red may merge on targeted evidence its merge note names.";

fn open_pr_actions(uri: &str, offer_publish: bool) -> String {
    let mut actions = format!(
        "\n## actions\n- [merge]({uri}): patch with action:\"merge\" (optional method, default squash; optional precondition:\"pinBump\" lands only a verified upstream tool-pin bump). {MERGE_PRACTICE} e.g. write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"merge\",method:\"squash\"}}}}]}})\n- [close]({uri}): patch with action:\"close\" to abandon this change: it closes the PR, resolves the issue as closed (stopping its live work) and retires its branch; the commits stay recoverable from the PR's GitHub ref (refs/pull/N/head), and continuing takes a successor issue. No route sets a PR aside while keeping its issue: every close resolves it. e.g. write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"close\"}}}}]}})\n- [refresh]({uri}): patch with action:\"refresh\" to re-fetch live PR state. e.g. write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"refresh\"}}}}]}})"
    );
    if offer_publish {
        actions.push_str(&format!(
            "\n- [publish]({uri}): patch with action:\"publish\" to publish the branch's current head to GitHub. e.g. write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"publish\"}}}}]}})"
        ));
    }
    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::merge_requests::conflict::source_conflict_report;

    async fn conflict_refresh_fixture(
        provider: bool,
        native: bool,
        overlap: bool,
    ) -> (
        tempfile::TempDir,
        Orchestrator,
        std::path::PathBuf,
        String,
        String,
    ) {
        conflict_refresh_fixture_with_provider_state(provider, native, overlap, true, false).await
    }

    async fn conflict_refresh_fixture_with_provider_state(
        provider: bool,
        native: bool,
        overlap: bool,
        provider_conflicting: bool,
        base_conflicted: bool,
    ) -> (
        tempfile::TempDir,
        Orchestrator,
        std::path::PathBuf,
        String,
        String,
    ) {
        use cairn_core_base::jj::testing::{git, git_stdout, init_project};
        use cairn_core_base::services::testing::{MockHttpClient, TestServicesBuilder};
        use cairn_core_base::services::HttpResponse;

        let repo = tempfile::tempdir().unwrap();
        init_project(repo.path());
        git(
            repo.path(),
            &["checkout", "-q", "-b", "agent/proj-1-builder"],
        );
        std::fs::write(repo.path().join("shared.rs"), "source\n").unwrap();
        git(repo.path(), &["add", "-A"]);
        git(repo.path(), &["commit", "-q", "-m", "source"]);
        git(repo.path(), &["checkout", "-q", "main"]);
        std::fs::write(
            repo.path()
                .join(if overlap { "shared.rs" } else { "base.rs" }),
            "target\n",
        )
        .unwrap();
        git(repo.path(), &["add", "-A"]);
        git(repo.path(), &["commit", "-q", "-m", "target"]);

        let checkout_base = git_stdout(repo.path(), &["rev-parse", "main"]);
        let db = migrated_db().await;
        seed_open_unbound_mr(&db, "job-u", provider.then_some(5)).await;
        db.execute(
            "UPDATE projects SET repo_path=?1 WHERE id='proj-u'",
            params![repo.path().to_str().unwrap()],
        )
        .await
        .unwrap();
        db.execute("UPDATE merge_requests SET is_local=?1, github_pr_url='https://github.com/octo/widget/pull/5' WHERE id='mr-u'", params![i64::from(!provider)]).await.unwrap();
        let config = tempfile::tempdir().unwrap().keep();
        let jj_binary = cairn_core_base::jj::testing::jj_bin()
            .expect("jj required for exact-head refresh tests");
        let jj = cairn_core_base::jj::environment(&jj_binary, &config);
        let store = cairn_core_base::jj::project_store_dir(&config, repo.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
        if base_conflicted {
            jj.run(
                &store,
                &[
                    "new",
                    "main",
                    "agent/proj-1-builder",
                    "--ignore-working-copy",
                ],
                "conflicted base fixture",
            )
            .unwrap();
            jj.run(
                &store,
                &[
                    "bookmark",
                    "set",
                    "main",
                    "-r",
                    "@",
                    "--ignore-working-copy",
                ],
                "base bookmark",
            )
            .unwrap();
        }
        if native {
            cairn_core_base::jj::testing::rebase_recording_conflict(
                &jj,
                &store,
                "agent/proj-1-builder",
                "main",
            );
        }
        let view = StoreView::capture(&jj_binary, &config, repo.path().to_str().unwrap());
        let source = view.bookmark_commit("agent/proj-1-builder").unwrap();
        let base = view.bookmark_commit("main").unwrap();
        let mut http = MockHttpClient::new();
        if provider {
            db.execute("INSERT INTO github_app(id,app_id,private_key,installation_id) VALUES ('default',123,?1,999)",
                params![include_str!("../../../cairn-core/tests/fixtures/test_rsa_key.pem")]).await.unwrap();
            let response = |value: serde_json::Value| {
                HttpResponse::new(200, serde_json::to_vec(&value).unwrap())
            };
            http = http
                .respond_to(
                    "access_tokens",
                    response(
                        serde_json::json!({"token":"test","expires_at":"2099-01-01T00:00:00Z"}),
                    ),
                )
                .respond_to("/pulls/5/reviews", response(serde_json::json!([])))

                .respond_to(
                    "/check-runs",
                    response(serde_json::json!({"check_runs":[]})),
                )
                .respond_to(
                    "/pulls/5",
                    response(serde_json::json!({
                        "title":"Conflicting PR","body":"","state":"open","draft":false,
                        "merged":false,"mergeable":!provider_conflicting,"mergeable_state":if provider_conflicting { "dirty" } else { "clean" },
                        "additions":1,"deletions":1,"head":{"sha":source},"base":{"sha":base}
                    })),
                );
        }
        let mut git_mock = MockGitClient::new();
        git_mock.expect_run().returning(|_, args| {
            assert_eq!(args[0], "diff", "local refresh must not rerun merge-tree");
            Ok(GitOutput {
                success: true,
                stdout: "1\t1\tshared.rs\n".into(),
                stderr: String::new(),
            })
        });
        let search =
            cairn_core_base::storage::SearchIndex::open_or_create(config.join("search")).unwrap();
        let state = Arc::new(cairn_core_base::db::DbState::new(
            Arc::new(db),
            Arc::new(search),
        ));
        let services = Arc::new(
            TestServicesBuilder::new()
                .with_git(git_mock)
                .with_http(http)
                .build(),
        );
        let orch = Orchestrator::builder(
            state,
            services,
            config,
            cairn_core::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(jj_binary)
        .build();
        assert_eq!(
            git_stdout(repo.path(), &["rev-parse", "main"]),
            checkout_base
        );
        if !base_conflicted {
            assert_eq!(checkout_base, base);
        }
        (repo, orch, store, source, base)
    }

    async fn assert_conflict_refresh(provider: bool, native: bool, overlap: bool) {
        let (_repo, orch, store, source, base) =
            conflict_refresh_fixture(provider, native, overlap).await;
        let before = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir)
            .pin_settled_read(&store)
            .unwrap()
            .run(
                &store,
                &["op", "log", "--no-graph", "--limit", "1", "-T", "id"],
                "operation before",
            )
            .unwrap();
        let first = refresh_pr_for_job(&orch, "job-u").await.unwrap();
        assert_eq!(first.mergeable, MergeableState::Conflicting);
        let snapshot = pr_snapshot_for_job(&orch, "job-u", None).await.unwrap();
        for _ in 0..3 {
            refresh_pr_for_job(&orch, "job-u").await.unwrap();
        }
        assert_eq!(
            snapshot
                .conflict_observation
                .as_ref()
                .unwrap()
                .verification_runs
                .count(),
            1,
            "a cached snapshot must not repeat store verification",
        );
        let row = orch.db.local.query_opt_text(
            "SELECT paths_json FROM branch_conflict_episodes WHERE project_id='proj-u' AND closed_at IS NULL", (),
        ).await.unwrap().expect("refresh records one episode");
        if overlap {
            assert!(row.contains("shared.rs"), "{row}");
        } else {
            assert_eq!(row, "[]");
            assert!(orch
                .db
                .local
                .query_opt_text(
                    "SELECT detail FROM branch_conflict_episodes WHERE project_id='proj-u'",
                    (),
                )
                .await
                .unwrap()
                .unwrap()
                .contains("could not be computed"));
        }
        let frozen = orch
            .db
            .local
            .query_opt_text(
                "SELECT result_json FROM pr_conflict_probes WHERE project_id='proj-u'",
                (),
            )
            .await
            .unwrap()
            .unwrap();
        let cached = cairn_core::merge_requests::conflict_probe::cached_probe(
            &orch.db.local,
            "proj-u",
            "agent/proj-1-builder",
            &source,
            &base,
            &StoreView::Unknown("must not read this store on cache hit".into()),
        )
        .await
        .unwrap();
        assert_eq!(
            cached.outcome,
            if overlap {
                cairn_core::merge_requests::conflict_probe::ProbeOutcome::Conflicting
            } else {
                cairn_core::merge_requests::conflict_probe::ProbeOutcome::Clean
            }
        );
        for _ in 0..2 {
            orch.invalidate_pr_refresh("job-u", "repeat-test");
            assert_eq!(
                refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
                first.mergeable
            );
        }
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT result_json FROM pr_conflict_probes WHERE project_id='proj-u'",
                    ()
                )
                .await
                .unwrap()
                .unwrap(),
            frozen
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64(
                    "SELECT count(*) FROM branch_conflict_episodes WHERE project_id='proj-u'",
                    ()
                )
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM jj_reconcile_items", ())
                .await
                .unwrap(),
            Some(0)
        );
        let after = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir)
            .pin_settled_read(&store)
            .unwrap()
            .run(
                &store,
                &["op", "log", "--no-graph", "--limit", "1", "-T", "id"],
                "operation after",
            )
            .unwrap();
        assert_eq!(before, after, "refresh must not publish a jj operation");
    }

    #[tokio::test]
    async fn provider_refresh_prospective_conflict_is_cached_without_preparation() {
        assert_conflict_refresh(true, false, true).await;
    }

    #[tokio::test]
    async fn provider_refresh_without_paths_still_observes_a_conflict() {
        assert_conflict_refresh(true, false, false).await;
    }

    #[tokio::test]
    async fn local_refresh_prospective_conflict_is_cached_without_preparation() {
        assert_conflict_refresh(false, false, true).await;
    }

    #[tokio::test]
    async fn native_tip_refresh_conflict_is_cached_without_preparation() {
        assert_conflict_refresh(false, true, true).await;
    }

    #[tokio::test]
    async fn provider_refresh_interrupted_prospective_probe_still_observes_without_paths() {
        let (_repo, orch, _store, source, base) = conflict_refresh_fixture(true, false, true).await;
        let interrupted = serde_json::json!({
            "outcome":"Unknown", "paths":[], "detail":"The prospective probe was interrupted.",
            "native":[], "tip_conflicted":false, "native_unknown":null,
            "attempts":1, "next_retry_at":chrono::Utc::now().timestamp()+60,
        })
        .to_string();
        orch.db.local.execute(
            "INSERT INTO pr_conflict_probes(project_id,branch,source_head,base_head,result_json)
             VALUES ('proj-u','agent/proj-1-builder',?1,?2,?3)",
            params![source,base,interrupted],
        ).await.unwrap();
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Conflicting
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT paths_json FROM branch_conflict_episodes", ())
                .await
                .unwrap()
                .as_deref(),
            Some("[]")
        );
        assert!(orch
            .db
            .local
            .query_opt_text("SELECT detail FROM branch_conflict_episodes", ())
            .await
            .unwrap()
            .unwrap()
            .contains("could not be computed"));
    }

    #[tokio::test]
    async fn provider_refresh_divergent_heads_does_not_observe_a_conflict() {
        let (_repo, orch, store, _, _) = conflict_refresh_fixture(true, false, true).await;
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        jj.run(
            &store,
            &[
                "bookmark",
                "set",
                "agent/proj-1-builder",
                "-r",
                "main",
                "--allow-backwards",
                "--ignore-working-copy",
            ],
            "move away from provider head",
        )
        .unwrap();
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Unknown
        );
        let reason = pr_snapshot_for_job(&orch, "job-u", None)
            .await
            .unwrap()
            .mergeability_unknown_reason()
            .unwrap();
        assert!(reason.starts_with("provider heads differ:"), "{reason}");
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM pr_conflict_probes", ())
                .await
                .unwrap(),
            Some(1)
        );
    }

    fn advance_store_main(orch: &Orchestrator, store: &std::path::Path) -> String {
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        jj.run(
            store,
            &[
                "new",
                "main",
                "-m",
                "landed elsewhere",
                "--ignore-working-copy",
            ],
            "advance main",
        )
        .unwrap();
        jj.run(
            store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                "@",
                "--ignore-working-copy",
            ],
            "advance main bookmark",
        )
        .unwrap();
        cairn_core_base::jj::bookmark_commit_checked(
            &jj.pin_settled_read(store).unwrap(),
            store,
            "main",
        )
        .unwrap()
        .unwrap()
    }

    async fn refresh_with_lagging_provider_base(overlap: bool) -> MergeableState {
        let (_repo, orch, store, source, provider_base) =
            conflict_refresh_fixture_with_provider_state(true, false, overlap, false, false).await;
        let base = advance_store_main(&orch, &store);
        assert_ne!(base, provider_base);
        let mergeable = refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable;
        let probed = orch
            .db
            .local
            .query_opt_text(
                "SELECT base_head FROM pr_conflict_probes WHERE source_head=?1",
                params![source],
            )
            .await
            .unwrap();
        assert_eq!(
            probed,
            Some(base),
            "the store's own base is the pair probed"
        );
        mergeable
    }

    #[tokio::test]
    async fn a_lagging_provider_base_publishes_the_store_probes_clean_answer() {
        assert_eq!(
            refresh_with_lagging_provider_base(false).await,
            MergeableState::Mergeable
        );
    }

    #[tokio::test]
    async fn a_lagging_provider_base_publishes_the_store_probes_conflict() {
        assert_eq!(
            refresh_with_lagging_provider_base(true).await,
            MergeableState::Conflicting
        );
    }

    #[tokio::test]
    async fn a_provider_conflict_against_another_base_is_not_observed() {
        let (_repo, orch, store, source, _) = conflict_refresh_fixture(true, false, true).await;
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        jj.run(
            &store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                &source,
                "--allow-backwards",
                "--ignore-working-copy",
            ],
            "move store base away from provider",
        )
        .unwrap();
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Mergeable
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0),
            "a provider conflict about another base is not evidence about this pair"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM pr_conflict_probes", ())
                .await
                .unwrap(),
            Some(1)
        );
    }

    #[tokio::test]
    async fn clean_tip_with_conflicted_intermediates_does_not_wake() {
        let (_repo, orch, store, _, _) = conflict_refresh_fixture(false, true, true).await;
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        jj.run(
            &store,
            &["new", "agent/proj-1-builder", "--ignore-working-copy"],
            "resolution descendant",
        )
        .unwrap();
        jj.run(
            &store,
            &[
                "restore",
                "--from",
                "main",
                "--to",
                "@",
                "shared.rs",
                "--ignore-working-copy",
            ],
            "resolve tip",
        )
        .unwrap();
        jj.run(
            &store,
            &[
                "bookmark",
                "set",
                "agent/proj-1-builder",
                "-r",
                "@",
                "--ignore-working-copy",
            ],
            "resolved bookmark",
        )
        .unwrap();
        let view = StoreView::capture(
            &orch.jj_binary_path,
            &orch.config_dir,
            _repo.path().to_str().unwrap(),
        );
        let report = source_conflict_report(&view, "agent/proj-1-builder", Some("main"));
        assert!(
            report.report().is_some(),
            "fixture retains the conflicted intermediate"
        );
        assert!(!report.tip_conflicted(), "fixture tip must be clean");
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Mergeable
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn refresh_does_not_wake_a_child_held_by_its_parent() {
        let (_repo, orch, store, _, base) = conflict_refresh_fixture(false, false, true).await;
        orch.db.local.execute(
            "INSERT INTO jj_reconcile_intents(id,project_id,store_path,target_branch,destination_commit,created_at,updated_at)
             VALUES ('parent-session','proj-u',?1,'grandparent',?2,1,1)",
            params![store.to_string_lossy().as_ref(),base],
        ).await.unwrap();
        orch.db.local.execute(
            "INSERT INTO jj_reconcile_items(intent_id,bookmark,updated_at,resolution_state,diagnostic_version)
             VALUES ('parent-session','main',1,'open',1)", (),
        ).await.unwrap();
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Conflicting
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0)
        );
    }

    #[tokio::test]
    async fn inconclusive_probe_retries_then_refresh_observes_conflict_once() {
        use cairn_core::merge_requests::conflict_probe::{
            cached_probe_with, CachedProbe, ProbeOutcome, ProbeRequest,
        };
        let (repo, orch, _store, source, base) = conflict_refresh_fixture(false, false, true).await;
        orch.db.local.execute_script(
            "INSERT INTO sessions(id,job_id,status,created_at,updated_at) VALUES ('retry-owner-session','job-u','open',1,1);
             UPDATE jobs SET current_session_id='retry-owner-session' WHERE id='job-u';
             INSERT INTO runs(id,job_id,issue_id,project_id,status,created_at,updated_at)
             VALUES ('retry-owner-run','job-u','issue-u','proj-u','live',1,1);",
        ).await.unwrap();
        let now = chrono::Utc::now().timestamp();
        let view = StoreView::capture(
            &orch.jj_binary_path,
            &orch.config_dir,
            repo.path().to_str().unwrap(),
        );
        let timed_out = cached_probe_with(
            &orch.db.local,
            ProbeRequest {
                project_id: "proj-u",
                branch: "agent/proj-1-builder",
                source: &source,
                base: &base,
                view: &view,
                now,
            },
            |_, _, _| CachedProbe::unknown("prospective PR conflict probe timed out".into()),
        )
        .await
        .unwrap();
        assert_eq!(timed_out.outcome, ProbeOutcome::Unknown);
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Unknown
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0)
        );
        let mut persisted = serde_json::to_value(&timed_out).unwrap();
        assert_eq!(persisted["attempts"], 1);
        assert_eq!(persisted["next_retry_at"], now + 60);
        let no_view = StoreView::Unknown("must not inspect inside backoff".into());
        let during = cached_probe_with(
            &orch.db.local,
            ProbeRequest {
                project_id: "proj-u",
                branch: "agent/proj-1-builder",
                source: &source,
                base: &base,
                view: &no_view,
                now: now + 59,
            },
            |_, _, _| panic!("must not compute inside backoff"),
        )
        .await
        .unwrap();
        assert_eq!(serde_json::to_value(during).unwrap(), persisted);
        persisted["next_retry_at"] = serde_json::json!(now - 1);
        orch.db
            .local
            .execute(
                "UPDATE pr_conflict_probes SET result_json=?1",
                params![persisted.to_string()],
            )
            .await
            .unwrap();
        orch.invalidate_pr_refresh("job-u", "retry-due");
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Conflicting
        );
        for _ in 0..2 {
            orch.invalidate_pr_refresh("job-u", "repeat-conclusive");
            refresh_pr_for_job(&orch, "job-u").await.unwrap();
        }
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(1)
        );
        let final_result: serde_json::Value = serde_json::from_str(
            &orch
                .db
                .local
                .query_opt_text("SELECT result_json FROM pr_conflict_probes", ())
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(orch.db.local.query_opt_i64(
            "SELECT count(*) FROM attention_pushes WHERE key LIKE 'direct:reconcile:conflict-episode:%'", (),
        ).await.unwrap(), Some(1), "a retry and repeated conclusive observations queue one owner notice");
        assert_eq!(final_result["attempts"], 2);
        assert_eq!(final_result["outcome"], "Conflicting");
        assert!(final_result["next_retry_at"].is_null());
    }

    #[tokio::test]
    async fn inconclusive_probe_backoff_and_exhaustion_survive_poll_restarts() {
        use cairn_core::merge_requests::conflict_probe::{cached_probe_with, ProbeRequest};
        let db = migrated_db().await;
        seed_open_unbound_mr(&db, "job-u", None).await;
        let mut last = None;
        for (attempt, now) in [1000, 1060, 1180, 1420, 1900].into_iter().enumerate() {
            let view = StoreView::Unknown(format!("native probe failed on attempt {attempt}"));
            let result = cached_probe_with(
                &db,
                ProbeRequest {
                    project_id: "proj-u",
                    branch: "agent/proj-1-builder",
                    source: "source",
                    base: "base",
                    view: &view,
                    now,
                },
                |_, _, _| panic!("unreadable native state must not run prospective"),
            )
            .await
            .unwrap();
            let json = serde_json::to_value(&result).unwrap();
            assert_eq!(json["attempts"], attempt + 1);
            if attempt < 4 {
                assert_eq!(json["next_retry_at"], now + (60_i64 << attempt));
                let unreadable = StoreView::Unknown(
                    "a different reason must not replace cached evidence during backoff".into(),
                );
                let repeat = cached_probe_with(
                    &db,
                    ProbeRequest {
                        project_id: "proj-u",
                        branch: "agent/proj-1-builder",
                        source: "source",
                        base: "base",
                        view: &unreadable,
                        now: now + (60_i64 << attempt) - 1,
                    },
                    |_, _, _| panic!("no prospective work in backoff"),
                )
                .await
                .unwrap();
                assert_eq!(serde_json::to_value(repeat).unwrap(), json);
            }
            last = Some(json);
        }
        let late = cached_probe_with(
            &db,
            ProbeRequest {
                project_id: "proj-u",
                branch: "agent/proj-1-builder",
                source: "source",
                base: "base",
                view: &StoreView::Absent,
                now: 1_000_000,
            },
            |_, _, _| panic!("exhausted pair must not compute"),
        )
        .await
        .unwrap();
        assert_eq!(serde_json::to_value(&late).unwrap(), last.unwrap());
        assert!(late
            .inconclusive_note()
            .unwrap()
            .contains("retry budget exhausted"));
    }

    #[tokio::test]
    async fn conflicted_base_is_an_exclusion_not_provider_merge_gating() {
        let (_repo, orch, _store, source, base) =
            conflict_refresh_fixture_with_provider_state(true, false, true, false, true).await;
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Mergeable
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0)
        );
        let stored = orch
            .db
            .local
            .query_opt_text("SELECT result_json FROM pr_conflict_probes", ())
            .await
            .unwrap()
            .unwrap();
        let record: serde_json::Value = serde_json::from_str(&stored).unwrap();
        assert_eq!(record["base_conflicted"], true);
        assert!(record["native_unknown"].is_null());
        assert!(record["next_retry_at"].is_null());
        cairn_core::merge_requests::conflict_probe::cached_probe(
            &orch.db.local,
            "proj-u",
            "agent/proj-1-builder",
            &source,
            &base,
            &StoreView::Unknown("excluded pair must not be reprobed".into()),
        )
        .await
        .unwrap();
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT result_json FROM pr_conflict_probes", ())
                .await
                .unwrap()
                .unwrap(),
            stored
        );
    }

    #[tokio::test]
    async fn provider_mergeable_stays_mergeable_when_prospective_probe_is_inconclusive() {
        use cairn_core::merge_requests::conflict_probe::{
            cached_probe_with, CachedProbe, ProbeRequest,
        };
        let (repo, orch, _store, source, base) =
            conflict_refresh_fixture_with_provider_state(true, false, false, false, false).await;
        let view = StoreView::capture(
            &orch.jj_binary_path,
            &orch.config_dir,
            repo.path().to_str().unwrap(),
        );
        cached_probe_with(
            &orch.db.local,
            ProbeRequest {
                project_id: "proj-u",
                branch: "agent/proj-1-builder",
                source: &source,
                base: &base,
                view: &view,
                now: chrono::Utc::now().timestamp(),
            },
            |_, _, _| CachedProbe::unknown("prospective PR conflict probe timed out".into()),
        )
        .await
        .unwrap();
        let cache = refresh_pr_for_job(&orch, "job-u").await.unwrap();
        assert_eq!(cache.mergeable, MergeableState::Mergeable);
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0)
        );
        let section = render_live_pr_section(&orch, "job-u", "cairn://test/pr", false, None)
            .await
            .unwrap();
        assert!(section.contains("Mergeable: MERGEABLE"), "{section}");
        assert!(
            section.contains("probe inconclusive") && section.contains("timed out"),
            "{section}"
        );
    }

    #[tokio::test]
    async fn local_refresh_generic_probe_failure_does_not_fabricate_a_conflict() {
        let (_repo, orch, _store, source, base) =
            conflict_refresh_fixture(false, false, true).await;
        let failed = serde_json::json!({
            "outcome":"Unknown", "paths":[], "detail":"merge-tree failed: fatal: missing object",
            "native":[], "tip_conflicted":false, "native_unknown":null,
            "attempts":1, "next_retry_at":chrono::Utc::now().timestamp()+60,
        })
        .to_string();
        orch.db.local.execute(
            "INSERT INTO pr_conflict_probes(project_id,branch,source_head,base_head,result_json)
             VALUES ('proj-u','agent/proj-1-builder',?1,?2,?3)",
            params![source,base,failed],
        ).await.unwrap();
        assert_eq!(
            refresh_pr_for_job(&orch, "job-u").await.unwrap().mergeable,
            MergeableState::Unknown
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM branch_conflict_episodes", ())
                .await
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM jj_reconcile_items", ())
                .await
                .unwrap(),
            Some(0)
        );
    }
    use crate::actions::test_support::{
        migrated_db, test_orchestrator, test_orchestrator_with_emitter,
    };
    use crate::publication::DiscoveredPr;
    use cairn_core::models::PrState;
    use cairn_core_base::services::testing::MockGitClient;
    use cairn_core_base::services::GitOutput;
    use cairn_db::turso::params;
    use std::sync::Arc;

    async fn seed_open_unbound_mr(db: &LocalDb, job_id: &str, recorded_number: Option<i64>) {
        let job_id = job_id.to_string();
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-u', 'default', 'P', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-u', 'proj-u', 1, 'Issue', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-u', 'recipe-1', 'issue-u', 'proj-u', 'running', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, status, issue_id, project_id, created_at, updated_at)
                     VALUES (?1, 'exec-u', 'builder', 'complete', 'issue-u', 'proj-u', 1, 1)",
                    params![job_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch, target_branch, status, opened_at, updated_at, is_local, github_pr_number, additions, deletions)
                     VALUES ('mr-u', ?1, 'proj-u', 'issue-u', 'A change', 'Body', 'agent/proj-1-builder', 'main', 'open', 1, 1, 0, ?2, 2126840, 30)",
                    params![job_id.as_str(), recorded_number],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    // WHY: `git ls-remote` reports an absent branch as success with empty output.
    fn git_without_the_branch_on_origin() -> MockGitClient {
        let mut git = MockGitClient::new();
        git.expect_run().returning(|_, _| {
            Ok(GitOutput {
                success: true,
                stdout: String::new(),
                stderr: String::new(),
            })
        });
        git
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_unreached_branch_is_not_an_open_pull_request() {
        let orch = test_orchestrator(migrated_db().await, git_without_the_branch_on_origin());
        seed_open_unbound_mr(&orch.db.local, "job-u", None).await;

        let cache = refresh_pr_for_job(&orch, "job-u").await.unwrap();

        assert_eq!(cache.state, PrState::Unpublished);
        assert_eq!(cache.pr_number, None);
        assert_eq!(cache.mergeable, MergeableState::Unknown);
        assert_eq!(
            cache.additions, None,
            "a fabricated diffstat must not survive"
        );
        assert_eq!(cache.deletions, None);

        // WHY: the desktop's cached path reads these columns directly, so a stale value
        // must be cleared from the row, not only hidden by this read.
        let stored: (Option<i64>, Option<i64>) = orch
            .db
            .local
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT additions, deletions FROM merge_requests WHERE id = 'mr-u'",
                            (),
                        )
                        .await?;
                    let row = rows.next().await?.unwrap();
                    Ok((row.opt_i64(0)?, row.opt_i64(1)?))
                })
            })
            .await
            .unwrap();
        assert_eq!(stored, (None, None));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_zero_binding_is_treated_as_no_pull_request() {
        let orch = test_orchestrator(migrated_db().await, git_without_the_branch_on_origin());
        seed_open_unbound_mr(&orch.db.local, "job-u", Some(0)).await;

        let context = try_resolve_mr_context_for_job(&orch.db.local, "job-u")
            .await
            .unwrap()
            .expect("the row resolves");
        assert_eq!(
            context.github_pr_number, None,
            "a zero must not present itself as pull request #0"
        );

        let cache = refresh_pr_for_job(&orch, "job-u").await.unwrap();
        assert_eq!(cache.pr_number, None);
        assert_eq!(cache.state, PrState::Unpublished);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_shared_snapshot_carries_the_time_it_read() {
        let orch = test_orchestrator(migrated_db().await, MockGitClient::new());
        seed_local_open_mr(&orch.db.local, "job-c").await;

        let before = chrono::Utc::now().timestamp();
        let first = pr_snapshot_for_job(&orch, "job-c", None).await.unwrap();
        let after = chrono::Utc::now().timestamp();
        assert!(
            before <= first.read_at && first.read_at <= after,
            "read_at {} lies outside the computation [{before}, {after}]",
            first.read_at
        );

        let joined = pr_snapshot_for_job(&orch, "job-c", None).await.unwrap();
        assert_eq!(orch.pr_refresh_cache().counters().misses, 1);
        assert_eq!(joined.read_at, first.read_at);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refreshing_a_recorded_local_merge_retries_the_issue_cascade() {
        let db = migrated_db().await;
        cairn_core::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job(&db).await;
        db.execute_script(
            "INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,created_at,updated_at)
               VALUES('queued','exec-pr-node','issue-pr-node','proj-pr-node','pending','reviewer',1,1);
             UPDATE merge_requests SET status='merged',merged_at=42,is_local=1,
                 github_pr_number=NULL,github_pr_url=NULL WHERE id='mr-pr-node';"
        ).await.unwrap();
        let orch = test_orchestrator(db, MockGitClient::new());
        let first = refresh_pr_for_job(&orch, "builder-job").await.unwrap();
        assert_eq!(first.state, PrState::Merged);
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT status FROM issues WHERE id='issue-pr-node'", (),)
                .await
                .unwrap()
                .as_deref(),
            Some("merged")
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT status FROM jobs WHERE id='queued'", (),)
                .await
                .unwrap()
                .as_deref(),
            Some("cancelled")
        );
        let completed = orch
            .db
            .local
            .query_opt_i64(
                "SELECT completed_at FROM issues WHERE id='issue-pr-node'",
                (),
            )
            .await
            .unwrap();
        refresh_pr_for_job(&orch, "builder-job").await.unwrap();
        assert_eq!(
            orch.db
                .local
                .query_opt_i64(
                    "SELECT completed_at FROM issues WHERE id='issue-pr-node'",
                    (),
                )
                .await
                .unwrap(),
            completed
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64(
                    "SELECT COUNT(*) FROM pr_node_port_fires WHERE port='merge'",
                    (),
                )
                .await
                .unwrap(),
            Some(1)
        );
    }

    struct ReopenClock(i64);

    impl cairn_core_base::services::Clock for ReopenClock {
        fn now(&self) -> i64 {
            self.0
        }

        fn now_u64(&self) -> u64 {
            self.0 as u64
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn historical_artifact_reads_do_not_resolve_reopened_work() {
        use super::super::resolution::{resolve_observed_pr_node, Landed};
        use cairn_core::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job;

        for bound in [false, true] {
            for merged in [false, true] {
                for newer_open in [false, true] {
                    let db = migrated_db().await;
                    seed_pr_node_merge_request_for_artifact_job(&db).await;
                    db.execute(
                        "UPDATE merge_requests SET is_local=1 WHERE id='mr-pr-node'",
                        (),
                    )
                    .await
                    .unwrap();
                    let orch = test_orchestrator(db, MockGitClient::new());
                    let resolution = if merged {
                        PrNodeResolution::Merge
                    } else {
                        PrNodeResolution::Close
                    };
                    if bound {
                        resolve_observed_pr_node(
                            &orch,
                            "builder-job",
                            resolution,
                            Landed::default(),
                            None,
                        )
                        .await
                        .unwrap();
                    } else {
                        super::super::resolution::resolve_pr_node(
                            &orch,
                            "builder-job",
                            resolution,
                            None,
                            None,
                        )
                        .await
                        .unwrap();
                    }
                    let resolved_at = orch
                        .db
                        .local
                        .query_opt_i64(
                            "SELECT completed_at FROM issues WHERE id='issue-pr-node'",
                            (),
                        )
                        .await
                        .unwrap()
                        .unwrap();
                    cairn_core::issues::crud::unresolve(
                        &orch.db.local,
                        &ReopenClock(resolved_at),
                        "issue-pr-node",
                    )
                    .await
                    .unwrap();
                    orch.db.local.execute_script(
                        "INSERT INTO jobs(id,execution_id,issue_id,project_id,status,node_name,created_at,updated_at)
                         VALUES('new-queued','exec-pr-node','issue-pr-node','proj-pr-node','pending','queued',1,1),
                               ('new-running','exec-pr-node','issue-pr-node','proj-pr-node','running','running',1,1);"
                    ).await.unwrap();
                    if newer_open {
                        orch.db.local.execute_script(
                            "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
                             VALUES('new-mr','new-running','proj-pr-node','issue-pr-node','New','new-branch','main','open',2,2);"
                        ).await.unwrap();
                    }
                    let before = orch
                        .db
                        .local
                        .query_opt_text("SELECT status FROM issues WHERE id='issue-pr-node'", ())
                        .await
                        .unwrap();
                    assert!(!matches!(before.as_deref(), Some("merged" | "closed")));
                    orch.invalidate_pr_refresh("builder-job", "reopen-test");
                    let mut snapshot = compute_pr_snapshot(&orch, "builder-job").await.unwrap();
                    if bound {
                        orch.db
                            .local
                            .execute(
                                "UPDATE merge_requests SET is_local=0,github_pr_number=7,
                             github_pr_url='https://github.com/example/repo/pull/7'
                             WHERE id='mr-pr-node'",
                                (),
                            )
                            .await
                            .unwrap();
                        snapshot.unbound = None;
                        snapshot.observed = Some(ObservedResolution {
                            owner_id: "builder-job".into(),
                            resolution,
                            merged_commit: None,
                            merged_source: None,
                            project_id: "proj-pr-node".into(),
                            target_branch: None,
                            resolved_at: Some(resolved_at),
                            github_prose: None,
                        });
                    }
                    let snapshot = Arc::new(snapshot);
                    orch.pr_refresh_cache()
                        .get_or_compute("builder-job", || async { Some(snapshot.clone()) })
                        .await
                        .unwrap();
                    let section = render_live_pr_section(
                        &orch,
                        "builder-job",
                        "cairn://test/pr",
                        false,
                        None,
                    )
                    .await
                    .unwrap();
                    assert!(
                        section.contains(if merged { "MERGED" } else { "CLOSED" }),
                        "{section}"
                    );
                    assert_eq!(
                        orch.db
                            .local
                            .query_opt_text(
                                "SELECT status FROM issues WHERE id='issue-pr-node'",
                                (),
                            )
                            .await
                            .unwrap(),
                        before,
                        "bound={bound} merged={merged} newer={newer_open}"
                    );
                    for (job, status) in [("new-queued", "pending"), ("new-running", "running")] {
                        assert_eq!(
                            orch.db
                                .local
                                .query_opt_text("SELECT status FROM jobs WHERE id=?1", (job,),)
                                .await
                                .unwrap()
                                .as_deref(),
                            Some(status)
                        );
                    }
                    assert_eq!(
                        orch.db
                            .local
                            .query_opt_i64(
                                "SELECT resolution_generation FROM issues WHERE id='issue-pr-node'",
                                (),
                            )
                            .await
                            .unwrap(),
                        Some(1)
                    );
                    if newer_open {
                        assert_eq!(
                            orch.db
                                .local
                                .query_opt_text(
                                    "SELECT status FROM merge_requests WHERE id='new-mr'",
                                    (),
                                )
                                .await
                                .unwrap()
                                .as_deref(),
                            Some("open")
                        );
                    }
                }
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_open_shows_its_failure_on_the_artifact() {
        let orch = test_orchestrator(migrated_db().await, git_without_the_branch_on_origin());
        seed_open_unbound_mr(&orch.db.local, "job-u", None).await;
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, error_message, completed_at, created_at, parent_job_id)
                         VALUES ('ar-u', 'exec-u', 'pr', 'builtin:pr', 'issue-u', 'proj-u', 'failed', 'gh pr create failed: No commits between main and agent/proj-1-builder', 5, 2, 'job-u')",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let section = render_live_pr_section(&orch, "job-u", "cairn://x/pr", false, None)
            .await
            .expect("a job with a merge request yields a section");

        assert!(section.contains("No commits between"), "{section}");
        assert!(
            section.contains("### Live PR description\n\nBody"),
            "{section}"
        );
        for (artifact_body, visible) in [(Some(" \nBody\n "), false), (Some("Other"), true)] {
            let section =
                render_live_pr_section(&orch, "job-u", "cairn://x/pr", false, artifact_body)
                    .await
                    .unwrap();
            assert_eq!(
                section.contains("### Live PR description"),
                visible,
                "{section}"
            );
            assert!(section.contains("No commits between"), "{section}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_local_only_change_stays_open() {
        let mut git = MockGitClient::new();
        git.expect_run().never();
        let orch = test_orchestrator(migrated_db().await, git);
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                         VALUES ('proj-l', 'default', 'P', 'proj', '/repo', 'main', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                         VALUES ('issue-l', 'proj-l', 1, 'Issue', 'active', 1, 1)",
                        (),
                    )
                    .await?;
                    conn.execute(
                        "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, is_local)
                         VALUES ('mr-l', 'job-l', 'proj-l', 'issue-l', 'A change', 'agent/proj-1-builder', 'main', 'open', 1, 1, 1)",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let cache = refresh_pr_for_job(&orch, "job-l").await.unwrap();
        assert_eq!(cache.state, PrState::Open);
        assert_eq!(cache.pr_number, None, "a local change has no PR number");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_discovered_pull_request_is_bound_to_the_row() {
        let orch = test_orchestrator(migrated_db().await, MockGitClient::new());
        seed_open_unbound_mr(&orch.db.local, "job-u", Some(0)).await;

        let mr_context = try_resolve_mr_context_for_job(&orch.db.local, "job-u")
            .await
            .unwrap()
            .expect("the row resolves");
        let bound = adopt_discovered_binding(
            &orch,
            &orch.db.local,
            &mr_context,
            Some(&Publication::Bound(DiscoveredPr {
                number: 2797,
                url: "https://github.com/octo/widget/pull/2797".to_string(),
                state: "OPEN".to_string(),
            })),
        )
        .await;
        assert_eq!(
            bound,
            Some((2797, "https://github.com/octo/widget/pull/2797".to_string()))
        );

        let context = try_resolve_mr_context_for_job(&orch.db.local, "job-u")
            .await
            .unwrap()
            .expect("the row resolves");
        assert_eq!(context.github_pr_number, Some(2797));
    }

    #[test]
    fn a_divergent_head_outranks_the_local_conflict_probe() {
        let conflicted = |tip_conflicted| {
            SourceConflicts::Conflicted(
                cairn_core::merge_requests::conflict::SourceConflictReport {
                    commits: Vec::new(),
                    tip_conflicted,
                },
            )
        };
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &conflicted(true)),
            MergeableState::Conflicting
        );
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, true, &conflicted(true)),
            MergeableState::Unknown
        );
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, true, &SourceConflicts::Clean),
            MergeableState::Unknown
        );
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &SourceConflicts::Clean),
            MergeableState::Mergeable
        );
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &conflicted(false)),
            MergeableState::Mergeable
        );
        assert_eq!(
            published_mergeable(MergeableState::Conflicting, false, &SourceConflicts::Clean),
            MergeableState::Conflicting
        );
        let unknown = SourceConflicts::Unknown("the store has 2 concurrent operation heads".into());
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &unknown),
            MergeableState::Unknown
        );
    }

    #[test]
    fn each_unjudged_pair_names_its_own_cause() {
        use cairn_core::merge_requests::conflict_probe::{CachedProbe, ProbeOutcome};
        let (src, tgt) = ("agent/x", "main");
        let ProbePair::Unreadable(no_source) =
            probe_pair(&HeadComparison::Unknown, Some("b".into()), src, tgt)
        else {
            panic!("an unknown head has no pair")
        };
        assert!(
            no_source.starts_with("source and base pair not readable:"),
            "{no_source}"
        );
        assert!(no_source.contains("`agent/x`"), "{no_source}");
        let ProbePair::Unreadable(no_base) =
            probe_pair(&HeadComparison::Equal("s".into()), None, src, tgt)
        else {
            panic!("a missing base has no pair")
        };
        assert!(
            no_base.starts_with("source and base pair not readable:"),
            "{no_base}"
        );
        assert!(no_base.contains("`main` bookmark"), "{no_base}");
        assert_eq!(
            probe_pair(
                &HeadComparison::Equal("s".into()),
                Some("b".into()),
                src,
                tgt
            ),
            ProbePair::PullRequest {
                source: "s".into(),
                base: "b".into()
            }
        );

        let inconclusive = CachedProbe::unknown("merge-tree timed out".into());
        for provider_base in [Some("0123456789abcdef"), None] {
            let (mergeable, conflicts) = settle_exact_pair(
                MergeableState::Mergeable,
                provider_base,
                "fedcba9876543210",
                tgt,
                &inconclusive,
            );
            let reason = conflicts.unknown().unwrap();
            assert!(reason.starts_with("provider base unknown:"), "{reason}");
            assert!(reason.contains("merge-tree timed out"), "{reason}");
            assert_eq!(
                published_mergeable(mergeable, false, &conflicts),
                MergeableState::Unknown,
                "GitHub's bit about another base is not a verdict on this pair"
            );
        }
        let (mergeable, conflicts) = settle_exact_pair(
            MergeableState::Mergeable,
            Some("b"),
            "b",
            tgt,
            &inconclusive,
        );
        assert!(conflicts.unknown().is_none());
        assert_eq!(mergeable, MergeableState::Mergeable);
        let mut clean = CachedProbe::unknown(String::new());
        clean.outcome = ProbeOutcome::Clean;
        assert_eq!(
            settle_exact_pair(MergeableState::Conflicting, Some("old"), "b", tgt, &clean).0,
            MergeableState::Mergeable
        );
        let mut conflicting = CachedProbe::unknown(String::new());
        conflicting.outcome = ProbeOutcome::Conflicting;
        assert_eq!(
            settle_exact_pair(
                MergeableState::Mergeable,
                Some("old"),
                "b",
                tgt,
                &conflicting
            )
            .0,
            MergeableState::Conflicting
        );

        let reason = heads_differ_reason(
            &HeadDivergence {
                pr_head: "aaaaaaaaaaaaaaaa".into(),
                branch_head: "bbbbbbbbbbbbbbbb".into(),
                pr_is_behind: true,
            },
            src,
        );
        assert_eq!(
            reason,
            "provider heads differ: the pull request holds aaaaaaaaaaaa, while `agent/x` holds bbbbbbbbbbbb"
        );
    }

    #[test]
    fn a_verdict_needs_the_version_the_world_can_see() {
        assert!(verdict_is_licensed(
            &Publication::LocalOnly,
            None,
            Some("aaaa")
        ));
        assert!(verdict_is_licensed(
            &Publication::NoPullRequest,
            Some("aaaa"),
            Some("aaaa")
        ));
        assert!(!verdict_is_licensed(
            &Publication::NoPullRequest,
            Some("aaaa"),
            Some("bbbb")
        ));
        assert!(!verdict_is_licensed(
            &Publication::BranchAbsent,
            None,
            Some("aaaa")
        ));
        assert!(!verdict_is_licensed(
            &Publication::Unknown {
                reason: "offline".to_string()
            },
            None,
            Some("aaaa")
        ));
    }

    async fn seed_closed_local_mr(db: &LocalDb, job_id: &str) {
        let job_id = job_id.to_string();
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-r', 'default', 'P', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-r', 'proj-r', 1, 'Issue', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                     VALUES ('mr-r', ?1, 'proj-r', 'issue-r', 'Team PR', 'agent/proj-1-builder', 'main', 'closed', 1, 1)",
                    params![job_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    async fn seed_local_open_mr(db: &LocalDb, job_id: &str) {
        let job_id = job_id.to_string();
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-c', 'default', 'P', 'projc', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-c', 'proj-c', 1, 'Issue', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, is_local)
                     VALUES ('mr-c', ?1, 'proj-c', 'issue-c', 'A change', 'agent/proj-1-builder', 'main', 'open', 1, 1, 1)",
                    params![job_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    fn merge_request_events(
        emitter: &cairn_core_base::services::testing::CapturingEmitter,
    ) -> usize {
        emitter
            .events_named("db-change")
            .into_iter()
            .filter(|payload| {
                payload.get("table").and_then(|t| t.as_str()) == Some("merge_requests")
            })
            .count()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_repeat_read_of_unchanged_state_probes_nothing_and_emits_nothing() {
        let (orch, emitter) =
            test_orchestrator_with_emitter(migrated_db().await, MockGitClient::new());
        seed_local_open_mr(&orch.db.local, "job-c").await;

        let first = refresh_pr_for_job(&orch, "job-c").await.unwrap();
        assert_eq!(first.state, PrState::Open);
        let after_first = merge_request_events(&emitter);

        for _ in 0..8 {
            let repeat = refresh_pr_for_job(&orch, "job-c").await.unwrap();
            assert_eq!(repeat.state, first.state);
            assert_eq!(repeat.mergeable, first.mergeable);
        }

        assert_eq!(
            merge_request_events(&emitter),
            after_first,
            "a warm read must not emit a merge_requests change"
        );
        assert_eq!(
            orch.pr_refresh_cache().counters().misses,
            1,
            "one computation served every read"
        );
        assert_eq!(orch.pr_refresh_cache().counters().hits, 8);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_of_one_pull_request_compute_once() {
        let orch =
            std::sync::Arc::new(test_orchestrator(migrated_db().await, MockGitClient::new()));
        seed_local_open_mr(&orch.db.local, "job-c").await;

        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(16));
        let mut readers = Vec::new();
        for _ in 0..16 {
            let orch = orch.clone();
            let barrier = barrier.clone();
            readers.push(cairn_common::task::spawn(async move {
                barrier.wait().await;
                refresh_pr_for_job(&orch, "job-c").await.unwrap().state
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), PrState::Open);
        }

        assert_eq!(
            orch.pr_refresh_cache().counters().misses,
            1,
            "sixteen concurrent readers must produce one refresh"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_explicit_refresh_recomputes_once() {
        let orch = test_orchestrator(migrated_db().await, MockGitClient::new());
        seed_local_open_mr(&orch.db.local, "job-c").await;

        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        assert_eq!(orch.pr_refresh_cache().counters().misses, 1);

        refresh_pr_for_job_live(&orch, "job-c", Instant::now())
            .await
            .unwrap();
        assert_eq!(orch.pr_refresh_cache().counters().misses, 2);

        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        assert_eq!(
            orch.pr_refresh_cache().counters().misses,
            2,
            "the read after an explicit refresh is warm again"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn invalidating_one_job_leaves_another_warm() {
        let orch = test_orchestrator(migrated_db().await, MockGitClient::new());
        seed_local_open_mr(&orch.db.local, "job-c").await;
        seed_closed_local_mr(&orch.db.local, "job-r").await;

        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        refresh_pr_for_job(&orch, "job-r").await.unwrap();
        assert_eq!(orch.pr_refresh_cache().counters().misses, 2);

        orch.invalidate_pr_refresh("job-c", "test");
        refresh_pr_for_job(&orch, "job-r").await.unwrap();
        assert_eq!(
            orch.pr_refresh_cache().counters().misses,
            2,
            "the untouched job stayed warm"
        );
        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        assert_eq!(orch.pr_refresh_cache().counters().misses, 3);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_resolved_change_settles_and_an_open_one_stays_live() {
        let now = chrono::Utc::now().timestamp();
        let settled = PrCache {
            id: "mr".into(),
            job_id: None,
            project_id: None,
            pr_number: Some(1),
            pr_url: String::new(),
            title: None,
            body: None,
            state: PrState::Merged,
            is_draft: false,
            review_decision: None,
            mergeable: MergeableState::Unknown,
            additions: None,
            deletions: None,
            checks_status: None,
            checks: Vec::new(),
            fetched_at: now,
            updated_at: now,
            is_local: false,
            source_branch: None,
            target_branch: None,
            conflict_wake: None,
        };
        assert_eq!(PrSnapshot::expiry(&settled, now), None);

        let unresolved = PrCache {
            state: PrState::Open,
            ..settled.clone()
        };
        assert_eq!(
            PrSnapshot::expiry(&unresolved, now),
            Some(now + UNRESOLVED_FRESHNESS_SECS),
            "a pull request GitHub has not finished judging stays live"
        );

        let resolved_open = PrCache {
            state: PrState::Open,
            mergeable: MergeableState::Mergeable,
            checks_status: Some(cairn_core::models::ChecksStatus::Success),
            ..settled
        };
        assert_eq!(
            PrSnapshot::expiry(&resolved_open, now),
            Some(now + RESOLVED_FRESHNESS_SECS)
        );
    }
}
