//! Read-side PR presentation: GitHub / local cache refresh, the live `/pr`
//! markdown section, and PR close.

use crate::execution::teardown::{cleanup_issue_jobs, TeardownReason, TeardownScope};
use crate::github::api;
use crate::github::credentials::{get_owner_repo, get_owner_repo_for_pr};
use crate::models::{Check, CheckState, MergeableState, PrCache, PrState};
use crate::orchestrator::Orchestrator;
use crate::pr_data::helpers::{
    compute_checks_status, fetch_checks_via_api, fetch_pr_via_api, ParsedPrDetails,
};
use crate::pr_data::publication::{
    classify_heads, probe_unbound_publication, publication_summary, short_commit, DiscoveredPr,
    HeadComparison, HeadDivergence, Publication, UNVERIFIED_VERDICT_NOTE,
};
use crate::security::broker::github::installation_authority;
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use super::conflict::{
    conflict_recovery_hint, format_conflicted_commits, unknown_conflict_note, SourceConflicts,
    StoreView,
};
use super::context::{
    db_error, load_mr_branches, load_mr_issue_id, resolve_mr_context_for_job,
    try_resolve_mr_context_for_job, MrContext, PrNodeResolution,
};
use super::resolution::{
    provenance_links, render_resolution_provenance, resolve_observed_pr_node,
    resolve_recorded_pr_node,
};

/// The mergeability an artifact may publish for a live pull request.
///
/// The precedence here is the whole point, because the three inputs do not all
/// have the same subject. GitHub's bit is about the head the pull request holds.
/// The conflict probe is about the commit the branch holds now.
///
/// When those are the same commit, both describe the change under review, and
/// the local probe wins: GitHub reports a jj-conflicted commit as mergeable, and
/// it is not.
///
/// When they are NOT the same commit, the two answers have different subjects
/// and neither is a verdict on this pull request. The answer is then UNKNOWN,
/// and the artifact states both facts in prose rather than compressing two
/// subjects into one word — attributing a property of the branch's current tree
/// to a pull request that does not contain it is the same error as the green
/// signal this whole path exists to stop.
///
/// UNKNOWN is not a weaker block than CONFLICTING. The merge boundary
/// (`merge_pr_for_job`) refuses a conflicted source from the store itself, and
/// the desktop enables its merge button only on MERGEABLE.
///
/// A conflict state the store could not answer is UNKNOWN as well: GitHub's bit
/// cannot see a jj-recorded conflict, so passing it through would publish the
/// same unverified green.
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

/// The store pair a refresh probes for an open pull request, or why it has none.
#[derive(Debug, PartialEq, Eq)]
enum ProbePair {
    /// The pull request holds the branch head, so a probe of it against the
    /// store's base is a verdict on the change under review.
    PullRequest { source: String, base: String },
    /// The pull request lags or departs from the branch. The branch head is
    /// probed for its own history only; the divergence decides mergeability.
    Branch { head: String, base: String },
    /// No exact pair can be named, and which side is missing.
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
        (HeadComparison::Divergent(divergence), Some(base)) => ProbePair::Branch {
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

/// The mergeability and conflict state an exact-pair probe publishes.
///
/// GitHub's `base.sha` is the base GitHub last synchronized the pull request
/// against, and it moves only when the pull request does. Once anything else
/// lands on the target it lags the store's base for every open pull request, so
/// requiring the two to agree before probing left every such pull request
/// UNKNOWN until its branch was pushed again. The probe reads the base a merge
/// would actually meet, so a conclusive probe is the answer whichever base
/// GitHub last saw. GitHub's bit stands in for an inconclusive probe only when
/// it judged that same base; inconclusive evidence never gates Merge on its own.
fn settle_exact_pair(
    provider: MergeableState,
    provider_base: Option<&str>,
    base: &str,
    target_branch: &str,
    probe: &super::conflict_probe::CachedProbe,
) -> (MergeableState, SourceConflicts) {
    use super::conflict_probe::ProbeOutcome;
    let conflicts = probe.source_conflicts();
    if probe.outcome == ProbeOutcome::Conflicting {
        return (MergeableState::Conflicting, conflicts);
    }
    if provider_base == Some(base) {
        return (provider, conflicts);
    }
    match probe.outcome {
        ProbeOutcome::Clean => (MergeableState::Mergeable, conflicts),
        // A native store failure already names its own cause.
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

fn heads_differ_reason(divergence: &HeadDivergence, source_branch: &str) -> String {
    format!(
        "provider heads differ: the pull request holds {}, while `{source_branch}` holds {}",
        short_commit(&divergence.pr_head),
        short_commit(&divergence.branch_head),
    )
}

/// The persisted PR projection a refresh can move.
///
/// Comparing this before writing is what makes an unchanged refresh silent. The
/// `merge_requests` row also carries `github_fetched_at`/`updated_at`, and
/// writing only those is a timestamp-only refresh: it changes no fact anyone
/// renders, but it still emits a `db-change` that invalidates every mounted PR
/// query, which re-enters this path. That loop is the self-excitation, so a
/// no-op refresh must not write and must not emit.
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
    /// A row that has never been fetched must be written even when every other
    /// field matches, because `fetched_at == 0` is itself what the desktop reads
    /// as "this cache has never been populated" and re-fetches on.
    fetched: bool,
}

/// The persisted projection plus the timestamp of the fetch that produced it.
/// The timestamp is deliberately outside the compared struct: it moves on every
/// refresh and comparing it would make every refresh look like a change.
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
                    fetched: fetched_at > 0,
                },
                fetched_at,
            )))
        })
    })
    .await
    .ok()
    .flatten()
}

/// What one persist attempt did: whether the row moved, and the fetch timestamp
/// the projection should now carry (the new one on a write, the stored one when
/// nothing moved).
struct CacheWrite {
    changed: bool,
    fetched_at: i64,
}

/// Persist a freshly fetched projection, returning whether anything moved.
///
/// `false` means the row already said exactly this, so no write happened and the
/// caller must not emit.
async fn update_merge_request_github_cache(
    db: &LocalDb,
    mr_id: &str,
    pr_details: &ParsedPrDetails,
    checks: &[Check],
    checks_status: &Option<crate::models::ChecksStatus>,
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
        fetched: true,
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

/// The `db-change` a `merge_requests` mutation emits, carrying the scope every
/// consumer needs to decide whether it is affected.
///
/// An unscoped emit forces the frontend to invalidate the whole PR family, and
/// the whole project's status rollups with it, for a change to one row. Scope is
/// available at every mutation boundary here, so there is no reason to make
/// every reader recompute.
fn emit_merge_request_change(orch: &Orchestrator, mr_context: &MrContext, action: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::merge_request_db_change_ids(
            action,
            Some(&mr_context.mr_id),
            Some(&mr_context.job_id),
            mr_context.issue_id.as_deref(),
            &mr_context.project_id,
        ),
    );
}

/// Compare the commit the pull request describes against the commit the branch
/// actually holds in `view`.
///
/// A pull request whose head lags its branch reports mergeability, checks and a
/// diffstat for the head it holds. Every one of those signals is then a verdict
/// on a version nobody has reviewed — the shape in which a pull request read
/// green while the entire merge-blocking fix sat in commits it did not contain.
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

/// Record a pull request discovered by head branch onto the merge request that
/// had lost its binding.
///
/// The repair half of "a refresh can bind a PR that was opened outside Cairn":
/// once the number is back on the row, every downstream path that trusts the
/// record — the artifact, the merge action, the issue's resolution guard —
/// follows the real pull request again instead of a stranded row.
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
    emit_merge_request_change(orch, mr_context, "update");
    Ok(())
}

/// Bind the pull request an unbound refresh discovered, returning its number and
/// url so the caller can continue on the live-PR path.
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
            // The row's binding is what every downstream projection is keyed on,
            // so the snapshot computed under the old (unbound) generation must
            // not be published for the now-bound change.
            orch.invalidate_pr_refresh(&mr_context.job_id, "pull-request-bound");
            Some((discovered.number, discovered.url.clone()))
        }
        Err(error) => {
            log::error!("Failed to re-bind merge request {mr_id}: {error}");
            None
        }
    }
}

/// The publication facts an unbound change renders, carried on the snapshot so
/// the renderer states them instead of re-probing for them.
pub(crate) struct UnboundFacts {
    /// What one probe of the world established, or `None` for a change that is
    /// already merged or closed and has nothing left to publish.
    pub(crate) publication: Option<Publication>,
    pub(crate) source_branch: String,
    /// Why the most recent attempt to open a pull request failed, when it did.
    pub(crate) failure: Option<String>,
}

/// The complete PR projection every surface renders, materialized once per
/// generation.
///
/// One structure for all of it is the point. Before this, the desktop's refresh
/// and the `/pr` artifact each fetched GitHub state and ran their own `jj`
/// probes to answer the same questions, so two readers of one pull request paid
/// for it twice and could disagree about the answer.
pub struct PrSnapshot {
    conflict_observation: Option<ConflictObservation>,
    pub cache: PrCache,
    /// Present only for a change with no pull request bound to it.
    pub(crate) unbound: Option<UnboundFacts>,
    pub(crate) branches: Option<(String, String)>,
    /// The PR head against the branch head; `Unknown` for an unbound or
    /// no-longer-open pull request, or when the comparison could not run.
    pub(crate) heads: HeadComparison,
    /// Read through the same store view as `heads`.
    pub(crate) conflict: SourceConflicts,
    github_head: Option<String>,
    github_changed_files: Option<i64>,
    /// When this snapshot began reading the world it describes: GitHub for a
    /// bound pull request, origin and the branch store for an unbound change.
    /// Taken before the first read, so it can understate how recent the facts
    /// are but never overstate it.
    ///
    /// This is not `cache.fetched_at`. That carries the row's
    /// `github_fetched_at`, which a refresh confirming nothing moved leaves
    /// untouched (a timestamp-only write would re-excite every mounted reader),
    /// so it records the last change-bearing fetch and cannot say when anyone
    /// last looked. This value is never persisted or emitted.
    pub(crate) read_at: i64,
    /// When this snapshot stops describing the live world on its own, or `None`
    /// for a settled change that only an exact invalidation can move.
    expires_at: Option<i64>,
    /// A merge or close GitHub reported that the row had not recorded when this
    /// snapshot was computed.
    observed: Option<ObservedResolution>,
    /// Work Cairn's own landing record still owes this pull request.
    landing_follow_up: Option<LandingFollowUp>,
}

struct ConflictObservation {
    project_id: String,
    repo_path: String,
    branch: String,
    target: String,
    source: String,
    base: String,
    probe: super::conflict_probe::CachedProbe,
    provider_conflicting: bool,
    ticket: i64,
    verified: tokio::sync::OnceCell<bool>,
    #[cfg(test)]
    verification_runs: std::sync::atomic::AtomicUsize,
}

impl ConflictObservation {
    async fn settle(&self, orch: &Orchestrator, job_id: &str) {
        if self.ticket == 0 {
            return;
        }
        // Only accepted refresh generations settle observations. Recheck the
        // authority before acting on cached evidence, especially a clean proof.
        let verified = self
            .verified
            .get_or_init(|| async {
                #[cfg(test)]
                self.verification_runs
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let (binary, config, repo, branch, target, source, base) = (
                    orch.jj_binary_path.clone(),
                    orch.config_dir.clone(),
                    self.repo_path.clone(),
                    self.branch.clone(),
                    self.target.clone(),
                    self.source.clone(),
                    self.base.clone(),
                );
                tokio::task::spawn_blocking(move || {
                    let view = StoreView::capture(&binary, &config, &repo);
                    view.bookmark_commit(&branch).as_deref() == Some(source.as_str())
                        && view.bookmark_commit(&target).as_deref() == Some(base.as_str())
                })
                .await
                .unwrap_or(false)
            })
            .await;
        if !verified {
            return;
        }
        let Ok(db) = crate::execution::routing::owning_db_for_job(&orch.db, job_id).await else {
            return;
        };
        let store = crate::jj::project_store_dir(&orch.config_dir, Path::new(&self.repo_path));
        match crate::orchestrator::base_advance::preparation::held_by_parent_conflict(
            &db,
            &store,
            &self.branch,
            &self.target,
        )
        .await
        {
            Ok(None) => {}
            Ok(Some(_)) | Err(_) => return,
        }
        if let Err(error) = super::conflict_probe::observe(
            orch,
            &db,
            crate::orchestrator::conflict_wake::Observation {
                project_id: &self.project_id,
                branch: &self.branch,
                source_head: &self.source,
                base_head: &self.base,
                paths: &self.probe.paths,
                detail: self.probe.detail.as_deref(),
            },
            &self.probe,
            self.provider_conflicting,
            self.ticket,
        )
        .await
        {
            log::warn!("PR conflict observation failed: {error}");
        }
    }
}

/// What a refresh found Cairn's landing record still owes a pull request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LandingFollowUp {
    /// A publication's outcome is unknown: settle it from the target's
    /// history. Until then GitHub's closed state is no evidence either way.
    Recover,
    /// The row records a landing GitHub still shows open: comment and close.
    SettleGitHub,
}

impl LandingFollowUp {
    fn of(
        recorded_status: Option<&str>,
        github: &PrState,
        unsettled_landing: bool,
    ) -> Option<Self> {
        if unsettled_landing {
            Some(Self::Recover)
        } else if recorded_status == Some("merged") && matches!(github, PrState::Open) {
            Some(Self::SettleGitHub)
        } else {
            None
        }
    }
}

/// The state a bound pull request renders: Cairn's recorded merge, else what
/// GitHub reports. A change Cairn landed by publishing a squash onto the
/// target is merged though GitHub shows it closed (or, briefly, open); the
/// converse never holds, because only a proven landing moves the row.
fn effective_state(recorded_status: Option<&str>, github: PrState) -> PrState {
    if recorded_status == Some("merged") {
        PrState::Merged
    } else {
        github
    }
}

/// GitHub says a pull request is merged or closed, and its `merge_requests` row
/// does not: someone other than Cairn resolved it.
struct ObservedResolution {
    /// The row's owner (`merge_requests.job_id`), which the resolution keys on.
    owner_id: String,
    resolution: PrNodeResolution,
    merged_commit: Option<String>,
    /// The head GitHub merged: the exact source commit that route landed.
    merged_source: Option<String>,
    project_id: String,
    target_branch: Option<String>,
    /// When GitHub says the merge or close happened.
    resolved_at: Option<i64>,
    /// The title and body GitHub showed when it was observed, which tell a
    /// record Cairn rewrote after the resolution from one someone else wrote.
    github_prose: Option<super::resolution::GitHubProse>,
}

/// What a fetched pull request says the row has not recorded yet, if anything.
///
/// Asked only of a pull request GitHub reports merged or closed, so an open one
/// pays nothing for it.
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
    // A terminal row records landing, not completion of its settlement. A
    // repeated observation repairs a crash between those two operations.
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

/// Resolve the pull request a snapshot saw GitHub resolve.
///
/// This runs after the single flight rather than inside it. The resolution
/// invalidates this job's snapshot, and an invalidation inside the computation
/// would reject the very computation that observed it and fetch GitHub again.
/// Every reader that joined the flight arrives here with the same observation;
/// the row's claim lets exactly one of them resolve it.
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
            // GitHub merges the head it shows without moving the branch, so
            // that head is both what the lanes judged and what cleanup expects.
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
            // A merge Cairn did not perform moved the target on origin and
            // nothing told the store. Take it now rather than at the next poll.
            if let (PrNodeResolution::Merge, Some(target)) =
                (observed.resolution, observed.target_branch.clone())
            {
                let project_id = observed.project_id.clone();
                let orch = orch.clone();
                cairn_common::task::spawn(async move {
                    crate::orchestrator::base_branch_sync::sync(&orch, &project_id, &target).await;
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

/// Do what the snapshot found Cairn's landing record owes its pull request.
///
/// Like an observed resolution this runs after the single flight, because it
/// invalidates the snapshot it acts on. Both halves are safe for every joined
/// reader to attempt: recovery and GitHub settlement each let one caller in
/// this process drive a given attempt or pull request.
async fn settle_landing_follow_up(orch: &Orchestrator, job_id: &str, snapshot: &PrSnapshot) {
    match snapshot.landing_follow_up {
        None => {}
        Some(LandingFollowUp::SettleGitHub) => {
            super::landing_record::settle_github_best_effort(orch, job_id).await;
        }
        Some(LandingFollowUp::Recover) => {
            let db = match crate::execution::routing::owning_db_for_job(&orch.db, job_id).await {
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

/// An open, bound pull request into a branch, as [`observe_external_resolutions`]
/// considers it.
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

/// Find the pull requests into `branch` that GitHub resolved without Cairn,
/// and settle each as a reader's refresh would.
///
/// Called when origin's `branch` has advanced past the store. Cairn's own
/// merges land through the store, so an advance the store lacks was made
/// elsewhere, most often by a pull request merged on GitHub. Before this, such
/// a merge stayed unseen until something happened to read its pull request,
/// which took hours, and once days. One listing of recently closed pull
/// requests per repository names the candidates; each open row it names is
/// refreshed live, and that refresh's observation resolves it (and restores
/// its record if it was written over meanwhile).
pub(crate) async fn observe_external_resolutions(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) {
    let pulls = match crate::execution::routing::owning_db_for_project(&orch.db, project_id).await {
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

/// A change whose remote signals are still resolving — GitHub computes
/// mergeability asynchronously, and a check run in flight has no verdict yet —
/// is genuinely live, so it re-reads on a short window.
const UNRESOLVED_FRESHNESS_SECS: i64 = 15;
/// An open change whose signals HAVE resolved rides a long window. A transition
/// Cairn makes (a push, a merge, a prose edit) advances the generation exactly.
/// A merge made elsewhere is found when origin's base advances past the store
/// ([`observe_external_resolutions`]); a close made elsewhere moves nothing on
/// origin, so a reader within this window, or a later one, is what sees it.
const RESOLVED_FRESHNESS_SECS: i64 = 300;

impl PrSnapshot {
    /// A merged or closed change is settled: no further remote fact about it can
    /// change without a transition that invalidates this snapshot outright.
    fn expiry(cache: &PrCache, now: i64) -> Option<i64> {
        match cache.state {
            PrState::Merged | PrState::Closed => None,
            PrState::Open | PrState::Unpublished => {
                let unresolved = matches!(cache.mergeable, MergeableState::Unknown)
                    || matches!(
                        cache.checks_status,
                        Some(crate::models::ChecksStatus::Pending)
                    );
                Some(
                    now + if unresolved {
                        UNRESOLVED_FRESHNESS_SECS
                    } else {
                        RESOLVED_FRESHNESS_SECS
                    },
                )
            }
        }
    }

    fn is_expired(&self, now: i64) -> bool {
        self.expires_at.is_some_and(|expires_at| now >= expires_at)
    }

    /// Why this snapshot publishes UNKNOWN mergeability, when Cairn knows: the
    /// pull request holds a different head than the branch, or the store could
    /// not judge the pair. `None` when GitHub itself has not computed its answer.
    pub(crate) fn mergeability_unknown_reason(&self) -> Option<String> {
        if self.cache.mergeable != MergeableState::Unknown {
            return None;
        }
        if let (Some(divergence), Some((source, _))) = (self.heads.divergence(), &self.branches) {
            return Some(heads_differ_reason(divergence, source));
        }
        self.conflict.unknown().map(str::to_string)
    }
}

/// The one place a PR projection is produced.
///
/// Every surface — the desktop panel, the `/pr` artifact, the invoke command —
/// reads through here, so concurrent readers of one pull request share exactly
/// one GitHub fetch and one bounded set of `jj` probes, and a read of unchanged
/// state performs neither.
///
/// `refresh_demanded_at` is explicit operator refresh, made at that instant: the
/// answer must not be a projection that had already settled by then. A burst of
/// refresh presses advances the generation once and every press joins or
/// consumes the single flight that advance created, so the burst still costs
/// one refresh however its requests are scheduled.
pub async fn pr_snapshot_for_job(
    orch: &Orchestrator,
    job_id: &str,
    refresh_demanded_at: Option<Instant>,
) -> Result<Arc<PrSnapshot>, String> {
    let cache = &orch.pr_refresh_cache;
    if refresh_demanded_at.is_none() {
        // Every mounted reader observes the same expired snapshot at the moment
        // a freshness window elapses, so the decision to advance has to be made
        // under the same lock as the advance itself.
        let now = chrono::Utc::now().timestamp();
        cache.invalidate_stale(job_id, "freshness-window-elapsed", |snapshot| {
            snapshot.is_expired(now)
        });
    }

    // A computation that fails is not a fact about the pull request, so it is
    // never published. Its error still has to reach the caller that ran it; a
    // reader that merely joined someone else's failed flight gets the generic
    // message, because the specific one belongs to the reader that produced it.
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
    // An explicit demand chooses and reserves the replacement generation in one
    // cache operation. Ordinary reads simply join or consume that generation.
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
            // A local landing has no GitHub observation to replay. Its terminal
            // MR row can survive a crash before the issue cascade, too.
            if snapshot.observed.is_none() {
                let resolution = match snapshot.cache.state {
                    PrState::Merged => Some(PrNodeResolution::Merge),
                    PrState::Closed if snapshot.unbound.is_some() => Some(PrNodeResolution::Close),
                    _ => None,
                };
                // Only while the resolution still owes something: a settled
                // merged pull request's read writes and emits nothing.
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
                    // A read never waits out another resolution's settlement
                    // of the same issue; that resolution finishes the job.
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

/// The canonical, uncached PR computation: fetch remote PR and check state,
/// probe local head divergence and source conflicts, persist the projection.
///
/// Nothing calls this directly — it runs inside the coordinator's single flight,
/// so "one refresh" is enforced here rather than trusted at each call site.
async fn compute_pr_snapshot(orch: &Orchestrator, job_id: &str) -> Result<PrSnapshot, String> {
    let read_at = chrono::Utc::now().timestamp();
    // Route to the database that owns this job — the team replica for a team
    // execution, the private DB for a local one. The `merge_requests` row and its
    // producing job live wholly in that database; reading `orch.db.local` for a
    // team job would miss the row. GitHub credentials stay on the private DB
    // below: `github_credentials` is a private, un-synced table.
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let mr_context = resolve_mr_context_for_job(&db, job_id).await?;
    let mr_id = mr_context.mr_id.clone();
    let mut pr_url = mr_context.pr_url.clone();
    let repo_path = mr_context.repo_path.clone();

    let pr_number = match mr_context.github_pr_number {
        Some(number) => number,
        None => {
            // Nothing is bound. The single probe that establishes the honest
            // unpublished state also finds a pull request opened outside Cairn,
            // or one whose binding a failed open never recorded — which is what
            // turns a stranded artifact back into a usable one.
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

    let http = &*orch.services.http;
    let mut pr_details = fetch_pr_via_api(http, &auth, &owner, &repo, pr_number).await?;
    let branches = load_mr_branches(&db, &mr_id).await.ok().flatten();
    // A green signal on a head the branch has moved past is a verdict on a tree
    // nobody validated; both surfaces render which commit each side holds. This
    // and the conflict probe feed one decision, so the two cannot overwrite each
    // other — see `published_mergeable`. Both read one pinned view of the store,
    // so they describe the same moment and neither can settle the store.
    let observation_ticket = if let Some((source, _)) = &branches {
        crate::orchestrator::conflict_wake::begin(&db, &mr_context.project_id, source)
            .await
            .ok()
    } else {
        None
    };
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
                    match super::conflict_probe::cached_probe(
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
                            // GitHub's own conflict report is evidence about this
                            // pair only when GitHub judged the same base.
                            let provider_conflicting = pr_details.base_sha.as_deref()
                                == Some(base.as_str())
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
                                #[cfg(test)]
                                verification_runs: std::sync::atomic::AtomicUsize::new(0),
                            });
                            conflicts
                        }
                        Err(error) => SourceConflicts::Unknown(error),
                    }
                }
                ProbePair::Branch { head, base } => {
                    // This report describes the local branch, not the stale PR.
                    // Preserve its native-history detail without settling any
                    // observation about a pull request with different subjects.
                    match super::conflict_probe::cached_probe(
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
    if write.changed {
        emit_merge_request_change(orch, &mr_context, "update");
    }
    let recorded = db
        .query_opt_text(
            "SELECT status FROM merge_requests WHERE id = ?1",
            params![mr_id.as_str()],
        )
        .await
        .ok()
        .flatten();
    // A publication whose outcome is unknown may be on the target already, so
    // GitHub reporting the pull request closed is not "closed without
    // merging": recovery settles it from the target's history instead.
    let unsettled_landing = recorded.as_deref() == Some("open")
        && super::landing_record::has_unsettled_landing(&db, &mr_id).await;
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
        job_id: None,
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

    // Owed landing work keeps the snapshot live, so a follow-up that failed is
    // retried rather than settled behind a merged state that never expires.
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
    let Ok(db) = crate::execution::routing::owning_db_for_job(&orch.db, job_id).await else {
        return;
    };
    let Ok(context) = resolve_mr_context_for_job(&db, job_id).await else {
        return;
    };
    if let Some(branch) = cache.source_branch.as_deref() {
        cache.conflict_wake =
            crate::orchestrator::conflict_wake::status(&db, &context.project_id, branch)
                .await
                .ok()
                .flatten();
    }
}

/// The PR projection for a job, served from the generation-fenced snapshot.
pub async fn refresh_pr_for_job(orch: &Orchestrator, job_id: &str) -> Result<PrCache, String> {
    let mut cache = pr_snapshot_for_job(orch, job_id, None).await?.cache.clone();
    hydrate_conflict_wake(orch, job_id, &mut cache).await;
    Ok(cache)
}

/// Explicit operator refresh: a projection that had not yet settled when the
/// demand was made.
///
/// `demanded_at` belongs to the boundary the demand arrived at. Taking it there
/// rather than here is what keeps the time a request spends waiting to be
/// scheduled from splitting one burst of presses into several refreshes.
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

/// The publication facts behind an artifact with no pull request bound to it,
/// carried beside the cache row so the renderer states them instead of
/// re-deriving them.
struct UnboundPr {
    conflict_observation: Option<ConflictObservation>,
    cache: PrCache,
    /// What one probe of the world established, or `None` for a change that is
    /// already merged or closed and has nothing left to publish.
    publication: Option<Publication>,
    source_branch: String,
    /// Why the most recent attempt to open a pull request failed, when it did.
    failure: Option<String>,
}

/// Whether a change size and a mergeability verdict computed here would describe
/// the change the world can see.
///
/// This is the whole of the honesty rule in one predicate. Measuring is fine;
/// measuring *something other than what is under review* and presenting the
/// result as the pull request's is not.
fn verdict_is_licensed(
    publication: &Publication,
    origin_tip: Option<&str>,
    source_commit: Option<&str>,
) -> bool {
    match publication {
        // No remote at all: this machine's branch is the whole world's view of
        // the change, so measuring it measures exactly what is under review.
        Publication::LocalOnly => true,
        // On the remote but with no pull request: measurable only while the
        // published branch IS the branch being measured.
        Publication::NoPullRequest => match (origin_tip, source_commit) {
            (Some(origin), Some(store)) => origin == store,
            _ => false,
        },
        // Not on the remote, unreachable remote, or a live pull request whose
        // own head is the thing to compare against.
        Publication::BranchAbsent | Publication::Unknown { .. } | Publication::Bound(_) => false,
    }
}

/// The error text of the most recent failed attempt to open a pull request for
/// this change.
///
/// The attempt is an action run and its failure is already recorded there; what
/// was missing is that the artifact — the surface a person actually reads — never
/// showed it, so a failed open was indistinguishable from a slow one.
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

/// Refresh a merge request that carries no pull-request number.
///
/// This is the path that rendered "PR #0 — OPEN, MERGEABLE, +2,126,840 −30" for
/// a pull request that had never been opened. Every claim came from the row:
/// `status` said open so the artifact said OPEN; a local `git merge-tree`
/// against whatever the checkout happened to hold said MERGEABLE; a local
/// `git diff --numstat` against that same ref supplied the counts, and its
/// failures were swallowed into zeros.
///
/// Now the row supplies only prose (title, body) and lifecycle (merged/closed).
/// Whether a pull request exists at all, and whether the change being measured
/// is the change the world can see, are established by probe — and a question
/// that cannot be answered renders as unknown rather than as a number.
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

    let git = &*orch.services.git;
    let open = status == "open";

    // A merged or closed change has nothing left to publish, so it is not probed:
    // the network call would serve a question nobody is asking.
    let probe = open.then(|| {
        probe_unbound_publication(
            git,
            Path::new(&repo_path),
            &source_branch,
            !mr_context.is_local,
        )
    });

    // Both sides of the measurement come from one pinned view of the branch
    // store, the branch authority. An open change whose branch the view cannot
    // resolve is one whose current version is unknown — which is an answer, not
    // a licence to measure whatever the checkout happens to hold.
    let observation_ticket =
        crate::orchestrator::conflict_wake::begin(db, &mr_context.project_id, &source_branch)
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
            match super::conflict_probe::cached_probe(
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
                        super::conflict_probe::ProbeOutcome::Clean => MergeableState::Mergeable,
                        super::conflict_probe::ProbeOutcome::Conflicting => {
                            MergeableState::Conflicting
                        }
                        super::conflict_probe::ProbeOutcome::Unknown => MergeableState::Unknown,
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
                        #[cfg(test)]
                        verification_runs: std::sync::atomic::AtomicUsize::new(0),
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
    // Same no-op rule as the bound path: an unbound refresh that re-derives the
    // values already on the row must not write and must not emit, or a mounted
    // `/pr` surface re-enters this probe (and its `jj` fan-out) on its own event.
    let unchanged = load_persisted_projection(db, &mr_id)
        .await
        .is_some_and(|(persisted, _)| {
            persisted.fetched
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

        emit_merge_request_change(orch, mr_context, "update");
    }

    let publication = probe.map(|probe| probe.publication);
    let state = match status.as_str() {
        "merged" => PrState::Merged,
        "closed" => PrState::Closed,
        // An open row is OPEN only when there is something open to point at. A
        // local-only change is open by construction; a change that has a remote
        // and no bound pull request has nothing that could be open, and saying
        // OPEN would assert a pull request exists.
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

/// Close a PR without merging: abandon the attempt. The `merge_requests` row is
/// marked closed, the PR's issue resolves as closed (stopping its live work),
/// and the issue's branches are retired in background teardown. The reply
/// names what the close did (see [`super::assess_close`]).
pub async fn close_pr_for_job(
    orch: &Orchestrator,
    job_id: &str,
    attribution: Option<super::PrResolutionAttribution>,
) -> Result<String, String> {
    // Assessed before the close acts: afterwards the issue is terminal and
    // teardown is already retiring its branches. The assessment only narrates,
    // so its failure is carried into the reply and never stops the close.
    let assessment = super::assess_close(orch, job_id).await;
    close_pr_with_assessment(orch, job_id, attribution, assessment).await
}

/// [`close_pr_for_job`] with the account of what it retires already taken.
pub async fn close_pr_with_assessment(
    orch: &Orchestrator,
    job_id: &str,
    attribution: Option<super::PrResolutionAttribution>,
    assessment: Result<super::CloseRetirement, String>,
) -> Result<String, String> {
    if let Err(error) = &assessment {
        log::warn!("PR close for job {job_id}: what it retires could not be assessed: {error}");
    }

    // Route to the owning database (team replica or private DB); the PR's
    // `merge_requests` row lives there. GitHub credentials stay on the private DB.
    let db = crate::execution::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|e| e.to_string())?;
    let mr_context = resolve_mr_context_for_job(&db, job_id).await?;
    let mr_id = mr_context.mr_id.clone();
    let repo_path = mr_context.repo_path.clone();

    if let Some(pr_number) = mr_context.github_pr_number {
        let (owner, repo) = get_owner_repo(&repo_path)?;
        let auth = installation_authority(&orch.db.local, &owner).await?;

        let http = &*orch.services.http;
        api::close_pr(http, &auth, &owner, &repo, pr_number).await?;
    }

    let settlement = super::resolution::resolve_pr_node_reporting(
        orch,
        job_id,
        PrNodeResolution::Close,
        attribution,
        None,
    )
    .await?;

    // Release runtime resources and apply the established branch cleanup policy.
    // This runs after the cascade above has stopped the issue's agents: killing
    // a live agent's terminals only invites it to open new ones.
    let issue_id = load_mr_issue_id(&db, &mr_id).await?;
    let had_issue = issue_id.is_some();
    if let (Some(issue_id), Some(generation)) = (issue_id, settlement.generation) {
        let orch_inner = orch.clone();
        cairn_common::task::spawn(async move {
            if let Err(e) = cleanup_issue_jobs(
                &orch_inner,
                TeardownScope::Issue {
                    issue_id,
                    generation,
                },
                TeardownReason::Discarded,
            )
            .await
            {
                log::warn!("Worktree teardown after PR close failed: {}", e);
            }
        });
    }

    // Refresh PR details to get closed state.
    let _ = refresh_pr_for_job(orch, job_id).await;

    Ok(super::close_reply(
        &assessment,
        mr_context.github_pr_number,
        had_issue,
    ))
}

/// The line that dates a render's perishable facts: when the snapshot behind
/// them read the world, and how long before this render that was.
///
/// The snapshot is shared across readers while the age is computed per render,
/// so a reader served a cached snapshot sees the facts' true age rather than
/// the moment of its own read — which is what tells it whether a refresh is
/// worth asking for.
fn checked_line(read_at: i64, now: i64) -> String {
    let at = chrono::DateTime::from_timestamp(read_at, 0)
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| read_at.to_string());
    let age_ms = u64::try_from(now.saturating_sub(read_at))
        .unwrap_or(0)
        .saturating_mul(1_000);
    format!(
        "Checked: {at} ({} ago)\n",
        crate::execution::checks_status::human_duration(age_ms)
    )
}

/// The artifact section for a change with no pull request bound to it.
///
/// It states what is true, why it is true, and — when an attempt was made and
/// failed — what the failure said. It renders no pull-request number, and no
/// mergeability verdict or change counts unless the change measured is the
/// change the world can see.
///
/// It dates its facts only when the snapshot probed something: a merged or
/// closed change is not probed, so claiming a check there would be false.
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
        // A local-only change really is an open PR: it merges through the branch
        // store, so the full action set applies.
        PrState::Open => out.push_str(&format!(
            "\n## actions\n- [merge]({uri}): patch with action:\"merge\" (optional method, default squash; optional precondition:\"pinBump\" lands only a verified upstream tool-pin bump). {MERGE_PRACTICE}\n- [close]({uri}): patch with action:\"close\" to abandon this change: it closes the PR, resolves the issue as closed and retires its branch, stopping the issue's live work; the commits stay recoverable from the PR's GitHub ref (refs/pull/N/head), and continuing takes a successor issue. No route sets a PR aside while keeping its issue: every close resolves it.\n- [refresh]({uri}): patch with action:\"refresh\".",
            uri = artifact_uri
        )),
        // Nothing is open, so there is nothing to merge. `refresh` is the repair:
        // it re-probes and binds the pull request if one now exists.
        PrState::Unpublished => out.push_str(&format!(
            "\n## actions\n- [refresh]({uri}): patch with action:\"refresh\" to re-check GitHub and bind the pull request if one now exists.\n- [close]({uri}): patch with action:\"close\" to abandon this change: it resolves the issue as closed, stopping its live work, and retires its branch, which is then the only copy of its commits; continuing takes a successor issue.",
            uri = artifact_uri
        )),
        PrState::Merged | PrState::Closed => {}
    }
    out
}

async fn resolve_pr_change_job(db: &LocalDb, mr_id: &str) -> Result<String, String> {
    super::context::create_pr_artifact_job_for_merge_request(db, mr_id)
        .await?
        .ok_or_else(|| "the merge request has no change node".to_string())
}

async fn read_store_diff(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    diff_full: bool,
) -> Result<Arc<crate::diff::NodeDiff>, String> {
    crate::diff::node_cached_diff(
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
    diff: &Result<Arc<crate::diff::NodeDiff>, String>,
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

/// Render the live-PR markdown section for a node `/pr` artifact whose job owns
/// a `merge_requests` row. Returns `None` when the job has no PR, so non-PR
/// artifacts (e.g. `plan`) are unaffected.
///
/// The section renders the generation-fenced snapshot: one reader materializes
/// the GitHub state and the `jj` probes behind it, and every other reader of the
/// same unchanged pull request — including this one — gets it for free. When the
/// PR is open, an `## actions` block advertising merge/close/refresh is appended.
/// `artifact_uri` is the `/pr` URI used in the action examples; `diff_full`
/// inlines the full patch text per file. `artifact_body` is the stored description
/// already rendered above this section, not the artifact's full rendered markdown.
pub async fn render_live_pr_section(
    orch: &Orchestrator,
    job_id: &str,
    artifact_uri: &str,
    diff_full: bool,
    artifact_body: Option<&str>,
) -> Option<String> {
    // Route to the owning database (team replica or private DB). A team node's
    // `merge_requests` row lives in its replica; a closed replica yields no PR
    // section rather than a wrong read against the private DB. This resolve is a
    // single indexed row read and answers "is there a PR here at all", which has
    // to be decided before entering the coordinator.
    let db = match crate::execution::routing::routing_db_for_id(&orch.db, job_id).await {
        Ok(db) => db,
        Err(_) => return None,
    };
    let mr_context = match try_resolve_mr_context_for_job(&db, job_id).await {
        Ok(Some(ctx)) => ctx,
        Ok(None) => return None,
        Err(e) => return Some(format!("## Pull Request\n\n(failed to resolve PR: {e})\n")),
    };

    // The snapshot is keyed by the row's owner. `job_id` may be the `pr` action
    // run the node surface addresses, which owns no row of its own.
    let snapshot = pr_snapshot_for_job(orch, &mr_context.job_id, None).await;
    let (diff, node) = match resolve_pr_change_job(&db, &mr_context.mr_id).await {
        Ok(change_job) => (
            read_store_diff(orch, &db, &change_job, diff_full).await,
            crate::messages::delivery::node_uri_for_job(&db, &change_job).await,
        ),
        Err(error) => (Err(error), None),
    };
    let diff_uri = node.as_deref().map(|uri| format!("{uri}/diff"));
    let snapshot = match snapshot {
        Ok(snapshot) => snapshot,
        Err(error) => {
            let mut out = format!("## Pull Request\n\n(failed to refresh: {error})\n");
            render_store_files(&mut out, &diff, diff_uri.as_deref(), diff_full);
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
        // A landing that recorded more than an ordinary one (a pin bump's
        // evidence, a config notice) says so.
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
            crate::mcp::handlers::run::held::held_warning(orch, &mr_context.project_id, src).await
        {
            out.push('\n');
            out.push_str(&warning);
            out.push('\n');
        }
        // Declared outputs a replay left stale: the hold while they
        // regenerate, or the named fact once regenerating them failed.
        if let Some(note) = crate::orchestrator::base_advance::regenerate::pull_request_note(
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
            // Clean tip, conflicted intermediates: the merge is not blocked — the
            // guarded flatten collapses these away automatically at merge time.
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

    // Turn-end (when:idle/when:review) project checks: live log tail while a suite
    // is in flight, else the cached per-check verdicts for this node's sealed tree.
    // Queued lanes' placement accounts are summarized here; `/checks` has them whole.
    if let Some(section) = crate::execution::checks_turn_end::render_turn_end_checks_section(
        orch,
        job_id,
        crate::execution::checks_turn_end::PlacementDetail::Summary,
    )
    .await
    {
        out.push_str(&section);
    }

    render_store_files(&mut out, &diff, diff_uri.as_deref(), diff_full);

    if let Some(note) = cache.conflict_wake.as_deref() {
        out.push_str(&format!("\n{note}\n"));
    }

    // Actions are valid only while the PR is open.
    if matches!(cache.state, PrState::Open) {
        out.push_str(&open_pr_actions(artifact_uri, divergence.is_some()));
    }

    Some(out)
}

/// Tenet 1529, said where an agent decides to merge. Practice, not a gate: the
/// merge action neither waits nor refuses for it (tenet 1359).
const MERGE_PRACTICE: &str = "An agent merges a head only once each branch lane that applies to the change has a verdict on it (tenet 1529): wait with run({commands:[{waitFor:{kind:\"checks\",ref:\"<node>/checks\",on:\"settled\"}}]}) first; a fix for a main red may merge on targeted evidence its merge note names.";

/// The `## actions` block for an open, bound pull request. `publish` is offered
/// exactly when it is useful: the pull request holds a head the branch has
/// moved past.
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
    use super::super::conflict::source_conflict_report;
    use super::*;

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
        use crate::jj::testing::{git, git_stdout, init_project};
        use crate::services::testing::{MockHttpClient, TestServicesBuilder};
        use crate::services::HttpResponse;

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
        let jj_binary =
            crate::jj::testing::jj_bin().expect("jj required for exact-head refresh tests");
        let jj = crate::jj::environment(&jj_binary, &config);
        let store = crate::jj::project_store_dir(&config, repo.path());
        crate::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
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
            crate::jj::testing::rebase_recording_conflict(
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
                params![include_str!("../../../tests/fixtures/test_rsa_key.pem")]).await.unwrap();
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
        let search = crate::storage::SearchIndex::open_or_create(config.join("search")).unwrap();
        let state = Arc::new(crate::db::DbState::new(Arc::new(db), Arc::new(search)));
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
            crate::resource_support::testing::port(),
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
        let before = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir)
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
                .load(std::sync::atomic::Ordering::Relaxed),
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
        // A cache hit must return even when no readable store is supplied.
        let cached = super::super::conflict_probe::cached_probe(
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
                super::super::conflict_probe::ProbeOutcome::Conflicting
            } else {
                super::super::conflict_probe::ProbeOutcome::Clean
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
        let after = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir)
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
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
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
        // Native branch detail still renders independently of the stale PR;
        // it is cached, but never settled as a provider conflict observation.
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT count(*) FROM pr_conflict_probes", ())
                .await
                .unwrap(),
            Some(1)
        );
    }

    /// Advance the store's `main` by one empty commit, the shape every open pull
    /// request meets when another one lands: GitHub's `base.sha` still names the
    /// old tip, because it moves only when the pull request itself does.
    fn advance_store_main(orch: &Orchestrator, store: &std::path::Path) -> String {
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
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
        crate::jj::bookmark_commit_checked(&jj.pin_settled_read(store).unwrap(), store, "main")
            .unwrap()
            .unwrap()
    }

    /// The condition behind the stuck cards: GitHub reports the pull request
    /// MERGEABLE against a base the store's `main` has moved past. The refresh
    /// must still probe the exact pair the merge would meet and publish its real
    /// answer, clean or conflicting, rather than UNKNOWN.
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
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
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
        // GitHub's "dirty" judged a base the store no longer holds; the store's
        // probe of the pair a merge would meet is clean, and that is the answer.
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
        let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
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
        // It may still render a prospective conflict, but this is not a child wake.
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
        use super::super::conflict_probe::{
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
        // Simulate a restart and a later poll without sleeping. A persisted
        // reservation, not the lifetime of a runtime lock, controls the retry.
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
        use super::super::conflict_probe::{cached_probe_with, ProbeRequest};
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
        super::super::conflict_probe::cached_probe(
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
        use super::super::conflict_probe::{cached_probe_with, CachedProbe, ProbeRequest};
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
    use crate::models::PrState;
    use crate::pr_data::actions::test_support::{
        migrated_db, test_orchestrator, test_orchestrator_with_emitter,
    };
    use crate::pr_data::publication::DiscoveredPr;
    use crate::services::testing::MockGitClient;
    use crate::services::GitOutput;
    use cairn_db::turso::params;
    use std::sync::Arc;

    /// An open merge request against a project WITH a GitHub remote that carries
    /// no bound pull-request number — the shape a failed open leaves behind, and
    /// the shape that rendered "PR #0 — OPEN, MERGEABLE".
    ///
    /// `recorded_number` seeds `github_pr_number` directly so the phantom `0`
    /// binding can be reproduced as it was found in the field.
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

    /// A git client whose only answer is "origin does not have that branch":
    /// `ls-remote` reports absence as a zero exit with empty output.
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

    /// The CAIRN-3189 regression. A row that says `open` over a branch origin has
    /// never seen must not render as an open pull request, must carry no
    /// pull-request number, and must publish no mergeability verdict or change
    /// counts — the stored `+2,126,840 −30` (conflict wreckage measured locally)
    /// is precisely what must not survive a refresh.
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

        // And it is cleared from the row, not merely hidden by this read: the
        // desktop's cached path reads those columns directly, so a stale value
        // left behind would keep rendering the wreckage.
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

    /// A recorded `0` is not a binding. Left intact it survives every refresh and
    /// makes the row outrank reality — which is how an issue could not be marked
    /// merged because a pull request that never existed was not merged.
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

        // And the refresh takes the unbound path rather than asking GitHub about
        // pull request number zero.
        let cache = refresh_pr_for_job(&orch, "job-u").await.unwrap();
        assert_eq!(cache.pr_number, None);
        assert_eq!(cache.state, PrState::Unpublished);
    }

    /// The read time belongs to the snapshot: it is taken before the read, and
    /// every reader served that snapshot is shown the same moment, so a cached
    /// render cannot pass off old facts as just checked.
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
        assert_eq!(orch.pr_refresh_cache.counters().misses, 1);
        assert_eq!(joined.read_at, first.read_at);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refreshing_a_recorded_local_merge_retries_the_issue_cascade() {
        let db = migrated_db().await;
        super::super::test_support::seed_pr_node_merge_request_for_artifact_job(&db).await;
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

    impl crate::services::Clock for ReopenClock {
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
        use super::super::test_support::seed_pr_node_merge_request_for_artifact_job;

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
                    crate::issues::crud::unresolve(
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
                    // Supply the exact terminal GitHub observation through the
                    // shared snapshot cache, without network or git processes.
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
                    orch.pr_refresh_cache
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

    /// A failed `gh pr create` records its error on the action run that ran it.
    /// The artifact is where a person looks, so the failure has to be visible
    /// there — otherwise a failed open is indistinguishable from a slow one.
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

    /// A project with no GitHub remote is not "unpublished": its branch IS the
    /// change under review, so it is open by construction and keeps the full
    /// action set.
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

    /// The repair, persisted: binding a pull request found by head branch makes
    /// every downstream reader — artifact, merge action, issue-resolution guard —
    /// follow the real pull request instead of the stranded row.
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

    /// The precedence among three answers with two different subjects.
    ///
    /// The middle case is the one a review caught: with a divergent head AND a
    /// conflicted current tip, the local conflict must not overwrite the
    /// divergence downgrade. CONFLICTING would be a claim about the branch's
    /// current tree stated as a property of a pull request that does not contain
    /// it — the same category of error as the green signal.
    #[test]
    fn a_divergent_head_outranks_the_local_conflict_probe() {
        let conflicted = |tip_conflicted| {
            SourceConflicts::Conflicted(super::super::conflict::SourceConflictReport {
                commits: Vec::new(),
                tip_conflicted,
            })
        };
        // Same commit on both sides: both answers describe the change under
        // review, and the local probe wins over GitHub's bit, which reports a
        // jj-conflicted commit as mergeable.
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &conflicted(true)),
            MergeableState::Conflicting
        );
        // Divergent head, conflicted current tip: two subjects, no verdict.
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, true, &conflicted(true)),
            MergeableState::Unknown
        );
        // Divergent head alone.
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, true, &SourceConflicts::Clean),
            MergeableState::Unknown
        );
        // Agreed head, clean tip: GitHub is describing the change under review.
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &SourceConflicts::Clean),
            MergeableState::Mergeable
        );
        // Conflicted intermediates under a clean tip do not block.
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &conflicted(false)),
            MergeableState::Mergeable
        );
        assert_eq!(
            published_mergeable(MergeableState::Conflicting, false, &SourceConflicts::Clean),
            MergeableState::Conflicting
        );
        // A store the pass could not read is no verdict, whatever GitHub says.
        let unknown = SourceConflicts::Unknown("the store has 2 concurrent operation heads".into());
        assert_eq!(
            published_mergeable(MergeableState::Mergeable, false, &unknown),
            MergeableState::Unknown
        );
    }

    /// Each way a refresh can fail to judge a pair says which one it is.
    #[test]
    fn each_unjudged_pair_names_its_own_cause() {
        use super::super::conflict_probe::{CachedProbe, ProbeOutcome};
        let (src, tgt) = ("agent/x", "main");
        // (a) The store cannot name the source or the base.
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
        // An agreed head is probed against the store's base, whatever GitHub's base.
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

        // (b) GitHub judged another base and the store's probe did not conclude.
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
        // The same inconclusive probe with GitHub on the same base keeps its bit.
        let (mergeable, conflicts) = settle_exact_pair(
            MergeableState::Mergeable,
            Some("b"),
            "b",
            tgt,
            &inconclusive,
        );
        assert!(conflicts.unknown().is_none());
        assert_eq!(mergeable, MergeableState::Mergeable);
        // A conclusive probe is the answer whichever base GitHub last saw.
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

        // (c) The pull request holds another head than the branch.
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

    /// The honesty rule as a predicate. A measurement is publishable only when
    /// the thing measured is the thing the world can see.
    #[test]
    fn a_verdict_needs_the_version_the_world_can_see() {
        // No remote: this machine's branch is the whole world's view of it.
        assert!(verdict_is_licensed(
            &Publication::LocalOnly,
            None,
            Some("aaaa")
        ));
        // Published and identical: measurable.
        assert!(verdict_is_licensed(
            &Publication::NoPullRequest,
            Some("aaaa"),
            Some("aaaa")
        ));
        // Published but the local branch has moved on: measuring it would
        // describe a version nobody else holds.
        assert!(!verdict_is_licensed(
            &Publication::NoPullRequest,
            Some("aaaa"),
            Some("bbbb")
        ));
        // Never reached the remote, or the probe could not tell.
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

    /// A closed, local (no-GitHub) merge request keyed by `job_id`. Closed status
    /// keeps `refresh_local_pr_for_job` off the git client, so the test isolates
    /// the database routing.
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

    /// A local-only open change: every read of it runs the branch-store probes
    /// (`store_branch_commit` twice, the publication probe, the local diff) with
    /// no GitHub involved, so it is the cleanest way to count what a repeat read
    /// actually costs.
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

    fn merge_request_events(emitter: &crate::services::testing::CapturingEmitter) -> usize {
        emitter
            .events_named("db-change")
            .into_iter()
            .filter(|payload| {
                payload.get("table").and_then(|t| t.as_str()) == Some("merge_requests")
            })
            .count()
    }

    /// The idle case the runner was burning cores on. Once one read has
    /// materialized the projection, every repeat read of unchanged state does no
    /// probe work at all — and, just as importantly, emits nothing, because an
    /// emit is what sends every mounted PR query back around this loop.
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
            orch.pr_refresh_cache.counters().misses,
            1,
            "one computation served every read"
        );
        assert_eq!(orch.pr_refresh_cache.counters().hits, 8);
    }

    /// Sixteen readers arriving together — the desktop panel, the artifact, the
    /// sidebar — share one computation rather than each running their own.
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
            orch.pr_refresh_cache.counters().misses,
            1,
            "sixteen concurrent readers must produce one refresh"
        );
    }

    /// An explicit operator refresh is the one caller that demands new state, and
    /// it gets exactly one recomputation — not one per press of the button, and
    /// not one per mounted surface.
    #[tokio::test(flavor = "current_thread")]
    async fn an_explicit_refresh_recomputes_once() {
        let orch = test_orchestrator(migrated_db().await, MockGitClient::new());
        seed_local_open_mr(&orch.db.local, "job-c").await;

        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        assert_eq!(orch.pr_refresh_cache.counters().misses, 1);

        refresh_pr_for_job_live(&orch, "job-c", Instant::now())
            .await
            .unwrap();
        assert_eq!(orch.pr_refresh_cache.counters().misses, 2);

        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        assert_eq!(
            orch.pr_refresh_cache.counters().misses,
            2,
            "the read after an explicit refresh is warm again"
        );
    }

    /// One job's transition leaves every other job's projection warm. Without
    /// this, a single PR moving would re-probe every open pull request.
    #[tokio::test(flavor = "current_thread")]
    async fn invalidating_one_job_leaves_another_warm() {
        let orch = test_orchestrator(migrated_db().await, MockGitClient::new());
        seed_local_open_mr(&orch.db.local, "job-c").await;
        seed_closed_local_mr(&orch.db.local, "job-r").await;

        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        refresh_pr_for_job(&orch, "job-r").await.unwrap();
        assert_eq!(orch.pr_refresh_cache.counters().misses, 2);

        orch.invalidate_pr_refresh("job-c", "test");
        refresh_pr_for_job(&orch, "job-r").await.unwrap();
        assert_eq!(
            orch.pr_refresh_cache.counters().misses,
            2,
            "the untouched job stayed warm"
        );
        refresh_pr_for_job(&orch, "job-c").await.unwrap();
        assert_eq!(orch.pr_refresh_cache.counters().misses, 3);
    }

    /// A merged or closed change is settled: it has no freshness window, so it
    /// stays warm until an exact invalidation rather than re-reading on a timer.
    #[tokio::test(flavor = "current_thread")]
    async fn a_resolved_change_settles_and_an_open_one_stays_live() {
        let now = chrono::Utc::now().timestamp();
        let settled = PrCache {
            id: "mr".into(),
            job_id: None,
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
            checks_status: Some(crate::models::ChecksStatus::Success),
            ..settled
        };
        assert_eq!(
            PrSnapshot::expiry(&resolved_open, now),
            Some(now + RESOLVED_FRESHNESS_SECS)
        );
    }
}
