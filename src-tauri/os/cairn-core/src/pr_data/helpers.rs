//! Shared PR helper logic — pure computation and HTTP-composed helpers.
//!
//! Used by both the Tauri app and the headless server for PR state computation,
//! GitHub API fetching, and CI log extraction.

use crate::github::api;
use crate::models::{Check, CheckState, ChecksStatus, MergeableState, PrState, ReviewDecision};
use crate::security::broker::github::InstallationAuthority;
use crate::services::{GitClient, HttpClient};
use cairn_vcs::checkout::{
    classify_checkout_changes, repair_checkout, repair_checkout_patiently,
    stale_with_edits_recovery, CheckoutChanges, RepairOutcome, LOCK_PATIENCE,
};
use std::path::Path;
use std::time::Duration;

// ── Parsed PR Details ──────────────────────────────────────────

/// Intermediate struct returned by `fetch_pr_via_api`.
pub(crate) struct ParsedPrDetails {
    pub(crate) title: Option<String>,
    pub(crate) body: Option<String>,
    pub(crate) state: PrState,
    pub(crate) is_draft: bool,
    pub(crate) review_decision: Option<ReviewDecision>,
    pub(crate) mergeable: MergeableState,
    pub(crate) additions: Option<i32>,
    pub(crate) deletions: Option<i32>,
    pub(crate) head_sha: String,
    pub(crate) base_sha: Option<String>,
    /// The commit the merge wrote to the base, for a merged pull request only.
    pub(crate) merge_commit: Option<String>,
    /// When GitHub says the pull request merged (or, unmerged, closed), in
    /// Unix seconds. `None` while it is open.
    pub(crate) resolved_at: Option<i64>,
}

/// GitHub's resolution time for a pull request in `state`: `merged_at` for a
/// merge, `closed_at` for a close.
fn resolution_time(
    state: &PrState,
    merged_at: Option<&str>,
    closed_at: Option<&str>,
) -> Option<i64> {
    let stamp = match state {
        PrState::Merged => merged_at,
        PrState::Closed => closed_at,
        PrState::Open | PrState::Unpublished => None,
    }?;
    chrono::DateTime::parse_from_rfc3339(stamp)
        .ok()
        .map(|time| time.timestamp())
}

// ── Pure Computation ───────────────────────────────────────────

/// Compute PR state from API response fields.
fn compute_pr_state(merged: bool, state_str: &str) -> PrState {
    if merged {
        PrState::Merged
    } else if state_str == "closed" {
        PrState::Closed
    } else {
        PrState::Open
    }
}

/// Compute mergeable state from API response fields.
fn compute_mergeable_state(
    mergeable: Option<bool>,
    mergeable_state_str: Option<&str>,
) -> MergeableState {
    match (mergeable, mergeable_state_str) {
        (Some(true), _) => MergeableState::Mergeable,
        (Some(false), _) => MergeableState::Conflicting,
        (None, Some("dirty")) => MergeableState::Conflicting,
        (None, Some("clean")) => MergeableState::Mergeable,
        _ => MergeableState::Unknown,
    }
}

/// Compute review decision from reviews.
fn compute_review_decision(reviews: &[api::Review]) -> Option<ReviewDecision> {
    if reviews.is_empty() {
        return None;
    }

    // Get the latest review per user
    let mut latest_reviews: std::collections::HashMap<&str, &str> =
        std::collections::HashMap::new();
    for review in reviews {
        latest_reviews.insert(&review.user.login, &review.state);
    }

    let has_approved = latest_reviews.values().any(|&s| s == "APPROVED");
    let has_changes_requested = latest_reviews.values().any(|&s| s == "CHANGES_REQUESTED");

    if has_changes_requested {
        Some(ReviewDecision::ChangesRequested)
    } else if has_approved {
        Some(ReviewDecision::Approved)
    } else {
        Some(ReviewDecision::ReviewRequired)
    }
}

/// Compute overall checks status from a list of checks.
pub(crate) fn compute_checks_status(checks: &[Check]) -> Option<ChecksStatus> {
    if checks.is_empty() {
        return None;
    }

    let has_failure = checks.iter().any(|c| c.state == CheckState::Failure);
    let has_pending = checks.iter().any(|c| c.state == CheckState::Pending);
    let all_success = checks
        .iter()
        .all(|c| matches!(c.state, CheckState::Success | CheckState::Skipped));

    if has_failure {
        Some(ChecksStatus::Failure)
    } else if has_pending {
        Some(ChecksStatus::Pending)
    } else if all_success {
        Some(ChecksStatus::Success)
    } else {
        Some(ChecksStatus::Error)
    }
}

/// Extract workflow run ID from a GitHub Actions URL.
pub fn extract_run_id(url: &str) -> Result<i64, String> {
    let parts: Vec<&str> = url.split('/').collect();

    for (i, part) in parts.iter().enumerate() {
        if *part == "runs" && i + 1 < parts.len() {
            let run_id_str = parts[i + 1].split('/').next().unwrap_or(parts[i + 1]);
            return run_id_str
                .parse()
                .map_err(|_| format!("Invalid run ID: {}", run_id_str));
        }
    }

    Err(format!("Could not extract run ID from URL: {}", url))
}

// ── HTTP-Composed Helpers ──────────────────────────────────────

/// Number of times to re-poll GitHub for a PR's mergeability after the first
/// fetch returns a still-computing `null`.
///
/// GitHub computes a PR's `mergeable` boolean asynchronously: a freshly opened
/// or just-pushed PR's first GET returns `mergeable: null` until the background
/// merge check finishes. Polling past that window keeps a null-window `UNKNOWN`
/// out of the cache. Bounded so a genuinely indeterminate PR still resolves.
const MERGEABILITY_POLL_ATTEMPTS: usize = 4;

/// Delay between mergeability re-polls (~2.4s worst case across all attempts).
const MERGEABILITY_POLL_BACKOFF: Duration = Duration::from_millis(600);

/// Fetch and parse PR details from GitHub, including reviews.
///
/// Polls past GitHub's asynchronous mergeability-compute window (see
/// [`MERGEABILITY_POLL_ATTEMPTS`]) so an open PR never resolves to a
/// null-window `UNKNOWN` that would otherwise stick in the cache.
pub(crate) async fn fetch_pr_via_api(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    pr_number: i32,
) -> Result<ParsedPrDetails, String> {
    fetch_pr_via_api_with_backoff(
        http,
        auth,
        owner,
        repo,
        pr_number,
        MERGEABILITY_POLL_BACKOFF,
    )
    .await
}

async fn fetch_pr_via_api_with_backoff(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    pr_number: i32,
    backoff: Duration,
) -> Result<ParsedPrDetails, String> {
    let mut pr = api::fetch_pr(http, auth, owner, repo, pr_number).await?;

    // GitHub returns `mergeable: null` for an open PR while it computes the merge
    // check in the background. Re-poll until it settles or the attempt budget is
    // exhausted; a still-null result then falls through to `Unknown` gracefully.
    for _ in 0..MERGEABILITY_POLL_ATTEMPTS {
        if pr.mergeable.is_some() || compute_pr_state(pr.merged, &pr.state) != PrState::Open {
            break;
        }
        tokio::time::sleep(backoff).await;
        pr = api::fetch_pr(http, auth, owner, repo, pr_number).await?;
    }

    let state = compute_pr_state(pr.merged, &pr.state);
    let mergeable = compute_mergeable_state(pr.mergeable, pr.mergeable_state.as_deref());

    // Fetch reviews to determine review decision
    let reviews = api::fetch_reviews(http, auth, owner, repo, pr_number)
        .await
        .unwrap_or_default();

    let review_decision = compute_review_decision(&reviews);
    let resolved_at = resolution_time(&state, pr.merged_at.as_deref(), pr.closed_at.as_deref());

    Ok(ParsedPrDetails {
        title: Some(pr.title),
        body: pr.body,
        state,
        is_draft: pr.draft,
        review_decision,
        mergeable,
        additions: Some(pr.additions),
        deletions: Some(pr.deletions),
        head_sha: pr.head.sha,
        base_sha: pr.base.map(|base| base.sha).filter(|sha| !sha.is_empty()),
        merge_commit: pr.merge_commit_sha.filter(|_| pr.merged),
        resolved_at,
    })
}

/// Fetch check runs for a commit and convert to domain Check model.
pub(crate) async fn fetch_checks_via_api(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    sha: &str,
) -> Result<Vec<Check>, String> {
    let check_runs = api::fetch_check_runs(http, auth, owner, repo, sha).await?;

    Ok(check_runs
        .check_runs
        .into_iter()
        .map(|c| {
            let state = match (c.status.as_str(), c.conclusion.as_deref()) {
                ("completed", Some("success")) => CheckState::Success,
                ("completed", Some("failure")) => CheckState::Failure,
                ("completed", Some("skipped")) => CheckState::Skipped,
                ("completed", Some("cancelled")) => CheckState::Cancelled,
                ("completed", _) => CheckState::Failure,
                _ => CheckState::Pending,
            };

            Check {
                name: c.name,
                state,
                description: c.output.summary,
                workflow_name: None,
                link: Some(c.html_url),
            }
        })
        .collect())
}

/// Fetch the name of the failed step from job details via REST API.
pub async fn fetch_failed_step_via_api(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    run_id: i64,
    job_name: &str,
) -> Result<String, String> {
    let jobs_response = api::fetch_run_jobs(http, auth, owner, repo, run_id).await?;

    let job = jobs_response
        .jobs
        .iter()
        .find(|j| j.name == job_name || j.name.contains(job_name))
        .ok_or_else(|| format!("Job '{}' not found in run", job_name))?;

    let failed_step = job
        .steps
        .as_ref()
        .and_then(|steps| {
            steps
                .iter()
                .find(|s| s.conclusion.as_deref() == Some("failure"))
                .map(|s| s.name.clone())
        })
        .ok_or("No failed step found")?;

    Ok(failed_step)
}

/// Fetch failure logs from a workflow run via REST API.
/// Returns `(log_excerpt, full_log_available)`.
pub async fn fetch_failure_logs_via_api(
    http: &dyn HttpClient,
    auth: &InstallationAuthority,
    owner: &str,
    repo: &str,
    run_id: i64,
    job_name: &str,
) -> Result<(String, bool), String> {
    let logs_data = api::fetch_run_logs(http, auth, owner, repo, run_id).await?;

    let cursor = std::io::Cursor::new(logs_data);
    let mut archive =
        zip::ZipArchive::new(cursor).map_err(|e| format!("Failed to read logs archive: {}", e))?;

    let mut job_logs = String::new();

    // Try to find logs matching the job name
    for i in 0..archive.len() {
        let mut file = archive
            .by_index(i)
            .map_err(|e| format!("Failed to read log file: {}", e))?;

        let name = file.name().to_string();

        if name.starts_with(job_name) || name.contains(job_name) {
            use std::io::Read;
            let mut contents = String::new();
            file.read_to_string(&mut contents)
                .map_err(|e| format!("Failed to read log contents: {}", e))?;
            job_logs.push_str(&contents);
            job_logs.push('\n');
        }
    }

    // Fallback: if no matching logs, return all logs
    if job_logs.is_empty() {
        for i in 0..archive.len() {
            let mut file = archive
                .by_index(i)
                .map_err(|e| format!("Failed to read log file: {}", e))?;

            use std::io::Read;
            let mut contents = String::new();
            file.read_to_string(&mut contents)
                .map_err(|e| format!("Failed to read log contents: {}", e))?;
            job_logs.push_str(&contents);
            job_logs.push('\n');
        }
    }

    if job_logs.is_empty() {
        return Err("No failure logs found".to_string());
    }

    Ok((job_logs, false))
}

// ── Main Repo Update ───────────────────────────────────────────

/// The merge gate on the user's project checkout before a landing moves
/// `default_branch`: its tracked changes must be the policy's regenerable churn
/// at most, since the landing's repair will reset over them.
///
/// The stale index an interrupted export repair leaves (staged changes that are
/// exactly the reverse of commits Cairn landed) is not the user's work. The gate
/// finishes that repair and lets the merge proceed, and refuses as "behind after
/// a Cairn landing", never as "uncommitted changes", when it cannot.
///
/// The repair runs `git reset --hard` in the user's checkout, so only the merge
/// itself calls this. A read of whether a merge would pass uses
/// [`read_main_checkout_for_default_merge`].
pub(crate) fn assert_main_checkout_clean_for_default_merge(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
) -> Result<(), String> {
    main_checkout_merge_gate(git, repo_path, default_branch, LOCK_PATIENCE)
}

/// The merge gate's verdict on the user's project checkout, read without
/// changing it: `Err` is the refusal the merge would give, `Ok(Some(note))` is a
/// stale index the merge will heal before landing, `Ok(None)` is clean.
///
/// Merge readiness runs on every pull-request render and poll, while the user
/// may be mid-git-operation in that checkout, so it must never reset it.
pub(crate) fn read_main_checkout_for_default_merge(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
) -> Result<Option<String>, String> {
    Ok(
        judge_main_checkout(git, repo_path, default_branch)?.map(|_| {
            format!(
                "Your checkout's files are behind {default_branch} after a Cairn landing; Cairn \
                 updates them when you merge"
            )
        }),
    )
}

fn uncommitted_refusal(repo_path: &str, paths: &[String]) -> String {
    format!(
        "Refusing to merge: your project checkout at {repo_path} has uncommitted changes to {files}. Commit or discard them, then retry.",
        files = paths.join(", ")
    )
}

/// Classify the checkout for the merge gate: `Err` for the user's own edits
/// (alone or over a stale index), `Ok(Some(paths))` for a stale index with
/// nothing else, `Ok(None)` when clean.
fn judge_main_checkout(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
) -> Result<Option<Vec<String>>, String> {
    let repo = Path::new(repo_path);
    match classify_checkout_changes(git, repo, default_branch, crate::jj::CHECKOUT_REPAIR_POLICY)? {
        CheckoutChanges::Clean => Ok(None),
        CheckoutChanges::Edits(paths) => Err(uncommitted_refusal(repo_path, &paths)),
        CheckoutChanges::StaleWithEdits { edits, .. } => Err(format!(
            "Refusing to merge: your checkout's files are behind {default_branch} after a Cairn \
             landing, and you have also edited {files} in {repo_path}, so Cairn will not update \
             them over your edits. {recovery}",
            files = edits.join(", "),
            recovery = stale_with_edits_recovery(repo, default_branch),
        )),
        CheckoutChanges::StaleAfterLanding { paths, .. } => Ok(Some(paths)),
    }
}

fn main_checkout_merge_gate(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
    patience: &[Duration],
) -> Result<(), String> {
    let repo = Path::new(repo_path);
    let policy = crate::jj::CHECKOUT_REPAIR_POLICY;
    match judge_main_checkout(git, repo_path, default_branch)? {
        None => Ok(()),
        Some(paths) => {
            match repair_checkout_patiently(git, repo, default_branch, policy, patience) {
                Ok(RepairOutcome::Repaired | RepairOutcome::Current) => Ok(()),
                Ok(RepairOutcome::OnOtherBranch | RepairOutcome::DeclinedDirty) => {
                    Err(uncommitted_refusal(repo_path, &paths))
                }
                Ok(RepairOutcome::DeclinedUntracked(files)) => Err(format!(
                    "Refusing to merge: your checkout's files are behind {default_branch} after a \
                     Cairn landing, and updating them would overwrite {files} in {repo_path}, \
                     which git does not track. Move them aside, then retry.",
                    files = files.join(", "),
                )),
                Ok(RepairOutcome::DeclinedUnknown(why)) => Err(format!(
                    "Refusing to merge: your checkout's files are behind {default_branch} after a \
                     Cairn landing, and Cairn could not tell whether updating them would \
                     overwrite files git does not track ({why}). Check `git -C {repo_path} \
                     status`, then retry."
                )),
                Err(error) => {
                    log::warn!(
                        "Updating checkout {repo_path} after a Cairn landing failed: {error}"
                    );
                    Err(format!(
                        "Refusing to merge: your checkout's files are behind {default_branch} \
                         after a Cairn landing; Cairn is updating them. Merge again in a moment."
                    ))
                }
            }
        }
    }
}

/// Restore the user's project checkout after a merge folded the source into the
/// default branch and exported it to the backing `.git`.
///
/// The shared jj store's git backend IS the project's `.git`, so the merge fold's
/// `jj git export` advances `refs/heads/<default>` to the merged tip but DETACHES
/// the checkout's git HEAD: jj cannot leave HEAD a symref to a branch it is
/// moving, so it pins HEAD at the pre-merge tip (which keeps the working tree
/// clean). The export wrapper repairs that at once; this pass finishes any
/// repair it could not (another process held a git lock), for both local and
/// remote merges.
///
/// The repair is the canonical [`repair_checkout`]: a detached HEAD, or an
/// attached one over the stale index an interrupted repair leaves, is brought to
/// the merged tip and attached. A checkout deliberately on a *different* branch
/// is never detached by the export, so it is left untouched. `pull` for a remote
/// landing adds a `git pull origin <default>` to also absorb an external advance;
/// it never gates the repair, which must restore the invariant regardless of the
/// pull preference, and it is skipped when the repair declined to protect edits.
///
/// This path deliberately does not stash. Merges that advance the default branch
/// pass through a pre-merge dirty-checkout gate, so any remaining tracked dirt is
/// the allowlisted, regenerable lockfile churn from the two-lockfile dev-build
/// workflow and can be discarded by the hard reset.
///
/// Returns why the checkout was left behind the branch, or `None` when it is on
/// the branch (or deliberately on another one), for the caller to report.
pub(crate) fn reconcile_main_checkout_after_merge(
    git: &dyn GitClient,
    repo_path: &str,
    default_branch: &str,
    pull: bool,
) -> Result<Option<LeftBehind>, String> {
    let repo = Path::new(repo_path);
    let left = match repair_checkout(git, repo, default_branch, crate::jj::CHECKOUT_REPAIR_POLICY)?
    {
        RepairOutcome::OnOtherBranch => {
            // A pull would fight the user's branch choice.
            log::info!("Main repo not on default '{default_branch}'; leaving checkout untouched");
            return Ok(None);
        }
        RepairOutcome::DeclinedDirty => Some(LeftBehind::TrackedEdits),
        RepairOutcome::DeclinedUntracked(paths) => Some(LeftBehind::Untracked(paths)),
        RepairOutcome::DeclinedUnknown(why) => Some(LeftBehind::Unknown(why)),
        RepairOutcome::Repaired => {
            log::info!("Reconciled main repo at {repo_path} onto {default_branch}");
            None
        }
        RepairOutcome::Current => None,
    };
    if let Some(why) = left {
        // The repair declined and already said why. Do not claim a reconcile
        // that did not happen, and do not pull into the checkout it protected.
        log::warn!("Left main repo at {repo_path} as it was: {why:?}");
        return Ok(Some(why));
    }
    if pull {
        git.pull(repo, "origin", default_branch)?;
    }
    Ok(None)
}

/// Why a reconcile left the operator's checkout behind the default branch
/// instead of moving it on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeftBehind {
    /// Uncommitted tracked edits the reset would destroy.
    TrackedEdits,
    /// Files git does not hold, at paths the new commit adds, with other
    /// contents.
    Untracked(Vec<String>),
    /// Whether there are such files could not be established (why).
    Unknown(String),
}

fn run_git(
    git: &dyn GitClient,
    repo: &Path,
    args: &[&str],
) -> Result<crate::services::GitOutput, String> {
    git.run(repo, args.iter().map(|arg| arg.to_string()).collect())
}

/// Compute local mergeability without touching the working tree.
pub(crate) fn compute_local_mergeable(
    output: Result<crate::services::GitOutput, String>,
) -> MergeableState {
    match output {
        Ok(output) if output.success => MergeableState::Mergeable,
        Ok(output) if merge_tree_conflict_paths(&output.stdout).is_some() => {
            MergeableState::Conflicting
        }
        Ok(_) => MergeableState::Unknown,
        Err(_) => MergeableState::Unknown,
    }
}

/// A failed merge-tree is a conflict only when its machine-readable output
/// contains a result tree and at least one unmerged path. GitClient deliberately
/// exposes no exit code; fatal errors cannot supply this conflict record.
pub(crate) fn merge_tree_conflict_paths(stdout: &str) -> Option<Vec<String>> {
    let (unmerged, _) = stdout.split_once("\0\0")?;
    let mut fields = unmerged.split('\0');
    let tree = fields.next()?;
    if !matches!(tree.len(), 40 | 64) || !tree.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let paths: Vec<String> = fields.map(str::to_string).collect();
    (!paths.is_empty() && paths.iter().all(|p| !p.is_empty())).then_some(paths)
}

/// Capture local changed files for a PR-equivalent using git diff --numstat.
pub(crate) fn local_pr_files(
    git: &dyn GitClient,
    repo_path: &Path,
    target_branch: &str,
    source_branch: &str,
) -> Result<Vec<api::PrFile>, String> {
    // PR semantics: compare the source branch against the merge base with the
    // target branch, excluding target-only changes that landed after fork.
    let range = format!("{target_branch}...{source_branch}");
    let output = run_git(git, repo_path, &["diff", "--numstat", &range])?;
    if !output.success {
        return Err(format!("git diff --numstat failed: {}", output.stderr));
    }
    let mut files = Vec::new();
    for line in output.stdout.lines() {
        let parts: Vec<&str> = line.split('\t').collect();
        if parts.len() < 3 {
            continue;
        }
        let additions = parts[0].parse::<i32>().unwrap_or(0);
        let deletions = parts[1].parse::<i32>().unwrap_or(0);
        files.push(api::PrFile {
            filename: parts[2].to_string(),
            status: "modified".to_string(),
            additions,
            deletions,
            changes: additions + deletions,
            patch: None,
            previous_filename: None,
        });
    }
    Ok(files)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn local_mergeability_requires_a_complete_conflict_record() {
        let classify = |stdout: String| {
            compute_local_mergeable(Ok(crate::services::GitOutput {
                success: false,
                stdout,
                stderr: "fatal or conflict".into(),
            }))
        };
        assert_eq!(
            classify(format!("{}\0shared.rs\0\0", "a".repeat(40))),
            MergeableState::Conflicting
        );
        for output in ["", "fatal: invalid object", "CONFLICT (content): shared.rs"] {
            assert_eq!(classify(output.into()), MergeableState::Unknown);
        }
        assert_eq!(
            classify(format!("{}\0shared.rs", "a".repeat(40))),
            MergeableState::Unknown
        );
        assert_eq!(
            compute_local_mergeable(Err("could not start git".into())),
            MergeableState::Unknown
        );
    }

    fn git(path: &std::path::Path, args: &[&str]) {
        let output = crate::env::git()
            .args(args)
            .current_dir(path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[test]
    fn local_pr_files_excludes_target_only_changes_after_fork() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        git(repo, &["init", "-b", "main"]);
        git(repo, &["config", "user.email", "test@test.com"]);
        git(repo, &["config", "user.name", "Test User"]);

        std::fs::write(repo.join("file.txt"), "base\n").unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-m", "base"]);

        git(repo, &["checkout", "-b", "feature"]);
        std::fs::write(repo.join("file.txt"), "base\nfeature\n").unwrap();
        git(repo, &["commit", "-am", "feature"]);

        git(repo, &["checkout", "main"]);
        std::fs::write(repo.join("file.txt"), "base\ntarget\n").unwrap();
        git(repo, &["commit", "-am", "target"]);

        let files =
            local_pr_files(&crate::services::RealGitClient, repo, "main", "feature").unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].filename, "file.txt");
        assert_eq!(files[0].additions, 1);
        assert_eq!(files[0].deletions, 0);
    }

    #[test]
    fn extract_run_id_from_full_url() {
        let url = "https://github.com/owner/repo/actions/runs/12345678/job/87654321";
        let result = extract_run_id(url).unwrap();
        assert_eq!(result, 12345678);
    }

    #[test]
    fn test_compute_pr_state_merged() {
        assert_eq!(compute_pr_state(true, "closed"), PrState::Merged);
    }

    #[test]
    fn test_compute_pr_state_closed() {
        assert_eq!(compute_pr_state(false, "closed"), PrState::Closed);
    }

    #[test]
    fn test_compute_mergeable_state() {
        assert_eq!(
            compute_mergeable_state(Some(false), None),
            MergeableState::Conflicting
        );
        assert_eq!(
            compute_mergeable_state(None, Some("dirty")),
            MergeableState::Conflicting
        );
        assert_eq!(
            compute_mergeable_state(None, Some("clean")),
            MergeableState::Mergeable
        );
        // The boolean wins over `mergeable_state`: a settled `Some(true)` is
        // MERGEABLE even when the state is "unstable" (e.g. checks failing). The
        // webhook path now shares this fn, so both paths agree on this case.
        assert_eq!(
            compute_mergeable_state(Some(true), Some("unstable")),
            MergeableState::Mergeable
        );
    }

    #[test]
    fn test_compute_review_decision_changes_requested() {
        let reviews = vec![
            api::Review {
                user: api::User {
                    login: "reviewer1".to_string(),
                },
                state: "APPROVED".to_string(),
            },
            api::Review {
                user: api::User {
                    login: "reviewer2".to_string(),
                },
                state: "CHANGES_REQUESTED".to_string(),
            },
        ];
        assert_eq!(
            compute_review_decision(&reviews),
            Some(ReviewDecision::ChangesRequested)
        );
    }

    #[test]
    fn test_compute_checks_status_empty() {
        assert_eq!(compute_checks_status(&[]), None);
    }

    #[test]
    fn test_compute_checks_status_all_success() {
        let checks = vec![
            Check {
                name: "build".into(),
                state: CheckState::Success,
                description: None,
                workflow_name: None,
                link: None,
            },
            Check {
                name: "test".into(),
                state: CheckState::Skipped,
                description: None,
                workflow_name: None,
                link: None,
            },
        ];
        assert_eq!(compute_checks_status(&checks), Some(ChecksStatus::Success));
    }

    #[test]
    fn test_compute_checks_status_with_failure() {
        let checks = vec![
            Check {
                name: "build".into(),
                state: CheckState::Failure,
                description: None,
                workflow_name: None,
                link: None,
            },
            Check {
                name: "test".into(),
                state: CheckState::Success,
                description: None,
                workflow_name: None,
                link: None,
            },
        ];
        assert_eq!(compute_checks_status(&checks), Some(ChecksStatus::Failure));
    }

    #[test]
    fn test_compute_checks_status_with_pending() {
        let checks = vec![Check {
            name: "build".into(),
            state: CheckState::Pending,
            description: None,
            workflow_name: None,
            link: None,
        }];
        assert_eq!(compute_checks_status(&checks), Some(ChecksStatus::Pending));
    }

    #[test]
    fn test_compute_checks_status_cancelled_only_returns_error() {
        let checks = vec![Check {
            name: "build".into(),
            state: CheckState::Cancelled,
            description: None,
            workflow_name: None,
            link: None,
        }];
        assert_eq!(compute_checks_status(&checks), Some(ChecksStatus::Error));
    }

    // ── compute_review_decision: latest review per user wins ────

    #[test]
    fn test_compute_review_decision_same_user_changes_then_approves() {
        // Same user first requests changes, then approves — latest should win
        let reviews = vec![
            api::Review {
                user: api::User {
                    login: "alice".to_string(),
                },
                state: "CHANGES_REQUESTED".to_string(),
            },
            api::Review {
                user: api::User {
                    login: "alice".to_string(),
                },
                state: "APPROVED".to_string(),
            },
        ];
        assert_eq!(
            compute_review_decision(&reviews),
            Some(ReviewDecision::Approved)
        );
    }

    #[test]
    fn test_compute_review_decision_comment_only() {
        let reviews = vec![api::Review {
            user: api::User {
                login: "bob".to_string(),
            },
            state: "COMMENTED".to_string(),
        }];
        assert_eq!(
            compute_review_decision(&reviews),
            Some(ReviewDecision::ReviewRequired)
        );
    }

    // ── fetch_checks_via_api: check-run-to-Check mapping ────────

    #[tokio::test]
    async fn fetch_checks_via_api_maps_states_correctly() {
        use crate::services::{testing::MockHttpClient, HttpResponse};

        let token_body = serde_json::json!({
            "token": "ghs_test",
            "expires_at": "2099-01-01T00:00:00Z"
        });
        let checks_body = serde_json::json!({
            "check_runs": [
                { "name": "success-check", "status": "completed", "conclusion": "success", "html_url": "https://example.com/1", "output": { "summary": null } },
                { "name": "failure-check", "status": "completed", "conclusion": "failure", "html_url": "https://example.com/2", "output": { "summary": "Failed" } },
                { "name": "skipped-check", "status": "completed", "conclusion": "skipped", "html_url": "https://example.com/3", "output": { "summary": null } },
                { "name": "cancelled-check", "status": "completed", "conclusion": "cancelled", "html_url": "https://example.com/4", "output": { "summary": null } },
                { "name": "unknown-conclusion", "status": "completed", "conclusion": "timed_out", "html_url": "https://example.com/5", "output": { "summary": null } },
                { "name": "in-progress", "status": "in_progress", "conclusion": null, "html_url": "https://example.com/6", "output": { "summary": null } }
            ]
        });
        let http = MockHttpClient::new()
            .respond_to(
                "access_tokens",
                HttpResponse::new(201, serde_json::to_vec(&token_body).unwrap()),
            )
            .respond_to(
                "check-runs",
                HttpResponse::new(200, serde_json::to_vec(&checks_body).unwrap()),
            );
        let auth = mergeability_poll_authority();

        let checks = fetch_checks_via_api(&http, &auth, "owner", "repo", "sha123")
            .await
            .unwrap();
        assert_eq!(checks.len(), 6);
        assert_eq!(checks[0].state, CheckState::Success);
        assert_eq!(checks[1].state, CheckState::Failure);
        assert_eq!(checks[1].description, Some("Failed".to_string()));
        assert_eq!(checks[2].state, CheckState::Skipped);
        assert_eq!(checks[3].state, CheckState::Cancelled);
        assert_eq!(checks[4].state, CheckState::Failure); // unknown conclusion → Failure
        assert_eq!(checks[5].state, CheckState::Pending); // in_progress → Pending
    }

    // ── fetch_pr_via_api: mergeability poll ─────────────────────

    fn mergeability_poll_authority() -> InstallationAuthority {
        crate::security::broker::github::installation_authority_from_key(
            12345,
            99999,
            include_str!("../../tests/fixtures/test_rsa_key.pem"),
        )
        .unwrap()
    }

    fn pr_response(
        mergeable: serde_json::Value,
        mergeable_state: serde_json::Value,
    ) -> crate::services::HttpResponse {
        let body = serde_json::json!({
            "title": "Poll PR",
            "body": null,
            "state": "open",
            "draft": false,
            "mergeable": mergeable,
            "mergeable_state": mergeable_state,
            "additions": 3,
            "deletions": 1,
            "merged": false,
            "head": { "sha": "headsha" }
        });
        crate::services::HttpResponse::new(200, serde_json::to_vec(&body).unwrap())
    }

    fn token_response() -> crate::services::HttpResponse {
        let token_body = serde_json::json!({
            "token": "ghs_test",
            "expires_at": "2099-01-01T00:00:00Z"
        });
        crate::services::HttpResponse::new(201, serde_json::to_vec(&token_body).unwrap())
    }

    fn empty_reviews_response() -> crate::services::HttpResponse {
        crate::services::HttpResponse::new(200, serde_json::to_vec(&serde_json::json!([])).unwrap())
    }

    #[tokio::test]
    async fn fetch_pr_via_api_polls_past_null_mergeable_window() {
        use crate::services::testing::MockHttpClient;

        // First GET lands inside GitHub's compute window (`mergeable: null`);
        // the next resolves to a real value. The poll must surface MERGEABLE.
        let http = MockHttpClient::new()
            .respond_to("access_tokens", token_response())
            .respond_to("reviews", empty_reviews_response())
            .respond_to_sequence(
                "/pulls/7",
                vec![
                    pr_response(serde_json::Value::Null, serde_json::json!("unknown")),
                    pr_response(serde_json::json!(true), serde_json::json!("clean")),
                ],
            );

        let auth = mergeability_poll_authority();
        let parsed =
            fetch_pr_via_api_with_backoff(&http, &auth, "owner", "repo", 7, Duration::ZERO)
                .await
                .unwrap();

        assert_eq!(parsed.mergeable, MergeableState::Mergeable);
    }

    #[tokio::test]
    async fn fetch_pr_via_api_returns_unknown_when_mergeable_never_settles() {
        use crate::services::testing::MockHttpClient;

        // GitHub never finishes computing within the budget: every GET returns
        // `mergeable: null`. The poll must give up and return UNKNOWN, not hang.
        let http = MockHttpClient::new()
            .respond_to("access_tokens", token_response())
            .respond_to("reviews", empty_reviews_response())
            .respond_to(
                "/pulls/9",
                pr_response(serde_json::Value::Null, serde_json::json!("unknown")),
            );

        let auth = mergeability_poll_authority();
        let parsed =
            fetch_pr_via_api_with_backoff(&http, &auth, "owner", "repo", 9, Duration::ZERO)
                .await
                .unwrap();

        assert_eq!(parsed.mergeable, MergeableState::Unknown);
    }

    // ── reconcile_main_checkout_after_merge ─────────────────────

    use crate::services::testing::MockGitClient;
    use crate::services::GitOutput;

    fn git_output(success: bool, stdout: &str, stderr: &str) -> GitOutput {
        GitOutput {
            success,
            stdout: stdout.to_string(),
            stderr: stderr.to_string(),
        }
    }

    /// HEAD attached to `branch`, or detached when `None`.
    fn expect_head(git: &mut MockGitClient, branch: Option<&'static str>) {
        git.expect_run()
            .withf(|_, args| *args == ["symbolic-ref", "--quiet", "HEAD"])
            .returning(move |_, _| {
                Ok(match branch {
                    Some(branch) => git_output(true, &format!("refs/heads/{branch}"), ""),
                    None => git_output(false, "", ""),
                })
            });
    }

    /// Expect `args` exactly `times` times, succeeding.
    fn expect_git(git: &mut MockGitClient, args: &'static [&'static str], times: usize) {
        git.expect_run()
            .withf(move |_, actual| actual.as_slice() == args)
            .times(times)
            .returning(|_, _| Ok(git_output(true, "", "")));
    }

    const RESET: &[&str] = &["reset", "--hard", "refs/heads/main"];
    const ATTACH: &[&str] = &["symbolic-ref", "HEAD", "refs/heads/main"];

    /// Before its reset the repair asks which paths the branch adds; none, so
    /// no untracked file can stand in the way.
    fn expect_nothing_added(git: &mut MockGitClient) {
        git.expect_run()
            .withf(|_, args| args.first().map(String::as_str) == Some("diff"))
            .returning(|_, _| Ok(git_output(true, "", "")));
    }

    #[test]
    fn reconcile_skips_if_on_non_default_branch() {
        // A checkout deliberately on a feature branch is never detached by the
        // export, so nothing is touched even when a pull was requested.
        let mut git = MockGitClient::new();
        expect_head(&mut git, Some("feature-branch"));
        git.expect_status().never();
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_attached_pulls_clean_tree() {
        let mut git = MockGitClient::new();
        expect_head(&mut git, Some("main"));
        git.expect_status().returning(|_| Ok(String::new()));
        git.expect_pull().times(1).returning(|_, _, _| Ok(()));
        // Attached and clean: nothing to reset.
        expect_git(&mut git, RESET, 0);

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_reattaches_detached_head_local_merge() {
        // After the fold's `jj git export`, HEAD is detached. A LOCAL merge
        // passes `pull = false`: the tree is brought to the tip, then HEAD is
        // attached, with NO network pull.
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status().returning(|_| Ok(String::new()));
        expect_nothing_added(&mut git);
        expect_git(&mut git, RESET, 1);
        expect_git(&mut git, ATTACH, 1);
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", false);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_reattaches_detached_head_then_pulls_remote_merge() {
        // A remote landing re-attaches AND pulls because no local fold advanced
        // the checkout.
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status().returning(|_| Ok(String::new()));
        expect_nothing_added(&mut git);
        expect_git(&mut git, RESET, 1);
        expect_git(&mut git, ATTACH, 1);
        git.expect_pull().times(1).returning(|_, _, _| Ok(()));

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_detached_dirty_reset_does_not_stash() {
        // The dirty-checkout gate runs before default-branch merges, so only the
        // allowlisted lockfile churn can remain. The canonical repair treats it as
        // clean and resets away, without touching the stash stack.
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status()
            .returning(|_| Ok(" M src-tauri/Cargo.lock\n".to_string()));
        expect_nothing_added(&mut git);
        expect_git(&mut git, RESET, 1);
        expect_git(&mut git, ATTACH, 1);
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", false);
        assert!(result.is_ok());
    }

    #[test]
    fn reconcile_fails_loud_when_the_tree_update_fails() {
        // A failing `git reset` (non-zero exit, not lock contention) must surface
        // as an error, and HEAD must not be attached over the stale tree.
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status().returning(|_| Ok(String::new()));
        expect_nothing_added(&mut git);
        git.expect_run()
            .withf(|_, args| args.as_slice() == RESET)
            .times(1)
            .returning(|_, _| Ok(git_output(false, "", "fatal: boom")));
        expect_git(&mut git, ATTACH, 0);

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", false);
        assert!(result.is_err());
    }

    #[test]
    fn reconcile_detached_dirty_with_pull_skips_pull_and_leaves_detached() {
        // Reachable when the checkout is dirtied AFTER the pre-merge clean gate but
        // BEFORE the reconcile. The repair declines, so the reconcile must NOT
        // pull into the still-detached, dirty checkout even though `pull = true`.
        let mut git = MockGitClient::new();
        expect_head(&mut git, None);
        git.expect_status()
            .returning(|_| Ok(" M src/main.rs\n".to_string()));
        expect_git(&mut git, RESET, 0);
        expect_git(&mut git, ATTACH, 0);
        git.expect_pull().never();

        let result = reconcile_main_checkout_after_merge(&git, "/repo", "main", true);
        assert!(result.is_ok());
    }

    // ── the merge gate over a stale index ───────────────────────────

    /// A real checkout in the state the 12-10 repair failures left: a jj export
    /// moved `main` from `before` to `tip` (as the reflog records), and HEAD is
    /// attached at `tip` while the index and files are still `before`'s.
    pub(crate) struct StaleCheckout {
        temp: tempfile::TempDir,
        pub(crate) tip: String,
    }

    impl StaleCheckout {
        pub(crate) fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let checkout = Self {
                temp,
                tip: String::new(),
            };
            checkout.git(&["init", "-q", "-b", "main"]);
            checkout.git(&["config", "core.logAllRefUpdates", "true"]);
            checkout.write("kept.txt", "kept\n");
            checkout.write("landed.txt", "before\n");
            checkout.git(&["add", "-A"]);
            checkout.git(&["commit", "-q", "-m", "before"]);
            let before = checkout.git(&["rev-parse", "HEAD"]);
            checkout.git(&["checkout", "-q", "--detach"]);
            checkout.write("landed.txt", "after\n");
            checkout.git(&["commit", "-q", "-am", "landing"]);
            let tip = checkout.git(&["rev-parse", "HEAD"]);
            checkout.git(&["checkout", "-q", &before]);
            checkout.git(&[
                "update-ref",
                "-m",
                cairn_vcs::checkout::JJ_EXPORT_REFLOG_MESSAGE,
                "refs/heads/main",
                &tip,
                &before,
            ]);
            checkout.git(&["symbolic-ref", "HEAD", "refs/heads/main"]);
            Self { tip, ..checkout }
        }

        pub(crate) fn path(&self) -> &str {
            self.temp.path().to_str().unwrap()
        }

        pub(crate) fn git(&self, args: &[&str]) -> String {
            let out = std::process::Command::new("git")
                .args(["-c", "user.email=a@b", "-c", "user.name=a"])
                .args(args)
                .current_dir(self.temp.path())
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        }

        fn write(&self, path: &str, content: &str) {
            std::fs::write(self.temp.path().join(path), content).unwrap();
        }
    }

    #[test]
    fn the_merge_gate_heals_a_stale_index_and_lets_the_merge_proceed() {
        let checkout = StaleCheckout::new();
        assert_ne!(checkout.git(&["status", "--porcelain"]), "");
        assert_eq!(
            main_checkout_merge_gate(
                &crate::services::RealGitClient,
                checkout.path(),
                "main",
                &[]
            ),
            Ok(())
        );
        assert_eq!(checkout.git(&["status", "--porcelain"]), "");
        assert_eq!(checkout.git(&["rev-parse", "HEAD"]), checkout.tip);
        assert_eq!(checkout.git(&["symbolic-ref", "--short", "HEAD"]), "main");
    }

    #[test]
    fn the_merge_gate_says_cairn_is_updating_a_stale_index_it_could_not_reset_yet() {
        let checkout = StaleCheckout::new();
        // Another process holds the index lock for the whole (empty) patience.
        let lock = checkout.temp.path().join(".git/index.lock");
        std::fs::write(&lock, "").unwrap();
        let refusal = main_checkout_merge_gate(
            &crate::services::RealGitClient,
            checkout.path(),
            "main",
            &[],
        )
        .unwrap_err();
        std::fs::remove_file(&lock).unwrap();
        assert_eq!(
            refusal,
            "Refusing to merge: your checkout's files are behind main after a Cairn landing; \
             Cairn is updating them. Merge again in a moment."
        );
    }

    #[test]
    fn the_merge_gate_names_a_stale_index_under_user_edits_and_leaves_it() {
        let checkout = StaleCheckout::new();
        checkout.write("kept.txt", "the user's edit\n");
        let status = checkout.git(&["status", "--porcelain"]);
        let refusal = main_checkout_merge_gate(
            &crate::services::RealGitClient,
            checkout.path(),
            "main",
            &[],
        )
        .unwrap_err();
        assert!(
            refusal.contains("your checkout's files are behind main after a Cairn landing"),
            "{refusal}"
        );
        assert!(refusal.contains("edited kept.txt"), "{refusal}");
        assert!(
            refusal.contains("Do not commit the staged changes"),
            "{refusal}"
        );
        assert!(!refusal.contains("uncommitted changes"), "{refusal}");
        assert_eq!(checkout.git(&["status", "--porcelain"]), status);
    }
}
