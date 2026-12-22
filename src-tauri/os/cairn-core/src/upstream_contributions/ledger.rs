use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use cairn_db::storage::fork_ledger::{self as store, Cursor, Mark, Method, NewMark, Source};
use cairn_db::storage::upstream_contributions::{
    self as contributions, ContributionRow, ContributionState,
};
use cairn_vcs::jj::StoreGit;

use crate::db_records::DbProject;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

#[cfg(not(test))]
const CHUNK_SIZE: usize = 2000;
// Small enough that every fixture comparison crosses a chunk boundary.
#[cfg(test)]
const CHUNK_SIZE: usize = 2;

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

struct ProjectRefs {
    store: PathBuf,
    fork_branch: String,
    upstream_branch: String,
}

impl ProjectRefs {
    async fn load(
        orch: &Orchestrator,
        db: &LocalDb,
        project: &DbProject,
    ) -> Result<Option<Self>, String> {
        let Some(upstream_branch) = project.upstream_default_branch.clone() else {
            return Ok(None);
        };
        let Some(fork_branch) = crate::orchestrator::base_advance::load_project_default_branch(
            db,
            &orch.config_dir,
            &project.id,
        )
        .await?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            store: cairn_core_base::jj::project_store_dir(
                &orch.config_dir,
                Path::new(&project.repo_path),
            ),
            fork_branch,
            upstream_branch,
        }))
    }

    async fn read(self) -> Result<Option<History>, String> {
        tokio::task::spawn_blocking(move || {
            if !cairn_core_base::jj::is_jj_dir(&self.store) {
                return Ok(None);
            }
            let targets = cairn_vcs::local_bookmark_targets(&self.store, &self.fork_branch)?;
            let fork = match targets.as_slice() {
                [fork] => fork,
                [] => return Ok(None),
                _ => {
                    return Err(format!(
                        "Fork bookmark `{}` is conflicted.",
                        self.fork_branch
                    ))
                }
            };
            let Some(upstream) = cairn_core_base::jj::remote_bookmark_target(
                &self.store,
                cairn_core_base::jj::READ_ONLY_REMOTE,
                &self.upstream_branch,
            )?
            else {
                return Ok(None);
            };
            History::read(StoreGit::of(&self.store)?, fork, upstream).map(Some)
        })
        .await
        .map_err(|e| e.to_string())?
    }
}

struct History {
    git: StoreGit,
    upstream: String,
    // Newest first, restricted to fork landings that are not upstream by identity.
    commits: Vec<String>,
    /// Called on the comparison's thread after each chunk of patch IDs.
    #[cfg(test)]
    after_chunk: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
}

impl History {
    fn chunk_done(&self) {
        #[cfg(test)]
        if let Some(hook) = &self.after_chunk {
            hook();
        }
    }
}

impl History {
    fn read(git: StoreGit, fork: &str, upstream: String) -> Result<Self, String> {
        let commits = git
            .output(&[
                "rev-list",
                "--first-parent",
                "--no-merges",
                fork,
                &format!("^{upstream}"),
                "--",
            ])?
            .lines()
            .map(str::to_owned)
            .collect();
        Ok(Self {
            git,
            upstream,
            commits,
            #[cfg(test)]
            after_chunk: None,
        })
    }

    fn validate_manual(
        &self,
        branch: &str,
        commit: &str,
        upstream_sha: &str,
    ) -> Result<(), String> {
        if !self.commits.iter().any(|landing| landing == commit) {
            return Err(format!(
                "{commit} is not a first-parent, non-merge fork landing outside upstream history."
            ));
        }
        if !self.git.has_commit(upstream_sha)?
            || !self.git.is_ancestor(upstream_sha, &self.upstream)?
        {
            return Err(format!(
                "{upstream_sha} is not reachable from `{branch}@upstream`."
            ));
        }
        Ok(())
    }
}

async fn history(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &DbProject,
) -> Result<Option<(String, History)>, String> {
    let Some(refs) = ProjectRefs::load(orch, db, project).await? else {
        return Ok(None);
    };
    let branch = refs.upstream_branch.clone();
    Ok(refs.read().await?.map(|history| (branch, history)))
}

pub struct UnmarkedLanding {
    pub commit: String,
    pub issue_number: Option<i64>,
    pub title: String,
}

pub struct LedgerSummary {
    pub history_available: bool,
    pub unmarked: Vec<UnmarkedLanding>,
    pub live_counts: Vec<(String, i64)>,
    pub recent_manual: Vec<Mark>,
    pub cursor: Option<Cursor>,
}

struct LandingIssue {
    id: String,
    number: i64,
    title: String,
}

async fn landing_issue(
    db: &LocalDb,
    project_id: &str,
    commit: &str,
) -> Result<Option<LandingIssue>, String> {
    db.query_opt(
        "SELECT i.id, i.number, i.title FROM merge_requests m JOIN issues i ON i.id=m.issue_id
         WHERE m.project_id=?1 AND m.merged_commit=?2 COLLATE NOCASE AND m.status='merged'
         ORDER BY m.id LIMIT 1",
        (project_id.to_owned(), commit.to_owned()),
        |r| {
            Ok(LandingIssue {
                id: r.text(0)?,
                number: r.i64(1)?,
                title: r.text(2)?,
            })
        },
    )
    .await
    .map_err(|e| e.to_string())
}

pub async fn summary(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &DbProject,
) -> Result<LedgerSummary, String> {
    let mut unmarked = Vec::new();
    let refs = if project.upstream_full_name.is_some() {
        history(orch, db, project).await?
    } else {
        None
    };
    let history_available = refs.is_some();
    if let Some((_, h)) = refs {
        let marks = store::live_marks(db, &project.id, &h.commits)
            .await
            .map_err(|e| e.to_string())?;
        let commits: Vec<_> = h
            .commits
            .into_iter()
            .filter(|c| !marks.contains_key(c))
            .take(50)
            .collect();
        if !commits.is_empty() {
            let subjects = tokio::task::spawn_blocking(move || {
                let mut args = vec![
                    "log",
                    "--no-show-signature",
                    "--no-walk=unsorted",
                    "--format=%H%x09%s",
                ];
                args.extend(commits.iter().map(String::as_str));
                args.push("--");
                let log = h.git.output(&args)?;
                let mut subjects: HashMap<_, _> = log
                    .lines()
                    .filter_map(|line| line.split_once('\t'))
                    .collect();
                commits
                    .iter()
                    .map(|commit| {
                        let subject = subjects
                            .remove(commit.as_str())
                            .ok_or_else(|| format!("Missing subject for landing {commit}."))?;
                        Ok((commit.clone(), subject.to_owned()))
                    })
                    .collect::<Result<Vec<_>, String>>()
            })
            .await
            .map_err(|e| e.to_string())??;
            for (commit, subject) in subjects {
                let issue = landing_issue(db, &project.id, &commit).await?;
                unmarked.push(UnmarkedLanding {
                    commit,
                    issue_number: issue.as_ref().map(|i| i.number),
                    title: issue.map_or(subject, |i| i.title),
                });
            }
        }
    }
    Ok(LedgerSummary {
        history_available,
        unmarked,
        live_counts: store::live_counts(db, &project.id)
            .await
            .map_err(|e| e.to_string())?,
        recent_manual: store::recent_manual(db, &project.id)
            .await
            .map_err(|e| e.to_string())?,
        cursor: store::cursor(db, &project.id)
            .await
            .map_err(|e| e.to_string())?,
    })
}

pub(super) fn describe_mark(mark: &Mark) -> String {
    format!(
        "{} mark for upstream commit {} by {}: {}",
        mark.method, mark.upstream_sha, mark.marked_by, mark.evidence
    )
}

fn reason_text(reason: &str) -> Result<&str, String> {
    let reason = reason.trim();
    if reason.is_empty() {
        return Err("Supply a non-empty reason.".into());
    }
    Ok(reason)
}

fn commit_text(commit: &str) -> Result<String, String> {
    let commit = commit.trim();
    if !matches!(commit.len(), 40 | 64) || !commit.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("Supply a full Git commit SHA.".into());
    }
    Ok(commit.to_ascii_lowercase())
}

#[allow(clippy::too_many_arguments)]
pub async fn mark_manual(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &DbProject,
    commit: &str,
    upstream_sha: &str,
    reason: &str,
    principal: &str,
    dry_run: bool,
) -> Result<(), String> {
    let reason = reason_text(reason)?;
    let commit = commit_text(commit).map_err(|e| format!("commit: {e}"))?;
    let upstream_sha = commit_text(upstream_sha).map_err(|e| format!("upstreamSha: {e}"))?;
    let upstream = project
        .upstream_full_name
        .as_deref()
        .ok_or("The project records no upstream.")?;
    let existing = || async {
        store::live_mark(db, &project.id, &commit)
            .await
            .map_err(|e| e.to_string())
    };
    if let Some(existing) = existing().await? {
        return Err(format!(
            "Landing {commit} already has a {}.",
            describe_mark(&existing)
        ));
    }
    let (branch, h) = history(orch, db, project)
        .await?
        .ok_or("The project store does not have its fork and upstream default branches yet.")?;
    let (landing, check) = (commit.clone(), upstream_sha.clone());
    tokio::task::spawn_blocking(move || h.validate_manual(&branch, &landing, &check))
        .await
        .map_err(|e| e.to_string())??;
    if dry_run {
        return Ok(());
    }
    let issue = landing_issue(db, &project.id, &commit).await?;
    if store::mark_upstreamed(
        db,
        NewMark {
            project_id: &project.id,
            fork_commit: &commit,
            issue_id: issue.as_ref().map(|i| i.id.as_str()),
            contribution_id: None,
            upstream_full_name: upstream,
            upstream_sha: &upstream_sha,
            method: Method::Manual,
            evidence: reason,
            marked_by: principal,
            marked_at_ms: now(),
        },
    )
    .await
    .map_err(|e| e.to_string())?
    {
        return Ok(());
    }
    Err(existing().await?.map_or_else(
        || format!("The mark for {commit} changed concurrently; try again."),
        |mark| format!("Landing {commit} already has a {}.", describe_mark(&mark)),
    ))
}

pub async fn unmark_manual(
    db: &LocalDb,
    project_id: &str,
    commit: &str,
    reason: &str,
    principal: &str,
    dry_run: bool,
) -> Result<(), String> {
    let reason = reason_text(reason)?;
    let commit = commit_text(commit)?;
    let mark = store::live_mark(db, project_id, &commit)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Landing {commit} has no live upstream mark."))?;
    if mark.method != Method::Manual.as_str() {
        return Err(format!(
            "Only manual marks can be cleared. Landing {commit} has a {}.",
            describe_mark(&mark)
        ));
    }
    if !dry_run
        && !store::clear_manual_mark(db, project_id, &mark.id, principal, reason, now())
            .await
            .map_err(|e| e.to_string())?
    {
        return Err(format!(
            "The mark for {commit} changed concurrently; read the ledger and try again."
        ));
    }
    Ok(())
}

async fn mark_sources(
    db: &LocalDb,
    row: &ContributionRow,
    sources: &[Source],
    sha: &str,
    method: Method,
    evidence: &str,
) -> Result<(), String> {
    let at = now();
    for source in sources {
        store::mark_upstreamed(
            db,
            NewMark {
                project_id: &row.project_id,
                fork_commit: &source.fork_commit,
                issue_id: source.issue_id.as_deref(),
                contribution_id: Some(&row.id),
                upstream_full_name: &row.upstream_full_name,
                upstream_sha: sha,
                method,
                evidence,
                marked_by: "system",
                marked_at_ms: at,
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub async fn mark_by_record(db: &LocalDb, row: &ContributionRow) -> Result<(), String> {
    let (ContributionState::Merged, Some(sha), Some(number)) =
        (row.state, &row.merged_sha, row.pr_number)
    else {
        return Ok(());
    };
    let sources = store::unmarked_sources(db, &row.id)
        .await
        .map_err(|e| e.to_string())?;
    let evidence = format!("merged as {sha} in {}#{number}", row.upstream_full_name);
    mark_sources(db, row, &sources, sha, Method::Record, &evidence).await
}

pub async fn scan_projects(orch: &Orchestrator, db: &LocalDb) {
    let projects = db
        .query_all(
            "SELECT id FROM projects WHERE upstream_tracking=1 AND upstream_full_name IS NOT NULL",
            (),
            |r| r.text(0),
        )
        .await;
    let projects = match projects {
        Ok(projects) => projects,
        Err(error) => {
            tracing::warn!(%error, "could not list projects for fork landing scan");
            return;
        }
    };
    for id in projects {
        let result = async {
            if let Some(project) = cairn_core_base::projects::crud::get_db(db, &id)
                .await
                .map_err(|e| e.to_string())?
            {
                scan(orch, db, &project).await?;
            }
            Ok::<_, String>(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(project_id=%id, %error, "fork landing scan failed");
        }
    }
}

struct Candidate {
    row: ContributionRow,
    sources: Vec<Source>,
}

struct Matches {
    individual: Vec<(String, String)>,
    combined: Vec<(Candidate, String)>,
}

async fn scan(orch: &Orchestrator, db: &LocalDb, project: &DbProject) -> Result<(), String> {
    let Some(upstream) = project.upstream_full_name.as_deref() else {
        return Ok(());
    };
    let Some((branch, h)) = history(orch, db, project).await? else {
        return Ok(());
    };
    scan_history(db, &project.id, upstream, branch, h).await
}

async fn scan_history(
    db: &LocalDb,
    project_id: &str,
    upstream: &str,
    branch: String,
    h: History,
) -> Result<(), String> {
    let mut candidates = Vec::new();
    for id in store::contributions_with_unmarked_sources(db, project_id, upstream)
        .await
        .map_err(|e| e.to_string())?
    {
        if let Some(row) = contributions::get(db, &id)
            .await
            .map_err(|e| e.to_string())?
        {
            mark_by_record(db, &row).await?;
            let sources = store::unmarked_sources(db, &row.id)
                .await
                .map_err(|e| e.to_string())?;
            if !sources.is_empty() {
                candidates.push(Candidate { row, sources });
            }
        }
    }
    let cursor = store::cursor(db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let prior = cursor
        .filter(|cursor| cursor.upstream_branch == branch)
        .map(|cursor| cursor.scanned_through);
    let coverage = store::coverage(db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let marks = store::live_marks(db, project_id, &h.commits)
        .await
        .map_err(|e| e.to_string())?;
    let landings: Vec<_> = h
        .commits
        .iter()
        .filter(|id| !marks.contains_key(*id))
        .cloned()
        .collect();
    let tip = h.upstream.clone();
    let Some((comparison, coverage)) = tokio::task::spawn_blocking(move || {
        let comparison = compare(&h, &landings, candidates, prior.as_deref(), &coverage)?;
        Ok::<_, String>(comparison.map(|comparison| (comparison, coverage)))
    })
    .await
    .map_err(|e| e.to_string())??
    else {
        return Ok(());
    };
    let Comparison { matches, covered } = comparison;
    let uncovered: Vec<_> = {
        let now_covered: HashSet<_> = covered.iter().collect();
        coverage
            .iter()
            .filter(|key| !now_covered.contains(key))
            .cloned()
            .collect()
    };
    let covered: Vec<_> = covered
        .into_iter()
        .filter(|key| !coverage.contains(key))
        .collect();
    for (landing, sha) in matches.individual {
        let issue = landing_issue(db, project_id, &landing).await?;
        store::mark_upstreamed(
            db,
            NewMark {
                project_id,
                fork_commit: &landing,
                issue_id: issue.as_ref().map(|i| i.id.as_str()),
                contribution_id: None,
                upstream_full_name: upstream,
                upstream_sha: &sha,
                method: Method::PatchId,
                evidence: &format!("stable patch ID matches upstream commit {sha}"),
                marked_by: "system",
                marked_at_ms: now(),
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    }
    for (candidate, sha) in matches.combined {
        let evidence =
            format!("combined contribution diff matches stable patch ID of upstream commit {sha}");
        mark_sources(
            db,
            &candidate.row,
            &candidate.sources,
            &sha,
            Method::CombinedPatchId,
            &evidence,
        )
        .await?;
    }
    store::advance_cursor(
        db,
        project_id,
        &Cursor {
            upstream_branch: branch,
            scanned_through: tip,
            scanned_at_ms: now(),
        },
        &covered,
        &uncovered,
    )
    .await
    .map_err(|e| e.to_string())
}

struct Comparison {
    matches: Matches,
    /// Every coverage key compared through the upstream tip after this scan.
    covered: Vec<String>,
}

/// A contribution whose combined `base..head` diff can be compared.
struct Ranged {
    key: String,
    base: String,
    head: String,
    candidate: Candidate,
}

/// Subjects compared against one range of upstream commits.
struct Group<'a> {
    landings: Vec<&'a String>,
    ranged: Vec<Ranged>,
    upstream: Option<Vec<String>>,
}

fn upstream_range(
    git: &StoreGit,
    upstream: &str,
    lower: Option<&str>,
) -> Result<Vec<String>, String> {
    let exclude = lower.map(|sha| format!("^{sha}"));
    let mut args = vec!["rev-list", "--no-merges", upstream];
    args.extend(exclude.as_deref());
    args.push("--");
    Ok(git.output(&args)?.lines().map(str::to_owned).collect())
}

/// Upstream commits since the oldest unmarked landing's parent forked from
/// upstream; `None` when no landing anchors the range.
fn first_scan_range(
    git: &StoreGit,
    landings: &[String],
    upstream: &str,
) -> Result<Option<Vec<String>>, String> {
    let Some(oldest) = landings.last() else {
        return Ok(None);
    };
    let parent = git.output(&["rev-list", "--parents", "-n", "1", oldest, "--"])?;
    let lower = match parent.split_whitespace().nth(1) {
        Some(parent) => git.merge_base(parent, upstream)?,
        None => None,
    };
    upstream_range(git, upstream, lower.as_deref()).map(Some)
}

/// Landings and combined ranges in `coverage` were compared through `prior`, so
/// they need only the upstream commits after it. Anything else, including every
/// subject when `prior` is not an ancestor of the tip, gets the first-scan range.
fn compare(
    history: &History,
    landings: &[String],
    candidates: Vec<Candidate>,
    prior: Option<&str>,
    coverage: &HashSet<String>,
) -> Result<Option<Comparison>, String> {
    let History { git, upstream, .. } = history;
    let prior = match prior {
        Some(prior) if git.has_commit(prior)? && git.is_ancestor(prior, upstream)? => Some(prior),
        _ => None,
    };
    let is_covered = |key: &str| prior.is_some() && coverage.contains(key);
    let mut ranged = Vec::new();
    for candidate in candidates {
        let Some(head) = candidate.row.last_known_head_sha.clone() else {
            continue;
        };
        if !git.has_commit(&head)? {
            continue;
        }
        let base = candidate
            .row
            .base_sha_at_open
            .as_deref()
            .unwrap_or(upstream);
        if !git.has_commit(base)? {
            continue;
        }
        let Some(base) = git.merge_base(base, &head)? else {
            continue;
        };
        ranged.push(Ranged {
            key: format!("{base}..{head}"),
            base,
            head,
            candidate,
        });
    }
    let (old_landings, new_landings): (Vec<_>, Vec<_>) =
        landings.iter().partition(|landing| is_covered(landing));
    let (old_ranged, new_ranged): (Vec<_>, Vec<_>) =
        ranged.into_iter().partition(|r| is_covered(&r.key));
    let incremental = match prior {
        Some(prior) if prior != upstream => Some(upstream_range(git, upstream, Some(prior))?),
        _ => None,
    };
    let full = if new_landings.is_empty() && new_ranged.is_empty() {
        None
    } else {
        first_scan_range(git, landings, upstream)?
    };
    if incremental.is_none() && full.is_none() {
        return Ok(None);
    }
    tracing::debug!(
        covered_landings = old_landings.len(),
        new_landings = new_landings.len(),
        incremental_commits = incremental.as_ref().map(Vec::len),
        full_commits = full.as_ref().map(Vec::len),
        upstream_tip = %upstream,
        "comparing fork landing patches"
    );

    // Covered subjects stay covered: the tip is unchanged or they are compared
    // incrementally. New subjects are covered once they have a full range.
    let mut covered: Vec<String> = old_landings
        .iter()
        .map(|landing| (*landing).clone())
        .chain(old_ranged.iter().map(|r| r.key.clone()))
        .collect();
    if full.is_some() {
        covered.extend(new_landings.iter().map(|landing| (*landing).clone()));
        covered.extend(new_ranged.iter().map(|r| r.key.clone()));
    }

    let groups = [
        Group {
            landings: old_landings,
            ranged: old_ranged,
            upstream: incremental,
        },
        Group {
            landings: new_landings,
            ranged: new_ranged,
            upstream: full,
        },
    ];
    let mut compared = Vec::new();
    for group in groups {
        let Some(range) = group.upstream.filter(|range| !range.is_empty()) else {
            continue;
        };
        let mut fork_patches = Vec::new();
        for batch in group.landings.chunks(CHUNK_SIZE) {
            let args: Vec<_> = batch.iter().map(|landing| landing.as_str()).collect();
            fork_patches.extend(git.patch_ids(&args)?);
            history.chunk_done();
        }
        let mut combined_patches = Vec::new();
        for r in group.ranged {
            if let Some(patch) = git.combined_patch_id(&r.base, &r.head)? {
                combined_patches.push((patch, r.candidate));
            }
        }
        compared.push((fork_patches, combined_patches, range));
    }

    // Keep only matches for patches of interest, rather than the entire upstream
    // patch history, and read each upstream commit's patch ID once.
    let wanted: HashSet<_> = compared
        .iter()
        .flat_map(|(fork, combined, _)| {
            fork.iter()
                .map(|(patch, _)| patch.clone())
                .chain(combined.iter().map(|(patch, _)| patch.clone()))
        })
        .collect();
    let mut upstream_patches = HashMap::new();
    if !wanted.is_empty() {
        let mut seen = HashSet::new();
        let commits: Vec<_> = compared
            .iter()
            .flat_map(|(_, _, range)| range.iter().map(String::as_str))
            .filter(|sha| seen.insert(*sha))
            .collect();
        for batch in commits.chunks(CHUNK_SIZE) {
            for (patch, sha) in git.patch_ids(batch)? {
                if wanted.contains(&patch) {
                    upstream_patches.insert(sha, patch);
                }
            }
            history.chunk_done();
        }
    }

    let mut matches = Matches {
        individual: Vec::new(),
        combined: Vec::new(),
    };
    for (fork_patches, combined_patches, range) in compared {
        // Newest upstream commit first, as rev-list lists them.
        let mut found = HashMap::new();
        for sha in &range {
            if let Some(patch) = upstream_patches.get(sha) {
                found.entry(patch.as_str()).or_insert(sha.as_str());
            }
        }
        let matched = |patch: &str| found.get(patch).map(|sha| (*sha).to_owned());
        matches.individual.extend(
            fork_patches
                .into_iter()
                .filter_map(|(patch, landing)| Some((landing, matched(&patch)?))),
        );
        matches.combined.extend(
            combined_patches
                .into_iter()
                .filter_map(|(patch, candidate)| Some((candidate, matched(&patch)?))),
        );
    }
    Ok(Some(Comparison { matches, covered }))
}

#[cfg(test)]
mod tests;
