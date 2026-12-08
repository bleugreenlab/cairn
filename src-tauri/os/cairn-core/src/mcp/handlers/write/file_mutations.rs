use super::logical_snapshot::LogicalSnapshot;
use super::types::{
    build_failure, mode_name, AppliedChange, ChangeFailure, CommitReport, IndexedChange,
    IndexedFailure, IndexedResult, TargetHash,
};
use crate::config::agents as config_agents;
use crate::mcp::diff::PatchEnvelopeFileChange;
use crate::mcp::file_targets::{
    did_you_mean_block, normalize_change_target, resolve_change_target, resolve_logical_file_target,
};
use crate::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use crate::orchestrator::Orchestrator;
use crate::storage::RowExt;
use cairn_config::library::LibraryRoots;
use cairn_db::turso::params;
use cairn_vcs::PublicationIdentity;
use serde::Deserialize;
use sha2::{Digest, Sha256};

/// File-target keys parsed from a change item's `payload`. Mirrors how resource
/// handlers read structured keys from `item.payload`, so every change item is
/// uniformly `{target, mode, payload}` regardless of target family.
#[derive(Debug, Clone, Default, Deserialize)]
pub(super) struct FileChangePayload {
    #[serde(default)]
    pub content: Option<String>,
    #[serde(default)]
    pub diff: Option<String>,
    #[serde(default)]
    pub patch: Option<String>,
    #[serde(default)]
    pub old_string: Option<String>,
    #[serde(default)]
    pub new_string: Option<String>,
    #[serde(default)]
    pub replace_all: Option<bool>,
}

/// One agent write the `file_changes` ledger just recorded.
pub(crate) struct RecordedFileChange {
    pub(crate) id: String,
    pub(crate) job_id: String,
    pub(crate) path: String,
    pub(crate) previous_path: Option<String>,
    pub(crate) status: String,
    pub(crate) additions: i32,
    pub(crate) deletions: i32,
}

/// Mint the `file_changed` fact for a recorded agent write. The job's project
/// and node are read inside the spawned task, so the write handler waits on
/// nothing. The writing job is the fact's actor, so its own standing triggers
/// never wake it.
pub(crate) fn spawn_file_changed_mint(
    orch: &Orchestrator,
    db: std::sync::Arc<crate::storage::LocalDb>,
    change: RecordedFileChange,
) {
    let task_orch = orch.clone();
    crate::routes::spawn_mint_deferred(orch, async move {
        let job_id = change.job_id.clone();
        let (project_id, project_key) = db
            .query_opt(
                "SELECT p.id, p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
                (job_id.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("file change {} names no job with a project", change.id))?;
        let node = crate::jobs::queries::home_uri_for_job(&db, &job_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("job {job_id} has no home URI"))?;
        let summary = format!(
            "{} {} (+{} −{})",
            change.path, change.status, change.additions, change.deletions
        );
        let mut fields = std::collections::BTreeMap::from([
            ("project".to_string(), serde_json::json!(project_key)),
            ("path".to_string(), serde_json::json!(change.path)),
            ("status".to_string(), serde_json::json!(change.status)),
            ("node".to_string(), serde_json::json!(node)),
            ("additions".to_string(), serde_json::json!(change.additions)),
            ("deletions".to_string(), serde_json::json!(change.deletions)),
        ]);
        if let Some(previous) = &change.previous_path {
            fields.insert("previousPath".to_string(), serde_json::json!(previous));
        }
        Ok(crate::routes::MintOwned {
            fact: crate::routes::RouteFact {
                source: "file_changed".into(),
                identity: format!("file-change:{}", change.id),
                fields,
                origin: Some(crate::routes::installation_machine_origin(&task_orch)?),
                summary: Some(summary),
                route_provenance: None,
            },
            record_ref: format!("{node}/changed?glob={}", change.path),
            record_id: Some(change.id),
            project_id: Some(project_id),
            presence: None,
            actor_job_id: Some(job_id),
        })
    });
}

pub(super) fn logical_paths_for_changes(
    _worktree: &std::path::Path,
    changes: &[IndexedChange<'_>],
    _allow_escape: bool,
) -> Result<Vec<String>, String> {
    let mut paths = std::collections::BTreeSet::new();
    for change in changes {
        let item = change.item;
        if item.mode == ChangeMode::UnifiedPatch {
            let payload: FileChangePayload = item
                .payload
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| error.to_string())?
                .unwrap_or_default();
            let patch = payload
                .patch
                .as_deref()
                .ok_or_else(|| "mode=unified_patch requires payload.patch".to_string())?;
            for section in crate::mcp::diff::parse_patch_envelope(patch)? {
                let path = match section {
                    PatchEnvelopeFileChange::Add { path, .. }
                    | PatchEnvelopeFileChange::Update { path, .. }
                    | PatchEnvelopeFileChange::Delete { path } => path,
                };
                let target = envelope_path_to_target(&path);
                paths.insert(resolve_logical_file_target(&target)?.relative_path);
            }
            continue;
        }
        if let Ok(target) = resolve_logical_file_target(&item.target) {
            paths.insert(target.relative_path);
        }
    }
    Ok(paths.into_iter().collect())
}

const ABANDONED_BEFORE_DISK_WRITE: &str =
    "not applied: the call was abandoned before this file was written";

pub(super) fn apply_logical_file_batch(
    request: &McpCallbackRequest,
    changes: &[IndexedChange<'_>],
    allow_escape: bool,
    snapshot: &LogicalSnapshot,
    effects: &ItemFileEffects,
) -> IndexedResult<FileBatchSuccess> {
    let worktree = std::path::Path::new(&request.cwd);
    let (prepared, summaries) = prepare_file_changes_with_snapshot(
        worktree,
        changes,
        allow_escape,
        snapshot.clone(),
        effects,
    )?;
    apply_prepared_logical(changes, &prepared, &summaries, snapshot)
}

pub(super) fn apply_prepared_logical(
    changes: &[IndexedChange<'_>],
    prepared: &[PreparedChange],
    summaries: &[String],
    snapshot: &LogicalSnapshot,
) -> IndexedResult<FileBatchSuccess> {
    let mut affected_paths = Vec::new();
    let mut recorded_changes = Vec::new();
    let mut logical_mutations = Vec::new();
    for prepared_change in prepared {
        match prepared_change {
            PreparedChange::Write {
                change_pos,
                target_uri,
                repo_path,
                full_path,
                content,
                is_new,
                outside_worktree,
            } => {
                let indexed = &changes[*change_pos];
                if *outside_worktree {
                    // Written to disk now, and never rolled back: the write's
                    // first effect, which a dropped callback must not cut off.
                    if !crate::dispatch::begin_delivery_effect() {
                        return Err(build_failure(
                            indexed.index,
                            indexed.item,
                            ABANDONED_BEFORE_DISK_WRITE,
                        ));
                    }
                    if let Some(parent) = full_path.parent() {
                        std::fs::create_dir_all(parent).map_err(|error| build_failure(indexed.index, indexed.item, format!("Failed to create parent directories for '{target_uri}': {error}")))?;
                    }
                    std::fs::write(full_path, content).map_err(|error| {
                        build_failure(
                            indexed.index,
                            indexed.item,
                            format!("Failed to write '{target_uri}': {error}"),
                        )
                    })?;
                } else {
                    let (additions, deletions) = changed_line_counts(
                        snapshot_text(snapshot, target_uri),
                        std::str::from_utf8(content).ok(),
                    );
                    affected_paths.push(repo_path.clone());
                    recorded_changes.push(RecordFileChange {
                        path: repo_path.clone(),
                        status: if *is_new { "added" } else { "modified" },
                        additions,
                        deletions,
                    });
                    logical_mutations.push(cairn_vcs::LogicalTreeMutation {
                        path: repo_path.clone(),
                        content: Some(content.clone()),
                    });
                }
            }
            PreparedChange::Delete {
                change_pos,
                target_uri,
                repo_path,
                full_path,
                outside_worktree,
            } => {
                let indexed = &changes[*change_pos];
                if *outside_worktree {
                    if !crate::dispatch::begin_delivery_effect() {
                        return Err(build_failure(
                            indexed.index,
                            indexed.item,
                            ABANDONED_BEFORE_DISK_WRITE,
                        ));
                    }
                    if full_path.exists() {
                        std::fs::remove_file(full_path).map_err(|error| {
                            build_failure(
                                indexed.index,
                                indexed.item,
                                format!("Failed to delete '{target_uri}': {error}"),
                            )
                        })?;
                    }
                } else {
                    let (additions, deletions) =
                        changed_line_counts(snapshot_text(snapshot, target_uri), None);
                    affected_paths.push(repo_path.clone());
                    recorded_changes.push(RecordFileChange {
                        path: repo_path.clone(),
                        status: "deleted",
                        additions,
                        deletions,
                    });
                    logical_mutations.push(cairn_vcs::LogicalTreeMutation {
                        path: repo_path.clone(),
                        content: None,
                    });
                }
            }
        }
    }
    let applied = summarize_prepared_changes(changes, prepared, summaries, false);
    Ok(FileBatchSuccess {
        applied,
        affected_paths,
        recorded_changes,
        logical_mutations,
    })
}

/// Line statistics are display-only: a binary side counts as no lines, as in
/// [`reverted_file_changes`].
fn snapshot_text<'a>(snapshot: &'a LogicalSnapshot, target: &str) -> Option<&'a str> {
    snapshot
        .get(target)
        .and_then(Option::as_deref)
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
}

/// Keep a lowered resource's multi-file effects under its original receipt.
/// Ordinary file envelopes continue to report each affected file independently.
pub(super) fn summarize_prepared_changes(
    changes: &[IndexedChange<'_>],
    prepared: &[PreparedChange],
    summaries: &[String],
    preview: bool,
) -> Vec<AppliedChange> {
    let mut applied: Vec<AppliedChange> = Vec::new();
    let mut grouped = std::collections::BTreeMap::<usize, usize>::new();
    for (prepared_change, summary) in prepared.iter().zip(summaries) {
        let change = &changes[prepared_change.change_pos()];
        let payload = change.item.payload.as_ref();
        let marked = payload.is_some_and(|payload| payload.get(RESOURCE_EFFECTS_MARKER).is_some());
        let summary = if preview {
            format!("Would apply {summary}")
        } else {
            summary.clone()
        };
        if marked {
            if let Some(position) = grouped.get(&change.index) {
                applied[*position].summary.push_str("; ");
                applied[*position].summary.push_str(&summary);
                continue;
            }
            grouped.insert(change.index, applied.len());
        }
        let origin = super::types::resource_origin(change.item);
        let mode = origin.map(|origin| origin.1);
        let origin = origin.map(|origin| origin.0);
        applied.push(AppliedChange {
            index: change.index,
            target: origin
                .unwrap_or_else(|| prepared_change.target_uri())
                .to_string(),
            mode: mode
                .unwrap_or_else(|| mode_name(change.item.mode))
                .to_string(),
            kind: if origin.is_some() { "resource" } else { "file" }.to_string(),
            summary,
            data: None,
        });
    }
    applied
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

async fn resolve_git_author_for_run(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<PublicationIdentity> {
    let (context, _) = crate::mcp::handlers::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    orch.resolve_git_identity_for_project(Some(&context.project_id))
        .map(|(name, email)| PublicationIdentity::new(name, email))
}

async fn get_agent_commit_prefix_async(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<String, String> {
    let (context, db) =
        crate::mcp::handlers::run_context::lookup_run_routed(&orch.db, request).await?;
    let job_id = context.job_id;
    let job_data = db
        .read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "
                        SELECT j.agent_config_id, j.project_id, p.repo_path
                        FROM jobs j
                        JOIN projects p ON j.project_id = p.id
                        WHERE j.id = ?1
                        LIMIT 1
                        ",
                        (job_id.as_str(),),
                    )
                    .await?;

                rows.next()
                    .await?
                    .map(|row| Ok((row.opt_text(0)?, row.text(1)?, row.text(2)?)))
                    .transpose()
            })
        })
        .await
        .map_err(|e| e.to_string())?;

    let Some((Some(agent_id), _project_id, repo_path)) = job_data else {
        return Ok(String::new());
    };

    match config_agents::get_agent(
        &LibraryRoots::at(&orch.config_dir, Some(std::path::Path::new(&repo_path))),
        &agent_id,
    ) {
        Ok(Some(agent)) => Ok(format!("[{}] ", agent.name)),
        _ => Ok(String::new()),
    }
}

async fn record_file_change_for_job(
    db: std::sync::Arc<crate::storage::LocalDb>,
    job_id: &str,
    file_path: &str,
    status: &str,
    additions: i32,
    deletions: i32,
    previous_path: Option<&str>,
) -> Result<String, String> {
    let job_id = job_id.to_string();
    let file_path = file_path.to_string();
    let status = status.to_string();
    let previous_path = previous_path.map(str::to_string);
    let id = uuid::Uuid::new_v4().to_string();
    db.write(|conn| {
        let id = id.clone();
        let job_id = job_id.clone();
        let file_path = file_path.clone();
        let status = status.clone();
        let previous_path = previous_path.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp() as i32;
            conn.execute(
                "
                INSERT INTO file_changes (
                    id, job_id, file_path, status, additions, deletions, previous_path, created_at
                )
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                ",
                params![
                    id.as_str(),
                    job_id.as_str(),
                    file_path.as_str(),
                    status.as_str(),
                    additions,
                    deletions,
                    previous_path.as_deref(),
                    now
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(id)
}

pub(super) fn reverted_file_changes(
    resolution: &super::super::branch::BranchResolution,
    landed_head: &str,
    paths: &[String],
) -> Result<Vec<RecordFileChange>, String> {
    paths
        .iter()
        .map(|path| {
            let before = super::super::read::file_at_commit(
                resolution.object_repository_path.clone(),
                resolution.commit_id.clone(),
                path,
            )?;
            let after = super::super::read::file_at_commit(
                resolution.object_repository_path.clone(),
                landed_head.to_string(),
                path,
            )?;
            let status = match (&before, &after) {
                (None, Some(_)) => "added",
                (Some(_), None) => "deleted",
                _ => "modified",
            };
            let before_text = before
                .as_deref()
                .and_then(|bytes| std::str::from_utf8(bytes).ok());
            let after_text = after
                .as_deref()
                .and_then(|bytes| std::str::from_utf8(bytes).ok());
            let (additions, deletions) = changed_line_counts(before_text, after_text);
            Ok(RecordFileChange {
                path: path.clone(),
                status,
                additions,
                deletions,
            })
        })
        .collect()
}

pub(crate) async fn record_agent_file_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    file_path: &str,
    status: &str,
    additions: i32,
    deletions: i32,
    previous_path: Option<&str>,
) -> Result<(), String> {
    let (context, db) =
        crate::mcp::handlers::run_context::lookup_run_routed(&orch.db, request).await?;
    let id = record_file_change_for_job(
        db.clone(),
        &context.job_id,
        file_path,
        status,
        additions,
        deletions,
        previous_path,
    )
    .await?;
    spawn_file_changed_mint(
        orch,
        db,
        RecordedFileChange {
            id,
            job_id: context.job_id,
            path: file_path.to_string(),
            previous_path: previous_path.map(str::to_owned),
            status: status.to_string(),
            additions,
            deletions,
        },
    );
    Ok(())
}

/// Upper bound on the Myers search's work (diagonals visited plus snake steps)
/// in [`changed_line_counts`]. Myers is O((n+m)·D), so a mostly rewritten large
/// file (a regenerated lockfile, a reformatted JSON blob) would still pin the
/// runtime worker for seconds; past this budget the counts fall back to the
/// trimmed middle's line counts. A few million interned-id comparisons is tens
/// of milliseconds.
const LINE_DIFF_WORK_BUDGET: usize = 8_000_000;

/// Lines added and deleted between two versions of a file, as
/// `(additions, deletions)`. These are display statistics on the recorded file
/// change, so they are minimal (`m - LCS`, `n - LCS`) whenever that is cheap to
/// compute, and an over-count bounded by the changed region when it is not.
pub(crate) fn changed_line_counts(before: Option<&str>, after: Option<&str>) -> (i32, i32) {
    let span = tracing::info_span!(
        target: "profiler",
        "changed_line_counts",
        before_lines = tracing::field::Empty,
        after_lines = tracing::field::Empty,
        bounded = tracing::field::Empty,
    );
    let _entered = span.enter();

    let before_lines = before
        .map(|content| content.lines().collect::<Vec<_>>())
        .unwrap_or_default();
    let after_lines = after
        .map(|content| content.lines().collect::<Vec<_>>())
        .unwrap_or_default();
    span.record("before_lines", before_lines.len());
    span.record("after_lines", after_lines.len());

    let prefix = before_lines
        .iter()
        .zip(&after_lines)
        .take_while(|(b, a)| b == a)
        .count();
    let before_rest = &before_lines[prefix..];
    let after_rest = &after_lines[prefix..];
    let suffix = before_rest
        .iter()
        .rev()
        .zip(after_rest.iter().rev())
        .take_while(|(b, a)| b == a)
        .count();
    let before_mid = &before_rest[..before_rest.len() - suffix];
    let after_mid = &after_rest[..after_rest.len() - suffix];

    let (additions, deletions) = if before_mid.is_empty() || after_mid.is_empty() {
        (after_mid.len(), before_mid.len())
    } else {
        match myers_edit_distance(before_mid, after_mid, LINE_DIFF_WORK_BUDGET) {
            Some(distance) => {
                // D = n + m - 2·LCS for an insert/delete-only edit script.
                let unchanged = (before_mid.len() + after_mid.len() - distance) / 2;
                (after_mid.len() - unchanged, before_mid.len() - unchanged)
            }
            None => {
                span.record("bounded", true);
                (after_mid.len(), before_mid.len())
            }
        }
    };
    (additions as i32, deletions as i32)
}

/// Length of the shortest insert/delete edit script between `before` and
/// `after` (Myers' greedy forward pass, keeping only the furthest-reaching
/// frontier, so O(n+m) space), or `None` once the search has done `budget`
/// units of work. Lines are interned to integer ids first so each snake step is
/// one integer compare rather than a string compare.
fn myers_edit_distance<'a>(before: &[&'a str], after: &[&'a str], budget: usize) -> Option<usize> {
    let mut ids = std::collections::HashMap::<&'a str, u32>::new();
    let mut intern = |lines: &[&'a str]| -> Vec<u32> {
        lines
            .iter()
            .map(|&line| {
                let next = ids.len() as u32;
                *ids.entry(line).or_insert(next)
            })
            .collect()
    };
    let a = intern(before);
    let b = intern(after);
    let (n, m) = (a.len(), b.len());
    let max = n + m;
    // frontier[k + max] is the furthest x reached on diagonal k = x - y.
    let mut frontier = vec![0usize; 2 * max + 2];
    let mut work = 0usize;
    for d in 0..=max {
        let d = d as isize;
        for k in (-d..=d).step_by(2) {
            let idx = (k + max as isize) as usize;
            let mut x = if k == -d || (k != d && frontier[idx - 1] < frontier[idx + 1]) {
                frontier[idx + 1]
            } else {
                frontier[idx - 1] + 1
            };
            let mut y = (x as isize - k) as usize;
            while x < n && y < m && a[x] == b[y] {
                x += 1;
                y += 1;
                work += 1;
            }
            frontier[idx] = x;
            if x >= n && y >= m {
                return Some(d as usize);
            }
            work += 1;
            if work > budget {
                return None;
            }
        }
    }
    Some(max)
}

/// A validated, ready-to-apply file change.
pub(super) enum PreparedChange {
    /// Write new content to this path (create or patch).
    Write {
        change_pos: usize,
        target_uri: String,
        repo_path: String,
        full_path: std::path::PathBuf,
        content: Vec<u8>,
        /// Whether this is a new file (didn't exist before this batch).
        is_new: bool,
        /// Whether the resolved path is outside the worktree (a fence-approved
        /// or `Fence::Allow` escaping write). Outside writes are applied to
        /// disk but excluded from git staging / `file_changes` recording, since
        /// they are not part of the worktree's branch.
        outside_worktree: bool,
    },
    /// Delete this file.
    Delete {
        change_pos: usize,
        target_uri: String,
        repo_path: String,
        full_path: std::path::PathBuf,
        outside_worktree: bool,
    },
}

impl PreparedChange {
    pub(super) fn change_pos(&self) -> usize {
        match self {
            PreparedChange::Write { change_pos, .. }
            | PreparedChange::Delete { change_pos, .. } => *change_pos,
        }
    }

    pub(super) fn target_uri(&self) -> &str {
        match self {
            PreparedChange::Write { target_uri, .. }
            | PreparedChange::Delete { target_uri, .. } => target_uri,
        }
    }
}

pub(super) type PreparedFileChanges = (Vec<PreparedChange>, Vec<String>);

/// File effects a resource planner already prepared, keyed by the original
/// caller item index. An item with effects is never reinterpreted from its
/// carrier's payload; the carrier only names its paths for authorization,
/// hashing and snapshot loading.
pub(super) type ItemFileEffects =
    std::collections::BTreeMap<usize, Vec<crate::resource_support::values::ResourceFileMutation>>;

/// Payload key a resource planner sets on each carrier it lowers. Its carrier
/// envelope holds placeholder bytes, so a marked item is only ever published
/// through its prepared effects; any presence of the key counts.
const RESOURCE_EFFECTS_MARKER: &str = "_resource_effects";

pub(super) struct FileBatchSuccess {
    pub(super) applied: Vec<AppliedChange>,
    pub(super) affected_paths: Vec<String>,
    pub(super) recorded_changes: Vec<RecordFileChange>,
    pub(super) logical_mutations: Vec<cairn_vcs::LogicalTreeMutation>,
}

pub(super) struct CompletedCommit {
    pub(super) report: Option<CommitReport>,
    /// The jj→git export leg of this commit's publication. `Err` means the
    /// bookmark advanced but `refs/heads/<branch>` did not, so the commit is
    /// sealed locally and unpublished.
    pub(super) export: Result<(), String>,
    pub(super) publication_requirement: crate::merge_requests::queries::PublicationRequirement,
    pub(super) affected_paths: Vec<String>,
}

pub(super) enum CommitOutcome {
    Done(CompletedCommit),
}

pub(super) struct RecordFileChange {
    pub(super) path: String,
    pub(super) status: &'static str,
    pub(super) additions: i32,
    pub(super) deletions: i32,
}

/// Build a helpful message when a literal (non-wildcard) `old_string` is not
/// found. Detects a malformed/unescaped wildcard marker and suggests collapsing
/// a shared-prefix/suffix edit with `~~*~~`.
pub(crate) fn literal_not_found_diagnostic(old: &str, new: &str) -> String {
    let mut msg = String::from("old_string not found; make sure the text matches exactly.");

    // A tilde run that isn't a valid `~~*~~` marker is almost always a typo.
    if old.contains("~~") && !old.contains(crate::mcp::wildcard::WILDCARD_TOKEN) {
        msg.push_str(
            "\nThat `~~` looks like a wildcard marker — use `~~*~~` to punch a hole between two anchors, or escape a literal with `\\~~*~~`.",
        );
    } else if let Some((prefix, suffix)) = shared_affixes(old, new) {
        msg.push_str(&format!(
            "\nold_string and new_string share a head (`{}`) and tail (`{}`) — you can collapse the differing middle with `~~*~~`, keeping just the shared head and tail as anchors.",
            truncate_for_hint(prefix),
            truncate_for_hint(suffix),
        ));
    }

    msg
}

const MAX_AMBIGUOUS_MATCH_EXCERPTS: usize = 10;
const AMBIGUOUS_MATCH_CONTEXT_LINES: usize = 2;
const AMBIGUOUS_MATCH_CONTINUATION_LINES: usize = 40;
const MAX_AMBIGUOUS_EXCERPT_LINES: usize = 8;
const MAX_DIAGNOSTIC_LINE_CHARS: usize = 180;

/// Build a message when a literal (non-wildcard) `old_string` matches more than
/// one site and `replace_all` was not set. Editing the first match silently
/// would let the caller believe they edited the unique site they meant, so this
/// remains an explicit refusal. The matching excerpts make the safe follow-up
/// edit possible without a separate discovery read.
fn non_unique_match_diagnostic(
    target: &str,
    content: &str,
    old_string: &str,
    count: usize,
    readable_source_matches_snapshot: bool,
) -> String {
    let path = target.strip_prefix("file:").unwrap_or(target);
    let line_starts = line_starts(content);
    let lines: Vec<&str> = content.split('\n').collect();
    let locations: Vec<usize> = content
        .match_indices(old_string)
        .take(MAX_AMBIGUOUS_MATCH_EXCERPTS + 1)
        .map(|(offset, _)| offset)
        .collect();
    let shown = locations.len().min(MAX_AMBIGUOUS_MATCH_EXCERPTS);

    let mut message = format!(
        "old_string matched {count} sites in {path}; refusing to edit just the first one. \
         Add surrounding context so old_string uniquely identifies the one site you mean, \
         or pass replace_all:true to rewrite all {count} matches.\n\nMatching locations \
         (showing {shown} of {count}):"
    );

    for (index, &match_start) in locations.iter().take(shown).enumerate() {
        let start_line = line_index_for_byte(&line_starts, match_start, content.len());
        let end_probe = old_string
            .char_indices()
            .last()
            .map(|(offset, _)| match_start + offset)
            .unwrap_or(match_start);
        let end_line = line_index_for_byte(&line_starts, end_probe, content.len());
        let start_column = char_column(&line_starts, content, start_line, match_start);
        let end_column = char_column(&line_starts, content, end_line, end_probe);
        let excerpt_start = start_line.saturating_sub(AMBIGUOUS_MATCH_CONTEXT_LINES);
        let excerpt_end = (end_line + AMBIGUOUS_MATCH_CONTEXT_LINES + 1).min(lines.len());
        let location = if start_line == end_line {
            format!("{}:{start_column}-{end_column}", start_line + 1)
        } else {
            format!(
                "{}:{start_column}-{}:{end_column}",
                start_line + 1,
                end_line + 1
            )
        };

        message.push_str(&format!("\n\nMatch {} — {path}:{location}\n", index + 1));
        let excerpt_lines = bounded_excerpt_lines(excerpt_start, excerpt_end);
        let mut previous_line = None;
        for line_index in excerpt_lines {
            if let Some(previous) = previous_line {
                if line_index > previous + 1 {
                    message.push_str(&format!(
                        "  ..... | … {} lines omitted …\n",
                        line_index - previous - 1
                    ));
                }
            }
            let marker = if (start_line..=end_line).contains(&line_index) {
                '>'
            } else {
                ' '
            };
            let focus = match line_index {
                line if line == start_line && line == end_line => {
                    Some((start_column - 1, end_column))
                }
                line if line == start_line => Some((start_column - 1, lines[line].chars().count())),
                line if line == end_line => Some((0, end_column)),
                line if (start_line..=end_line).contains(&line) => {
                    Some((0, lines[line].chars().count()))
                }
                _ => None,
            };
            let rendered = diagnostic_line_excerpt(
                lines[line_index],
                focus,
                start_line == end_line && line_index == start_line,
            );
            message.push_str(&format!(
                "{marker} {:>5} | {}\n",
                line_index + 1,
                rendered.text
            ));
            if let Some(focus_marker) = rendered.focus_marker {
                message.push_str(&format!("        | {focus_marker}\n"));
            }
            previous_line = Some(line_index);
        }
        message.pop();
    }

    if count > shown {
        if readable_source_matches_snapshot {
            let next_match_start = locations[shown];
            let next_line = line_index_for_byte(&line_starts, next_match_start, content.len());
            let offset = next_line.saturating_sub(AMBIGUOUS_MATCH_CONTEXT_LINES);
            message.push_str(&format!(
                "\n\n{} more matches omitted. Continue at the next omitted match with:\n\
                 `{target}?offset={offset}&limit={AMBIGUOUS_MATCH_CONTINUATION_LINES}`",
                count - shown
            ));
        } else {
            message.push_str(&format!(
                "\n\n{} more matches omitted. These locations exist only in the rejected batch's \
                 in-flight snapshot, so a file read URI would be stale. Apply the preceding changes \
                 in a separate write, then retry this patch to receive a continuation URI for the \
                 committed file.",
                count - shown
            ));
        }
    }

    message
}

fn line_starts(content: &str) -> Vec<usize> {
    std::iter::once(0)
        .chain(content.match_indices('\n').map(|(index, _)| index + 1))
        .collect()
}

fn line_index_for_byte(line_starts: &[usize], byte_offset: usize, content_len: usize) -> usize {
    let offset = byte_offset.min(content_len);
    line_starts
        .partition_point(|&line_start| line_start <= offset)
        .saturating_sub(1)
}

fn char_column(
    line_starts: &[usize],
    content: &str,
    line_index: usize,
    byte_offset: usize,
) -> usize {
    content[line_starts[line_index]..byte_offset]
        .chars()
        .count()
        + 1
}

fn bounded_excerpt_lines(start: usize, end: usize) -> Vec<usize> {
    let count = end.saturating_sub(start);
    if count <= MAX_AMBIGUOUS_EXCERPT_LINES {
        return (start..end).collect();
    }

    let head = MAX_AMBIGUOUS_EXCERPT_LINES / 2;
    let tail = MAX_AMBIGUOUS_EXCERPT_LINES - head;
    (start..start + head).chain(end - tail..end).collect()
}

struct DiagnosticLineExcerpt {
    text: String,
    focus_marker: Option<String>,
}

fn diagnostic_line_excerpt(
    line: &str,
    focus: Option<(usize, usize)>,
    show_focus_marker: bool,
) -> DiagnosticLineExcerpt {
    let chars: Vec<char> = line.chars().collect();
    let mut start = 0;
    let mut end = chars.len();
    if chars.len() > MAX_DIAGNOSTIC_LINE_CHARS {
        start = focus
            .map(|(focus_start, focus_end)| {
                let midpoint = focus_start.saturating_add(focus_end).saturating_div(2);
                midpoint.saturating_sub(MAX_DIAGNOSTIC_LINE_CHARS / 2)
            })
            .unwrap_or(0);
        start = start.min(chars.len() - MAX_DIAGNOSTIC_LINE_CHARS);
        if let Some((_, focus_end)) = focus {
            start = start.max(focus_end.saturating_sub(MAX_DIAGNOSTIC_LINE_CHARS));
        }
        end = (start + MAX_DIAGNOSTIC_LINE_CHARS).min(chars.len());
    }

    let has_prefix_ellipsis = start > 0;
    let mut text = chars[start..end].iter().collect::<String>();
    if has_prefix_ellipsis {
        text.insert(0, '…');
    }
    if end < chars.len() {
        text.push('…');
    }

    let focus_marker = if show_focus_marker {
        focus.and_then(|(focus_start, focus_end)| {
            let visible_start = focus_start.clamp(start, end);
            let visible_end = focus_end.clamp(start, end);
            (visible_end > visible_start).then(|| {
                let marker_start = visible_start - start + usize::from(has_prefix_ellipsis);
                let visible_len = visible_end - visible_start;
                let marker_len = visible_len.min(20);
                let mut marker = format!("{}{}", " ".repeat(marker_start), "^".repeat(marker_len));
                if visible_len > marker_len {
                    marker.push('…');
                }
                marker
            })
        })
    } else {
        None
    };

    DiagnosticLineExcerpt { text, focus_marker }
}

/// Shorten a hint fragment so diagnostics stay readable.
fn truncate_for_hint(s: &str) -> String {
    const MAX: usize = 40;
    let first_line = s.lines().next().unwrap_or("");
    if first_line.chars().count() > MAX {
        let truncated: String = first_line.chars().take(MAX).collect();
        format!("{truncated}…")
    } else if first_line.len() < s.len() {
        format!("{first_line}…")
    } else {
        first_line.to_string()
    }
}

/// If `old` and `new` share a nontrivial common prefix and suffix with a
/// differing middle, return the shared prefix and suffix (a replace-the-middle
/// edit that a wildcard could express more robustly).
fn shared_affixes<'a>(old: &'a str, new: &'a str) -> Option<(&'a str, &'a str)> {
    if old == new {
        return None;
    }

    // Common prefix (char-aligned).
    let mut prefix_end = 0;
    for (a, b) in old.char_indices().zip(new.char_indices()) {
        let ((oi, oc), (_, nc)) = (a, b);
        if oc != nc {
            break;
        }
        prefix_end = oi + oc.len_utf8();
    }

    // Common suffix (char-aligned), not overlapping the prefix on either side.
    let mut suffix_len = 0;
    let old_rest = &old[prefix_end..];
    let new_rest = &new[prefix_end..];
    for (oc, nc) in old_rest.chars().rev().zip(new_rest.chars().rev()) {
        if oc != nc {
            break;
        }
        suffix_len += oc.len_utf8();
    }

    let prefix = &old[..prefix_end];
    let suffix = &old[old.len() - suffix_len..];

    // Require a meaningful shared head and tail, and an actually-differing middle.
    let nontrivial = prefix.trim().len() >= 4 && suffix.trim().len() >= 4;
    let differing_middle =
        prefix_end < old.len() - suffix_len || prefix_end < new.len() - suffix_len;
    if nontrivial && differing_middle {
        Some((prefix, suffix))
    } else {
        None
    }
}

#[cfg(test)]
pub(super) fn hash_file_target(
    worktree: &std::path::Path,
    item: &ChangeItem,
) -> Result<TargetHash, String> {
    hash_file_target_uri(worktree, &item.target)
}

pub(super) fn hash_file_target_uri(
    worktree: &std::path::Path,
    target: &str,
) -> Result<TargetHash, String> {
    // Preview hashing tolerates escaping targets (allow_escape = true) so a
    // dry-run reports an out-of-worktree crossing instead of rejecting it; the
    // fence is only raised on the real apply path.
    let normalized_target = normalize_change_target(target, true)?;
    let full_path = resolve_change_target(worktree, &normalized_target, true)
        .map_err(|e| format!("Invalid file target: {e}"))?;
    if full_path.exists() {
        let bytes = std::fs::read(&full_path)
            .map_err(|e| format!("Failed to read '{normalized_target}' for preview hash: {e}"))?;
        Ok(TargetHash {
            target: normalized_target,
            kind: "file".to_string(),
            exists: true,
            hash: sha256_hex(&bytes),
        })
    } else {
        Ok(TargetHash {
            target: normalized_target,
            kind: "file".to_string(),
            exists: false,
            hash: "missing".to_string(),
        })
    }
}

fn read_in_flight_or_disk(
    worktree: &std::path::Path,
    normalized_target: &str,
    full_path: &std::path::Path,
    in_flight: &LogicalSnapshot,
    change: &IndexedChange<'_>,
    item: &ChangeItem,
    outside_logical_namespace: bool,
) -> IndexedResult<String> {
    if let Some(content) = in_flight.get(normalized_target) {
        return match content {
            Some(bytes) => super::logical_snapshot::decode_text(normalized_target, bytes)
                .map(str::to_owned)
                .map_err(|error| build_failure(change.index, item, error)),
            None => Err(build_failure(
                change.index,
                item,
                format!(
                    "File does not exist{}",
                    if outside_logical_namespace {
                        did_you_mean_block(worktree, normalized_target)
                    } else {
                        String::new()
                    }
                ),
            )),
        };
    }

    if !outside_logical_namespace || !full_path.exists() {
        return Err(build_failure(
            change.index,
            item,
            format!(
                "File does not exist{}",
                if outside_logical_namespace {
                    did_you_mean_block(worktree, normalized_target)
                } else {
                    String::new()
                }
            ),
        ));
    }

    std::fs::read_to_string(full_path).map_err(|e| {
        build_failure(
            change.index,
            item,
            format!("Failed to read '{normalized_target}': {e}"),
        )
    })
}

fn envelope_path_to_target(path: &str) -> String {
    if path.starts_with("file:") {
        path.to_string()
    } else {
        format!("file:{path}")
    }
}

fn in_flight_is_new(
    full_path: &std::path::Path,
    normalized_target: &str,
    in_flight: &LogicalSnapshot,
    outside_logical_namespace: bool,
) -> bool {
    match in_flight.get(normalized_target) {
        Some(None) => true,
        Some(Some(_)) => false,
        None => !outside_logical_namespace || !full_path.exists(),
    }
}

fn resolve_mutation_target(
    worktree: &std::path::Path,
    normalized_target: &str,
    allow_escape: bool,
) -> Result<(std::path::PathBuf, bool), String> {
    if !normalized_target
        .strip_prefix("file:")
        .is_some_and(|path| std::path::Path::new(path).is_absolute())
    {
        let logical = resolve_logical_file_target(normalized_target)?;
        // Logical names never acquire content or authority from the host.
        return Ok((std::path::PathBuf::from(logical.relative_path), false));
    }

    let full_path = resolve_change_target(worktree, normalized_target, allow_escape)?;
    // Only explicit host paths bypass the logical namespace.
    Ok((full_path, true))
}

struct PreparedSinks<'a> {
    in_flight: &'a mut LogicalSnapshot,
    prepared: &'a mut Vec<PreparedChange>,
    summaries: &'a mut Vec<String>,
}

struct UnifiedPatchContext<'a> {
    worktree: &'a std::path::Path,
    allow_escape: bool,
    change_pos: usize,
    change: &'a IndexedChange<'a>,
    item: &'a ChangeItem,
    carrier_target: &'a str,
    carrier_repo_path: &'a str,
}

fn prepare_unified_patch_change(
    ctx: &UnifiedPatchContext<'_>,
    envelope_change: PatchEnvelopeFileChange,
    sinks: &mut PreparedSinks<'_>,
) -> IndexedResult<()> {
    let envelope_path = match &envelope_change {
        PatchEnvelopeFileChange::Add { path, .. }
        | PatchEnvelopeFileChange::Update { path, .. }
        | PatchEnvelopeFileChange::Delete { path } => path,
    };
    let section_target = envelope_path_to_target(envelope_path);
    let normalized_target = normalize_change_target(&section_target, ctx.allow_escape)
        .map_err(|e| build_failure(ctx.change.index, ctx.item, e))?;

    if !ctx.carrier_repo_path.is_empty() && normalized_target != ctx.carrier_target {
        return Err(build_failure(
            ctx.change.index,
            ctx.item,
            format!(
                "envelope target path does not match change.target ('{}' != '{}')",
                normalized_target, ctx.carrier_target
            ),
        ));
    }

    let repo_path = normalized_target
        .strip_prefix("file:")
        .unwrap_or_default()
        .to_string();
    let (full_path, outside_worktree) =
        resolve_mutation_target(ctx.worktree, &normalized_target, ctx.allow_escape).map_err(
            |e| {
                build_failure(
                    ctx.change.index,
                    ctx.item,
                    format!("Invalid file target: {e}"),
                )
            },
        )?;
    match envelope_change {
        PatchEnvelopeFileChange::Add { content, .. } => {
            let content = content.into_bytes();
            let is_new = in_flight_is_new(
                &full_path,
                &normalized_target,
                sinks.in_flight,
                outside_worktree,
            );
            sinks
                .in_flight
                .insert(normalized_target.clone(), Some(content.clone()));
            sinks.prepared.push(PreparedChange::Write {
                change_pos: ctx.change_pos,
                target_uri: normalized_target.clone(),
                repo_path,
                full_path,
                content,
                is_new,
                outside_worktree,
            });
            sinks.summaries.push(format!("+{normalized_target}"));
        }
        PatchEnvelopeFileChange::Update { diff, .. } => {
            let content = read_in_flight_or_disk(
                ctx.worktree,
                &normalized_target,
                &full_path,
                sinks.in_flight,
                ctx.change,
                ctx.item,
                outside_worktree,
            )?;
            let patched = crate::mcp::diff::apply_unified_diff(&content, &diff)
                .map_err(|e| {
                    build_failure(
                        ctx.change.index,
                        ctx.item,
                        format!("Failed to apply diff: {e}"),
                    )
                })?
                .into_bytes();
            sinks
                .in_flight
                .insert(normalized_target.clone(), Some(patched.clone()));
            sinks.prepared.push(PreparedChange::Write {
                change_pos: ctx.change_pos,
                target_uri: normalized_target.clone(),
                repo_path,
                full_path,
                content: patched,
                is_new: false,
                outside_worktree,
            });
            sinks.summaries.push(format!("~{normalized_target}"));
        }
        PatchEnvelopeFileChange::Delete { .. } => {
            sinks.in_flight.insert(normalized_target.clone(), None);
            sinks.prepared.push(PreparedChange::Delete {
                change_pos: ctx.change_pos,
                target_uri: normalized_target.clone(),
                repo_path,
                full_path,
                outside_worktree,
            });
            sinks.summaries.push(format!("-{normalized_target}"));
        }
    }

    Ok(())
}

/// Lower one item's planner-prepared effects. Each effect's `before` is the
/// in-flight view the planner saw immediately before this item; any drift
/// refuses the item rather than overwriting what changed since.
fn prepare_item_effects(
    change_pos: usize,
    change: &IndexedChange<'_>,
    mutations: &[crate::resource_support::values::ResourceFileMutation],
    sinks: &mut PreparedSinks<'_>,
) -> IndexedResult<()> {
    // Authorization, the fence, snapshot loading and preview hashing all read
    // the carrier's envelope paths; the effects may write exactly those.
    let refuse = |error: String| build_failure(change.index, change.item, error);
    let patch = change
        .item
        .payload
        .as_ref()
        .and_then(|payload| payload.get("patch"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| refuse("resource file carrier has no envelope".to_string()))?;
    let mut authorized = std::collections::BTreeSet::new();
    for section in crate::mcp::diff::parse_patch_envelope(patch).map_err(refuse)? {
        let path = match section {
            PatchEnvelopeFileChange::Add { path, .. }
            | PatchEnvelopeFileChange::Update { path, .. }
            | PatchEnvelopeFileChange::Delete { path } => path,
        };
        authorized.insert(
            resolve_logical_file_target(&envelope_path_to_target(&path))
                .map_err(refuse)?
                .relative_path,
        );
    }
    let mut effected = std::collections::BTreeSet::new();
    for mutation in mutations {
        let path = resolve_logical_file_target(&format!("file:{}", mutation.path))
            .map_err(refuse)?
            .relative_path;
        if !effected.insert(path.clone()) {
            return Err(refuse(format!("resource effects name 'file:{path}' twice")));
        }
    }
    if authorized != effected {
        return Err(refuse(
            "resource effects do not match the paths their carrier authorizes".to_string(),
        ));
    }
    for mutation in mutations {
        let repo_path = resolve_logical_file_target(&format!("file:{}", mutation.path))
            .map_err(|e| {
                build_failure(
                    change.index,
                    change.item,
                    format!("Invalid file target: {e}"),
                )
            })?
            .relative_path;
        let target_uri = format!("file:{repo_path}");
        let current = sinks.in_flight.get(&target_uri).and_then(Option::as_ref);
        if current != mutation.before.as_ref() {
            return Err(build_failure(
                change.index,
                change.item,
                format!("'{target_uri}' changed after this item was planned; plan it again against the current files"),
            ));
        }
        let is_new = current.is_none();
        sinks
            .in_flight
            .insert(target_uri.clone(), mutation.after.clone());
        let full_path = std::path::PathBuf::from(&repo_path);
        match &mutation.after {
            Some(content) => {
                sinks.prepared.push(PreparedChange::Write {
                    change_pos,
                    target_uri: target_uri.clone(),
                    repo_path,
                    full_path,
                    content: content.clone(),
                    is_new,
                    outside_worktree: false,
                });
                let marker = if is_new { "+" } else { "~" };
                sinks.summaries.push(format!("{marker}{target_uri}"));
            }
            None => {
                sinks.prepared.push(PreparedChange::Delete {
                    change_pos,
                    target_uri: target_uri.clone(),
                    repo_path,
                    full_path,
                    outside_worktree: false,
                });
                sinks.summaries.push(format!("-{target_uri}"));
            }
        }
    }
    Ok(())
}

pub(super) fn prepare_file_changes_with_snapshot(
    worktree: &std::path::Path,
    changes: &[IndexedChange<'_>],
    allow_escape: bool,
    snapshot: LogicalSnapshot,
    effects: &ItemFileEffects,
) -> IndexedResult<PreparedFileChanges> {
    let mut in_flight = snapshot.clone();
    let mut prepared: Vec<PreparedChange> = Vec::with_capacity(changes.len());
    let mut summaries: Vec<String> = Vec::with_capacity(changes.len());

    for (change_pos, change) in changes.iter().enumerate() {
        let item = change.item;
        let marked = item
            .payload
            .as_ref()
            .is_some_and(|payload| payload.get(RESOURCE_EFFECTS_MARKER).is_some());
        match (marked, effects.get(&change.index)) {
            (true, Some(mutations)) => {
                let mut sinks = PreparedSinks {
                    in_flight: &mut in_flight,
                    prepared: &mut prepared,
                    summaries: &mut summaries,
                };
                prepare_item_effects(change_pos, change, mutations, &mut sinks)?;
                continue;
            }
            (true, None) => {
                return Err(build_failure(
                    change.index,
                    item,
                    "resource file carrier reached the file interpreter without its prepared effects; nothing was applied",
                ));
            }
            (false, Some(_)) => {
                return Err(build_failure(
                    change.index,
                    item,
                    "prepared resource effects belong to an item that is not their resource carrier; nothing was applied",
                ));
            }
            (false, None) => {}
        }
        let normalized_target = normalize_change_target(&item.target, allow_escape)
            .map_err(|e| build_failure(change.index, item, e))?;
        let repo_path = normalized_target
            .strip_prefix("file:")
            .unwrap_or_default()
            .to_string();

        // Every change item is `{target, mode, payload}`; file-target keys ride
        // under `payload` just like resource-target keys. An empty payload parses
        // to all-None and the per-mode arms below reject what they require.
        let fp: FileChangePayload = match item.payload.as_ref() {
            Some(value) => serde_json::from_value(value.clone()).map_err(|e| {
                build_failure(change.index, item, format!("Invalid file payload: {e}"))
            })?,
            None => FileChangePayload::default(),
        };

        match item.mode {
            ChangeMode::Create | ChangeMode::Replace => {
                let content = fp
                    .content
                    .clone()
                    .ok_or_else(|| {
                        build_failure(
                            change.index,
                            item,
                            format!("mode={} requires content", mode_name(item.mode)),
                        )
                    })?
                    .into_bytes();
                let (full_path, outside_worktree) =
                    resolve_mutation_target(worktree, &normalized_target, allow_escape).map_err(
                        |e| build_failure(change.index, item, format!("Invalid file target: {e}")),
                    )?;
                let is_new =
                    in_flight_is_new(&full_path, &normalized_target, &in_flight, outside_worktree);
                if item.mode == ChangeMode::Create && !is_new {
                    return Err(build_failure(
                        change.index,
                        item,
                        format!(
                            "Cannot create '{normalized_target}': target already exists; use mode=patch or mode=replace"
                        ),
                    ));
                }
                in_flight.insert(normalized_target.clone(), Some(content.clone()));
                prepared.push(PreparedChange::Write {
                    change_pos,
                    target_uri: normalized_target.clone(),
                    repo_path: repo_path.clone(),
                    full_path,
                    content,
                    is_new,
                    outside_worktree,
                });
                let marker = if item.mode == ChangeMode::Create {
                    "+"
                } else {
                    "~"
                };
                summaries.push(format!("{marker}{normalized_target}"));
            }
            ChangeMode::Append => {
                let appended = fp.content.clone().ok_or_else(|| {
                    build_failure(change.index, item, "mode=append requires content")
                })?;
                let (full_path, outside_worktree) =
                    resolve_mutation_target(worktree, &normalized_target, allow_escape).map_err(
                        |e| build_failure(change.index, item, format!("Invalid file target: {e}")),
                    )?;
                let is_new =
                    in_flight_is_new(&full_path, &normalized_target, &in_flight, outside_worktree);
                let content = match read_in_flight_or_disk(
                    worktree,
                    &normalized_target,
                    &full_path,
                    &in_flight,
                    change,
                    item,
                    outside_worktree,
                ) {
                    Ok(existing) => format!("{existing}{appended}"),
                    Err(_) if is_new => appended,
                    Err(failure) => return Err(failure),
                }
                .into_bytes();
                in_flight.insert(normalized_target.clone(), Some(content.clone()));
                prepared.push(PreparedChange::Write {
                    change_pos,
                    target_uri: normalized_target.clone(),
                    repo_path: repo_path.clone(),
                    full_path,
                    content,
                    is_new,
                    outside_worktree,
                });
                summaries.push(format!("~{normalized_target}"));
            }
            ChangeMode::Patch => {
                let (full_path, outside_worktree) =
                    resolve_mutation_target(worktree, &normalized_target, allow_escape).map_err(
                        |e| build_failure(change.index, item, format!("Invalid file target: {e}")),
                    )?;
                let content = read_in_flight_or_disk(
                    worktree,
                    &normalized_target,
                    &full_path,
                    &in_flight,
                    change,
                    item,
                    outside_worktree,
                )?;

                let patched = if let Some(ref diff_text) = fp.diff {
                    let normalized_diff = crate::mcp::diff::normalize_single_file_patch(
                        diff_text,
                        &normalized_target,
                    )
                    .map_err(|e| build_failure(change.index, item, format!("Invalid diff: {e}")))?;
                    crate::mcp::diff::apply_unified_diff(&content, &normalized_diff).map_err(
                        |e| build_failure(change.index, item, format!("Failed to apply diff: {e}")),
                    )?
                } else if let (Some(ref old), Some(ref new)) = (&fp.old_string, &fp.new_string) {
                    if let Some(anchors) = crate::mcp::wildcard::parse_wildcard(old) {
                        crate::mcp::wildcard::apply_wildcard_edit(&content, &anchors, new)
                            .map(|(result, _)| result)
                            .map_err(|e| {
                                build_failure(
                                    change.index,
                                    item,
                                    format!("Wildcard edit failed: {e}"),
                                )
                            })?
                    } else {
                        // Not a wildcard edit: strip escaping backslashes so an
                        // escaped marker (`\\~~*~~`) targets a literal `~~*~~`.
                        let literal_old = crate::mcp::wildcard::unescape_literal(old);
                        let replace_all = fp.replace_all.unwrap_or(false);
                        // Count occurrences against the in-flight working content the
                        // patch operates on, so an earlier item in the same batch that
                        // made old_string non-unique surfaces a clear count error
                        // instead of silently editing the first match.
                        let matches = content.matches(literal_old.as_str()).count();
                        if matches == 0 {
                            return Err(build_failure(
                                change.index,
                                item,
                                literal_not_found_diagnostic(&literal_old, new),
                            ));
                        } else if matches > 1 && !replace_all {
                            return Err(build_failure(
                                change.index,
                                item,
                                non_unique_match_diagnostic(
                                    &normalized_target,
                                    &content,
                                    &literal_old,
                                    matches,
                                    if outside_worktree {
                                        std::fs::read_to_string(&full_path)
                                            .is_ok_and(|disk_content| disk_content == content)
                                    } else {
                                        snapshot
                                            .get(&normalized_target)
                                            .and_then(|value| value.as_deref())
                                            == Some(content.as_bytes())
                                    },
                                ),
                            ));
                        } else if replace_all {
                            content.replace(literal_old.as_str(), new.as_str())
                        } else {
                            content.replacen(literal_old.as_str(), new.as_str(), 1)
                        }
                    }
                } else {
                    return Err(build_failure(
                        change.index,
                        item,
                        "mode=patch requires diff or old_string+new_string",
                    ));
                }
                .into_bytes();

                in_flight.insert(normalized_target.clone(), Some(patched.clone()));
                prepared.push(PreparedChange::Write {
                    change_pos,
                    target_uri: normalized_target.clone(),
                    repo_path: repo_path.clone(),
                    full_path,
                    content: patched,
                    is_new: false,
                    outside_worktree,
                });
                summaries.push(format!("~{normalized_target}"));
            }
            ChangeMode::UnifiedPatch => {
                let patch_text = fp.patch.as_ref().ok_or_else(|| {
                    build_failure(
                        change.index,
                        item,
                        "mode=unified_patch requires payload.patch",
                    )
                })?;
                let envelope_changes =
                    crate::mcp::diff::parse_patch_envelope(patch_text).map_err(|e| {
                        build_failure(change.index, item, format!("Invalid patch: {e}"))
                    })?;
                if !repo_path.is_empty() && envelope_changes.len() != 1 {
                    return Err(build_failure(
                        change.index,
                        item,
                        "target file:path can carry exactly one envelope file section; use target file: for multi-file envelopes",
                    ));
                }

                let ctx = UnifiedPatchContext {
                    worktree,
                    allow_escape,
                    change_pos,
                    change,
                    item,
                    carrier_target: &normalized_target,
                    carrier_repo_path: &repo_path,
                };
                let mut sinks = PreparedSinks {
                    in_flight: &mut in_flight,
                    prepared: &mut prepared,
                    summaries: &mut summaries,
                };
                for envelope_change in envelope_changes {
                    prepare_unified_patch_change(&ctx, envelope_change, &mut sinks)?;
                }
            }
            ChangeMode::Rename => {
                return Err(build_failure(
                    change.index,
                    item,
                    "mode=rename is resolved through the ast-grep rename engine and must not reach the file-batch path",
                ));
            }
            ChangeMode::Delete => {
                let (full_path, outside_worktree) =
                    resolve_mutation_target(worktree, &normalized_target, allow_escape).map_err(
                        |e| build_failure(change.index, item, format!("Invalid file target: {e}")),
                    )?;
                in_flight.insert(normalized_target.clone(), None);
                prepared.push(PreparedChange::Delete {
                    change_pos,
                    target_uri: normalized_target.clone(),
                    repo_path: repo_path.clone(),
                    full_path,
                    outside_worktree,
                });
                summaries.push(format!("-{normalized_target}"));
            }
            _ => {
                return Err(build_failure(
                    change.index,
                    item,
                    format!(
                        "Unsupported file mode '{}'; expected create, append, patch, unified_patch, replace, or delete",
                        mode_name(item.mode)
                    ),
                ));
            }
        }
    }

    Ok((prepared, summaries))
}

/// Parse a `mode:"rename"` item's payload into the route file, the symbol
/// locator, and the new name. The payload contract is enforced here — mirroring
/// how file modes validate their payload at apply time — `new_name` is required
/// and exactly one of `old_name` | `symbol_at` must be present.
pub(super) fn parse_rename_spec(
    worktree: &std::path::Path,
    item: &ChangeItem,
) -> Result<
    (
        std::path::PathBuf,
        crate::symbols::rename::RenameSpec,
        String,
    ),
    String,
> {
    #[derive(Deserialize)]
    struct RenamePayload {
        #[serde(default)]
        new_name: Option<String>,
        #[serde(default)]
        old_name: Option<String>,
        #[serde(default)]
        symbol_at: Option<String>,
    }
    let payload: RenamePayload = match item.payload.as_ref() {
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|e| format!("Invalid rename payload: {e}"))?,
        None => {
            return Err(
                "mode=rename requires payload {new_name, and one of old_name | symbol_at}"
                    .to_string(),
            )
        }
    };
    let new_name = payload
        .new_name
        .filter(|name| !name.is_empty())
        .ok_or_else(|| "mode=rename requires new_name".to_string())?;

    match (payload.old_name, payload.symbol_at) {
        (Some(_), Some(_)) => {
            Err("mode=rename: provide exactly one of old_name or symbol_at, not both".to_string())
        }
        (None, None) => {
            Err("mode=rename requires exactly one of old_name or symbol_at".to_string())
        }
        (Some(old_name), None) => {
            if old_name.is_empty() {
                return Err("mode=rename: old_name is empty".to_string());
            }
            let normalized = normalize_change_target(&item.target, false)?;
            let logical = resolve_logical_file_target(&normalized)?;
            let full_path = worktree.join(logical.relative_path);
            Ok((
                full_path,
                crate::symbols::rename::RenameSpec::Name(old_name),
                new_name,
            ))
        }
        (None, Some(symbol_at)) => {
            let (path, position) = crate::symbols::rename::parse_at(&symbol_at, worktree)?;
            Ok((
                path.clone(),
                crate::symbols::rename::RenameSpec::At(path, position),
                new_name,
            ))
        }
    }
}

/// Build synthetic prepared changes for a rename plan plus the per-file `applied`
/// report. A move yields a write at the destination and a delete of the old path
/// (two prepared changes) but a single rename `applied` entry, so the returned
/// `applied` list is authoritative and the caller overrides whatever
/// [`apply_prepared`] derives from the prepared/summaries zip. Every prepared
/// change references index 0 of the single-item synthetic slice the rename
/// branch passes to [`apply_prepared`].
pub(super) fn prepare_rename_changes(
    worktree: &std::path::Path,
    rename_index: usize,
    plan: &crate::symbols::rename::RenamePlan,
) -> (Vec<PreparedChange>, Vec<AppliedChange>, Vec<String>) {
    let mut prepared: Vec<PreparedChange> = Vec::new();
    let mut applied: Vec<AppliedChange> = Vec::new();
    let mut summaries: Vec<String> = Vec::new();

    let rel = |path: &std::path::Path| -> String {
        path.strip_prefix(worktree)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/")
    };
    let rename_applied = |index: usize, target: String, summary: String| AppliedChange {
        index,
        target,
        mode: "rename".to_string(),
        kind: "file".to_string(),
        summary,
        data: None,
    };

    for edit in &plan.file_edits {
        let src_rel = rel(&edit.path);
        let src_target = format!("file:{src_rel}");
        match (&edit.new_content, &edit.move_to) {
            (Some(content), Some(dest)) => {
                let dest_rel = rel(dest);
                let dest_target = format!("file:{dest_rel}");
                prepared.push(PreparedChange::Write {
                    change_pos: 0,
                    target_uri: dest_target.clone(),
                    repo_path: dest_rel,
                    full_path: dest.clone(),
                    content: content.clone().into_bytes(),
                    is_new: true,
                    outside_worktree: false,
                });
                summaries.push(format!("R {src_target}\u{2192}{dest_target}"));
                prepared.push(PreparedChange::Delete {
                    change_pos: 0,
                    target_uri: src_target.clone(),
                    repo_path: src_rel,
                    full_path: edit.path.clone(),
                    outside_worktree: false,
                });
                summaries.push(format!("-{src_target}"));
                applied.push(rename_applied(
                    rename_index,
                    dest_target.clone(),
                    format!(
                        "R {src_target}\u{2192}{dest_target} ({} sites)",
                        edit.site_count
                    ),
                ));
            }
            (Some(content), None) => {
                prepared.push(PreparedChange::Write {
                    change_pos: 0,
                    target_uri: src_target.clone(),
                    repo_path: src_rel,
                    full_path: edit.path.clone(),
                    content: content.clone().into_bytes(),
                    is_new: false,
                    outside_worktree: false,
                });
                summaries.push(format!("~{src_target}"));
                applied.push(rename_applied(
                    rename_index,
                    src_target.clone(),
                    format!("~{src_target} ({} sites)", edit.site_count),
                ));
            }
            (None, _) => {
                prepared.push(PreparedChange::Delete {
                    change_pos: 0,
                    target_uri: src_target.clone(),
                    repo_path: src_rel,
                    full_path: edit.path.clone(),
                    outside_worktree: false,
                });
                summaries.push(format!("-{src_target}"));
                applied.push(rename_applied(
                    rename_index,
                    src_target.clone(),
                    format!("-{src_target}"),
                ));
            }
        }
    }

    (prepared, applied, summaries)
}

/// The request field an agent sets to commit deliberate literal conflict
/// markers. Named in every refusal, so the escape is discoverable from the
/// refusal itself rather than only from the schema.
pub(crate) const MARKER_ESCAPE_KEY: &str = "conflict_markers_reason";

/// Every conflict-marker line in the content this batch proposes to publish.
///
/// Only [`crate::jj::ProposedPublication::Mutations`] carries agent-authored
/// content: it is the write path's complete resulting content for each path,
/// which is exactly what the guard must screen. `Revert` republishes a tree that
/// already exists in history, and `DeltaCommit` never reaches this carrier —
/// `run` commits go through the barrier instead, where the same scan runs
/// against the working tree.
fn proposed_conflict_markers(
    proposed: &crate::jj::ProposedPublication,
) -> Vec<cairn_common::conflict_scaffolding::ConflictMarkerHit> {
    let crate::jj::ProposedPublication::Mutations(mutations) = proposed else {
        return Vec::new();
    };
    mutations
        .iter()
        .filter_map(|mutation| {
            let content = mutation.content.as_ref()?;
            Some(
                cairn_common::conflict_scaffolding::conflict_markers_in_content(
                    &mutation.path,
                    content,
                ),
            )
        })
        .flatten()
        .collect()
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn finalize_file_commit(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    commit_msg: Option<&str>,
    affected_paths: &[String],
    _recorded_changes: &[RecordFileChange],
    first_change: &IndexedChange<'_>,
    logical_resolution: &super::super::branch::BranchResolution,
    publication_base: &super::super::branch::PublicationBase,
    prepared: Option<&super::PreparedWrite>,
    reservation: Option<&crate::orchestrator::BranchReservation>,
    guard: Option<&crate::orchestrator::JjStoreGuard>,
    proposed: crate::jj::ProposedPublication,
    marker_escape: Option<&str>,
) -> IndexedResult<CommitOutcome> {
    if affected_paths.is_empty()
        && matches!(&proposed, crate::jj::ProposedPublication::Mutations(mutations) if mutations.is_empty())
    {
        return Ok(CommitOutcome::Done(CompletedCommit {
            report: None,
            // Nothing was published, so there was nothing to export.
            export: Ok(()),
            publication_requirement:
                crate::merge_requests::queries::PublicationRequirement::DeferredUntilPublication,
            affected_paths: Vec::new(),
        }));
    }

    // The durable boundary for conflict scaffolding. Markers may live in a
    // working tree for the length of a resolution session; they may never become
    // history. Screened here rather than deeper in `jj::publish` because this is
    // where the batch that authored the content can still be refused whole, with
    // an index and target the agent can act on.
    let marker_hits = proposed_conflict_markers(&proposed);
    if !marker_hits.is_empty() {
        match marker_escape {
            Some(reason) => log::warn!(
                "write: conflict-marker guard bypassed on {} — {reason}",
                marker_hits
                    .iter()
                    .map(|hit| hit.path.as_str())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            None => {
                let error = cairn_common::conflict_scaffolding::conflict_marker_refusal(
                    "commit",
                    &marker_hits,
                    MARKER_ESCAPE_KEY,
                    cairn_common::conflict_scaffolding::MarkerSource::ProposedContent,
                );
                return Err(Box::new(IndexedFailure {
                    failure: ChangeFailure {
                        index: first_change.index,
                        target: first_change.item.target.clone(),
                        mode: mode_name(first_change.item.mode).to_string(),
                        kind: "file".to_string(),
                        error: error.clone(),
                    },
                    commit: Some(CommitReport {
                        branch: Some(logical_resolution.rev.clone()),
                        status: "failed".to_string(),
                        sha: None,
                        pr_number: None,
                        message: Some(error),
                    }),
                }));
            }
        }
    }

    let routed_run = super::super::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok();
    let Some(commit_msg) = commit_msg else {
        let error = "File edits require a descriptive commit_msg; no project tree changes were published. Pass commit_msg so the proposed tree can be committed.".to_string();
        return Err(Box::new(IndexedFailure {
            failure: ChangeFailure {
                index: first_change.index,
                target: first_change.item.target.clone(),
                mode: mode_name(first_change.item.mode).to_string(),
                kind: "file".to_string(),
                error: error.clone(),
            },
            commit: Some(CommitReport {
                branch: Some(logical_resolution.rev.clone()),
                status: "failed".to_string(),
                sha: None,
                pr_number: None,
                message: Some(error),
            }),
        }));
    };

    let agent_prefix = get_agent_commit_prefix_async(orch, request)
        .await
        .unwrap_or_default();
    let final_commit_msg = if commit_msg == "^" {
        "^".to_string()
    } else {
        format!("{}{}", agent_prefix, commit_msg)
    };

    let author = resolve_git_author_for_run(orch, request).await;

    // Carried for BOTH modes: an amend re-stamps the committer even though it
    // preserves the author, so withholding the identity here leaves the amended
    // commit unpushable.
    let publication_identity = author;
    let publication_mode = if commit_msg == "^" {
        cairn_vcs::PublicationMode::Amend
    } else {
        cairn_vcs::PublicationMode::Child {
            description: final_commit_msg,
        }
    };
    let reservation = reservation
        .filter(|reservation| {
            reservation.covers(&logical_resolution.repository_path, &logical_resolution.rev)
        })
        .ok_or_else(|| {
            build_failure(
                first_change.index,
                first_change.item,
                "The write does not hold its branch publication reservation; no commit was published."
                    .to_string(),
            )
        })?;
    if let Some(prepared) = prepared {
        let guard = guard.ok_or_else(|| {
            build_failure(
                first_change.index,
                first_change.item,
                "A prepared write requires its store writer guard; no commit was published."
                    .to_string(),
            )
        })?;
        let _admission = guard
            .branch_write_permit(
                &prepared.db,
                reservation,
                &prepared.coordinate.project_id,
                &prepared.coordinate.branch,
                crate::orchestrator::BatchAdmission::FileWrite,
            )
            .await
            .map_err(|error| {
                build_failure(first_change.index, first_change.item, error.to_string())
            })?;
        prepared
            .coordinate
            .revalidate_for_publication(&prepared.db, guard, &logical_resolution.commit_id)
            .await
            .map_err(|error| {
                build_failure(first_change.index, first_change.item, error.to_string())
            })?;
    } else {
        let current_base =
            super::super::branch::capture_publication_base(orch, request, logical_resolution)
                .await
                .map_err(|error| build_failure(first_change.index, first_change.item, error))?;
        if &current_base != publication_base {
            return Err(build_failure(
                first_change.index,
                first_change.item,
                format!(
                    "The publication base changed from {}@{} to {}@{} after the file edits were interpreted; no commit was published. Retry the write against the current base.",
                    publication_base.branch, publication_base.commit, current_base.branch, current_base.commit,
                ),
            ));
        }
    }
    // Asked here, under the store lock this finalizer runs inside, and not when
    // the write was prepared: the issue can resolve while a prepared write waits
    // for the lock, and the seal below is the step that cannot be taken back.
    if let Some((run, db)) = routed_run.as_ref() {
        let refusal = match super::super::branch::publication_authority_in(
            db,
            &run.job_id,
            Some(&run.run_id),
            Some(&logical_resolution.rev),
        )
        .await
        {
            super::super::branch::PublicationAuthority::Authorized => None,
            super::super::branch::PublicationAuthority::Retired(retired) => {
                Some(retired.to_string())
            }
            super::super::branch::PublicationAuthority::Unknown(error) => Some(format!(
                "Could not confirm that this session may still commit to `{}` ({error}); no \
                 project tree changes were published. Send the same write again.",
                logical_resolution.rev
            )),
        };
        if let Some(error) = refusal {
            return Err(Box::new(IndexedFailure {
                failure: ChangeFailure {
                    index: first_change.index,
                    target: first_change.item.target.clone(),
                    mode: mode_name(first_change.item.mode).to_string(),
                    kind: "file".to_string(),
                    error: error.clone(),
                },
                commit: Some(CommitReport {
                    branch: Some(logical_resolution.rev.clone()),
                    status: "failed".to_string(),
                    sha: None,
                    pr_number: None,
                    message: Some(error),
                }),
            }));
        }
    }

    // Under the store lock this write holds: a fence the previous holder
    // recorded is seen, and a fenced branch's write is refused with its route.
    let fence_db = crate::orchestrator::base_advance::recovery_fence_db(
        orch,
        &logical_resolution.repository_path,
    )
    .await;
    if let Err(error) = crate::orchestrator::branch_recovery::refuse_if_fenced(
        &fence_db,
        &logical_resolution.repository_path,
        &[logical_resolution.rev.as_str()],
        "This write",
    )
    .await
    {
        return Err(Box::new(IndexedFailure {
            failure: ChangeFailure {
                index: first_change.index,
                target: first_change.item.target.clone(),
                mode: mode_name(first_change.item.mode).to_string(),
                kind: "file".to_string(),
                error: error.clone(),
            },
            commit: Some(CommitReport {
                branch: Some(logical_resolution.rev.clone()),
                status: "failed".to_string(),
                sha: None,
                pr_number: None,
                message: Some(error),
            }),
        }));
    }
    // The resolved coordinate owns the publication, even without a routed run
    // (or when the write explicitly targets another project's branch).
    let publication_db =
        crate::execution::routing::owning_db_for_project(&orch.db, &logical_resolution.project_id)
            .await
            .map_err(|error| {
                build_failure(first_change.index, first_change.item, error.to_string())
            })?;
    let publication = crate::jj::publish_logical_head_exported(
        &crate::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        &logical_resolution.repository_path,
        &logical_resolution.rev,
        &logical_resolution.commit_id,
        proposed,
        publication_identity,
        publication_mode,
    )
    .await;
    match publication {
        Ok(mut result) => {
            result.export = super::super::run::record_accepted_branch_head(
                &publication_db,
                &logical_resolution.project_id,
                &logical_resolution.rev,
                &result.landed.head,
                result.export,
            )
            .await;
            if let Some((run, _)) = routed_run.as_ref() {
                orch.invalidate_node_check_status(
                    &run.job_id,
                    "logical-head-tree-or-contract-change",
                );
            }
            let publication_requirement = match routed_run.as_ref() {
                Some((run, db)) => {
                    crate::merge_requests::queries::publication_requirement_for_managed_branch(
                        db,
                        &run.job_id,
                        &run.project_id,
                        &logical_resolution.rev,
                    )
                    .await
                }
                // An unresolvable authenticated run cannot prove that no open PR
                // requires publication, so preserve the fail-closed behavior.
                _ => crate::merge_requests::queries::PublicationRequirement::RequiredForOpenPr,
            };
            Ok(CommitOutcome::Done(CompletedCommit {
                report: Some(CommitReport {
                    branch: Some(logical_resolution.rev.clone()),
                    status: if commit_msg == "^" {
                        "amended"
                    } else {
                        "committed"
                    }
                    .to_string(),
                    sha: Some(result.landed.head),
                    pr_number: None,
                    message: result.landed.amend_note,
                }),
                export: result.export,
                publication_requirement,
                affected_paths: result.landed.affected_paths,
            }))
        }
        Err(e) => {
            let error = format!(
                "Logical-head publication failed: {e}; no project tree changes were published."
            );
            Err(Box::new(IndexedFailure {
                failure: ChangeFailure {
                    index: first_change.index,
                    target: first_change.item.target.clone(),
                    mode: mode_name(first_change.item.mode).to_string(),
                    kind: "file".to_string(),
                    error: error.clone(),
                },
                commit: Some(CommitReport {
                    branch: Some(logical_resolution.rev.clone()),
                    status: "failed".to_string(),
                    sha: None,
                    pr_number: None,
                    message: Some(error),
                }),
            }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::changed_line_counts;

    #[test]
    fn line_counts_identical_and_empty() {
        assert_eq!(changed_line_counts(Some("a\nb\n"), Some("a\nb\n")), (0, 0));
        assert_eq!(changed_line_counts(None, None), (0, 0));
        assert_eq!(changed_line_counts(Some(""), Some("x\n")), (1, 0));
    }

    #[test]
    fn line_counts_are_minimal_across_interleaved_edits() {
        // LCS of the two is a,c,e,g (4): 7-4 deletions, 6-4 additions.
        let before = "a\nb\nc\nd\ne\nf\ng\n";
        let after = "a\nc\nx\ne\ny\ng\n";
        assert_eq!(changed_line_counts(Some(before), Some(after)), (2, 3));
        // A moved line is one deletion and one addition.
        assert_eq!(
            changed_line_counts(Some("1\n2\n3\n4\n"), Some("2\n3\n4\n1\n")),
            (1, 1)
        );
    }

    #[test]
    fn line_counts_trailing_newline_is_not_a_change() {
        assert_eq!(changed_line_counts(Some("a\nb"), Some("a\nb\n")), (0, 0));
    }

    fn big_file(lines: usize, tag: &str) -> String {
        (0..lines).map(|i| format!("{tag} line {i}\n")).collect()
    }

    #[test]
    fn line_counts_scattered_edits_in_a_huge_file_stay_minimal() {
        let before = big_file(50_000, "same");
        let mut after = String::new();
        for (i, line) in before.lines().enumerate() {
            if i % 1_000 == 0 {
                after.push_str("inserted\n");
            }
            if i % 5_000 != 0 {
                after.push_str(line);
                after.push('\n');
            }
        }
        assert_eq!(changed_line_counts(Some(&before), Some(&after)), (50, 10));
    }

    #[test]
    fn line_counts_full_rewrite_of_a_huge_file_is_bounded() {
        let before = big_file(50_000, "old");
        let after = big_file(50_000, "new");
        assert_eq!(
            changed_line_counts(Some(&before), Some(&after)),
            (50_000, 50_000)
        );
    }
}
