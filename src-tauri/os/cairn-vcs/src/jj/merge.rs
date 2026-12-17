use super::*;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileFailure {
    pub branch: String,
    pub error: String,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    pub rebased_clean: Vec<String>,
    pub conflicted: Vec<String>,
    pub failed: Vec<ReconcileFailure>,
    pub conflict_diagnostics: std::collections::HashMap<String, ConflictDiagnostic>,
    pub merged_clean: std::collections::HashMap<String, MergedCatchUp>,
    pub merge_refused: std::collections::HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedCatchUp {
    pub merge: String,
    pub old_base: String,
    pub new_base: String,
    pub resolved: bool,
}

pub fn base_conflict_refusal(target_branch: &str, source_branch: &str, paths: &[String]) -> String {
    let files = if paths.is_empty() {
        String::new()
    } else {
        format!("\nConflicting file(s): {}.", paths.join(", "))
    };
    format!(
        "Refusing to merge: `{target_branch}` advanced, and `{source_branch}`'s content conflicts \
         with the new tip. The automatic rebase was rolled back, so `{source_branch}` is exactly \
         where it was and no work was lost.{files}\nBring the new `{target_branch}` into \
         `{source_branch}` yourself: read both versions of each file above, write the merged \
         result with ordinary edits, commit it on `{source_branch}`, then merge again."
    )
}

pub fn conflicted_ancestry_refusal(
    target_branch: &str,
    source_branch: &str,
    paths: &[String],
) -> String {
    let files = if paths.is_empty() {
        String::new()
    } else {
        format!(
            "\nFile(s) recorded as conflicted in that history: {}.",
            paths.join(", ")
        )
    };
    format!(
        "Refusing to merge: `{source_branch}` rebases cleanly onto `{target_branch}`, but its own \
         history still contains commit(s) recorded as conflicted, and this merge preserves every \
         commit — so those would land on `{target_branch}` and make it unpushable.{files}\nRebuild \
         `{source_branch}` on clean content (one commit carrying your current tree on top of the \
         live `{target_branch}`), then merge again."
    )
}

pub fn merge_into_bookmark(
    jj: &JjEnv,
    store: &Path,
    integration_branch: &str,
    child_branch: &str,
) -> Result<(), String> {
    if let Some(refusal) = landing_parse_refusal(jj, store, integration_branch, child_branch) {
        return Err(refusal);
    }
    fold_into_bookmark(jj, store, integration_branch, child_branch)
}

pub fn fold_validated_into_bookmark(
    jj: &JjEnv,
    store: &Path,
    integration_branch: &str,
    child_branch: &str,
    expected_tree: &str,
) -> Result<(), String> {
    let child = bookmark_commit(jj, store, child_branch)
        .ok_or_else(|| format!("bookmark `{child_branch}` did not resolve to one commit"))?;
    let tree = sealed_tree_hash_via_git(jj, store, &child)?;
    if tree != expected_tree {
        return Err(format!(
            "Refusing to fold `{child_branch}` into `{integration_branch}`: its tree {tree} is not \
             the tree {expected_tree} that was judged for this landing. Merge again so the tree \
             that lands is the one judged."
        ));
    }
    fold_into_bookmark(jj, store, integration_branch, child_branch)
}

fn fold_into_bookmark(
    jj: &JjEnv,
    store: &Path,
    integration_branch: &str,
    child_branch: &str,
) -> Result<(), String> {
    let child_rev = format!("bookmarks(exact:{child_branch:?})");
    if let Err(e) = jj.run(
        store,
        &[
            "bookmark",
            "set",
            integration_branch,
            "-r",
            &child_rev,
            "--ignore-working-copy",
        ],
        "jj bookmark set (merge fold)",
    ) {
        // WHY: jj's refusal suggests `--allow-backwards`, which would move the target backward over
        // the commits that advanced it, so that stderr is never echoed.
        let lowered = e.to_lowercase();
        if lowered.contains("backwards") || lowered.contains("sideways") {
            return Err(format!(
                "Refusing to fold `{child_branch}` into `{integration_branch}`: the source is not a descendant of the target (the target advanced past the source's fork point). Rebase the source onto the current target tip and let it re-seal, then merge again."
            ));
        }
        return Err(e);
    }
    // WHY: children provisioned off the target resolve their base through the git ref, and a
    // refused export exits 0, so the export is verified rather than trusted.
    export_bookmark_advance(
        jj,
        store,
        true,
        integration_branch,
        "jj git export (merge fold)",
    )
}

pub fn rebase_then_fold_into(
    jj: &JjEnv,
    store: &Path,
    target_branch: &str,
    source_branch: &str,
    dest: &str,
) -> Result<(), String> {
    match rebase_branch_onto(jj, store, source_branch, dest)? {
        RebaseOutcome::Rebased => {}
        RebaseOutcome::Conflicted { diagnostic } => {
            if let Some(refusal) = &diagnostic.validation {
                return Err(unparseable_landing_refusal(
                    target_branch,
                    source_branch,
                    &refusal.failures,
                ));
            }
            return Err(base_conflict_refusal(
                target_branch,
                source_branch,
                &diagnostic.conflicting_paths(),
            ));
        }
    }
    merge_into_bookmark(jj, store, target_branch, source_branch)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SquashReport {
    pub squashed_commit: String,
    pub collapsed_conflicted_commits: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SquashError {
    CoordinatesChanged,
    TimedOut,
    EvidenceLimit {
        domain: super::EvidenceDomain,
        limit: usize,
    },
    Repository(String),
}

impl std::fmt::Display for SquashError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CoordinatesChanged => {
                f.write_str("squash source or base moved; prepare the landing again")
            }
            Self::TimedOut => f.write_str("squash timed out: operation budget exhausted"),
            Self::EvidenceLimit { domain, limit } => write!(
                f,
                "{domain} exceeds the {limit}-entry bound; create a new branch from the current base while preserving its own changes"
            ),
            Self::Repository(error) => f.write_str(error),
        }
    }
}
impl std::error::Error for SquashError {}

impl From<super::AdvanceComputeError> for SquashError {
    fn from(error: super::AdvanceComputeError) -> Self {
        match error {
            super::AdvanceComputeError::CoordinatesChanged => Self::CoordinatesChanged,
            super::AdvanceComputeError::TimedOut => Self::TimedOut,
            super::AdvanceComputeError::EvidenceLimit { domain, limit } => {
                Self::EvidenceLimit { domain, limit }
            }
            other => Self::Repository(other.to_string()),
        }
    }
}
impl From<super::AdvanceInstallError> for SquashError {
    fn from(error: super::AdvanceInstallError) -> Self {
        match error {
            super::AdvanceInstallError::CoordinatesChanged => Self::CoordinatesChanged,
            super::AdvanceInstallError::Expired => Self::TimedOut,
            super::AdvanceInstallError::Repository(error) => Self::Repository(error),
        }
    }
}

pub fn squash_branch_onto(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    expected_source: &str,
    base_rev: &str,
    message: &str,
) -> Result<SquashReport, SquashError> {
    let remaining = jj
        .operation_deadline
        .map(|deadline| deadline.saturating_duration_since(std::time::Instant::now()))
        .unwrap_or(JJ_DEFAULT_TIMEOUT);
    if remaining.is_zero() {
        return Err(SquashError::TimedOut);
    }
    let bounded = jj.with_operation_budget(remaining);
    // WHY: base_rev may be an immutable commit rather than a bookmark; never manufacture a
    // bookmark from it, because the core guards the actual target independently.
    let snapshot = super::advance::capture_replay(store, branch, base_rev, false)
        .map_err(SquashError::Repository)?;
    if !snapshot
        .coordinate()
        .head
        .eq_ignore_ascii_case(expected_source)
    {
        return Err(SquashError::CoordinatesChanged);
    }
    let (candidate, collapsed_conflicted_commits) =
        super::advance::compute_branch_squash(&bounded, snapshot, message, remaining)?;
    let installed = super::advance::install_branch_advance_exported(&bounded, candidate)?;
    if let Err(error) = installed.export {
        let cleanup = bounded.cleanup_env();
        if let Err(restore) = super::reconcile::restore_bookmark(
            &cleanup,
            store,
            branch,
            &installed.head,
            &installed.coordinate.head,
        ) {
            return Err(SquashError::Repository(format!(
                "{error}\n{}",
                rollback_incomplete(&format!("source-only squash rollback: {restore}")),
            )));
        }
        return Err(SquashError::Repository(error));
    }
    Ok(SquashReport {
        squashed_commit: installed.head,
        collapsed_conflicted_commits,
    })
}

// WHY: origin only; tracking a fork's `upstream` would merge its tip into the store's bookmark
// of the same name.
pub fn track_bookmark(jj: &JjEnv, store: &Path, branch: &str) -> Result<(), String> {
    jj.run(
        store,
        &[
            "bookmark",
            "track",
            branch,
            "--remote=origin",
            "--ignore-working-copy",
        ],
        "jj bookmark track",
    )
    .map(|_| ())
}

// WHY: jj's default immutable_heads() includes untracked_remote_bookmarks(), so an untracked
// copy of a managed branch makes its commits immutable as well as unpushable.
pub fn track_own_remote_of_same_lineage(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<bool, String> {
    let untracked =
        format!("untracked_remote_bookmarks(exact:{branch:?}, remote=exact:\"origin\")");
    let Some(remote) = revset_commit_checked(jj, store, &untracked)? else {
        return Ok(false);
    };
    let Some(local) = bookmark_commit_checked(jj, store, branch)? else {
        return Ok(false);
    };
    if local != remote && !revset_descends_from(jj, store, &local, &remote) {
        return Ok(false);
    }
    track_bookmark(jj, store, branch)?;
    log::info!(
        "jj: tracked `{branch}@origin` ({remote}); the local bookmark ({local}) carries its history"
    );
    Ok(true)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ConflictCondition {
    #[default]
    ContentConflict,
    BaseDrift,
    Unparseable,
    HealRefused,
    Duplicated,
}

impl ConflictCondition {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ContentConflict => "content_conflict",
            Self::BaseDrift => "base_drift",
            Self::Unparseable => "unparseable",
            Self::HealRefused => "heal_refused",
            Self::Duplicated => "duplicated",
        }
    }

    pub fn from_stored(name: &str) -> Self {
        match name {
            "base_drift" => Self::BaseDrift,
            "unparseable" => Self::Unparseable,
            "heal_refused" => Self::HealRefused,
            "duplicated" => Self::Duplicated,
            _ => Self::ContentConflict,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncomingClassification {
    Conflicting,
    CleanOnRetry,
}

impl IncomingClassification {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Conflicting => "conflicting",
            Self::CleanOnRetry => "clean_on_retry",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingFile {
    pub path: String,
    pub status: String,
    pub classification: IncomingClassification,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConflictDiagnostic {
    pub base: Option<String>,
    pub ours: Option<String>,
    pub theirs: Option<String>,
    pub conflicted_tip: Option<String>,
    pub condition: ConflictCondition,
    pub incoming: Vec<IncomingFile>,
    pub scaffolding: Option<ScaffoldingRefusal>,
    pub validation: Option<ValidationRefusal>,
    pub heal_refusal: Option<super::HealRefusal>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScaffoldingRefusal {
    pub commit: String,
    pub entries: Vec<String>,
}

impl ConflictDiagnostic {
    pub fn from_paths(paths: Vec<String>) -> Self {
        Self {
            incoming: paths
                .into_iter()
                .map(|path| IncomingFile {
                    path,
                    status: "C".to_string(),
                    classification: IncomingClassification::Conflicting,
                })
                .collect(),
            ..Self::default()
        }
    }

    pub fn heal_refused(refusal: super::HealRefusal) -> Self {
        Self {
            ours: Some(refusal.pre_heal_tip.clone()),
            conflicted_tip: refusal.healed_tip.clone(),
            condition: ConflictCondition::HealRefused,
            heal_refusal: Some(refusal),
            ..Self::default()
        }
    }

    pub fn conflicting_paths(&self) -> Vec<String> {
        self.filter_paths(IncomingClassification::Conflicting)
    }

    pub fn clean_on_retry_paths(&self) -> Vec<String> {
        self.filter_paths(IncomingClassification::CleanOnRetry)
    }

    fn filter_paths(&self, wanted: IncomingClassification) -> Vec<String> {
        self.incoming
            .iter()
            .filter(|file| file.classification == wanted)
            .map(|file| file.path.clone())
            .collect()
    }

    pub fn fingerprint(&self) -> String {
        // WHY: the conflicted tip is a fresh object on every attempt at the same merge, so it is
        // not part of the conflict's identity.
        let field = |value: &Option<String>| value.clone().unwrap_or_else(|| "?".to_string());
        format!(
            "{}:{}:{}",
            field(&self.base),
            field(&self.ours),
            field(&self.theirs)
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebaseOutcome {
    Rebased,
    Conflicted { diagnostic: Box<ConflictDiagnostic> },
}

pub fn rebase_branch_onto(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    dest: &str,
) -> Result<RebaseOutcome, String> {
    rebase_branch_onto_with_resolution(jj, store, branch, dest, None)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CarriedContent {
    FromTip,
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolutionCarry {
    pub expected_pre_tip: String,
    pub paths: Vec<(String, CarriedContent)>,
}

impl ResolutionCarry {
    pub fn from_tip(expected_pre_tip: &str, paths: &[String]) -> Self {
        Self {
            expected_pre_tip: expected_pre_tip.to_string(),
            paths: paths
                .iter()
                .map(|path| (path.clone(), CarriedContent::FromTip))
                .collect(),
        }
    }
}

pub(crate) fn roll_back_rebase(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    pre_op: &str,
    failure: String,
) -> String {
    let cleanup = jj.cleanup_env();
    let jj = &cleanup;
    let undone = super::reconcile::restore_operation_and_export(
        jj,
        store,
        pre_op,
        branch,
        "jj git export (failed rebase rolled back)",
    );
    match undone {
        Ok(()) => format!(
            "{failure}\nThe rebase was rolled back to operation {pre_op}, so the branch is unchanged."
        ),
        Err(rollback) => format!(
            "{failure}\n{}",
            rollback_incomplete(&format!(
                "rolling the rebase back to operation {pre_op} also failed: {rollback}. The branch \
                 may sit on the rebased tip in the store and not in git; do not publish it."
            ))
        ),
    }
}

pub(crate) fn rebase_branch_onto_with_resolution(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    dest: &str,
    resolution: Option<&ResolutionCarry>,
) -> Result<RebaseOutcome, String> {
    // WHY: the detached engine never tracks or repairs live names, so this locked repair runs
    // before capture.
    if let Err(error) = track_own_remote_of_same_lineage(jj, store, branch) {
        log::warn!("jj replay: could not inspect or track own remote for {branch}: {error}");
    }
    let snapshot = super::advance::capture_replay(store, branch, dest, false)?;
    let coordinate = snapshot.coordinate().clone();
    let budget = jj
        .operation_deadline
        .map(|deadline| deadline.saturating_duration_since(std::time::Instant::now()))
        .unwrap_or(super::env::JJ_DEFAULT_TIMEOUT);
    let candidate = match super::advance::compute_legacy_replay(jj, snapshot, resolution, budget) {
        Ok(candidate) => candidate,
        Err(AdvanceComputeError::Conflict(diagnostic)) => {
            return Ok(RebaseOutcome::Conflicted { diagnostic })
        }
        Err(error) => return Err(error.to_string()),
    };
    let installed =
        super::advance::install_legacy_replay(jj, candidate).map_err(|error| error.to_string())?;
    if let Err(error) = installed.export {
        return Err(roll_back_rebase(
            jj,
            store,
            branch,
            &coordinate.operation,
            error,
        ));
    }
    let selection = rebase_side_selection(
        jj,
        store,
        &coordinate.base,
        &coordinate.head,
        &installed.head,
    );
    log_rebase_side_selection(branch, dest, &coordinate.head, &installed.head, &selection);
    Ok(RebaseOutcome::Rebased)
}

pub fn merge_side_patch(
    jj: &JjEnv,
    store: &Path,
    from: &str,
    to: &str,
    file: Option<&str>,
) -> Result<String, String> {
    for revision in [from, to] {
        if revset_commit_checked(jj, store, revision)
            .map_err(|error| format!("resolve {revision}: {error}"))?
            .is_none()
        {
            return Err(format!(
                "commit {revision} is no longer available in this store"
            ));
        }
    }
    let mut args = vec![
        "diff",
        "--ignore-working-copy",
        "--git",
        "--from",
        from,
        "--to",
        to,
    ];
    if let Some(file) = file {
        args.push("--");
        args.push(file);
    }
    jj.run(store, &args, "jj diff --git (conflict merge side)")
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RebaseSideSelection {
    pub changed: Vec<(String, String)>,
    pub overlapping: Vec<String>,
}

pub fn diff_name_status(jj: &JjEnv, store: &Path, from: &str, to: &str) -> Vec<(String, String)> {
    jj.run(
        store,
        &[
            "diff",
            "--ignore-working-copy",
            "--summary",
            "--from",
            from,
            "--to",
            to,
        ],
        "jj diff --summary (rebase side selection)",
    )
    .unwrap_or_default()
    .lines()
    .filter_map(|line| {
        let (status, path) = line.trim_end().split_once(' ')?;
        (!path.is_empty()).then(|| (status.to_string(), path.to_string()))
    })
    .collect()
}

pub(crate) fn rebase_side_selection(
    jj: &JjEnv,
    store: &Path,
    dest: &str,
    pre_tip: &str,
    post_tip: &str,
) -> RebaseSideSelection {
    let changed = diff_name_status(jj, store, pre_tip, post_tip);
    let fork_point = jj
        .run(
            store,
            &[
                "log",
                "-r",
                &format!("heads(::{pre_tip} & ::({dest}))"),
                "--no-graph",
                "--ignore-working-copy",
                "-T",
                "commit_id ++ \"\\n\"",
            ],
            "jj log (rebase fork point)",
        )
        .ok()
        .and_then(|out| out.lines().next().map(str::trim).map(ToOwned::to_owned))
        .filter(|commit| !commit.is_empty());
    let Some(fork_point) = fork_point else {
        return RebaseSideSelection {
            changed,
            overlapping: Vec::new(),
        };
    };
    let own: std::collections::BTreeSet<String> = diff_name_status(jj, store, &fork_point, pre_tip)
        .into_iter()
        .map(|(_, path)| path)
        .collect();
    let overlapping = changed
        .iter()
        .map(|(_, path)| path)
        .filter(|path| own.contains(*path))
        .cloned()
        .collect();
    RebaseSideSelection {
        changed,
        overlapping,
    }
}

fn log_rebase_side_selection(
    branch: &str,
    dest: &str,
    pre_tip: &str,
    post_tip: &str,
    selection: &RebaseSideSelection,
) {
    const MAX_LISTED: usize = 60;
    let listed: Vec<String> = selection
        .changed
        .iter()
        .take(MAX_LISTED)
        .map(|(status, path)| format!("{status} {path}"))
        .collect();
    let elided = selection.changed.len().saturating_sub(listed.len());
    log::info!(
        "jj rebase: `{branch}` moved {pre_tip} -> {post_tip} onto `{dest}`; {} file(s) differ: {}{}",
        selection.changed.len(),
        listed.join(", "),
        if elided > 0 {
            format!(" (and {elided} more)")
        } else {
            String::new()
        }
    );
    if selection.overlapping.is_empty() {
        return;
    }
    log::warn!(
        "jj rebase: `{branch}` — the rebase changed {} file(s) that the branch had itself modified \
         against its old base, WITHOUT recording a conflict: {}. jj chose a side for each; compare \
         them against the pre-rebase tip {pre_tip} before trusting the result.",
        selection.overlapping.len(),
        selection.overlapping.join(", ")
    );
}
