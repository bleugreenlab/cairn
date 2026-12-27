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
        "jj diff --summary (name status)",
    )
    .unwrap_or_default()
    .lines()
    .filter_map(|line| {
        let (status, path) = line.trim_end().split_once(' ')?;
        (!path.is_empty()).then(|| (status.to_string(), path.to_string()))
    })
    .collect()
}
