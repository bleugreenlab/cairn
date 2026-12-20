use std::path::{Path, PathBuf};

// WHY: An unpinned jj read can settle a split operation log outside the store writer lock.
pub enum StoreView {
    Pinned {
        jj: cairn_core_base::jj::JjEnv,
        store: PathBuf,
    },
    Absent,
    Unknown(String),
}

impl StoreView {
    pub fn capture(jj_binary_path: &str, config_dir: &Path, repo_path: &str) -> Self {
        let store = cairn_core_base::jj::project_store_dir(config_dir, Path::new(repo_path));
        if !cairn_core_base::jj::is_jj_dir(&store) {
            return Self::Absent;
        }
        match cairn_core_base::jj::environment(jj_binary_path, config_dir).pin_settled_read(&store)
        {
            Ok(jj) => Self::Pinned { jj, store },
            Err(reason) => Self::Unknown(reason),
        }
    }

    pub fn pinned(&self) -> Result<(&cairn_core_base::jj::JjEnv, &Path), String> {
        match self {
            Self::Pinned { jj, store } => Ok((jj, store.as_path())),
            Self::Absent => {
                Err("this project has no branch store yet, so there is nothing to read".to_string())
            }
            Self::Unknown(reason) => Err(reason.clone()),
        }
    }

    pub fn bookmark_commit(&self, branch: &str) -> Option<String> {
        match self {
            Self::Pinned { jj, store } if !branch.is_empty() => {
                let result =
                    if cairn_core_base::jj::declared_origin_authority(store).contains(branch) {
                        cairn_core_base::jj::revset_commit_checked(
                            jj,
                            store,
                            &format!("remote_bookmarks(exact:{branch:?}, exact:\"origin\")"),
                        )
                    } else {
                        cairn_core_base::jj::bookmark_commit_checked(jj, store, branch)
                    };
                result.ok().flatten()
            }
            _ => None,
        }
    }

    pub fn descends_from(&self, tip_revset: &str, ancestor: &str) -> bool {
        match self {
            Self::Pinned { jj, store } => {
                cairn_core_base::jj::revset_descends_from(jj, store, tip_revset, ancestor)
            }
            Self::Absent | Self::Unknown(_) => false,
        }
    }
}

pub fn immutable_store_read(
    jj_binary_path: &str,
    config_dir: &Path,
    store: &Path,
    commits: &[&str],
) -> Result<cairn_core_base::jj::JjEnv, String> {
    if !cairn_core_base::jj::is_jj_dir(store) {
        return Err(format!("no branch store exists at {}", store.display()));
    }
    cairn_core_base::jj::environment(jj_binary_path, config_dir).pin_immutable_read(store, commits)
}

pub enum SourceConflicts {
    Clean,
    Conflicted(SourceConflictReport),
    Unknown(String),
}

impl SourceConflicts {
    pub fn report(&self) -> Option<&SourceConflictReport> {
        match self {
            Self::Conflicted(report) => Some(report),
            Self::Clean | Self::Unknown(_) => None,
        }
    }

    pub fn tip_conflicted(&self) -> bool {
        self.report().is_some_and(|report| report.tip_conflicted)
    }

    pub fn unknown(&self) -> Option<&str> {
        match self {
            Self::Unknown(reason) => Some(reason),
            Self::Clean | Self::Conflicted(_) => None,
        }
    }
}

pub fn unknown_conflict_note(reason: &str) -> String {
    format!(
        "⚠️ Conflict state unknown ({reason}). Mergeability is not reported until a later read \
         can judge it; a merge checks the store itself."
    )
}

pub struct SourceConflictReport {
    pub commits: Vec<cairn_core_base::jj::ConflictedCommit>,
    pub tip_conflicted: bool,
}

pub fn source_conflict_report(
    view: &StoreView,
    source_branch: &str,
    target_branch: Option<&str>,
) -> SourceConflicts {
    let (jj, store) = match view {
        StoreView::Pinned { jj, store } => (jj, store),
        StoreView::Absent => return SourceConflicts::Clean,
        StoreView::Unknown(reason) => return SourceConflicts::Unknown(reason.clone()),
    };
    let source_revset = format!("bookmarks(exact:{source_branch:?})");
    let range = match target_branch {
        Some(target) => {
            let base = if cairn_core_base::jj::declared_origin_authority(store).contains(target) {
                format!("remote_bookmarks(exact:{target:?}, exact:\"origin\")")
            } else {
                format!("bookmarks(exact:{target:?})")
            };
            format!("({base})..{source_revset}")
        }
        None => source_revset,
    };
    let commits = match cairn_core_base::jj::conflicted_commits_checked(jj, store, &range) {
        Ok(commits) if commits.is_empty() => return SourceConflicts::Clean,
        Ok(commits) => commits,
        Err(error) => return SourceConflicts::Unknown(error),
    };
    match cairn_core_base::jj::branch_has_conflict(jj, store, source_branch) {
        Ok(tip_conflicted) => SourceConflicts::Conflicted(SourceConflictReport {
            commits,
            tip_conflicted,
        }),
        Err(error) => SourceConflicts::Unknown(error),
    }
}

pub fn format_conflicted_commits(commits: &[cairn_core_base::jj::ConflictedCommit]) -> String {
    commits
        .iter()
        .map(|c| {
            let desc = if c.description.is_empty() {
                String::new()
            } else {
                format!(" ({:?})", c.description)
            };
            let files = if c.files.is_empty() {
                String::new()
            } else {
                format!(": {}", c.files.join(", "))
            };
            format!("- {}{}{}", c.commit_id, desc, files)
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn conflict_recovery_hint(source_branch: &str, target_branch: Option<&str>) -> String {
    let target = target_branch.unwrap_or("target");
    format!(
        "Recovery: resolve the conflict markers in `{source_branch}`'s workspace and let it re-seal, or rebuild `{source_branch}` conflict-free onto the current `{target}` tip (resolve-at-base)."
    )
}

pub(crate) fn conflicted_history_detail(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    range_revset: &str,
    source_branch: &str,
    target_branch: Option<&str>,
) -> String {
    let commits = cairn_core_base::jj::conflicted_commits(jj, store, range_revset);
    let listing = if commits.is_empty() {
        String::new()
    } else {
        format!("\n{}", format_conflicted_commits(&commits))
    };
    format!(
        "{listing}\n{}",
        conflict_recovery_hint(source_branch, target_branch)
    )
}
