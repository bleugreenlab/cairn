use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::StreamExt as _;
use jj_lib::backend::TreeValue;
use jj_lib::commit::Commit;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPathBuf;

use super::budget::Deadline;
use super::error::{compute_error, AdvanceComputeError};
use super::snapshot::BranchAdvanceSnapshot;

#[derive(Clone)]
pub struct RegenerablePaths(Arc<dyn Fn(&str) -> bool + Send + Sync>);

impl RegenerablePaths {
    pub fn new(covers: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(covers))
    }

    pub fn covers(&self, path: &str) -> bool {
        (self.0)(path)
    }
}

impl std::fmt::Debug for RegenerablePaths {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RegenerablePaths(..)")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleRegenerable {
    pub path: String,
    pub blob: Option<String>,
}

pub const STALE_REGENERATION_TRAILER: &str = "Stale (regeneration pending):";

pub(super) async fn take_regenerable_side(
    regenerable: Option<&RegenerablePaths>,
    tree: &jj_lib::merged_tree::MergedTree,
    ours: &Commit,
    deadline: &Deadline,
) -> Result<Option<(jj_lib::merged_tree::MergedTree, Vec<StaleRegenerable>)>, AdvanceComputeError> {
    let Some(regenerable) = regenerable else {
        return Ok(None);
    };
    let mut paths = Vec::new();
    for (path, value) in tree.conflicts() {
        deadline.check()?;
        value.map_err(compute_error)?;
        let path = path.as_internal_file_string().to_string();
        if !regenerable.covers(&path) {
            return Ok(None);
        }
        paths.push(path);
    }
    if paths.is_empty() {
        return Ok(None);
    }
    let mut builder = MergedTreeBuilder::new(tree.clone());
    let mut taken = Vec::with_capacity(paths.len());
    for path in paths {
        deadline.check()?;
        let repo_path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        let value = ours
            .tree()
            .path_value(&repo_path)
            .await
            .map_err(compute_error)?;
        let blob = match value.as_resolved() {
            Some(Some(TreeValue::File { id, .. })) => Some(id.hex()),
            Some(None) => None,
            Some(Some(_)) => {
                return Err(compute_error(format!(
                    "regenerable path `{path}` is not a file on the branch"
                )))
            }
            None => {
                return Err(compute_error(format!(
                    "regenerable path `{path}` is itself conflicted on the branch"
                )))
            }
        };
        builder.set_or_remove(repo_path, value);
        taken.push(StaleRegenerable { path, blob });
    }
    let tree = builder.write_tree().await.map_err(compute_error)?;
    deadline.check()?;
    if tree.has_conflict() {
        return Err(compute_error(
            "taking the branch's side of every regenerable path left a conflict",
        ));
    }
    Ok(Some((tree, taken)))
}

pub(super) fn conflict_paths(commit: &Commit) -> Result<Vec<String>, AdvanceComputeError> {
    commit
        .tree()
        .conflicts()
        .map(|(path, value)| {
            value.map_err(compute_error)?;
            Ok(path.as_internal_file_string().to_string())
        })
        .collect()
}

pub(super) async fn changed(
    from: &Commit,
    to: &Commit,
    deadline: &Deadline,
) -> Result<Vec<(String, String)>, AdvanceComputeError> {
    let mut result = Vec::new();
    let mut stream = from.tree().diff_stream(&to.tree(), &EverythingMatcher);
    while let Some(entry) = stream.next().await {
        deadline.check()?;
        let values = entry.values.map_err(compute_error)?;
        let status = if values.before.as_resolved().is_some_and(Option::is_none) {
            "A"
        } else if values.after.as_resolved().is_some_and(Option::is_none) {
            "D"
        } else {
            "M"
        };
        result.push((
            status.to_string(),
            entry.path.as_internal_file_string().to_string(),
        ));
    }
    Ok(result)
}

pub(super) async fn file_content(
    tree: &MergedTree,
    path: &str,
    deadline: &Deadline,
) -> Result<crate::jj::FileContent, String> {
    let path = RepoPathBuf::from_internal_string(path).map_err(|error| error.to_string())?;
    let value = tree
        .path_value(&path)
        .await
        .map_err(|error| error.to_string())?;
    match value.as_resolved() {
        Some(None) => Ok(crate::jj::FileContent::Absent),
        Some(Some(TreeValue::File { id, .. })) => {
            let bytes = crate::jj::three_way::read_file_bytes(tree.store(), &path, id, || {
                deadline
                    .check()
                    .map_err(|_| "candidate read deadline exhausted".to_string())
            })
            .await?;
            Ok(match String::from_utf8(bytes) {
                Ok(text) => crate::jj::FileContent::Text(text),
                Err(_) => crate::jj::FileContent::Binary,
            })
        }
        Some(Some(_)) => Ok(crate::jj::FileContent::Binary),
        None => Err("path contains a recorded conflict".to_string()),
    }
}

pub(super) async fn diagnostic(
    snapshot: &BranchAdvanceSnapshot,
    merge_base: Option<&Commit>,
    ours: &Commit,
    base: &Commit,
    candidate: &Commit,
    paths: &[String],
    deadline: &Deadline,
) -> Result<crate::jj::ConflictDiagnostic, AdvanceComputeError> {
    let fork = match merge_base {
        Some(merge_base) => Some(merge_base.id().clone()),
        None => crate::best_common_ancestor(snapshot.repo.as_ref(), ours.id(), base.id())
            .map_err(compute_error)?,
    };
    let mut incoming = BTreeMap::new();
    if let Some(fork) = &fork {
        let fork = snapshot
            .repo
            .store()
            .get_commit(fork)
            .map_err(compute_error)?;
        for (status, path) in changed(&fork, base, deadline).await? {
            incoming.insert(path, status);
        }
    }
    for path in paths {
        incoming
            .entry(path.clone())
            .or_insert_with(|| "C".to_string());
    }
    let mut equal = !paths.is_empty();
    for path in paths {
        deadline.check()?;
        let path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        equal &= ours.tree().path_value(&path).await.map_err(compute_error)?
            == base.tree().path_value(&path).await.map_err(compute_error)?;
    }
    Ok(crate::jj::ConflictDiagnostic {
        base: fork.map(|id| id.hex()),
        ours: Some(ours.id().hex()),
        theirs: Some(base.id().hex()),
        conflicted_tip: Some(candidate.id().hex()),
        condition: if equal {
            crate::jj::ConflictCondition::BaseDrift
        } else {
            crate::jj::ConflictCondition::ContentConflict
        },
        incoming: incoming
            .into_iter()
            .map(|(path, status)| {
                let classification = if paths.contains(&path) {
                    crate::jj::IncomingClassification::Conflicting
                } else {
                    crate::jj::IncomingClassification::CleanOnRetry
                };
                crate::jj::IncomingFile {
                    path,
                    status,
                    classification,
                }
            })
            .collect(),
        scaffolding: None,
        validation: None,
        heal_refusal: None,
    })
}

pub(super) async fn heal_refusal_diagnostic(
    snapshot: &BranchAdvanceSnapshot,
    ours: &Commit,
    base: &Commit,
    candidate: &Commit,
    refused: crate::jj::ConflictDiagnostic,
    deadline: &Deadline,
) -> AdvanceComputeError {
    let mut diagnostic =
        match diagnostic(snapshot, None, ours, base, candidate, &[], deadline).await {
            Ok(diagnostic) => diagnostic,
            Err(error) => {
                log::warn!(
                    "the heal refusal for `{}` keeps only its own coordinates: {error}",
                    snapshot.coordinate.branch
                );
                crate::jj::ConflictDiagnostic {
                    base: crate::best_common_ancestor(snapshot.repo.as_ref(), ours.id(), base.id())
                        .ok()
                        .flatten()
                        .map(|fork| fork.hex()),
                    ours: Some(ours.id().hex()),
                    theirs: Some(base.id().hex()),
                    ..crate::jj::ConflictDiagnostic::default()
                }
            }
        };
    diagnostic.condition = crate::jj::ConflictCondition::HealRefused;
    diagnostic.conflicted_tip = refused.conflicted_tip;
    diagnostic.heal_refusal = refused.heal_refusal;
    AdvanceComputeError::HealRefused(Box::new(diagnostic))
}

pub(super) async fn candidate_parse_failures(
    ours: &Commit,
    base: &Commit,
    candidate: &Commit,
    paths: &[String],
    deadline: &Deadline,
) -> Result<Vec<crate::jj::ParseFailure>, AdvanceComputeError> {
    let mut contents = HashMap::new();
    for commit in [ours, base, candidate] {
        for path in paths {
            deadline.check()?;
            contents.insert(
                (commit.id().hex(), path.clone()),
                file_content(&commit.tree(), path, deadline).await,
            );
        }
    }
    deadline.check()?;
    Ok(crate::jj::landing_gate::introduced_parse_failures_with(
        &candidate.id().hex(),
        &[&ours.id().hex(), &base.id().hex()],
        paths,
        |revision, path| {
            contents
                .get(&(revision.to_string(), path.to_string()))
                .cloned()
                .unwrap_or_else(|| Err("unreadable candidate path".to_string()))
        },
    ))
}
