use crate::ancestry::CheckedAncestry as _;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use jj_lib::backend::{CommitId, CopyId, TreeValue};
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::RefName;
use jj_lib::repo::Repo as _;
use jj_lib::repo_path::RepoPathBuf;

use super::budget::{ComputeBudget, Deadline};
use super::compute::BranchAdvanceCandidate;
use super::error::{compute_error, AdvanceComputeError, EvidenceDomain};
use super::evidence::{branch_commits, SOURCE_HISTORY_LIMIT, SQUASH_RECEIPT_LIMIT};
use super::snapshot::{capture_replay, BranchAdvanceSnapshot};

pub enum LandingTreeEdit {
    Rename { from: String, to: String },
    Rewrite { path: String, content: String },
}

pub struct DetachedLanding {
    pub commit: String,
    pub operation: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetachedShape<'a> {
    Squash,
    Head,
    MergeWith(&'a str),
}

#[allow(clippy::too_many_arguments)]
pub fn compute_default_landing(
    jj: &crate::jj::JjEnv,
    store: &Path,
    branch: &str,
    expected_source: &str,
    target: &str,
    message: &str,
    shape: DetachedShape<'_>,
    edits: &[LandingTreeEdit],
) -> Result<DetachedLanding, String> {
    let squash = shape == DetachedShape::Squash;
    let budget = jj
        .operation_deadline
        .map(|deadline| deadline.saturating_duration_since(Instant::now()))
        .unwrap_or(crate::jj::JJ_DEFAULT_TIMEOUT);
    let deadline = Deadline::new(budget, jj.operation_deadline);
    let snapshot = capture_replay(store, branch, target, false)?;
    if snapshot.coordinate.head != expected_source {
        return Err("landing source moved; prepare the landing again".into());
    }
    let source_id = CommitId::try_from_hex(expected_source)
        .ok_or_else(|| "invalid landing source".to_string())?;
    let target_id =
        CommitId::try_from_hex(target).ok_or_else(|| "invalid landing target".to_string())?;
    if !snapshot
        .repo
        .index()
        .checked_is_ancestor(&target_id, &source_id)
        .map_err(|error| error.to_string())?
    {
        return Err("landing source does not contain its exact target".into());
    }
    let second_parent = match shape {
        DetachedShape::MergeWith(second) => {
            let second = CommitId::try_from_hex(second)
                .ok_or_else(|| "invalid landing merge parent".to_string())?;
            if !snapshot
                .repo
                .index()
                .checked_is_ancestor(&second, &source_id)
                .map_err(|error| error.to_string())?
            {
                return Err("landing source does not contain its merge parent".into());
            }
            Some(second)
        }
        DetachedShape::Squash | DetachedShape::Head => None,
    };
    let (repo, head) = if squash && (expected_source != target || !edits.is_empty()) {
        let (candidate, _) = compute_branch_squash(jj, snapshot, message, budget)
            .map_err(|error| error.to_string())?;
        (candidate.snapshot.repo, candidate.head)
    } else {
        let head = snapshot
            .repo
            .store()
            .get_commit(&source_id)
            .map_err(|error| error.to_string())?;
        (snapshot.repo, head)
    };
    futures::executor::block_on(async {
        deadline.check().map_err(|error| error.to_string())?;
        let tree = apply_landing_edits(repo.store(), head.tree(), edits, &|| {
            deadline
                .check()
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
        .await?;
        let mut tx = repo.start_transaction();
        let head = if let Some(second) = second_parent {
            tx.repo_mut()
                .new_commit(vec![target_id.clone(), second], tree)
                .set_description(message)
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())?
        } else if edits.is_empty() {
            head
        } else if squash {
            tx.repo_mut()
                .rewrite_commit(&head)
                .set_tree(tree)
                .set_predecessors(head.store_commit().predecessors.clone())
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())?
        } else {
            tx.repo_mut()
                .new_commit(vec![head.id().clone()], tree)
                .set_description(message)
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())?
        };
        tx.repo_mut()
            .add_head(&head)
            .await
            .map_err(|error| error.to_string())?;
        deadline.check().map_err(|error| error.to_string())?;
        let unpublished = tx
            .write("compute default landing")
            .await
            .map_err(|error| error.to_string())?;
        let result = DetachedLanding {
            commit: head.id().hex(),
            operation: unpublished.operation().id().hex(),
        };
        unpublished.leave_unpublished();
        Ok(result)
    })
}

async fn apply_landing_edits(
    store: &Arc<jj_lib::store::Store>,
    mut tree: MergedTree,
    edits: &[LandingTreeEdit],
    check: &dyn Fn() -> Result<(), String>,
) -> Result<MergedTree, String> {
    for edit in edits {
        check()?;
        let mut builder = MergedTreeBuilder::new(tree.clone());
        match edit {
            LandingTreeEdit::Rename { from, to } => {
                let from = RepoPathBuf::from_internal_string(from.clone())
                    .map_err(|error| error.to_string())?;
                let to = RepoPathBuf::from_internal_string(to.clone())
                    .map_err(|error| error.to_string())?;
                let value = tree
                    .path_value(&from)
                    .await
                    .map_err(|error| error.to_string())?;
                if !value.is_resolved() || value.as_resolved() == Some(&None) {
                    return Err("landing rename source is absent or conflicted".into());
                }
                if tree
                    .path_value(&to)
                    .await
                    .map_err(|error| error.to_string())?
                    .as_resolved()
                    != Some(&None)
                {
                    return Err("landing rename destination already exists".into());
                }
                builder.set_or_remove(from, Merge::absent());
                builder.set_or_remove(to, value);
            }
            LandingTreeEdit::Rewrite { path, content } => {
                let path = RepoPathBuf::from_internal_string(path.clone())
                    .map_err(|error| error.to_string())?;
                let current = tree
                    .path_value(&path)
                    .await
                    .map_err(|error| error.to_string())?;
                let (executable, copy_id) = match current.as_resolved() {
                    Some(Some(TreeValue::File {
                        executable,
                        copy_id,
                        ..
                    })) => (*executable, copy_id.clone()),
                    Some(None) => (false, CopyId::placeholder()),
                    _ => return Err("landing rewrite path is not a regular file".into()),
                };
                let id = store
                    .write_file(&path, &mut futures::io::Cursor::new(content.as_bytes()))
                    .await
                    .map_err(|error| error.to_string())?;
                builder.set_or_remove(
                    path,
                    Merge::resolved(Some(TreeValue::File {
                        id,
                        executable,
                        copy_id,
                    })),
                );
            }
        }
        tree = builder
            .write_tree()
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(tree)
}

pub fn commit_edits_on_new_bookmark(
    store: &Path,
    branch: &str,
    parent: &str,
    message: &str,
    edits: &[LandingTreeEdit],
) -> Result<String, String> {
    if edits.is_empty() {
        return Err(format!("nothing to commit on `{branch}`"));
    }
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        if repo
            .view()
            .get_local_bookmark(RefName::new(branch))
            .is_present()
        {
            return Err(format!("bookmark `{branch}` already exists"));
        }
        let parent_id = CommitId::try_from_hex(parent)
            .ok_or_else(|| format!("`{parent}` is not a commit id"))?;
        let parent = repo
            .store()
            .get_commit(&parent_id)
            .map_err(|error| error.to_string())?;
        let tree = apply_landing_edits(repo.store(), parent.tree(), edits, &|| Ok(())).await?;
        let mut tx = repo.start_transaction();
        let commit = tx
            .repo_mut()
            .new_commit(vec![parent.id().clone()], tree)
            .set_description(message)
            .write()
            .await
            .map_err(|error| error.to_string())?;
        tx.repo_mut().set_local_bookmark_target(
            RefName::new(branch),
            RefTarget::normal(commit.id().clone()),
        );
        tx.commit("commit edits on a new bookmark")
            .await
            .map_err(|error| error.to_string())?;
        Ok(commit.id().hex())
    })
}

pub fn create_bookmark_at_commit(store: &Path, branch: &str, commit: &str) -> Result<(), String> {
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        if repo
            .view()
            .get_local_bookmark(RefName::new(branch))
            .is_present()
        {
            return Err(format!("bookmark `{branch}` already exists"));
        }
        let id = CommitId::try_from_hex(commit)
            .ok_or_else(|| format!("`{commit}` is not a commit id"))?;
        let commit = repo
            .store()
            .get_commit(&id)
            .map_err(|error| error.to_string())?;
        let mut tx = repo.start_transaction();
        tx.repo_mut()
            .add_head(&commit)
            .await
            .map_err(|error| error.to_string())?;
        tx.repo_mut()
            .set_local_bookmark_target(RefName::new(branch), RefTarget::normal(id));
        tx.commit("create bookmark at commit")
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    })
}

pub fn install_default_landing(store: &Path, moves: &[(&str, &str, &str)]) -> Result<(), String> {
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        let mut tx = repo.start_transaction();
        for (name, expected, landing) in moves {
            let current = repo.view().get_local_bookmark(RefName::new(name));
            if current.as_normal().map(|id| id.hex()).as_deref() != Some(*expected) {
                return Err(format!(
                    "landing bookmark `{name}` moved; publication recovery is required"
                ));
            }
            let id = CommitId::try_from_hex(landing)
                .ok_or_else(|| "invalid landing object".to_string())?;
            let commit = repo
                .store()
                .get_commit(&id)
                .map_err(|error| error.to_string())?;
            tx.repo_mut()
                .add_head(&commit)
                .await
                .map_err(|error| error.to_string())?;
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new(name), RefTarget::normal(id));
        }
        tx.commit("install default landing")
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    })
}

pub(in crate::jj) fn compute_branch_squash(
    jj: &crate::jj::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    message: &str,
    budget: impl Into<ComputeBudget>,
) -> Result<(BranchAdvanceCandidate, usize), AdvanceComputeError> {
    let deadline = Deadline::new(budget, jj.operation_deadline);
    deadline.check()?;
    let bounded = deadline.scope(jj);
    let (head, collapsed) = crate::jj::packed_refs::with_packed_refs_patience_for(
        &bounded,
        crate::jj::PackedRefs::JjStore(&snapshot.store),
        "construct branch-only squash",
        || {
            let result = futures::executor::block_on(async {
                deadline.check()?;
                let source = snapshot.repo.store()
                    .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head)
                        .ok_or_else(|| compute_error("invalid squash source"))?)
                    .map_err(compute_error)?;
                let base = snapshot.repo.store()
                    .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base)
                        .ok_or_else(|| compute_error("invalid squash base"))?)
                    .map_err(compute_error)?;
                if !snapshot.repo.index().checked_is_ancestor(base.id(), source.id()).map_err(compute_error)? {
                    return Err(compute_error(format!(
                        "flatten guard: branch `{}` does not descend from dest `{}`; refusing to re-parent a stale tree",
                        snapshot.coordinate.branch, snapshot.coordinate.base,
                    )));
                }
                if base.has_conflict() || source.has_conflict() {
                    return Err(compute_error("squash guard: source and base tips must be conflict-free"));
                }
                let roots = source.tree().trees().await.map_err(compute_error)?;
                deadline.check()?;
                let root = roots.as_resolved()
                    .ok_or_else(|| compute_error("squash guard: source tree is unresolved"))?;
                let mut listing = String::new();
                for entry in root.entries_non_recursive() {
                    deadline.check()?;
                    listing.push_str(entry.name().as_internal_str());
                    listing.push('\n');
                }
                if !cairn_common::conflict_scaffolding::conflict_scaffolding_in_root_listing(&listing).is_empty() {
                    return Err(compute_error("squash guard: source tree contains conflict scaffolding"));
                }
                let commits = branch_commits(snapshot.repo.as_ref(), source.id(), base.id(), &deadline, Some(SOURCE_HISTORY_LIMIT)).await?;
                let collapsed = commits.iter().filter(|commit| commit.has_conflict()).count();
                let mut predecessors = Vec::new();
                let mut seen = HashSet::new();
                for commit in commits.iter().rev() {
                    deadline.check()?;
                    if seen.insert(commit.id().clone()) {
                        predecessors.push(commit.id().clone());
                    }
                }
                for commit in commits.iter().rev() {
                    for predecessor in &commit.store_commit().predecessors {
                        deadline.check()?;
                        if predecessor.hex().len() != snapshot.repo.store().commit_id_length() * 2 {
                            return Err(AdvanceComputeError::UnknownEvidence { commit: predecessor.hex() });
                        }
                        if snapshot.repo.index().has_id(predecessor).map_err(compute_error)?
                            && snapshot.repo.index().checked_is_ancestor(predecessor, base.id()).map_err(compute_error)?
                        {
                            continue;
                        }
                        if seen.insert(predecessor.clone()) {
                            predecessors.push(predecessor.clone());
                        }
                        if predecessors.len() > SQUASH_RECEIPT_LIMIT {
                            return Err(AdvanceComputeError::EvidenceLimit { domain: EvidenceDomain::SquashReceipts, limit: SQUASH_RECEIPT_LIMIT });
                        }
                    }
                }
                if predecessors.len() > SQUASH_RECEIPT_LIMIT {
                    return Err(AdvanceComputeError::EvidenceLimit { domain: EvidenceDomain::SquashReceipts, limit: SQUASH_RECEIPT_LIMIT });
                }
                let mut tx = snapshot.repo.start_transaction();
                let head = tx.repo_mut()
                    .new_commit(vec![base.id().clone()], source.tree())
                    .set_predecessors(predecessors)
                    .set_description(message)
                    .detach().write_hidden().await.map_err(compute_error)?;
                if head.tree_ids() != source.tree_ids() || head.parent_ids() != [base.id().clone()] {
                    return Err(compute_error("flatten footprint guard: squash tree or exact parent changed"));
                }
                deadline.check()?;
                Ok((head, collapsed))
            });
            match result {
                Err(AdvanceComputeError::Repository(error)) if crate::jj::packed_refs_lock_error(&error) => Err(error),
                other => Ok(other),
            }
        },
    ).map_err(compute_error)??;
    deadline.check()?;
    Ok((
        BranchAdvanceCandidate {
            snapshot,
            healing: crate::jj::AncestryHeal {
                tip: head.id().hex(),
                ..Default::default()
            },
            head,
            dropped_commit_ids: Vec::new(),
            stale_regenerable: Vec::new(),
            expires_at: deadline.expires_at,
        },
        collapsed,
    ))
}
