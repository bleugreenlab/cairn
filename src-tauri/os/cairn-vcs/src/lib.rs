//! Repository operations and publication transactions.
//!
//! The public boundary uses filesystem paths and hexadecimal object IDs only.
//! No jj-lib or gix type crosses into `cairn-core`, and this crate never imports
//! `cairn-core` or its database. The `jj` driver shares publication and export
//! contracts with the embedded transactions; hosts supply checkout repair policy.

mod ancestry;
pub mod checkout;
pub mod foreign_push;
pub mod git;
pub mod history;
pub mod init;
pub mod jj;
pub mod parse_gate;
mod repo_cache;

pub use repo_cache::forget_cached_store;

use ancestry::CheckedAncestry as _;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use futures::io::Cursor;
use futures::StreamExt as _;
use jj_lib::backend::{CommitId, CopyId, TreeValue};
use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
use jj_lib::local_working_copy::{LocalWorkingCopy, LocalWorkingCopyFactory};
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::{OperationId, RefTarget};
use jj_lib::ref_name::{RefName, RemoteRefSymbol};
use jj_lib::repo::{ReadonlyRepo, Repo as _, StoreFactories};
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::revset::{SymbolResolver, SymbolResolverExtension};
use jj_lib::settings::UserSettings;
use jj_lib::workspace::{WorkingCopyFactories, Workspace};

/// Fallback identity for a transaction that carries no resolved project
/// identity.
///
/// This is the same identity the CLI-driven seal path writes into the managed jj
/// config, so a commit's provenance never depends on which jj driver produced
/// it. The CLI `JjEnv` reads these constants rather than defining a
/// second copy.
pub const MANAGED_IDENTITY_NAME: &str = "Cairn Agent";
pub const MANAGED_IDENTITY_EMAIL: &str = "agent@cairn.local";

/// The identity stamped on every commit published through this crate, as BOTH
/// author and committer.
///
/// jj takes a new commit's author and committer, and a rewritten commit's
/// committer, straight from its `user.name`/`user.email` settings — which
/// `StackedConfig::with_defaults()` leaves as the EMPTY STRING, because jj's
/// built-in defaults expect a user config file layered on top. An empty
/// committer is not a valid Git signature: it is exported as the literal
/// `JJ_EMPTY_STRING` and `jj git push` refuses the commit outright ("Won't push
/// commit … since it has no author and/or committer set"), which makes the whole
/// branch unpushable. Every jj transaction here therefore layers a real identity
/// over those defaults instead of accepting them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationIdentity {
    pub name: String,
    pub email: String,
}

impl PublicationIdentity {
    pub fn new(name: impl Into<String>, email: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            email: email.into(),
        }
    }
}

/// A local seal, independent of pull-request state.
#[derive(Debug, Clone)]
pub struct SealResult {
    pub sha: String,
    /// How an amend landed, including any conversion to a child commit.
    pub amend_note: Option<String>,
}

/// jj settings for one repository interaction: the built-in defaults with a real
/// identity layered over them.
///
/// Every `UserSettings` in this crate is built here, so the empty-identity
/// default can never be reintroduced by a new call path. A blank name or email
/// is coerced to the managed fallback rather than rejected — an unusable
/// identity must never cost an agent its sealed work, and the fallback is itself
/// a valid, pushable signature.
fn jj_settings(identity: Option<&PublicationIdentity>) -> Result<UserSettings, String> {
    let name = identity
        .map(|identity| identity.name.trim())
        .filter(|name| !name.is_empty())
        .unwrap_or(MANAGED_IDENTITY_NAME);
    let email = identity
        .map(|identity| identity.email.trim())
        .filter(|email| !email.is_empty())
        .unwrap_or(MANAGED_IDENTITY_EMAIL);
    let mut layer = ConfigLayer::empty(ConfigSource::Repo);
    for (key, value) in [
        ("user.name", name),
        ("user.email", email),
        // jj defaults the operation's user to the empty string too, which leaves
        // an embedded transaction anonymous in `jj op log` while every CLI
        // operation beside it names one — the difference that makes a
        // misattributed commit hard to trace back to the path that wrote it.
        ("operation.username", name),
    ] {
        layer
            .set_value(key, value)
            .map_err(|error| format!("set jj setting `{key}`: {error}"))?;
    }

    let mut config = StackedConfig::with_defaults();
    config.add_layer(layer);
    UserSettings::from_config(config).map_err(|error| format!("load jj settings: {error}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoordinateResolutionError {
    Invalid(String),
    Absent {
        coordinate: String,
        diagnostic: String,
    },
    Ambiguous(String),
    /// The coordinate names a local bookmark that jj holds in its conflicted
    /// state: one name, several competing targets, because the local side and
    /// the backing git ref both moved off a common base.
    ///
    /// Distinguished from [`Self::Absent`] because it is REPAIRABLE and
    /// [`Self::Absent`] is not. jj reports it as an ordinary resolution failure
    /// (`Name \`main\` is conflicted`), which is how a repairable condition used
    /// to reach agents as "this branch does not exist" and strand them: every
    /// verb that resolved the name died, including the ones needed to diagnose
    /// it. Callers that can reach the store repair this and retry.
    Conflicted {
        coordinate: String,
        /// The competing commits, so a caller can choose among them (or a
        /// diagnostic can name them) without re-querying.
        targets: Vec<String>,
        /// Why the store's repair left the name conflicted, with a
        /// maintainer's commands. `None` until a repair has been attempted.
        refusal: Option<Box<jj::RepairRefusal>>,
    },
    /// The store's operation log holds several heads that are not ancestors of
    /// one another, even after waiting out any publication in flight (see
    /// [`settled_head_of`]). Each head holds a different bookmark view, so a
    /// symbolic read has no single answer until a writer settles the store; a
    /// read by immutable commit ID is unaffected.
    Unsettled {
        /// The concurrent heads, by full hexadecimal ID, sorted.
        heads: Vec<String>,
    },
    Repository(String),
}

/// One complete path override applied to the authoritative logical head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalTreeMutation {
    pub path: String,
    pub content: Option<Vec<u8>>,
}

/// Build and publish a tree without materializing it in a workspace. The path
/// mutations are ordered, so repeated paths have the same last-write-wins
/// semantics as an ordered MCP write batch.
pub fn publish_logical_mutations(
    repository_path: &Path,
    bookmark: &str,
    expected_head: &str,
    mutations: Vec<LogicalTreeMutation>,
    identity: Option<PublicationIdentity>,
    mode: PublicationMode,
) -> Result<LogicalHeadPublication, String> {
    land_logical_head(
        repository_path,
        bookmark,
        expected_head,
        ProposedTree::Mutations(mutations),
        identity,
        mode,
    )
    .map(|landed| landed.publication)
}

/// Revert one reachable, single-parent commit onto the current logical head.
///
/// The inverse is computed and published under the caller's canonical store
/// lock. Later edits on disjoint paths are preserved; a path changed to a third
/// value refuses the entire operation. Tree values are restored directly, so
/// file modes, symlinks, deletions, and binary contents retain their exact store
/// representation.
pub fn publish_logical_revert(
    repository_path: &Path,
    bookmark: &str,
    expected_head: &str,
    commit: &str,
    identity: Option<PublicationIdentity>,
    description: String,
) -> Result<LogicalHeadPublication, String> {
    land_logical_head(
        repository_path,
        bookmark,
        expected_head,
        ProposedTree::Revert(commit.to_string()),
        identity,
        PublicationMode::Child { description },
    )
    .map(|landed| landed.publication)
}

pub(crate) enum ProposedTree {
    DeltaCommit { commit: String, key: Option<String> },
    Mutations(Vec<LogicalTreeMutation>),
    Revert(String),
}

/// The jj operation attribute a keyed publication records its key under.
pub const PUBLICATION_KEY_ATTRIBUTE: &str = "cairn-publication-key";

/// Atomically publish a complete proposed tree at one runner-owned logical
/// bookmark. The caller serializes repository writers with Cairn's canonical
/// store lock; this boundary reloads the jj operation head and compares the
/// durable bookmark before writing any visible history.
pub fn publish_logical_head(
    repository_path: &Path,
    bookmark: &str,
    expected_head: &str,
    delta_commit: &str,
    identity: Option<PublicationIdentity>,
    mode: PublicationMode,
) -> Result<LogicalHeadPublication, String> {
    publish_logical_head_recorded(
        repository_path,
        bookmark,
        expected_head,
        delta_commit,
        identity,
        mode,
        None,
    )
}

/// [`publish_logical_head`], recording `key` on the landing's own jj
/// operation when one is given.
///
/// The attribute is written by the same transaction that moves the bookmark,
/// so it exists exactly when the landing does: a process that died between
/// the ref moving and recording that it had leaves the answer in the operation
/// log, where [`find_keyed_publication`] reads it.
pub fn publish_logical_head_recorded(
    repository_path: &Path,
    bookmark: &str,
    expected_head: &str,
    delta_commit: &str,
    identity: Option<PublicationIdentity>,
    mode: PublicationMode,
    key: Option<&str>,
) -> Result<LogicalHeadPublication, String> {
    land_logical_head(
        repository_path,
        bookmark,
        expected_head,
        ProposedTree::DeltaCommit {
            commit: delta_commit.to_string(),
            key: key.map(str::to_string),
        },
        identity,
        mode,
    )
    .map(|landed| landed.publication)
}

/// A landed publication and the repository at the operation that landed it.
///
/// The repository is what lets the export leg skip reloading the store: while
/// that operation is still the store's only head, a reload would produce this
/// same view.
pub(crate) struct LandedPublication {
    pub(crate) publication: LogicalHeadPublication,
    pub(crate) repo: Arc<ReadonlyRepo>,
}

/// The one entry every logical-head publication lands through.
pub(crate) fn land_logical_head(
    repository_path: &Path,
    bookmark: &str,
    expected_head: &str,
    proposed_tree: ProposedTree,
    identity: Option<PublicationIdentity>,
    mode: PublicationMode,
) -> Result<LandedPublication, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("start logical-head publication runtime: {error}"))?
        .block_on(publish_logical_head_inner(
            repository_path,
            bookmark,
            expected_head,
            proposed_tree,
            identity,
            mode,
        ))
}

/// The commit a publication recorded under `key` landed on `bookmark`, if one
/// did, read from the store's operation log back to `since_unix_ms`.
///
/// The walk stops at the first operation that ended before `since_unix_ms`,
/// which bounds it by how long the work being asked about has existed rather
/// than by the store's whole history.
pub fn find_keyed_publication(
    repository_path: &Path,
    bookmark: &str,
    key: &str,
    since_unix_ms: i64,
) -> Result<Option<String>, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("start publication lookup runtime: {error}"))?
        .block_on(async {
            let settings = jj_settings(None)?;
            let stores = StoreFactories::default();
            let mut working_copies: WorkingCopyFactories = HashMap::new();
            working_copies.insert(
                LocalWorkingCopy::name().to_string(),
                Box::new(LocalWorkingCopyFactory {}),
            );
            let workspace = Workspace::load(&settings, repository_path, &stores, &working_copies)
                .map_err(|error| {
                format!("load repository for a publication lookup: {error}")
            })?;
            let repo = workspace
                .repo_loader()
                .load_at_head()
                .await
                .map_err(|error| format!("load operation for a publication lookup: {error}"))?;
            let head = repo.operation().clone();
            let operations = jj_lib::op_walk::walk_ancestors(std::slice::from_ref(&head));
            let mut operations = std::pin::pin!(operations);
            while let Some(operation) = operations.next().await {
                let operation =
                    operation.map_err(|error| format!("walk the operation log: {error}"))?;
                let metadata = operation.metadata();
                if metadata.time.end.timestamp.0 < since_unix_ms {
                    break;
                }
                if metadata
                    .attributes
                    .get(PUBLICATION_KEY_ATTRIBUTE)
                    .is_some_and(|recorded| recorded == key)
                {
                    let view = operation
                        .view()
                        .await
                        .map_err(|error| format!("read a publication's view: {error}"))?;
                    return Ok(view
                        .get_local_bookmark(RefName::new(bookmark))
                        .as_normal()
                        .map(|commit| commit.hex()));
                }
            }
            Ok(None)
        })
}

async fn require_clean_logical_tree(
    tree: &jj_lib::merged_tree::MergedTree,
    context: &str,
) -> Result<(), String> {
    if tree.has_conflict() {
        return Err(format!(
            "logical-head publication refused: {context} carries native tree conflicts. \
             Resolve every conflicting path with explicit file mutations or rebuild through cairn:~/rebase; \
             a build or automatic check fix cannot extend a conflict-bearing parent."
        ));
    }
    let roots = tree
        .trees()
        .await
        .map_err(|error| format!("inspect {context}: {error}"))?;
    let root = roots
        .as_resolved()
        .ok_or_else(|| format!("inspect {context}: unresolved tree"))?;
    let scaffolding: Vec<String> = root
        .entries_non_recursive()
        .map(|entry| entry.name().as_internal_str())
        .filter(|name| cairn_common::conflict_scaffolding::is_conflict_scaffolding_entry(name))
        .map(str::to_string)
        .collect();
    if !scaffolding.is_empty() {
        return Err(format!(
            "logical-head publication refused: {context} carries jj conflict scaffolding ({}). \
             No branch was advanced; use cairn:~/rebase to rebuild from clean content.",
            scaffolding.join(", ")
        ));
    }
    Ok(())
}

async fn publish_logical_head_inner(
    repository_path: &Path,
    bookmark: &str,
    expected_head: &str,
    proposed_tree: ProposedTree,
    identity: Option<PublicationIdentity>,
    mode: PublicationMode,
) -> Result<LandedPublication, String> {
    let key = match &proposed_tree {
        ProposedTree::DeltaCommit { key, .. } => key.clone(),
        _ => None,
    };
    if bookmark.trim().is_empty() {
        return Err("logical-head bookmark must not be empty".to_string());
    }

    let expected_id = CommitId::try_from_hex(expected_head)
        .ok_or_else(|| "expected logical head is not a full hexadecimal object ID".to_string())?;
    let settings = jj_settings(identity.as_ref())?;
    let stores = StoreFactories::default();
    let mut working_copies: WorkingCopyFactories = HashMap::new();
    working_copies.insert(
        LocalWorkingCopy::name().to_string(),
        Box::new(LocalWorkingCopyFactory {}),
    );
    let workspace = Workspace::load(&settings, repository_path, &stores, &working_copies)
        .map_err(|error| format!("load logical-head repository: {error}"))?;
    let repo = workspace
        .repo_loader()
        .load_at_head()
        .await
        .map_err(|error| format!("load logical-head operation: {error}"))?;
    let bookmark_name = RefName::new(bookmark);
    let target = repo.view().get_local_bookmark(bookmark_name);
    if target.has_conflict() {
        return Err(format!(
            "logical-head conflict: bookmark `{bookmark}` is conflicted"
        ));
    }
    let actual = target
        .as_normal()
        .ok_or_else(|| format!("logical-head conflict: bookmark `{bookmark}` is absent"))?;
    if actual != &expected_id {
        return Err(format!(
            "logical-head conflict: bookmark `{bookmark}` changed from {expected_head} to {}",
            actual.hex()
        ));
    }
    let head = repo
        .store()
        .get_commit(&expected_id)
        .map_err(|error| format!("read expected logical head: {error}"))?;
    let (tree, affected_paths) = match proposed_tree {
        ProposedTree::DeltaCommit {
            commit: delta_commit,
            ..
        } => {
            require_clean_logical_tree(
                &head.tree(),
                &format!("parent of `{bookmark}` at {expected_head}"),
            )
            .await?;
            let delta_id = CommitId::try_from_hex(&delta_commit)
                .ok_or_else(|| "proposed delta is not a full hexadecimal object ID".to_string())?;
            let delta = repo
                .store()
                .get_commit(&delta_id)
                .map_err(|error| format!("read proposed logical-head tree: {error}"))?;
            if delta.parent_ids() != [expected_id.clone()] {
                return Err(format!(
                    "logical-head delta parent mismatch: expected {expected_head}, got {}",
                    delta
                        .parent_ids()
                        .iter()
                        .map(|id| id.hex())
                        .collect::<Vec<_>>()
                        .join(", ")
                ));
            }
            (delta.tree(), Vec::new())
        }
        ProposedTree::Mutations(mutations) => {
            let base_tree = head.tree();
            let mut builder = MergedTreeBuilder::new(base_tree.clone());
            for mutation in mutations {
                let path = RepoPathBuf::from_internal_string(mutation.path.clone())
                    .map_err(|error| format!("invalid logical-tree path: {error}"))?;
                if path.as_internal_file_string().is_empty() {
                    return Err("logical-tree mutation path must not be empty".to_string());
                }
                let value =
                    match mutation.content {
                        None => Merge::absent(),
                        Some(content) => {
                            let current = base_tree.path_value(&path).await.map_err(|error| {
                                format!("read logical-tree path `{}`: {error}", mutation.path)
                            })?;
                            let (executable, copy_id) = match current.as_resolved() {
                                Some(Some(TreeValue::File {
                                    executable,
                                    copy_id,
                                    ..
                                })) => (*executable, copy_id.clone()),
                                Some(None) => (false, CopyId::placeholder()),
                                Some(Some(_)) => {
                                    return Err(format!(
                                        "logical-tree path `{}` is not a regular file",
                                        mutation.path
                                    ));
                                }
                                // A complete file replacement is also an explicit
                                // conflict resolution. There is no single prior
                                // mode/copy identity to preserve, so use regular
                                // file defaults just as a newly created path does.
                                None => (false, CopyId::placeholder()),
                            };
                            let mut reader = Cursor::new(content);
                            let id = repo.store().write_file(&path, &mut reader).await.map_err(
                                |error| {
                                    format!("write logical-tree file `{}`: {error}", mutation.path)
                                },
                            )?;
                            Merge::resolved(Some(TreeValue::File {
                                id,
                                executable,
                                copy_id,
                            }))
                        }
                    };
                builder.set_or_remove(path, value);
            }
            let tree = builder
                .write_tree()
                .await
                .map_err(|error| format!("write proposed logical tree: {error}"))?;
            (tree, Vec::new())
        }
        ProposedTree::Revert(commit) => {
            if commit.len() != expected_id.hex().len() {
                return Err("revert commit is not a full hexadecimal object ID".to_string());
            }
            let commit_id = CommitId::try_from_hex(&commit)
                .ok_or_else(|| "revert commit is not a full hexadecimal object ID".to_string())?;
            let selected = repo
                .store()
                .get_commit(&commit_id)
                .map_err(|error| format!("read revert commit `{commit}`: {error}"))?;
            if !repo
                .index()
                .checked_is_ancestor(&commit_id, &expected_id)
                .map_err(|error| format!("check revert commit reachability: {error}"))?
            {
                return Err(format!(
                    "revert commit `{commit}` is not reachable from logical head `{expected_head}`"
                ));
            }
            let [parent_id] = selected.parent_ids() else {
                return Err(format!(
                    "revert commit `{commit}` must have exactly one parent (found {})",
                    selected.parent_ids().len()
                ));
            };
            if selected.has_conflict() {
                return Err(format!("revert commit `{commit}` has tree conflicts"));
            }
            let parent = repo
                .store()
                .get_commit(parent_id)
                .map_err(|error| format!("read revert commit parent: {error}"))?;
            if parent.has_conflict() || head.has_conflict() {
                return Err(
                    "logical revert requires conflict-free parent, selected, and head trees"
                        .to_string(),
                );
            }

            let parent_tree = parent.tree();
            let selected_tree = selected.tree();
            let head_tree = head.tree();
            let mut builder = MergedTreeBuilder::new(head_tree.clone());
            let mut changed_paths = Vec::new();
            let mut overlapping_paths = Vec::new();
            let mut diff = parent_tree.diff_stream(&selected_tree, &EverythingMatcher);
            while let Some(entry) = diff.next().await {
                let values = entry
                    .values
                    .map_err(|error| format!("read revert tree difference: {error}"))?;
                let current = head_tree.path_value(&entry.path).await.map_err(|error| {
                    format!(
                        "read current value for revert path `{}`: {error}",
                        entry.path.as_internal_file_string()
                    )
                })?;
                if current == values.after {
                    builder.set_or_remove(entry.path.clone(), values.before);
                    changed_paths.push(entry.path.into_internal_string());
                } else if current != values.before {
                    overlapping_paths.push(entry.path.into_internal_string());
                }
            }
            overlapping_paths.sort();
            if !overlapping_paths.is_empty() {
                return Err(format!(
                    "logical revert overlaps later edits at: {}",
                    overlapping_paths.join(", ")
                ));
            }
            if changed_paths.is_empty() {
                return Err(format!(
                    "revert commit `{commit}` is already unapplied from logical head `{expected_head}`"
                ));
            }
            changed_paths.sort();
            let tree = builder
                .write_tree()
                .await
                .map_err(|error| format!("write proposed revert tree: {error}"))?;
            (tree, changed_paths)
        }
    };

    require_clean_logical_tree(&tree, &format!("proposed head of `{bookmark}`")).await?;
    let mut amend_note = None;
    let mut tx = repo.start_transaction();
    let published = match mode {
        // Both signatures come from `settings` (jj's commit builder stamps the
        // author and committer of a new commit from the same identity), so no
        // per-field override is needed here.
        PublicationMode::Child { description } => tx
            .repo_mut()
            .new_commit(vec![expected_id.clone()], tree.clone())
            .set_description(description)
            .write()
            .await
            .map_err(|error| format!("write logical-head child commit: {error}"))?,
        PublicationMode::Amend => {
            let foreign = repo
                .view()
                .local_bookmarks_for_commit(&expected_id)
                .filter(|(name, target)| {
                    *name != bookmark_name && target.as_normal() == Some(&expected_id)
                })
                .map(|(name, _)| name.as_str().to_string())
                .collect::<Vec<_>>();
            let description = if head.description().trim().is_empty() {
                "amend".to_string()
            } else {
                head.description().to_string()
            };
            amend_note = Some(if foreign.is_empty() {
                "amend converted to a new commit because managed branch history is never rewritten in place".to_string()
            } else {
                format!(
                    "amend converted to a new commit: the previous commit is shared with {}",
                    foreign.join(", ")
                )
            });
            tx.repo_mut()
                .new_commit(vec![expected_id.clone()], tree)
                .set_description(description)
                .write()
                .await
                .map_err(|error| format!("write guarded logical-head amend: {error}"))?
        }
    };
    tx.repo_mut()
        .set_local_bookmark_target(bookmark_name, RefTarget::normal(published.id().clone()));
    if let Some(key) = key {
        tx.set_attribute(PUBLICATION_KEY_ATTRIBUTE.to_string(), key);
    }
    let repo = tx
        .commit(format!("publish logical head `{bookmark}`"))
        .await
        .map_err(|error| format!("commit logical-head publication transaction: {error}"))?;
    Ok(LandedPublication {
        publication: LogicalHeadPublication {
            head: published.id().hex(),
            change_id: published.change_id().to_string(),
            amend_note,
            affected_paths,
        },
        repo,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationMode {
    Child {
        description: String,
    },
    /// Apply amend content as a child commit carrying the previous description.
    /// Managed branch history is never rewritten in place because the repository
    /// view used to detect sharing may be stale.
    Amend,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalHeadPublication {
    pub head: String,
    pub change_id: String,
    pub amend_note: Option<String>,
    /// Paths whose exact prior tree values were restored by a revert.
    /// Empty for ordinary delta and mutation publication.
    pub affected_paths: Vec<String>,
}

/// Re-point a local bookmark at `target`, but only while it still holds exactly
/// the targets the caller observed.
///
/// A CLI `jj bookmark set` resolves the bookmark against whatever operation head
/// it loads, so a decision made from an earlier read is stale by the time it
/// writes, and `--allow-backwards` then moves the bookmark back over any commit
/// published in between. Here the comparison and the write share one repository
/// load. A transaction that commits concurrently with this one and also moves
/// the bookmark is merged by jj into a conflicted bookmark: a loud state that
/// every publication refuses, never a silently dropped commit.
///
/// `observed` is every target the caller read: one commit for an ordinary
/// bookmark, several for a conflicted name.
///
/// Synchronous, like the jj CLI calls beside it. The repository load and the
/// transaction are jj-lib futures that need no tokio reactor (jj-lib drives
/// them with a plain executor itself), so they run on the calling thread: no
/// runtime is built, so none can nest inside the caller's, and no thread is
/// spawned for a worker to park on while it joins.
pub fn repoint_bookmark_if_unchanged(
    repository_path: &Path,
    bookmark: &str,
    observed: &[String],
    target: &str,
    description: &str,
) -> Result<(), String> {
    futures::executor::block_on(repoint_bookmark_if_unchanged_inner(
        repository_path,
        bookmark,
        observed,
        target,
        description,
    ))
}

/// The commits the local bookmark `bookmark` names at the store's current
/// operation head, sorted: one for a settled bookmark, several for a conflicted
/// name, none when it is absent. A pure jj-lib read: no jj command runs, so no
/// working-copy snapshot or operation settle can happen as a side effect.
pub fn local_bookmark_targets(
    repository_path: &Path,
    bookmark: &str,
) -> Result<Vec<String>, String> {
    futures::executor::block_on(async {
        let settled = repo_cache::settled_view(repository_path)
            .await
            .map_err(|error| error.to_string())?;
        let mut targets = settled
            .view
            .get_local_bookmark(RefName::new(bookmark))
            .added_ids()
            .map(|id| id.hex())
            .collect::<Vec<_>>();
        targets.sort();
        targets.dedup();
        Ok(targets)
    })
}

/// `branch@origin` as the store records it: its commit (`None` when absent)
/// and whether it is tracked. A pure jj-lib read at the operation head; a
/// conflicted record is an error, never one of its sides.
pub fn recorded_origin_bookmark(
    repository_path: &Path,
    branch: &str,
) -> Result<(Option<String>, bool), String> {
    futures::executor::block_on(async {
        let settled = repo_cache::settled_view(repository_path)
            .await
            .map_err(|error| error.to_string())?;
        let symbol =
            RefName::new(branch).to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin"));
        let remote = settled.view.get_remote_bookmark(symbol);
        let target = normal_target(&remote.target, branch)?;
        Ok((target, remote.is_tracked()))
    })
}

fn normal_target(target: &RefTarget, branch: &str) -> Result<Option<String>, String> {
    if target.is_absent() {
        return Ok(None);
    }
    target.as_normal().map(|id| Some(id.hex())).ok_or_else(|| {
        format!(
            "`{branch}@origin` is conflicted ({})",
            target
                .added_ids()
                .map(|id| id.hex())
                .collect::<Vec<_>>()
                .join(" and ")
        )
    })
}

/// One record of origin's copy of a branch: the store's `branch@origin` moves
/// from exactly `expected` to `target` (`None` = absent), tracked when present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginRecord {
    pub branch: String,
    pub expected: Option<String>,
    pub target: Option<String>,
    /// Also take the record into the LOCAL bookmark: it moves from exactly
    /// these commits to `target` in the same transaction, and only that branch
    /// is exported to git. One commit is a settled bookmark at it; several are
    /// every version of a conflicted name, which the move settles. `None`
    /// leaves the local bookmark untouched.
    pub advance_local_from: Option<Vec<String>>,
}

/// Write origin records in ONE jj transaction that touches only those refs.
///
/// Each `branch@origin` is set to its target (tracked) or removed, and jj's
/// record of the git ref `refs/remotes/origin/<branch>` is set to match, so a
/// later import sees no change there to fold in. No local bookmark is merged,
/// and none moves unless its record names `advance_local_from` (then it moves
/// by compare-and-swap and only that branch is exported); no other ref is
/// imported or exported: this is the narrow alternative to a whole-store
/// `jj git import` / `jj git export`. Every record is compare-and-swapped against
/// `expected` first; any mismatch refuses the whole transaction. A target
/// commit jj has not seen yet (one just fetched) is imported into the backend
/// and made visible, as an import would. The caller has already written the
/// git refs themselves and holds the store lock.
pub fn record_origin_bookmarks(
    repository_path: &Path,
    records: &[OriginRecord],
    description: &str,
) -> Result<(), OriginRecordError> {
    futures::executor::block_on(async {
        let staged = async {
            let repo = load_repo_at_head(repository_path)
                .await
                .map_err(|error| error.to_string())?;
            let origin = jj_lib::ref_name::RemoteName::new("origin");
            let mut targets = Vec::new();
            for record in records {
                let symbol = RefName::new(&record.branch).to_remote_symbol(origin);
                let current = normal_target(
                    &repo.view().get_remote_bookmark(symbol).target,
                    &record.branch,
                )?;
                if current != record.expected {
                    return Err(format!(
                    "`{}@origin` moved after it was judged (expected {}, now {}); nothing recorded",
                    record.branch,
                    record.expected.as_deref().unwrap_or("<absent>"),
                    current.as_deref().unwrap_or("<absent>")
                ));
                }
                if let Some(expected_local) = &record.advance_local_from {
                    let local = repo.view().get_local_bookmark(RefName::new(&record.branch));
                    let mut now: Vec<String> = local.added_ids().map(|id| id.hex()).collect();
                    now.sort();
                    now.dedup();
                    let mut expected = expected_local.clone();
                    expected.sort();
                    expected.dedup();
                    // One expected commit must be the settled target, never a
                    // side of a conflict that happens to list only it.
                    let unchanged = match expected.as_slice() {
                        [] => false,
                        [one] => local.as_normal().map(|id| id.hex()).as_ref() == Some(one),
                        _ => local.has_conflict() && now == expected,
                    };
                    if !unchanged || record.target.is_none() {
                        return Err(format!(
                            "`{}` moved after it was judged (expected {}, now {}); nothing \
                             recorded",
                            record.branch,
                            expected.join(" and "),
                            if now.is_empty() {
                                "<absent>".to_string()
                            } else {
                                now.join(" and ")
                            }
                        ));
                    }
                }
                targets.push(
                    record
                        .target
                        .as_deref()
                        .map(|hex| {
                            CommitId::try_from_hex(hex)
                                .ok_or_else(|| format!("`{hex}` is not a full commit id"))
                        })
                        .transpose()?,
                );
            }
            let present: Vec<&CommitId> = targets.iter().flatten().collect();
            jj_lib::git::get_git_backend(repo.store())
                .map_err(|error| error.to_string())?
                .import_head_commits(present.iter().copied())
                .map_err(|error| format!("import origin's commits into the store: {error}"))?;
            let mut heads = Vec::new();
            for id in &present {
                heads.push(
                    repo.store()
                        .get_commit(id)
                        .map_err(|error| format!("read origin's commit {}: {error}", id.hex()))?,
                );
            }
            let mut tx = repo.start_transaction();
            tx.repo_mut()
                .add_heads(&heads)
                .await
                .map_err(|error| format!("make origin's commits visible: {error}"))?;
            for (record, target) in records.iter().zip(&targets) {
                let symbol = RefName::new(&record.branch).to_remote_symbol(origin);
                let ref_target = target
                    .clone()
                    .map_or_else(RefTarget::absent, RefTarget::normal);
                let remote = match target {
                    Some(_) => jj_lib::op_store::RemoteRef {
                        target: ref_target.clone(),
                        state: jj_lib::op_store::RemoteRefState::Tracked,
                    },
                    None => jj_lib::op_store::RemoteRef::absent_ref().clone(),
                };
                tx.repo_mut().set_remote_bookmark(symbol, remote);
                let git_ref = format!("refs/remotes/origin/{}", record.branch);
                if record.advance_local_from.is_some() {
                    tx.repo_mut().set_local_bookmark_target(
                        RefName::new(&record.branch),
                        ref_target.clone(),
                    );
                }
                tx.repo_mut()
                    .set_git_ref_target(jj_lib::ref_name::GitRefName::new(&git_ref), ref_target);
            }
            let advanced: Vec<&str> = records
                .iter()
                .filter(|record| record.advance_local_from.is_some())
                .map(|record| record.branch.as_str())
                .collect();
            if !advanced.is_empty() {
                let stats = jj_lib::git::export_some_refs(tx.repo_mut(), |kind, symbol| {
                    matches!(kind, jj_lib::git::GitRefKind::Bookmark)
                        && advanced
                            .iter()
                            .any(|branch| symbol.name == RefName::new(branch))
                })
                .map_err(|error| format!("export {}: {error}", advanced.join(", ")))?;
                if !stats.failed_bookmarks.is_empty() {
                    return Err(format!(
                        "export refused {:?}; nothing recorded",
                        stats.failed_bookmarks
                    ));
                }
            }
            #[cfg(test)]
            if let Some(error) = INJECTED_ORIGIN_EXPORT_FAILURE.lock().unwrap().take() {
                return Err(error);
            }
            Ok::<_, String>(tx)
        };
        let tx = staged.await.map_err(OriginRecordError::BeforeCommit)?;
        commit_origin_record(tx, description).await
    })
}

/// Bring ONE new local bookmark into the store from the `refs/heads/<branch>`
/// git ref the caller wrote at `target`, in one jj transaction that imports
/// only that ref.
///
/// This is the narrow form of `jj git import` for a branch the store is about
/// to own whose commit jj has never seen (one fetched under `refs/cairn/`,
/// which no import reads). jj imports the commit, records the git ref, and
/// creates the bookmark at it; no other ref is imported, no remote is touched,
/// and nothing is exported. A bookmark of that name already in the store
/// refuses the whole transaction, as does an import that lands anywhere but
/// `target`. The caller holds the store lock.
pub fn import_local_bookmark_ref(
    repository_path: &Path,
    branch: &str,
    target: &str,
    description: &str,
) -> Result<(), OriginRecordError> {
    futures::executor::block_on(async {
        let staged = async {
            let repo = load_repo_at_head(repository_path)
                .await
                .map_err(|error| error.to_string())?;
            let existing = repo.view().get_local_bookmark(RefName::new(branch));
            if existing.is_present() {
                return Err(format!(
                    "`{branch}` already exists in the store ({}); nothing imported",
                    existing
                        .added_ids()
                        .map(|id| id.hex())
                        .collect::<Vec<_>>()
                        .join(" and ")
                ));
            }
            let mut tx = repo.start_transaction();
            let options = jj_lib::git::GitImportOptions {
                abandon_unreachable_commits: false,
                record_synthetic_predecessors: false,
                remote_auto_track_bookmarks: HashMap::new(),
            };
            jj_lib::git::import_some_refs(tx.repo_mut(), &options, |kind, symbol| {
                kind == jj_lib::git::GitRefKind::Bookmark
                    && symbol.remote == jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO
                    && symbol.name == RefName::new(branch)
            })
            .await
            .map_err(|error| format!("import refs/heads/{branch}: {error}"))?;
            let imported = tx.repo().view().get_local_bookmark(RefName::new(branch));
            if imported.as_normal().map(|id| id.hex()).as_deref() != Some(target) {
                return Err(format!(
                    "importing refs/heads/{branch} gave the bookmark {}, not {target}; nothing \
                     imported",
                    if imported.is_present() {
                        imported
                            .added_ids()
                            .map(|id| id.hex())
                            .collect::<Vec<_>>()
                            .join(" and ")
                    } else {
                        "<absent>".to_string()
                    }
                ));
            }
            Ok::<_, String>(tx)
        };
        let tx = staged.await.map_err(OriginRecordError::BeforeCommit)?;
        commit_origin_record(tx, description).await
    })
}

/// Move ONE settled local bookmark from exactly `expected` to `target`, a
/// commit the backing repository holds that jj may never have seen (a merge
/// written by `git commit-tree`), in one jj transaction that imports that
/// commit, moves only that bookmark and exports only that branch. No remote
/// record is read or written. A bookmark that is absent, conflicted or
/// anywhere but `expected` refuses the whole transaction. The caller holds
/// the store lock.
pub fn move_local_bookmark(
    repository_path: &Path,
    branch: &str,
    expected: &str,
    target: &str,
    description: &str,
) -> Result<(), OriginRecordError> {
    futures::executor::block_on(async {
        let staged = async {
            let repo = load_repo_at_head(repository_path)
                .await
                .map_err(|error| error.to_string())?;
            let local = repo.view().get_local_bookmark(RefName::new(branch));
            if local.as_normal().map(|id| id.hex()).as_deref() != Some(expected) {
                return Err(format!(
                    "`{branch}` moved after it was judged (expected {expected}, now {}); nothing \
                     recorded",
                    if local.is_present() {
                        local
                            .added_ids()
                            .map(|id| id.hex())
                            .collect::<Vec<_>>()
                            .join(" and ")
                    } else {
                        "<absent>".to_string()
                    }
                ));
            }
            let id = CommitId::try_from_hex(target)
                .ok_or_else(|| format!("`{target}` is not a full commit id"))?;
            jj_lib::git::get_git_backend(repo.store())
                .map_err(|error| error.to_string())?
                .import_head_commits([&id])
                .map_err(|error| format!("import {target} into the store: {error}"))?;
            let commit = repo
                .store()
                .get_commit(&id)
                .map_err(|error| format!("read {target}: {error}"))?;
            let mut tx = repo.start_transaction();
            tx.repo_mut()
                .add_heads(&[commit])
                .await
                .map_err(|error| format!("make {target} visible: {error}"))?;
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new(branch), RefTarget::normal(id));
            let stats = jj_lib::git::export_some_refs(tx.repo_mut(), |kind, symbol| {
                matches!(kind, jj_lib::git::GitRefKind::Bookmark)
                    && symbol.name == RefName::new(branch)
            })
            .map_err(|error| format!("export {branch}: {error}"))?;
            if !stats.failed_bookmarks.is_empty() {
                return Err(format!(
                    "export refused {:?}; nothing recorded",
                    stats.failed_bookmarks
                ));
            }
            Ok::<_, String>(tx)
        };
        let tx = staged.await.map_err(OriginRecordError::BeforeCommit)?;
        commit_origin_record(tx, description).await
    })
}

/// Why [`record_origin_bookmarks`] did not report success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OriginRecordError {
    /// Refused or failed before the commit: nothing in the store changed
    /// (an export the transaction ran may have moved its git ref; the caller
    /// restores it).
    BeforeCommit(String),
    /// The commit itself reported an error. jj writes the operation before it
    /// publishes the operation head, so the record may or may not be visible:
    /// the caller must re-read the store before deciding.
    AtCommit(String),
}

impl std::fmt::Display for OriginRecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BeforeCommit(error) => f.write_str(error),
            Self::AtCommit(error) => write!(
                f,
                "the origin record's commit reported an error, so it may or may not have \
                 committed: {error}"
            ),
        }
    }
}

async fn commit_origin_record(
    tx: jj_lib::transaction::Transaction,
    description: &str,
) -> Result<(), OriginRecordError> {
    if let Some((visible, error)) = take_injected_origin_commit_failure() {
        if visible {
            tx.commit(description.to_string())
                .await
                .map_err(|error| OriginRecordError::AtCommit(error.to_string()))?;
        }
        return Err(OriginRecordError::AtCommit(error));
    }
    tx.commit(description.to_string())
        .await
        .map(|_| ())
        .map_err(|error| OriginRecordError::AtCommit(format!("commit the origin record: {error}")))
}

/// Fail after the origin record has staged its bookmark and exported git refs,
/// but before its transaction commits, so callers must restore both git refs.
#[cfg(test)]
pub(crate) fn inject_origin_record_export_failure(error: &str) {
    *INJECTED_ORIGIN_EXPORT_FAILURE.lock().unwrap() = Some(error.to_string());
}

#[cfg(test)]
static INJECTED_ORIGIN_EXPORT_FAILURE: std::sync::Mutex<Option<String>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
static INJECTED_ORIGIN_COMMIT_FAILURE: std::sync::Mutex<Option<(bool, String)>> =
    std::sync::Mutex::new(None);

/// Make the next origin record's commit report `error`, after committing when
/// `visible` (the operation landed) or instead of it.
#[cfg(test)]
pub(crate) fn inject_origin_record_commit_failure(visible: bool, error: &str) {
    *INJECTED_ORIGIN_COMMIT_FAILURE.lock().unwrap() = Some((visible, error.to_string()));
}

#[cfg(test)]
fn take_injected_origin_commit_failure() -> Option<(bool, String)> {
    INJECTED_ORIGIN_COMMIT_FAILURE.lock().unwrap().take()
}

#[cfg(not(test))]
fn take_injected_origin_commit_failure() -> Option<(bool, String)> {
    None
}

async fn repoint_bookmark_if_unchanged_inner(
    repository_path: &Path,
    bookmark: &str,
    observed: &[String],
    target: &str,
    description: &str,
) -> Result<(), String> {
    let target_id = CommitId::try_from_hex(target)
        .ok_or_else(|| format!("bookmark target `{target}` is not a full hexadecimal object ID"))?;
    let repo = load_repo_at_head(repository_path)
        .await
        .map_err(|error| error.to_string())?;
    let name = RefName::new(bookmark);
    let mut current = repo
        .view()
        .get_local_bookmark(name)
        .added_ids()
        .map(|id| id.hex())
        .collect::<Vec<_>>();
    current.sort();
    current.dedup();
    let mut expected = observed
        .iter()
        .map(|id| id.trim().to_ascii_lowercase())
        .collect::<Vec<_>>();
    expected.sort();
    expected.dedup();
    if current != expected {
        let render = |ids: &[String]| match ids {
            [] => "<absent>".to_string(),
            ids => ids.join(" and "),
        };
        return Err(format!(
            "bookmark `{bookmark}` moved after it was read (read {}, now {}), so it was not \
             re-pointed to {target}",
            render(&expected),
            render(&current)
        ));
    }
    repo.store()
        .get_commit(&target_id)
        .map_err(|error| format!("read bookmark target `{target}`: {error}"))?;
    let mut tx = repo.start_transaction();
    tx.repo_mut()
        .set_local_bookmark_target(name, RefTarget::normal(target_id));
    tx.commit(description.to_string())
        .await
        .map_err(|error| format!("commit bookmark re-point of `{bookmark}`: {error}"))?;
    Ok(())
}

/// One local bookmark's target in a view, as hexadecimal commit ids: what it
/// adds and, for a conflicted name, what it removes. A normal bookmark adds
/// exactly one commit and removes none; an absent one does neither.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct BookmarkState {
    pub added: Vec<String>,
    pub removed: Vec<String>,
}

impl BookmarkState {
    fn of(target: &RefTarget) -> Self {
        let mut added: Vec<String> = target.added_ids().map(|id| id.hex()).collect();
        let mut removed: Vec<String> = target.removed_ids().map(|id| id.hex()).collect();
        added.sort();
        removed.sort();
        Self { added, removed }
    }

    pub fn normal(commit: &str) -> Self {
        Self {
            added: vec![commit.trim().to_ascii_lowercase()],
            removed: Vec::new(),
        }
    }

    pub fn is_absent(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }

    /// The commit an ordinary bookmark names; `None` when absent or conflicted.
    pub fn commit(&self) -> Option<&str> {
        match (self.added.as_slice(), self.removed.is_empty()) {
            ([commit], true) => Some(commit),
            _ => None,
        }
    }

    pub fn is_conflicted(&self) -> bool {
        !self.is_absent() && self.commit().is_none()
    }
}

impl std::fmt::Display for BookmarkState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.is_absent() {
            return f.write_str("<absent>");
        }
        if let Some(commit) = self.commit() {
            return f.write_str(commit);
        }
        write!(
            f,
            "conflicted(+{} -{})",
            self.added.join("+"),
            self.removed.join("-")
        )
    }
}

/// Every local bookmark of a store at one operation, read in process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalBookmarkView {
    pub operation_id: String,
    pub bookmarks: std::collections::BTreeMap<String, BookmarkState>,
}

impl LocalBookmarkView {
    pub fn state(&self, bookmark: &str) -> BookmarkState {
        self.bookmarks.get(bookmark).cloned().unwrap_or_default()
    }
}

/// Read a store's operation id and every local bookmark target in one
/// repository load, with no subprocess.
///
/// Used where a rollback needs the local view and cannot spend a subprocess on
/// it: before a budgeted mutation (the snapshot a failed undo is compared
/// against) and after one fails (what the failure left). A failed read is an
/// error, never an empty view.
pub fn read_local_bookmark_view(repository_path: &Path) -> Result<LocalBookmarkView, String> {
    futures::executor::block_on(async {
        let settled = repo_cache::settled_view(repository_path)
            .await
            .map_err(|error| format!("load the store view: {error}"))?;
        Ok(LocalBookmarkView {
            operation_id: settled.operation.id().hex(),
            bookmarks: settled
                .view
                .local_bookmarks()
                .map(|(name, target)| (name.as_str().to_string(), BookmarkState::of(target)))
                .collect(),
        })
    })
}

/// Put one recorded bookmark back where a failed attempt found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedBookmarkRestore {
    pub bookmark: String,
    /// Where the bookmark stood before the attempt: absent, or one commit.
    pub target: BookmarkState,
    /// The only states the repair may replace. Anything else is a movement
    /// nobody recorded, and belongs to whoever made it.
    pub replaceable: Vec<BookmarkState>,
    /// The host has established that this branch was merged, is no longer held,
    /// and its recorded Git head is now absent. Observe that deletion before
    /// restoring the saved head with an expected-absent Git update.
    pub recreate_missing_git_head: bool,
}

/// What [`restore_recorded_bookmarks`] committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedRestoreOutcome {
    pub operation_id: String,
    /// Recorded bookmarks whose `refs/heads/*` the scoped export could not
    /// move, with jj's reason. Empty when every ref followed.
    pub export_failures: Vec<String>,
}

/// Compare-and-swap each recorded bookmark back to its saved target, and export
/// exactly those bookmarks to Git, in one transaction on the CURRENT view.
///
/// Nothing else in the view is touched: no historical operation is restored,
/// no commit is rebased or abandoned, and remote-tracking bookmarks are left
/// alone. The whole repair is refused before writing anything when any recorded
/// bookmark holds a state outside its `replaceable` set, so work committed
/// after the failure is never overwritten. For host-attested merged branches
/// whose Git heads were retired, observe only their @git deletions before
/// restoring the original targets. This needs no ancestry claim about squash
/// merges, and a Git head that reappears cannot be overwritten.
///
/// The export is jj's own, filtered to the recorded names: each Git ref moves
/// only from the value jj last exported for it (an expected-old-value update),
/// and jj's record of the Git ref is updated with it, so a later ordinary export
/// sees no difference to re-export. A ref Git moved by itself is reported in
/// [`ScopedRestoreOutcome::export_failures`] rather than overwritten. The
/// transaction is committed even then, so the bookmarks that did export are
/// recorded truthfully and a retry starts from the real state.
pub fn restore_recorded_bookmarks(
    repository_path: &Path,
    restores: &[RecordedBookmarkRestore],
    description: &str,
) -> Result<ScopedRestoreOutcome, String> {
    futures::executor::block_on(async {
        let repo = load_repo_at_head(repository_path)
            .await
            .map_err(|error| format!("load the store view: {error}"))?;
        let mut moved = Vec::new();
        for restore in restores {
            if restore.target.is_conflicted() {
                return Err(format!(
                    "bookmark `{}` was conflicted before the attempt ({}); a conflicted \
                     position is not restored automatically",
                    restore.bookmark, restore.target
                ));
            }
            if let Some(commit) = restore.target.commit() {
                let id = CommitId::try_from_hex(commit).ok_or_else(|| {
                    format!("recorded target `{commit}` is not a full hexadecimal object ID")
                })?;
                repo.store()
                    .get_commit(&id)
                    .map_err(|error| format!("read recorded target `{commit}`: {error}"))?;
            }
            let current = BookmarkState::of(
                repo.view()
                    .get_local_bookmark(RefName::new(&restore.bookmark)),
            );
            if restore.recreate_missing_git_head && restore.target.commit().is_none() {
                return Err(format!(
                    "cannot recreate `{}` without a normal saved target",
                    restore.bookmark
                ));
            }
            if restore.recreate_missing_git_head && current != restore.target {
                return Err(format!(
                    "cannot recreate `{}`: its local bookmark no longer holds the saved target",
                    restore.bookmark
                ));
            }
            if current != restore.target && !restore.replaceable.contains(&current) {
                moved.push(format!(
                    "`{}` is at {current}, which this recovery did not record",
                    restore.bookmark
                ));
            }
        }
        if !moved.is_empty() {
            return Err(format!(
                "targeted repair refused before writing anything: {}",
                moved.join("; ")
            ));
        }
        let retired: std::collections::BTreeSet<&str> = restores
            .iter()
            .filter(|restore| restore.recreate_missing_git_head)
            .map(|restore| restore.bookmark.as_str())
            .collect();
        let heads = jj::backing_branch_heads(repository_path)?;
        if let Some(name) = retired.iter().find(|name| heads.contains_key(**name)) {
            return Err(format!(
                "retirement of `{name}` refused: its Git head is present"
            ));
        }
        let mut tx = repo.start_transaction();
        if !retired.is_empty() {
            // Observe only the attested missing heads, including their @git state.
            // Never import another recovery's refs or abandon historical work.
            let options = jj_lib::git::GitImportOptions {
                abandon_unreachable_commits: false,
                record_synthetic_predecessors: false,
                remote_auto_track_bookmarks: HashMap::new(),
            };
            jj_lib::git::import_some_refs(tx.repo_mut(), &options, |kind, symbol| {
                matches!(kind, jj_lib::git::GitRefKind::Bookmark)
                    && symbol.remote == jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO
                    && retired.contains(symbol.name.as_str())
            })
            .await
            .map_err(|error| format!("observe retired Git heads: {error}"))?;
            let heads = jj::backing_branch_heads(repository_path)?;
            if let Some(name) = retired.iter().find(|name| heads.contains_key(**name)) {
                return Err(format!(
                    "retirement of `{name}` refused: its Git head reappeared"
                ));
            }
        }
        for restore in restores {
            let target = match restore.target.commit() {
                Some(commit) => {
                    RefTarget::normal(CommitId::try_from_hex(commit).expect("validated above"))
                }
                None => RefTarget::absent(),
            };
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new(&restore.bookmark), target);
        }
        let names: std::collections::BTreeSet<&str> = restores
            .iter()
            .map(|restore| restore.bookmark.as_str())
            .collect();
        let stats = jj_lib::git::export_some_refs(tx.repo_mut(), |kind, symbol| {
            matches!(kind, jj_lib::git::GitRefKind::Bookmark)
                && symbol.remote == jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO
                && names.contains(symbol.name.as_str())
        })
        .map_err(|error| format!("scoped git export: {error}"))?;
        let export_failures = stats
            .failed_bookmarks
            .iter()
            .map(|(symbol, reason)| format!("`{}`: {reason}", symbol.name.as_str()))
            .collect();
        let committed = tx
            .commit(description.to_string())
            .await
            .map_err(|error| format!("commit targeted repair: {error}"))?;
        Ok(ScopedRestoreOutcome {
            operation_id: committed.operation().id().hex(),
            export_failures,
        })
    })
}

impl std::fmt::Display for CoordinateResolutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(value) => write!(f, "invalid revision coordinate {value:?}"),
            Self::Absent {
                coordinate,
                diagnostic,
            } => {
                write!(
                    f,
                    "revision coordinate {coordinate:?} did not resolve: {diagnostic}"
                )
            }
            Self::Ambiguous(value) => write!(f, "revision coordinate {value:?} is ambiguous"),
            Self::Conflicted {
                coordinate,
                targets,
                ..
            } => write!(
                f,
                "revision coordinate {coordinate:?} has several competing targets ({})",
                targets.join(", ")
            ),
            Self::Unsettled { heads } => write!(
                f,
                "the store has {} concurrent operation heads ({}); literal inspection requires \
                 one settled operation and does not reconcile them",
                heads.len(),
                heads.join(", ")
            ),
            Self::Repository(diagnostic) => write!(f, "load jj repository: {diagnostic}"),
        }
    }
}

impl std::error::Error for CoordinateResolutionError {}

impl repo_cache::ReadError for CoordinateResolutionError {
    fn unavailable(diagnostic: String) -> Self {
        Self::Repository(diagnostic)
    }

    fn repository_diagnostic(&self) -> Option<&str> {
        match self {
            Self::Repository(diagnostic) => Some(diagnostic),
            _ => None,
        }
    }
}

/// `error` and each of its sources, joined by `": "`. jj's errors keep the
/// cause out of their own message (a failed object read says only which
/// object), so a diagnostic rendered with `Display` alone hides why. A source
/// whose text the message already carries is skipped rather than repeated.
pub(crate) fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut rendered = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        if !text.is_empty() && !rendered.contains(&text) {
            rendered.push_str(": ");
            rendered.push_str(&text);
        }
        source = cause.source();
    }
    rendered
}

/// Resolve one user coordinate against the repository's current operation head.
///
/// SymbolResolver implements jj's native exact local/remote bookmark and
/// unambiguous commit/change-ID prefix semantics. This path performs no command
/// execution and returns no jj-lib type.
pub async fn resolve_coordinate(
    repository_path: &Path,
    coordinate: &str,
) -> Result<String, CoordinateResolutionError> {
    let coordinate = coordinate.trim();
    if coordinate.is_empty() {
        return Err(CoordinateResolutionError::Invalid(coordinate.to_string()));
    }
    // jj-lib futures are not Send, so the resolution runs to completion on a
    // dedicated thread; the future this function returns stays Send. jj-lib's
    // reads need no Tokio reactor, so a plain executor drives them.
    let repository_path = repository_path.to_path_buf();
    let coordinate = coordinate.to_string();
    tokio::task::spawn_blocking(move || {
        let (path, coordinate) = (&repository_path, &coordinate);
        futures::executor::block_on(repo_cache::read_with_retry(path, move |store| async move {
            resolve_coordinate_inner(&store, path, coordinate).await
        }))
    })
    .await
    .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?
}

async fn resolve_coordinate_inner(
    cached: &repo_cache::CachedStore,
    repository_path: &Path,
    coordinate: &str,
) -> Result<String, CoordinateResolutionError> {
    if let Some(id) = CommitId::try_from_hex(coordinate) {
        let store = cached.loader().store();
        if coordinate.len() == store.commit_id_length() * 2 {
            // An exact object does not depend on a bookmark or operation head.
            return store
                .get_commit(&id)
                .map(|commit| commit.id().hex())
                .map_err(|error| match error {
                    jj_lib::backend::BackendError::ObjectNotFound { .. } => {
                        CoordinateResolutionError::Absent {
                            coordinate: coordinate.to_string(),
                            diagnostic: error_chain(&error),
                        }
                    }
                    _ => CoordinateResolutionError::Repository(error_chain(&error)),
                });
        }
    }
    // A name the view answers needs no index, which is what keeps bookmark
    // resolution cheap on a store whose operation head moves often.
    let settled = cached.settled_view(repository_path).await?;
    if let Some(answer) = resolve_from_view(&settled.view, coordinate) {
        return answer.map(|id| id.hex());
    }
    let repo = cached.settled_repo(repository_path).await?;
    resolve_symbol_at(&repo, coordinate).map(|id| id.hex())
}

/// What a read surface needs to say about the commit it served: when that
/// commit was made, and whether it already contains another commit (typically
/// origin's last observed tip).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitStamp {
    /// Committer timestamp, in seconds since the Unix epoch.
    pub committed_at: i64,
    /// Whether the stamped commit is, or descends from, the commit `contains`
    /// named. `Some(false)` when that commit is not in the store at all, since
    /// a commit the store has never seen cannot be in what it served. `None`
    /// when nothing was asked, the id was not a commit id, or the stamped
    /// commit is readable but not yet imported into the store's index.
    pub contains: Option<bool>,
}

/// Stamp `commit_id` with its committer time and, optionally, whether it
/// contains `contains`, from one repository load. Read-only and fetch-free: it
/// reports what the store already holds and never asks a remote.
pub async fn commit_stamp(
    repository_path: &Path,
    commit_id: &str,
    contains: Option<&str>,
) -> Result<CommitStamp, CoordinateResolutionError> {
    let repository_path = repository_path.to_path_buf();
    let commit_id = commit_id.trim().to_string();
    let contains = contains.map(|id| id.trim().to_string());
    tokio::task::spawn_blocking(move || {
        let (path, commit_id, contains) = (&repository_path, &commit_id, &contains);
        futures::executor::block_on(repo_cache::read_with_retry(path, move |store| async move {
            let repo = store.settled_repo(path).await?;
            let id = CommitId::try_from_hex(commit_id)
                .ok_or_else(|| CoordinateResolutionError::Invalid(commit_id.clone()))?;
            let commit = repo.store().get_commit(&id).map_err(|error| match error {
                jj_lib::backend::BackendError::ReadObject { .. } => {
                    CoordinateResolutionError::Repository(error_chain(&error))
                }
                _ => CoordinateResolutionError::Absent {
                    coordinate: commit_id.clone(),
                    diagnostic: error_chain(&error),
                },
            })?;
            let committed_at = commit.committer().timestamp.timestamp.0.div_euclid(1000);
            let contains = match contains.as_deref().map(CommitId::try_from_hex) {
                None | Some(None) => None,
                Some(Some(ancestor)) if ancestor == id => Some(true),
                // The stamped commit itself can be readable from Git yet
                // absent from the index (see `ancestry`): nothing is known
                // about what it contains until an import adds it. Once it is
                // indexed, so is every ancestor, so an `ancestor` the index
                // lacks is genuinely not contained.
                Some(Some(ancestor)) => match repo.index().checked_is_ancestor(&ancestor, &id) {
                    Ok(contains) => Some(contains),
                    Err(ancestry::AncestryError::NotIndexed(missing)) if missing == id => None,
                    Err(_) => Some(false),
                },
            };
            Ok(CommitStamp {
                committed_at,
                contains,
            })
        }))
    })
    .await
    .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?
}

/// The coordinates and divergence state needed before preparing a bookmark,
/// answered by one read of the store at its operation head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookmarkPrecheck {
    /// What the rebase destination resolves to. `None` when this read could not
    /// resolve it as a symbol, which the caller treats as "ask the CLI".
    pub destination: Option<String>,
    /// The bookmark's single local target. `None` when it is absent or its name
    /// is conflicted.
    pub tip: Option<String>,
    /// The local name holds several competing targets.
    pub name_conflicted: bool,
    /// The tip's change has more than one visible commit.
    pub divergent: bool,
}

impl BookmarkPrecheck {
    /// Neither repair applies: the tip read here is the tip the rebase sees.
    pub fn is_settled(&self) -> bool {
        !self.name_conflicted && !self.divergent
    }
}

/// Read [`BookmarkPrecheck`] for `branch`, and resolve `destination`, from one
/// repository load and no subprocess.
///
/// Reading these coordinates together avoids subprocess probes for the
/// destination, conflicted name, tip, change id, and visible twins.
/// Read-only; a conflicted or divergent answer sends the caller to the existing
/// repair commands, which do the writing.
pub async fn bookmark_precheck(
    repository_path: &Path,
    destination: &str,
    branch: &str,
) -> Result<BookmarkPrecheck, CoordinateResolutionError> {
    let repository_path = repository_path.to_path_buf();
    let destination = destination.trim().to_string();
    let branch = branch.to_string();
    tokio::task::spawn_blocking(move || {
        let (path, destination, branch) = (&repository_path, &destination, &branch);
        futures::executor::block_on(repo_cache::read_with_retry(path, move |store| async move {
            let repo = store.settled_repo(path).await?;
            Ok(precheck_at(&repo, destination, branch))
        }))
    })
    .await
    .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?
}

fn precheck_at(repo: &ReadonlyRepo, destination: &str, branch: &str) -> BookmarkPrecheck {
    let destination = resolve_symbol_at(repo, destination).ok().map(|id| id.hex());
    let target = repo.view().get_local_bookmark(RefName::new(branch));
    if target.has_conflict() {
        return BookmarkPrecheck {
            destination,
            tip: None,
            name_conflicted: true,
            divergent: false,
        };
    }
    let Some(tip) = target.as_normal().cloned() else {
        return BookmarkPrecheck {
            destination,
            tip: None,
            name_conflicted: false,
            divergent: false,
        };
    };
    // An unreadable commit or index answer is reported as divergent so the
    // caller runs the CLI probe instead of trusting a guess.
    let divergent = jj::branch_tip_divergent(repo, branch, &tip).unwrap_or(true);
    BookmarkPrecheck {
        destination,
        tip: Some(tip.hex()),
        name_conflicted: false,
        divergent,
    }
}

/// Load a store's workspace through the crate's one settings seam, for the
/// maintenance pass that rewrites its operation log.
pub(crate) fn load_workspace(repository_path: &Path) -> Result<Workspace, String> {
    let settings = jj_settings(None)?;
    let stores = StoreFactories::default();
    let mut working_copies: WorkingCopyFactories = HashMap::new();
    working_copies.insert(
        LocalWorkingCopy::name().to_string(),
        Box::new(LocalWorkingCopyFactory {}),
    );
    Workspace::load(&settings, repository_path, &stores, &working_copies).map_err(|error| {
        format!(
            "load the jj store at {}: {error}",
            repository_path.display()
        )
    })
}

/// The store's operation log as one read-only observation.
///
/// jj records concurrent writers as several operation heads and merges them,
/// writing the merge as a new operation, the next time any command loads the
/// repository at its head. That includes `jj log`, `jj bookmark list` and
/// `jj op log`, with or without `--ignore-working-copy` (verified against jj
/// 0.42), so no CLI query can observe a split log without ending it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettledOperation {
    /// Exactly one operation head, by full hexadecimal ID. Every read pinned to
    /// it sees one immutable view.
    Single(String),
    /// Concurrent operation heads a reader may not merge, sorted. Each holds a
    /// different bookmark view, so a symbolic read has no single answer.
    Split(Vec<String>),
}

/// Read the store's operation heads in process, without running jj and so
/// without settling a split log. The one rule for "settled" is
/// [`settled_head_of`], which [`load_repo_at_head`] shares.
pub fn settled_operation(repository_path: &Path) -> Result<SettledOperation, String> {
    let store = repo_cache::store(repository_path)?;
    let heads = futures::executor::block_on(settled_head_of(
        store.repo_path(),
        store.loader(),
        AncestorHeads::Prune,
    ))
    .map_err(|error| {
        format!(
            "read the operation heads of {}: {error}",
            repository_path.display()
        )
    })?;
    Ok(match heads {
        OperationHeads::Settled(operation) => SettledOperation::Single(operation.id().hex()),
        OperationHeads::Split(heads) => {
            log_split(repository_path, &heads);
            SettledOperation::Split(heads)
        }
    })
}

/// Cairn's own publications are serialized by its store writer lock, so they
/// cannot leave concurrent heads; one that survives the wait means some writer
/// ran outside that lock (a `jj` command in a shell, say) and is worth finding.
fn log_split(repository_path: &Path, heads: &[String]) {
    log::error!(
        "the jj store at {} has {} concurrent operation heads ({}) that no writer has merged; \
         symbolic reads refuse until one does",
        repository_path.display(),
        heads.len(),
        heads.join(", ")
    );
}

/// One operation head whose index holds every commit in `commits`, for a read
/// addressed only by immutable commit IDs.
///
/// Such a read needs no bookmark view, so a split log does not refuse it: any
/// operation that indexes the commits answers identically. A commit a later
/// operation hid (a candidate built and undone, say) stays in the index of
/// every descendant operation, so it remains readable here. Heads are tried in
/// sorted order and nothing is written.
pub fn operation_indexing(repository_path: &Path, commits: &[&str]) -> Result<String, String> {
    let ids = commits
        .iter()
        .map(|hex| {
            CommitId::try_from_hex(hex)
                .filter(|_| !hex.is_empty())
                .ok_or_else(|| format!("`{hex}` is not a hexadecimal commit ID"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    futures::executor::block_on(async {
        let store = repo_cache::store(repository_path)?;
        let loader = store.loader();
        let mut heads = loader
            .op_heads_store()
            .get_op_heads()
            .await
            .map_err(|error| error.to_string())?;
        heads.sort();
        let only = heads.len() == 1;
        for head in &heads {
            let operation = loader
                .load_operation(head)
                .await
                .map_err(|error| error.to_string())?;
            let repo = store.repo_at(&operation, only).await?;
            let mut indexes_all = true;
            for id in &ids {
                if !repo.index().has_id(id).map_err(|error| error.to_string())? {
                    indexes_all = false;
                    break;
                }
            }
            if indexes_all {
                return Ok(head.hex());
            }
        }
        Err(format!(
            "none of the {} operation heads of {} indexes every commit of [{}]",
            heads.len(),
            repository_path.display(),
            commits.join(", ")
        ))
    })
}

/// What a literal reader finds at the store's operation heads.
pub(crate) enum OperationHeads {
    /// The one operation every symbolic read in this pass answers from.
    Settled(jj_lib::operation::Operation),
    /// Concurrent heads no writer has merged yet, by full hexadecimal ID,
    /// sorted. Only a writer may combine them.
    Split(Vec<String>),
}

/// Whether a head that is an ancestor of another head counts as settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AncestorHeads {
    /// Answer from the descendant, as jj itself would. Right for every reader.
    Prune,
    /// Refuse. For a pass that rewrites the operation log, which must not
    /// leave a stale head file naming an operation it removed.
    Keep,
}

/// The store's one settled operation head: the single place this crate decides
/// whether the operation log is settled, without writing anything.
///
/// jj publishes an operation by writing the new head file and then removing
/// its parent's, both under the op-heads lock, so an unlocked listing can see
/// the parent and the child together, or neither. jj's own `resolve_op_heads`
/// answers that by taking the lock, re-reading, and dropping heads that are
/// ancestors of other heads (a writer that died between the two steps leaves
/// one), and only then merging. A reader must never merge, which would write
/// an operation and publish a view nobody judged; the first two steps write
/// nothing, so this does exactly those.
///
/// The fallback listing and the ancestry walk run under the same lock a
/// publication holds, so the listing is a stable snapshot: no publication is
/// half done inside it, and a second publication cannot start between the
/// wait and the read. The lock is jj's own `FileLock` on the file
/// `SimpleOpHeadsStore::lock` uses (`op_heads/heads/lock` under `repo_path`),
/// taken directly because the guard `OpHeadsStore::lock` returns is not
/// `Send`, and holding it across an await would make every async resolver
/// non-`Send`; `FileLock` is. Writers hold it for two filesystem calls, so a
/// reader waits microseconds. A stale ancestor head is left in place for the
/// next writer, whose own resolution removes it. Taking the lock creates and
/// removes jj's lock file, which is lock bookkeeping, not an operation or a
/// view.
pub(crate) async fn settled_head_of(
    repo_path: &Path,
    loader: &jj_lib::repo::RepoLoader,
    ancestors: AncestorHeads,
) -> Result<OperationHeads, String> {
    let store = loader.op_heads_store();
    // An unlocked listing can be empty mid-publication ("no head operation");
    // that is "not exactly one", not a fault, so it falls through to the lock.
    if let Ok(heads) = store.get_op_heads().await {
        if let [head] = heads.as_slice() {
            return load_operation(loader, head)
                .await
                .map(OperationHeads::Settled);
        }
    }
    if store
        .downcast_ref::<jj_lib::simple_op_heads_store::SimpleOpHeadsStore>()
        .is_none()
    {
        return Err(format!(
            "the store's operation heads are kept by `{}`, whose lock a reader cannot take",
            store.name()
        ));
    }
    let lock_path = repo_path.join("op_heads").join("heads").join("lock");
    let _lock = jj_lib::lock::FileLock::lock(lock_path)
        .map_err(|error| format!("take the operation-heads lock: {error}"))?;
    #[cfg(test)]
    tests::after_op_heads_lock();
    let heads = store
        .get_op_heads()
        .await
        .map_err(|error| format!("read the operation heads: {error}"))?;
    if let [head] = heads.as_slice() {
        return load_operation(loader, head)
            .await
            .map(OperationHeads::Settled);
    }
    let mut remaining = match ancestors {
        AncestorHeads::Keep => heads,
        AncestorHeads::Prune => {
            let mut operations = Vec::with_capacity(heads.len());
            for head in &heads {
                operations.push(load_operation(loader, head).await?);
            }
            let mut descendants = jj_lib::dag_walk_async::heads(
                operations,
                |operation: &jj_lib::operation::Operation| operation.id().clone(),
                async |operation: &jj_lib::operation::Operation| operation.parents().await,
            )
            .await
            .map_err(|error| format!("walk the operation heads' ancestry: {error}"))?;
            if descendants.len() == 1 {
                let operation = descendants.drain().next().expect("one descendant");
                return Ok(OperationHeads::Settled(operation));
            }
            descendants
                .iter()
                .map(|operation| operation.id().clone())
                .collect()
        }
    };
    remaining.sort();
    Ok(OperationHeads::Split(
        remaining.iter().map(|head| head.hex()).collect(),
    ))
}

async fn load_operation(
    loader: &jj_lib::repo::RepoLoader,
    head: &OperationId,
) -> Result<jj_lib::operation::Operation, String> {
    loader
        .load_operation(head)
        .await
        .map_err(|error| format!("load operation {}: {error}", head.hex()))
}

/// Build an immutable, unpublished import candidate at an exact source operation.
/// This worker must never load/merge operation heads or publish a view: its
/// caller may stop waiting at the deadline while immutable object work finishes.
pub(crate) fn prepare_git_import_preserving_bookmarks(
    repository_path: &Path,
    preserved: &std::collections::BTreeSet<String>,
    config: &str,
    source_operation: &str,
) -> Result<String, String> {
    futures::executor::block_on(async {
        let layer = ConfigLayer::parse(ConfigSource::Repo, config)
            .map_err(|error| format!("load effective import settings: {error}"))?;
        let mut stacked = StackedConfig::with_defaults();
        stacked.add_layer(layer);
        let settings = UserSettings::from_config(stacked)
            .map_err(|error| format!("load effective import settings: {error}"))?;
        let git_settings = jj_lib::git::GitSettings::from_settings(&settings)
            .map_err(|error| error.to_string())?;
        let remotes = settings
            .remote_settings()
            .map_err(|error| error.to_string())?;
        let mut remote_auto_track_bookmarks = HashMap::new();
        // A fork's upstream is never auto-tracked: tracking its `main` would
        // merge upstream's tip into the store's own `main`. (Its refs are
        // filtered out below as well; this keeps the rule in both places.)
        for (name, remote) in remotes
            .into_iter()
            .filter(|(name, _)| name.as_str() != jj::READ_ONLY_REMOTE)
        {
            if let Some(pattern) = remote.auto_track_bookmarks {
                let expression = jj_lib::revset::parse_string_expression(
                    &mut jj_lib::revset::RevsetDiagnostics::new(),
                    &pattern,
                )
                .map_err(|error| {
                    format!("remote {} auto-track-bookmarks: {error}", name.as_str())
                })?;
                remote_auto_track_bookmarks.insert(name, expression.to_matcher());
            }
        }
        let stores = StoreFactories::default();
        let mut working_copies: WorkingCopyFactories = HashMap::new();
        working_copies.insert(
            LocalWorkingCopy::name().to_string(),
            Box::new(LocalWorkingCopyFactory {}),
        );
        let workspace = Workspace::load(&settings, repository_path, &stores, &working_copies)
            .map_err(|error| error.to_string())?;
        let loader = workspace.repo_loader();
        let source_id = jj_lib::op_store::OperationId::try_from_hex(source_operation)
            .ok_or_else(|| "invalid scoped import source operation".to_string())?;
        let source_data = loader
            .op_store()
            .read_operation(&source_id)
            .await
            .map_err(|error| error.to_string())?;
        let source =
            jj_lib::operation::Operation::new(loader.op_store().clone(), source_id, source_data);
        let repo = loader
            .load_at(&source)
            .await
            .map_err(|error| error.to_string())?;
        let preserved_state = |view: &jj_lib::view::View| {
            let local = preserved
                .iter()
                .map(|name| {
                    (
                        name.clone(),
                        view.get_local_bookmark(RefName::new(name)).clone(),
                    )
                })
                .collect::<Vec<_>>();
            let remotes = view
                .all_remote_bookmarks()
                .filter(|(symbol, _)| preserved.contains(symbol.name.as_str()))
                .map(|(symbol, target)| (symbol.to_owned(), target.clone()))
                .collect::<Vec<_>>();
            let git = view
                .git_refs()
                .iter()
                .filter(|(name, _)| {
                    jj_lib::git::parse_git_ref(name).is_some_and(|(kind, symbol)| {
                        kind == jj_lib::git::GitRefKind::Bookmark
                            && preserved.contains(symbol.name.as_str())
                    })
                })
                .map(|(name, target)| (name.clone(), target.clone()))
                .collect::<Vec<_>>();
            (local, remotes, git)
        };
        let before = preserved_state(repo.view());
        let mut tx = repo.start_transaction();
        jj_lib::git::import_head(tx.repo_mut())
            .await
            .map_err(|error| format!("import Git HEAD: {error}"))?;
        jj_lib::git::import_some_refs(
            tx.repo_mut(),
            &jj_lib::git::GitImportOptions {
                abandon_unreachable_commits: git_settings.abandon_unreachable_commits,
                record_synthetic_predecessors: git_settings.record_synthetic_predecessors,
                remote_auto_track_bookmarks,
            },
            |kind, symbol| {
                kind != jj_lib::git::GitRefKind::Bookmark
                    || (!preserved.contains(symbol.name.as_str())
                        && symbol.remote.as_str() != jj::READ_ONLY_REMOTE)
            },
        )
        .await
        .map_err(|error| format!("scoped git import: {error}"))?;
        tx.repo_mut()
            .rebase_descendants()
            .await
            .map_err(|error| format!("rebase imported descendants: {error}"))?;
        if preserved_state(tx.repo_mut().view()) != before {
            return Err(
                "scoped git import would change a preserved bookmark (recovery-fenced or \
                 reserved for publication) or its recorded input"
                    .to_string(),
            );
        }
        let candidate = tx
            .write("import git refs preserving recovery fences")
            .await
            .map_err(|error| format!("write unpublished scoped git import: {error}"))?;
        let operation_id = candidate.operation().id().hex();
        candidate.leave_unpublished();
        Ok(operation_id)
    })
}

/// The repository at its one settled operation, for inspection and for a
/// transaction to start from.
///
/// jj's `load_at_head` resolves concurrent operations by publishing a merged
/// view; this instead captures one operation or refuses an unsettled store.
/// The store, its operation and its index come from the process-wide cache
/// ([`repo_cache`]), opened through the same settings seam as every mutating
/// path here so no call site in this crate loads jj's bare defaults.
async fn load_repo_at_head(
    repository_path: &Path,
) -> Result<Arc<ReadonlyRepo>, CoordinateResolutionError> {
    repo_cache::settled_repo(repository_path).await
}

/// An index-only union for queries addressed entirely by immutable commit IDs.
/// No bookmark view is merged, no descendants are replayed, and no operation is
/// written. Symbolic resolution must still use one settled operation instead.
pub(crate) async fn load_repo_for_history(
    store: &repo_cache::CachedStore,
) -> Result<Box<dyn jj_lib::repo::Repo>, CoordinateResolutionError> {
    let loader = store.loader();
    let mut heads = loader
        .op_heads_store()
        .get_op_heads()
        .await
        .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?;
    heads.sort();
    if heads.is_empty() || heads.len() > 64 {
        return Err(CoordinateResolutionError::Repository(format!(
            "immutable history inspection needs 1 to 64 operation heads, found {}",
            heads.len()
        )));
    }
    let only = heads.len() == 1;
    let mut repositories = Vec::with_capacity(heads.len());
    for head in heads {
        let operation = loader
            .load_operation(&head)
            .await
            .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?;
        repositories.push(
            store
                .repo_at(&operation, only)
                .await
                .map_err(CoordinateResolutionError::Repository)?,
        );
    }
    let first = repositories.remove(0);
    let mut union =
        jj_lib::repo::MutableRepo::new(first.clone(), first.readonly_index(), first.view());
    for repository in repositories {
        union
            .merge_index(&repository)
            .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?;
    }
    Ok(Box::new(union))
}

/// Resolve one user coordinate against an already-loaded repository.
///
/// `name@remote` addresses a remote bookmark directly; everything else goes
/// through jj's own [`SymbolResolver`], which implements exact local bookmark
/// and unambiguous commit/change-ID prefix semantics.
///
/// A conflicted local bookmark name is probed structurally BEFORE the symbol
/// resolver runs, because the resolver reports it as a plain failure and the
/// difference matters: absence is final, a conflicted name is repairable.
fn resolve_symbol_at(
    repo: &ReadonlyRepo,
    coordinate: &str,
) -> Result<CommitId, CoordinateResolutionError> {
    resolve_from_view(repo.view(), coordinate)
        .unwrap_or_else(|| resolve_with_symbol_resolver(repo, coordinate))
}

/// The part of [`resolve_symbol_at`] a bookmark view answers alone, or `None`
/// when the answer needs the commit index or jj's own error.
///
/// After the conflicted-name probe and `name@remote`, a bare name goes through
/// jj's view-only resolvers in jj's order: tag, local bookmark, then Git ref as
/// spelled and under `refs/`. The first target present decides. A single
/// commit is the answer jj would give; a conflicted tag or Git ref, or no
/// target at all, is left to [`SymbolResolver`], so its errors and its commit
/// and change-ID prefix resolution stay exactly jj's.
fn resolve_from_view(
    view: &jj_lib::view::View,
    coordinate: &str,
) -> Option<Result<CommitId, CoordinateResolutionError>> {
    if let Some(conflicted) = conflicted_local_bookmark(view, coordinate) {
        return Some(Err(conflicted));
    }
    if let Some((name, remote)) = coordinate.rsplit_once('@') {
        if !name.is_empty() && !remote.is_empty() {
            let remote_ref = view.get_remote_bookmark(RemoteRefSymbol {
                name: name.as_ref(),
                remote: remote.as_ref(),
            });
            return Some(match remote_ref.target.as_resolved() {
                Some(Some(id)) => Ok(id.clone()),
                Some(None) => Err(CoordinateResolutionError::Absent {
                    coordinate: coordinate.to_string(),
                    diagnostic: "remote bookmark is absent".to_string(),
                }),
                None => Err(CoordinateResolutionError::Ambiguous(coordinate.to_string())),
            });
        }
    }
    let qualified = format!("refs/{coordinate}");
    let targets = [
        view.get_local_tag(RefName::new(coordinate)),
        view.get_local_bookmark(RefName::new(coordinate)),
        view.get_git_ref(jj_lib::ref_name::GitRefName::new(coordinate)),
        view.get_git_ref(jj_lib::ref_name::GitRefName::new(&qualified)),
    ];
    for target in targets {
        match target.as_resolved() {
            Some(Some(id)) => return Some(Ok(id.clone())),
            Some(None) => continue,
            None => return None,
        }
    }
    None
}

/// jj's own [`SymbolResolver`], for what the view alone does not answer.
fn resolve_with_symbol_resolver(
    repo: &ReadonlyRepo,
    coordinate: &str,
) -> Result<CommitId, CoordinateResolutionError> {
    let extensions: &[Box<dyn SymbolResolverExtension>] = &[];
    let resolver = SymbolResolver::new(repo, extensions);
    resolver.resolve_symbol(repo, coordinate).map_err(|error| {
        let diagnostic = error.to_string();
        if diagnostic.to_ascii_lowercase().contains("ambiguous") {
            CoordinateResolutionError::Ambiguous(coordinate.to_string())
        } else {
            CoordinateResolutionError::Absent {
                coordinate: coordinate.to_string(),
                diagnostic,
            }
        }
    })
}

/// The conflicted-name error for `coordinate`, when it names a local bookmark
/// jj holds in that state.
///
/// The probe is a view lookup rather than an error-string match, so it stays
/// true across jj releases and cannot be confused with an unrelated failure that
/// happens to mention the word.
fn conflicted_local_bookmark(
    view: &jj_lib::view::View,
    coordinate: &str,
) -> Option<CoordinateResolutionError> {
    let target = view.get_local_bookmark(RefName::new(coordinate));
    if !target.has_conflict() {
        return None;
    }
    let mut targets = target.added_ids().map(|id| id.hex()).collect::<Vec<_>>();
    targets.sort();
    Some(CoordinateResolutionError::Conflicted {
        coordinate: coordinate.to_string(),
        targets,
        refusal: None,
    })
}

/// Both endpoints of a merge-base query plus their fork point.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeBase {
    /// Resolved commit id of the left coordinate.
    pub left: String,
    /// Resolved commit id of the right coordinate.
    pub right: String,
    /// Best common ancestor of `left` and `right`.
    pub base: String,
}

/// Resolve two coordinates and their merge base in one repository load.
///
/// This is the canonical fork-point primitive. A branch's OWN work is the range
/// `base..left` — what `git diff right...left` renders — so any surface that
/// reports what a branch changed relative to its integration target computes
/// both endpoints here at read time rather than trusting a coordinate recorded
/// when the branch was cut. A recorded fork point goes stale the moment the
/// target advances beneath a live branch; the merge base does not.
///
/// Resolution walks jj's commit index, so it costs an operation-head load and no
/// subprocess. Criss-cross histories can have several best common ancestors; the
/// lowest hex id wins so a rendered diff is stable across reads instead of
/// varying with index iteration order.
pub async fn merge_base(
    repository_path: &Path,
    left: &str,
    right: &str,
) -> Result<MergeBase, CoordinateResolutionError> {
    let left = left.trim().to_string();
    let right = right.trim().to_string();
    if left.is_empty() {
        return Err(CoordinateResolutionError::Invalid(left));
    }
    if right.is_empty() {
        return Err(CoordinateResolutionError::Invalid(right));
    }
    // jj-lib futures are not Send, so the query runs to completion on a
    // dedicated thread; the future this function returns stays Send.
    let repository_path = repository_path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let (path, left, right) = (&repository_path, &left, &right);
        futures::executor::block_on(repo_cache::read_with_retry(path, move |store| async move {
            merge_base_inner(&store, path, left, right).await
        }))
    })
    .await
    .map_err(|error| CoordinateResolutionError::Repository(error.to_string()))?
}

async fn merge_base_inner(
    store: &repo_cache::CachedStore,
    repository_path: &Path,
    left: &str,
    right: &str,
) -> Result<MergeBase, CoordinateResolutionError> {
    let repo = store.settled_repo(repository_path).await?;
    let left_id = resolve_symbol_at(&repo, left)?;
    let right_id = resolve_symbol_at(&repo, right)?;
    let base = best_common_ancestor(repo.as_ref(), &left_id, &right_id)
        .map_err(CoordinateResolutionError::Repository)?
        .ok_or_else(|| CoordinateResolutionError::Absent {
            coordinate: format!("{right}...{left}"),
            diagnostic: "the two coordinates share no common ancestor".to_string(),
        })?;
    Ok(MergeBase {
        left: left_id.hex(),
        right: right_id.hex(),
        base: base.hex(),
    })
}

/// The one fork-point rule every merge-base answer in this crate shares: the
/// best common ancestor with the lowest hex id, or `None` when the two commits
/// share only jj's virtual root. An id the index does not hold is an error.
pub(crate) fn best_common_ancestor(
    repo: &dyn jj_lib::repo::Repo,
    left: &CommitId,
    right: &CommitId,
) -> Result<Option<CommitId>, String> {
    let mut bases = repo
        .index()
        .checked_common_ancestors(std::slice::from_ref(left), std::slice::from_ref(right))
        .map_err(|error| error.to_string())?;
    // jj's virtual root commit is the ancestor of every commit in the index, so
    // genuinely unrelated histories "share" it. It is not a real Git object and
    // cannot be diffed against; treat it as no fork point at all rather than
    // handing a caller a coordinate that resolves nowhere.
    let root = repo.store().root_commit_id().clone();
    bases.retain(|id| *id != root);
    bases.sort_by_key(|id| id.hex());
    Ok(bases.into_iter().next())
}

#[cfg(test)]
mod tests {
    use super::*;
    use jj_lib::git::{self, GitImportOptions};
    use std::io::Write as _;
    use std::process::Command;

    pub(crate) fn command(program: &str, args: &[&str]) -> String {
        let output = Command::new(program).args(args).output().unwrap();
        assert!(
            output.status.success(),
            "{program} {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    #[test]
    fn an_error_chain_names_the_cause_a_backend_error_hides() {
        let hash = "cd".repeat(20);
        let error = jj_lib::backend::BackendError::ReadObject {
            object_type: "commit".to_string(),
            hash: hash.clone(),
            source: Box::new(std::io::Error::other("pack slots exhausted")),
        };
        assert_eq!(
            error_chain(&error),
            format!("Error when reading object {hash} of type commit: pack slots exhausted")
        );
        // A wrapper that already renders its cause does not repeat it.
        let echoed = std::io::Error::other(error_chain(&error));
        assert_eq!(error_chain(&echoed), error_chain(&error));
    }

    pub(crate) fn fixture() -> (tempfile::TempDir, String, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        command("git", &["-C", path, "init", "-b", "main", "-q"]);
        command(
            "git",
            &["-C", path, "config", "user.email", "test@cairn.local"],
        );
        command("git", &["-C", path, "config", "user.name", "Cairn Test"]);
        for index in 0..20 {
            std::fs::write(dir.path().join("value"), index.to_string()).unwrap();
            command("git", &["-C", path, "add", "value"]);
            command(
                "git",
                &["-C", path, "commit", "-qm", &format!("commit {index}")],
            );
        }
        command("git", &["-C", path, "remote", "add", "origin", path]);
        command(
            "git",
            &["-C", path, "update-ref", "refs/remotes/origin/main", "HEAD"],
        );
        let git_head = command("git", &["-C", path, "rev-parse", "HEAD"]);
        let commit = init_jj_fixture(dir.path(), &git_head);
        let change = bookmark_change_id(dir.path(), "feature");
        let ids = command("git", &["-C", path, "rev-list", "--all"]);
        let mut ambiguous = None;
        for width in 1..=2 {
            let mut prefixes = std::collections::HashSet::new();
            for id in ids.lines() {
                let prefix = &id[..width];
                if !prefixes.insert(prefix.to_string()) {
                    ambiguous = Some(prefix.to_string());
                    break;
                }
            }
            if ambiguous.is_some() {
                break;
            }
        }
        (
            dir,
            commit,
            change,
            ambiguous.expect("fixture has an ambiguous commit prefix"),
        )
    }

    #[test]
    fn logical_head_child_is_atomic_and_does_not_move_the_working_copy() {
        let (dir, expected, old_change, _) = fixture();
        let delta = delta_commit(dir.path(), &expected, "logical child\n");
        let result = publish_logical_head(
            dir.path(),
            "feature",
            &expected,
            &delta,
            Some(PublicationIdentity {
                name: "Logical Author".into(),
                email: "logical@cairn.local".into(),
            }),
            PublicationMode::Child {
                description: "logical child".into(),
            },
        )
        .unwrap();
        assert_ne!(result.head, expected);
        assert_ne!(result.change_id, old_change);
        assert_eq!(bookmark_commit(dir.path()), result.head);
        // The COMMITTER is asserted alongside the author: jj-lib's built-in
        // defaults leave `user.name`/`user.email` empty, and a commit with an
        // empty committer is rendered as `JJ_EMPTY_STRING` on git export and
        // refused outright by `jj git push` ("no author and/or committer set"),
        // making the whole branch unpushable.
        // `child-seed` is a separate ref created only to prove publication does
        // not rewrite unrelated descendants. Production callers publish one
        // complete proposed tree against the bookmark's exact expected head and
        // do not stack commits that depend on descendant rebasing.
        assert_eq!(
            command(
                "git",
                &[
                    "-C",
                    dir.path().to_str().unwrap(),
                    "show",
                    "-s",
                    "--format=%P|%an|%ae|%cn|%ce",
                    &result.head
                ]
            ),
            format!(
                "{expected}|Logical Author|logical@cairn.local|Logical Author|logical@cairn.local"
            )
        );
    }

    std::thread_local! {
        static AFTER_OP_HEADS_LOCK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    /// Run `hook` on this thread the next time [`settled_head_of`] holds the
    /// op-heads lock, before it lists the heads.
    fn set_after_op_heads_lock(hook: Box<dyn FnOnce()>) {
        AFTER_OP_HEADS_LOCK.with(|slot| *slot.borrow_mut() = Some(hook));
    }

    pub(super) fn after_op_heads_lock() {
        if let Some(hook) = AFTER_OP_HEADS_LOCK.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
    }

    pub(crate) fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn import_options() -> GitImportOptions {
        GitImportOptions {
            abandon_unreachable_commits: false,
            record_synthetic_predecessors: false,
            remote_auto_track_bookmarks: HashMap::new(),
        }
    }

    fn init_jj_fixture(repository: &Path, head: &str) -> String {
        runtime().block_on(async {
            let settings = jj_settings(None).unwrap();
            let (workspace, repo) =
                Workspace::init_external_git(&settings, repository, &repository.join(".git"))
                    .await
                    .unwrap();
            let mut tx = repo.start_transaction();
            git::import_refs(tx.repo_mut(), &import_options())
                .await
                .unwrap();
            let head_id = CommitId::try_from_hex(head).unwrap();
            let head = tx.repo_mut().store().get_commit(&head_id).unwrap();
            let working_copy = tx
                .repo_mut()
                .new_commit(vec![head_id], head.tree())
                .write()
                .await
                .unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(working_copy.id().clone()),
            );
            tx.repo_mut()
                .set_wc_commit(
                    workspace.workspace_name().to_owned(),
                    working_copy.id().clone(),
                )
                .unwrap();
            let id = working_copy.id().hex();
            tx.commit("initialize test fixture").await.unwrap();
            id
        })
    }

    pub(crate) fn init_jj_store(workspace: &Path, git_repository: &Path) {
        std::fs::create_dir_all(workspace).unwrap();
        runtime().block_on(async {
            let settings = jj_settings(None).unwrap();
            let (_, repo) =
                Workspace::init_external_git(&settings, workspace, &git_repository.join(".git"))
                    .await
                    .unwrap();
            let mut tx = repo.start_transaction();
            git::import_refs(tx.repo_mut(), &import_options())
                .await
                .unwrap();
            tx.commit("initialize test store").await.unwrap();
        });
    }

    fn bookmark_change_id(repository: &Path, name: &str) -> String {
        runtime().block_on(async {
            let repo = load_repo_at_head(repository).await.unwrap();
            let id = resolve_symbol_at(&repo, name).unwrap();
            repo.store()
                .get_commit(&id)
                .unwrap()
                .change_id()
                .to_string()
        })
    }

    fn import_git_refs(repository: &Path) {
        runtime().block_on(async {
            let repo = load_repo_at_head(repository).await.unwrap();
            let mut tx = repo.start_transaction();
            git::import_refs(tx.repo_mut(), &import_options())
                .await
                .unwrap();
            tx.commit("import test git refs").await.unwrap();
        });
    }

    fn set_bookmark(repository: &Path, name: &str, commit: &str) {
        runtime().block_on(async {
            let repo = load_repo_at_head(repository).await.unwrap();
            let mut tx = repo.start_transaction();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new(name),
                RefTarget::normal(CommitId::try_from_hex(commit).unwrap()),
            );
            tx.commit(format!("set test bookmark `{name}`"))
                .await
                .unwrap();
        });
    }

    fn bookmark_commit(repository: &Path) -> String {
        runtime()
            .block_on(resolve_coordinate(repository, "feature"))
            .unwrap()
    }

    /// A batch that straddles a base advance seals its delta against the base
    /// the runner declared, and by publication time the bookmark has moved past
    /// it. Neither the publication nor the obvious retry may launder that delta
    /// onto the new head: the first is refused because the bookmark is not what
    /// the delta was built against, and the retry that merely updates its
    /// expectation is refused because the delta is not a child of what it would
    /// be published onto. Either refusal leaves the bookmark exactly where the
    /// advance put it.
    #[test]
    fn a_delta_sealed_against_a_moved_base_is_refused_and_leaves_the_bookmark_alone() {
        let (dir, base, _, _) = fixture();
        let straddler = delta_commit(dir.path(), &base, "the straddling batch\n");

        // The advance lands on the branch while that batch is still running.
        let advance = delta_commit(dir.path(), &base, "a teammate's landed commit\n");
        let advanced = publish_logical_head(
            dir.path(),
            "feature",
            &base,
            &advance,
            None,
            PublicationMode::Child {
                description: "the advance".into(),
            },
        )
        .unwrap();
        assert_ne!(advanced.head, base);

        publish_logical_head(
            dir.path(),
            "feature",
            &base,
            &straddler,
            None,
            PublicationMode::Child {
                description: "the straddling batch".into(),
            },
        )
        .unwrap_err();

        publish_logical_head(
            dir.path(),
            "feature",
            &advanced.head,
            &straddler,
            None,
            PublicationMode::Child {
                description: "the straddling batch".into(),
            },
        )
        .unwrap_err();

        assert_eq!(bookmark_commit(dir.path()), advanced.head);
    }

    #[test]
    fn automatic_delta_refuses_a_conflicted_parent_but_explicit_resolution_can_publish() {
        let (dir, expected, _, _) = fixture();
        let ours = delta_commit(dir.path(), &expected, "ours\n");
        let theirs = delta_commit(dir.path(), &expected, "theirs\n");
        let flagged = runtime().block_on(async {
            let repo = load_repo_at_head(dir.path()).await.unwrap();
            let tree_id = |id: &str| {
                repo.store()
                    .get_commit(&CommitId::try_from_hex(id).unwrap())
                    .unwrap()
                    .tree()
                    .tree_ids()
                    .as_resolved()
                    .unwrap()
                    .clone()
            };
            let tree = jj_lib::merged_tree::MergedTree::new(
                repo.store().clone(),
                Merge::from_removes_adds([tree_id(&expected)], [tree_id(&ours), tree_id(&theirs)]),
                jj_lib::conflict_labels::ConflictLabels::unlabeled(),
            );
            let mut tx = repo.start_transaction();
            let commit = tx
                .repo_mut()
                .new_commit(vec![CommitId::try_from_hex(&expected).unwrap()], tree)
                .set_description("conflicted parent fixture")
                .write()
                .await
                .unwrap();
            let id = commit.id().clone();
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new("feature"), RefTarget::normal(id.clone()));
            tx.commit("conflicted parent fixture").await.unwrap();
            id.hex()
        });
        let delta = delta_commit(dir.path(), &flagged, "automatic fix\n");
        publish_logical_head(
            dir.path(),
            "feature",
            &flagged,
            &delta,
            None,
            PublicationMode::Child {
                description: "automatic fix".into(),
            },
        )
        .unwrap_err();
        assert_eq!(bookmark_commit(dir.path()), flagged);
        let resolved = publish_logical_mutations(
            dir.path(),
            "feature",
            &flagged,
            vec![LogicalTreeMutation {
                path: "value".into(),
                content: Some(b"resolved\n".to_vec()),
            }],
            None,
            PublicationMode::Child {
                description: "explicit resolution".into(),
            },
        )
        .unwrap();
        assert_eq!(bookmark_commit(dir.path()), resolved.head);
    }

    #[test]
    fn logical_publication_refuses_proposed_root_scaffolding_before_moving_a_bookmark() {
        let (dir, expected, _, _) = fixture();
        publish_logical_mutations(
            dir.path(),
            "feature",
            &expected,
            vec![LogicalTreeMutation {
                path: "JJ-CONFLICT-README".into(),
                content: Some(b"not resolved\n".to_vec()),
            }],
            None,
            PublicationMode::Child {
                description: "bad tree".into(),
            },
        )
        .unwrap_err();
        assert_eq!(bookmark_commit(dir.path()), expected);
    }

    #[test]
    fn logical_tree_mutations_publish_without_materializing() {
        let (dir, expected, _, _) = fixture();
        let before_bytes = std::fs::read(dir.path().join("value")).unwrap();
        let result = publish_logical_mutations(
            dir.path(),
            "feature",
            &expected,
            vec![
                LogicalTreeMutation {
                    path: "value".into(),
                    content: Some(b"tree native\n".to_vec()),
                },
                LogicalTreeMutation {
                    path: "created".into(),
                    content: Some(b"new\n".to_vec()),
                },
            ],
            None,
            PublicationMode::Child {
                description: "tree mutation".into(),
            },
        )
        .unwrap();
        // No resolved project identity: the commit still carries the managed
        // fallback on BOTH signatures rather than jj's empty default.
        assert_eq!(
            command(
                "git",
                &[
                    "-C",
                    dir.path().to_str().unwrap(),
                    "show",
                    "-s",
                    "--format=%an|%ae|%cn|%ce",
                    &result.head,
                ],
            ),
            format!(
                "{MANAGED_IDENTITY_NAME}|{MANAGED_IDENTITY_EMAIL}|\
                 {MANAGED_IDENTITY_NAME}|{MANAGED_IDENTITY_EMAIL}"
            )
        );
        assert_eq!(
            command(
                "git",
                &[
                    "-C",
                    dir.path().to_str().unwrap(),
                    "show",
                    &format!("{}:value", result.head),
                ],
            ),
            "tree native"
        );
        assert_eq!(
            command(
                "git",
                &[
                    "-C",
                    dir.path().to_str().unwrap(),
                    "show",
                    &format!("{}:created", result.head),
                ],
            ),
            "new"
        );
        assert_eq!(
            std::fs::read(dir.path().join("value")).unwrap(),
            before_bytes
        );
        assert!(!dir.path().join("created").exists());
    }

    fn publish_files(
        repository: &Path,
        expected_head: &str,
        files: &[(&str, Option<&[u8]>)],
        description: &str,
    ) -> LogicalHeadPublication {
        publish_logical_mutations(
            repository,
            "feature",
            expected_head,
            files
                .iter()
                .map(|(path, content)| LogicalTreeMutation {
                    path: (*path).to_string(),
                    content: content.map(<[u8]>::to_vec),
                })
                .collect(),
            None,
            PublicationMode::Child {
                description: description.to_string(),
            },
        )
        .unwrap()
    }

    fn commit_file(repository: &Path, commit: &str, path: &str) -> String {
        command(
            "git",
            &[
                "-C",
                repository.to_str().unwrap(),
                "show",
                &format!("{commit}:{path}"),
            ],
        )
    }

    #[test]
    fn logical_revert_round_trips_and_preserves_disjoint_later_work() {
        let (dir, base, _, _) = fixture();
        let a = publish_files(
            dir.path(),
            &base,
            &[("value", Some(b"from a\n")), ("added-by-a", Some(b"a\n"))],
            "A",
        );
        let b = publish_files(dir.path(), &a.head, &[("disjoint", Some(b"from b\n"))], "B");

        let reverted = publish_logical_revert(
            dir.path(),
            "feature",
            &b.head,
            &a.head,
            None,
            "revert A".into(),
        )
        .unwrap();
        assert_eq!(reverted.affected_paths, ["added-by-a", "value"]);
        assert_eq!(commit_file(dir.path(), &reverted.head, "value"), "19");
        assert_eq!(
            commit_file(dir.path(), &reverted.head, "disjoint"),
            "from b"
        );
        let missing = Command::new("git")
            .args([
                "-C",
                dir.path().to_str().unwrap(),
                "cat-file",
                "-e",
                &format!("{}:added-by-a", reverted.head),
            ])
            .status()
            .unwrap();
        assert!(!missing.success());
        assert_eq!(
            command(
                "git",
                &[
                    "-C",
                    dir.path().to_str().unwrap(),
                    "show",
                    "-s",
                    "--format=%P",
                    &reverted.head,
                ],
            ),
            b.head
        );

        let restored = publish_logical_revert(
            dir.path(),
            "feature",
            &reverted.head,
            &reverted.head,
            None,
            "revert the revert".into(),
        )
        .unwrap();
        assert_eq!(commit_file(dir.path(), &restored.head, "value"), "from a");
        assert_eq!(commit_file(dir.path(), &restored.head, "added-by-a"), "a");
        assert_eq!(
            commit_file(dir.path(), &restored.head, "disjoint"),
            "from b"
        );
    }

    #[test]
    fn logical_revert_refuses_sorted_overlaps_without_moving_the_bookmark() {
        let (dir, base, _, _) = fixture();
        let a = publish_files(
            dir.path(),
            &base,
            &[("value", Some(b"a\n")), ("z-path", Some(b"a\n"))],
            "A",
        );
        let b = publish_files(
            dir.path(),
            &a.head,
            &[("z-path", Some(b"b\n")), ("value", Some(b"b\n"))],
            "B",
        );

        publish_logical_revert(
            dir.path(),
            "feature",
            &b.head,
            &a.head,
            None,
            "revert A".into(),
        )
        .unwrap_err();
        assert_eq!(bookmark_commit(dir.path()), b.head);
    }

    #[test]
    fn logical_revert_refuses_invalid_stale_and_already_unapplied_requests() {
        let (dir, base, _, _) = fixture();
        let a = publish_files(dir.path(), &base, &[("value", Some(b"a\n"))], "A");
        publish_logical_revert(dir.path(), "feature", &a.head, "abc", None, "bad".into())
            .unwrap_err();

        let reverted = publish_logical_revert(
            dir.path(),
            "feature",
            &a.head,
            &a.head,
            None,
            "revert A".into(),
        )
        .unwrap();
        publish_logical_revert(
            dir.path(),
            "feature",
            &reverted.head,
            &a.head,
            None,
            "revert A again".into(),
        )
        .unwrap_err();
        assert_eq!(bookmark_commit(dir.path()), reverted.head);
    }

    #[test]
    fn logical_head_amend_always_creates_child_and_preserves_shared_history() {
        let (dir, expected, _, _) = fixture();
        let delta = delta_commit(dir.path(), &expected, "amended\n");
        let child_before = delta_commit(dir.path(), &expected, "stacked child\n");
        command(
            "git",
            &[
                "-C",
                dir.path().to_str().unwrap(),
                "update-ref",
                "refs/heads/child-seed",
                &child_before,
            ],
        );
        import_git_refs(dir.path());
        let expected_change = bookmark_change_id(dir.path(), "feature");
        let amended = publish_logical_head(
            dir.path(),
            "feature",
            &expected,
            &delta,
            Some(PublicationIdentity {
                name: "Amend Committer".into(),
                email: "amend@cairn.local".into(),
            }),
            PublicationMode::Amend,
        )
        .unwrap();
        assert_ne!(amended.change_id, expected_change);
        assert_eq!(
            command(
                "git",
                &[
                    "-C",
                    dir.path().to_str().unwrap(),
                    "show",
                    "-s",
                    "--format=%an|%ae|%cn|%ce",
                    &amended.head,
                ],
            ),
            "Amend Committer|amend@cairn.local|Amend Committer|amend@cairn.local"
        );
        // Child commits still require the supplied identity for both signatures;
        // without it the committer is empty and the branch cannot be pushed.
        let child_after = runtime()
            .block_on(resolve_coordinate(dir.path(), "child-seed"))
            .unwrap();
        assert_eq!(
            child_after, child_before,
            "no descendant history was rewritten"
        );
        let guarded_delta = delta_commit(dir.path(), &amended.head, "guarded\n");
        set_bookmark(dir.path(), "sibling", &amended.head);
        let guarded = publish_logical_head(
            dir.path(),
            "feature",
            &amended.head,
            &guarded_delta,
            Some(PublicationIdentity {
                name: "Guarded Committer".into(),
                email: "guarded@cairn.local".into(),
            }),
            PublicationMode::Amend,
        )
        .unwrap();
        assert_ne!(guarded.change_id, amended.change_id);
        assert_eq!(
            runtime()
                .block_on(resolve_coordinate(dir.path(), "sibling"))
                .unwrap(),
            amended.head
        );
    }

    fn command_with_input(program: &str, args: &[&str], input: &str) -> String {
        let mut child = Command::new(program)
            .args(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{program} {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    fn delta_commit(repo: &Path, parent: &str, value: &str) -> String {
        let path = repo.to_str().unwrap();
        let blob = command_with_input("git", &["-C", path, "hash-object", "-w", "--stdin"], value);
        let tree = command_with_input(
            "git",
            &["-C", path, "mktree"],
            &format!("100644 blob {blob}\tvalue\n"),
        );
        command_with_input(
            "git",
            &["-C", path, "commit-tree", &tree, "-p", parent],
            "delta\n",
        )
    }
    #[test]
    fn commit_stamp_reports_committer_time_and_containment() {
        let (dir, commit, _, _) = fixture();
        let path = dir.path().to_str().unwrap();
        let head = command("git", &["-C", path, "rev-parse", "HEAD"]);
        let parent = command("git", &["-C", path, "rev-parse", "HEAD^"]);
        let expected_time: i64 = command("git", &["-C", path, "show", "-s", "--format=%ct", &head])
            .parse()
            .unwrap();
        let stamp = runtime()
            .block_on(commit_stamp(dir.path(), &head, Some(&head)))
            .unwrap();
        assert_eq!(stamp.committed_at, expected_time);
        assert_eq!(stamp.contains, Some(true), "a commit contains itself");
        let contains = |served: &str, tip: Option<&str>| {
            runtime()
                .block_on(commit_stamp(dir.path(), served, tip))
                .unwrap()
                .contains
        };
        assert_eq!(
            contains(&head, Some(&parent)),
            Some(true),
            "a descendant contains its ancestor"
        );
        assert_eq!(
            contains(&parent, Some(&head)),
            Some(false),
            "an ancestor does not contain its descendant: a read served there is behind"
        );
        assert_eq!(
            contains(&commit, Some("9e77a2750000000000000000000000000000000b")),
            Some(false),
            "a commit the store has never seen is not contained"
        );
        assert_eq!(contains(&commit, None), None);
        assert!(matches!(
            runtime().block_on(commit_stamp(dir.path(), "not-hex", None)),
            Err(CoordinateResolutionError::Invalid(_))
        ));
    }

    /// The base-branch poll compares origin's new tip with the store's copy
    /// before the sync imports it. Origin's tip is often already in the backing
    /// Git repository, so jj reads it ("unimported Git commit found") while its
    /// index does not hold it, and jj-lib's index unwraps the missing position.
    #[test]
    fn commit_stamp_of_a_git_commit_jj_has_not_imported_is_unknown_not_a_panic() {
        let (dir, _, _, _) = fixture();
        let path = dir.path().to_str().unwrap();
        let head = command("git", &["-C", path, "rev-parse", "HEAD"]);
        let unimported = delta_commit(dir.path(), &head, "origin moved\n");
        let stamp = |commit: &str, contains: &str| {
            runtime()
                .block_on(commit_stamp(dir.path(), commit, Some(contains)))
                .unwrap_or_else(|error| panic!("stamping {commit} failed: {error}"))
        };
        assert_eq!(
            stamp(&unimported, &head).contains,
            None,
            "what a commit the index does not hold yet contains is unknown until it is imported"
        );
        assert_eq!(
            stamp(&head, &unimported).contains,
            Some(false),
            "an indexed commit does not contain a commit its index lacks"
        );
    }

    #[test]
    fn resolves_sha_change_prefix_and_bookmark_without_a_command_runner() {
        let (dir, commit, change, ambiguous) = fixture();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            assert_eq!(
                resolve_coordinate(dir.path(), &commit).await.unwrap(),
                commit
            );
            assert_eq!(
                resolve_coordinate(dir.path(), &change[..8]).await.unwrap(),
                commit
            );
            let started = std::time::Instant::now();
            assert_eq!(
                resolve_coordinate(dir.path(), "feature").await.unwrap(),
                commit
            );
            eprintln!("embedded bookmark resolution: {:?}", started.elapsed());
            let remote_commit = command(
                "git",
                &["-C", dir.path().to_str().unwrap(), "rev-parse", "HEAD"],
            );
            assert_eq!(
                resolve_coordinate(dir.path(), "main@origin").await.unwrap(),
                remote_commit
            );
            assert!(matches!(
                resolve_coordinate(dir.path(), "does-not-exist").await,
                Err(CoordinateResolutionError::Absent { .. })
            ));
            assert!(matches!(
                resolve_coordinate(dir.path(), &ambiguous).await,
                Err(CoordinateResolutionError::Ambiguous(_))
            ));
        });
    }

    /// A branch cut from `main` at a fork point, after which `main` advances
    /// underneath it with unrelated work — the shape that inflates any diff
    /// rendered from a fork point recorded when the branch was cut.
    fn advanced_base_fixture() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        command("git", &["-C", path, "init", "-q", "-b", "main"]);
        command(
            "git",
            &["-C", path, "config", "user.email", "test@cairn.local"],
        );
        command("git", &["-C", path, "config", "user.name", "Cairn Test"]);
        std::fs::write(dir.path().join("shared"), "fork point\n").unwrap();
        command("git", &["-C", path, "add", "shared"]);
        command("git", &["-C", path, "commit", "-qm", "fork point"]);

        command("git", &["-C", path, "checkout", "-q", "-b", "feature"]);
        std::fs::write(dir.path().join("branch-work"), "branch work\n").unwrap();
        command("git", &["-C", path, "add", "branch-work"]);
        command("git", &["-C", path, "commit", "-qm", "branch work"]);

        command("git", &["-C", path, "checkout", "-q", "main"]);
        for index in 0..3 {
            std::fs::write(dir.path().join("other"), format!("{index}\n")).unwrap();
            command("git", &["-C", path, "add", "other"]);
            command(
                "git",
                &["-C", path, "commit", "-qm", &format!("other work {index}")],
            );
        }
        init_jj_store(dir.path(), dir.path());
        dir
    }

    fn git_rev(repo: &Path, rev: &str) -> String {
        command("git", &["-C", repo.to_str().unwrap(), "rev-parse", rev])
    }

    #[test]
    fn merge_base_is_the_fork_point_not_the_advanced_target() {
        let dir = advanced_base_fixture();
        let fork = git_rev(dir.path(), "feature^");
        let branch_head = git_rev(dir.path(), "feature");
        let target_head = git_rev(dir.path(), "main");
        assert_ne!(fork, target_head, "the fixture must advance the target");

        let resolved = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(merge_base(dir.path(), "feature", "main"))
            .unwrap();

        assert_eq!(resolved.base, fork);
        assert_eq!(resolved.left, branch_head);
        assert_eq!(resolved.right, target_head);
    }

    #[test]
    fn merge_base_follows_a_rebase_onto_the_advanced_target() {
        let dir = advanced_base_fixture();
        let path = dir.path().to_str().unwrap();
        let advanced = git_rev(dir.path(), "main");
        command("git", &["-C", path, "checkout", "-q", "feature"]);
        command("git", &["-C", path, "rebase", "main"]);
        import_git_refs(dir.path());

        let resolved = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(merge_base(dir.path(), "feature", "main"))
            .unwrap();

        // After the rebase the fork point IS the advanced target, and the branch
        // head has been rewritten onto it.
        assert_eq!(resolved.base, advanced);
        assert_eq!(resolved.right, advanced);
        assert_ne!(resolved.left, advanced);
    }

    #[test]
    fn merge_base_reports_absence_for_unrelated_histories() {
        let dir = advanced_base_fixture();
        let path = dir.path().to_str().unwrap();
        command(
            "git",
            &["-C", path, "checkout", "-q", "--orphan", "stranger"],
        );
        std::fs::write(dir.path().join("stranger"), "unrelated\n").unwrap();
        command("git", &["-C", path, "add", "stranger"]);
        command("git", &["-C", path, "commit", "-qm", "unrelated root"]);
        import_git_refs(dir.path());

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        assert!(matches!(
            runtime.block_on(merge_base(dir.path(), "stranger", "main")),
            Err(CoordinateResolutionError::Absent { .. })
        ));
        assert!(matches!(
            runtime.block_on(merge_base(dir.path(), "does-not-exist", "main")),
            Err(CoordinateResolutionError::Absent { .. })
        ));
    }

    /// A store whose local bookmark `agent/x` sits in jj's conflicted-name state,
    /// built the way the real one arises: the local side and the backing git ref
    /// both move off a common base between exports, and the next import records
    /// both as competing targets.
    ///
    /// The topology matches production — a non-colocated store whose git backend
    /// is the project's own `.git` — because a colocated repository auto-exports
    /// on every jj command and so never reaches this state.
    ///
    /// Returns the temp root, the store path, and the two competing commits.
    pub(crate) fn conflicted_bookmark_fixture(
    ) -> (tempfile::TempDir, std::path::PathBuf, String, String) {
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        let store = dir.path().join("store");
        std::fs::create_dir_all(&project).unwrap();
        let path = project.to_str().unwrap();
        command("git", &["-C", path, "init", "-q", "-b", "main"]);
        command(
            "git",
            &["-C", path, "config", "user.email", "test@cairn.local"],
        );
        command("git", &["-C", path, "config", "user.name", "Cairn Test"]);
        std::fs::write(project.join("f.txt"), "base\n").unwrap();
        command("git", &["-C", path, "add", "-A"]);
        command("git", &["-C", path, "commit", "-qm", "base"]);
        let base = git_rev(&project, "HEAD");
        command("git", &["-C", path, "branch", "agent/x", &base]);
        init_jj_store(&store, &project);

        // Two independent children of `base`, both made reachable so the store
        // imports them, neither yet claimed by `agent/x`.
        let local = sibling_commit(&project, &base, "l.txt", "local work");
        let git_side = sibling_commit(&project, &base, "o.txt", "moved outside jj");
        command(
            "git",
            &["-C", path, "update-ref", "refs/heads/keep-l", &local],
        );
        command(
            "git",
            &["-C", path, "update-ref", "refs/heads/keep-g", &git_side],
        );
        import_git_refs(&store);

        // The local side advances inside jj and is deliberately not exported;
        // the git ref then advances outside jj. The next import sees both.
        set_bookmark(&store, "agent/x", &local);
        command(
            "git",
            &["-C", path, "update-ref", "refs/heads/agent/x", &git_side],
        );
        import_git_refs(&store);
        (dir, store, local, git_side)
    }

    /// A commit on top of `parent` that adds one file, left unreachable from the
    /// working tree so the caller decides which ref claims it.
    fn sibling_commit(project: &Path, parent: &str, file: &str, body: &str) -> String {
        let path = project.to_str().unwrap();
        std::fs::write(project.join(file), format!("{body}\n")).unwrap();
        command("git", &["-C", path, "add", "-A"]);
        let tree = command("git", &["-C", path, "write-tree"]);
        let commit = command(
            "git",
            &["-C", path, "commit-tree", &tree, "-p", parent, "-m", body],
        );
        command("git", &["-C", path, "reset", "-q", "--hard", parent]);
        commit
    }

    /// A conflicted name is a repairable condition, and the resolver has to say
    /// so. Reported as ordinary absence, it reached agents as "this branch does
    /// not exist" and took every verb that resolved the name down with it.
    #[test]
    fn a_conflicted_bookmark_name_resolves_as_conflicted_not_absent() {
        let (_dir, store, local, git_side) = conflicted_bookmark_fixture();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let error = runtime
            .block_on(resolve_coordinate(&store, "agent/x"))
            .expect_err("a conflicted name resolves to no single commit");

        let CoordinateResolutionError::Conflicted {
            coordinate,
            targets,
            ..
        } = &error
        else {
            panic!("expected a conflicted-name outcome, got {error:?}");
        };
        assert_eq!(coordinate, "agent/x");
        let mut expected = vec![local, git_side];
        expected.sort();
        assert_eq!(targets, &expected);
    }

    /// The competing commits stay individually addressable. This is what lets a
    /// read serve content while the name itself is unusable, and what lets a
    /// repair choose among the targets the error just named.
    #[test]
    fn a_conflicted_name_never_costs_its_commits_their_own_resolvability() {
        let (_dir, store, local, git_side) = conflicted_bookmark_fixture();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        for commit in [&local, &git_side] {
            assert_eq!(
                runtime
                    .block_on(resolve_coordinate(&store, commit))
                    .unwrap(),
                *commit
            );
        }
        // An unrelated name is untouched by the neighbouring conflict.
        assert!(runtime.block_on(resolve_coordinate(&store, "main")).is_ok());
    }

    /// The operation heads as jj's own op-heads directory lists them, read
    /// independently of every function under test.
    pub(crate) fn op_heads(store: &Path) -> Vec<String> {
        let mut heads = std::fs::read_dir(store.join(".jj/repo/op_heads/heads"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<Vec<_>>();
        heads.sort();
        heads
    }

    /// One new commit on `parent` under bookmark `name`, in its own operation.
    fn commit_with_bookmark(store: &Path, parent: &str, name: &str) -> String {
        runtime().block_on(async {
            let repo = load_repo_at_head(store).await.unwrap();
            let parent_id = CommitId::try_from_hex(parent).unwrap();
            let tree = repo.store().get_commit(&parent_id).unwrap().tree();
            let mut tx = repo.start_transaction();
            let commit = tx
                .repo_mut()
                .new_commit(vec![parent_id], tree)
                .set_description(name)
                .write()
                .await
                .unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new(name),
                RefTarget::normal(commit.id().clone()),
            );
            tx.commit(format!("create `{name}`")).await.unwrap();
            commit.id().hex()
        })
    }

    /// Two concurrent operations loaded from the same settled head, each adding
    /// a commit on `parent` under its own bookmark (`left`, `right`), leaving
    /// two operation heads. Returns the two commits.
    pub(crate) fn split_operations(store: &Path, parent: &str) -> (String, String) {
        runtime().block_on(async {
            let repo = load_repo_at_head(store).await.unwrap();
            let parent_id = CommitId::try_from_hex(parent).unwrap();
            let tree = repo.store().get_commit(&parent_id).unwrap().tree();
            let mut sides = Vec::new();
            for name in ["left", "right"] {
                let mut tx = repo.start_transaction();
                let commit = tx
                    .repo_mut()
                    .new_commit(vec![parent_id.clone()], tree.clone())
                    .set_description(format!("{name} operation only"))
                    .write()
                    .await
                    .unwrap();
                tx.repo_mut().set_local_bookmark_target(
                    RefName::new(name),
                    RefTarget::normal(commit.id().clone()),
                );
                sides.push((name, commit.id().hex(), tx));
            }
            let mut commits = Vec::new();
            for (name, commit, tx) in sides {
                tx.commit(format!("concurrent {name}")).await.unwrap();
                commits.push(commit);
            }
            (commits.remove(0), commits.remove(0))
        })
    }

    /// jj publishes by writing the child's head file and then removing the
    /// parent's, under the op-heads lock. A reader that lists the heads in
    /// between waits for the publisher instead of calling the store split, and
    /// answers from the published child without writing anything.
    #[test]
    fn a_publication_in_flight_is_waited_out_not_refused() {
        let (_dir, store, local, _) = conflicted_bookmark_fixture();
        let (parent, child, commit) = runtime().block_on(async {
            let repo = load_repo_at_head(&store).await.unwrap();
            let parent_id = CommitId::try_from_hex(&local).unwrap();
            let tree = repo.store().get_commit(&parent_id).unwrap().tree();
            let mut tx = repo.start_transaction();
            let commit = tx
                .repo_mut()
                .new_commit(vec![parent_id], tree)
                .set_description("in flight")
                .write()
                .await
                .unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("in-flight"),
                RefTarget::normal(commit.id().clone()),
            );
            let unpublished = tx.write("publication in flight").await.unwrap();
            let child = unpublished.operation().id().hex();
            unpublished.leave_unpublished();
            (repo.op_id().hex(), child, commit.id().hex())
        });
        let heads_dir = store.join(".jj/repo/op_heads/heads");

        // The publisher's first step, under jj's own op-heads lock (the one
        // `UnpublishedOperation::publish` takes): the child is a head and the
        // parent still is.
        let workspace = load_workspace(&store).unwrap();
        let lock =
            futures::executor::block_on(workspace.repo_loader().op_heads_store().lock()).unwrap();
        std::fs::write(heads_dir.join(&child), "").unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let reader_store = store.clone();
        let reader = std::thread::spawn(move || {
            let answer = runtime().block_on(resolve_coordinate(&reader_store, "in-flight"));
            sender.send(answer).unwrap();
        });
        assert!(
            receiver
                .recv_timeout(std::time::Duration::from_millis(300))
                .is_err(),
            "the reader waits on the publisher's lock rather than refusing"
        );

        // The publisher's second step, then its release.
        std::fs::remove_file(heads_dir.join(&parent)).unwrap();
        drop(lock);
        let answer = receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the reader answers once the publication lands");
        reader.join().unwrap();
        assert_eq!(answer.unwrap(), commit);
        assert_eq!(op_heads(&store), vec![child], "the reader wrote nothing");
    }

    /// The incident's shape: a run resolving its branch while publications
    /// land one after another. Every publication passes through the instant
    /// where parent and child are both heads; no read may call that a split.
    #[test]
    fn a_reader_beside_a_publishing_writer_never_sees_a_split() {
        let (_dir, store, local, _) = conflicted_bookmark_fixture();
        let writer = std::thread::spawn({
            let store = store.clone();
            move || {
                runtime().block_on(async {
                    let mut repo = load_repo_at_head(&store).await.unwrap();
                    for n in 0..300 {
                        repo = repo
                            .start_transaction()
                            .commit(format!("publication {n}"))
                            .await
                            .unwrap();
                    }
                });
            }
        });
        let runtime = runtime();
        let mut reads = 0;
        // Polling the thread, not a flag it sets, so a writer that panics
        // ends the loop and its panic surfaces at the join.
        while !writer.is_finished() {
            match runtime.block_on(resolve_coordinate(&store, "keep-l")) {
                Ok(commit) => assert_eq!(commit, local),
                Err(error) => panic!("read {reads} beside a publication refused: {error}"),
            }
            reads += 1;
        }
        writer.join().unwrap();
        assert!(reads > 0, "the reader overlapped the publications");
        assert_eq!(op_heads(&store).len(), 1);
    }

    /// The fallback listing is taken under the lock, not after waiting for it.
    /// Waiting and then listing would let a second publication start in
    /// between, and its half-done pair is a split to the strict policy log
    /// truncation uses. Here a second publisher starts the instant the reader
    /// holds the lock and stops between its two steps; the reader still sees
    /// one head.
    #[test]
    fn the_fallback_listing_is_a_locked_snapshot() {
        let (_dir, store, local, _) = conflicted_bookmark_fixture();
        let parent = op_heads(&store).remove(0);
        let child = runtime().block_on(async {
            let repo = load_repo_at_head(&store).await.unwrap();
            let parent_id = CommitId::try_from_hex(&local).unwrap();
            let tree = repo.store().get_commit(&parent_id).unwrap().tree();
            let mut tx = repo.start_transaction();
            tx.repo_mut()
                .new_commit(vec![parent_id], tree)
                .write()
                .await
                .unwrap();
            let unpublished = tx.write("first publication").await.unwrap();
            let child = unpublished.operation().id().hex();
            unpublished.leave_unpublished();
            child
        });
        let heads_dir = store.join(".jj/repo/op_heads/heads");
        // Never loaded: the strict policy only lists it.
        let second = "ab".repeat(64);

        let workspace = load_workspace(&store).unwrap();
        let first_lock =
            futures::executor::block_on(workspace.repo_loader().op_heads_store().lock()).unwrap();
        std::fs::write(heads_dir.join(&child), "").unwrap();

        let (added_tx, added) = std::sync::mpsc::channel();
        let (finish, finish_rx) = std::sync::mpsc::channel::<()>();
        let publisher = Arc::new(std::sync::Mutex::new(None));
        let (answer_tx, answer) = std::sync::mpsc::channel();
        let reader = std::thread::spawn({
            let (store, heads_dir, second, publisher) = (
                store.clone(),
                heads_dir.clone(),
                second.clone(),
                publisher.clone(),
            );
            move || {
                let hook_store = store.clone();
                set_after_op_heads_lock(Box::new(move || {
                    let handle = std::thread::spawn(move || {
                        let workspace = load_workspace(&hook_store).unwrap();
                        let _lock = futures::executor::block_on(
                            workspace.repo_loader().op_heads_store().lock(),
                        )
                        .unwrap();
                        std::fs::write(heads_dir.join(&second), "").unwrap();
                        added_tx.send(()).unwrap();
                        finish_rx
                            .recv_timeout(std::time::Duration::from_secs(30))
                            .unwrap();
                        std::fs::remove_file(heads_dir.join(&second)).unwrap();
                    });
                    *publisher.lock().unwrap() = Some(handle);
                    // Room for the second publisher to write its head, were
                    // the reader's listing not under the lock.
                    std::thread::sleep(std::time::Duration::from_millis(300));
                }));
                let workspace = load_workspace(&store).unwrap();
                let heads = runtime()
                    .block_on(settled_head_of(
                        workspace.repo_path(),
                        workspace.repo_loader(),
                        AncestorHeads::Keep,
                    ))
                    .unwrap();
                answer_tx
                    .send(match heads {
                        OperationHeads::Settled(operation) => Ok(operation.id().hex()),
                        OperationHeads::Split(heads) => Err(heads),
                    })
                    .unwrap();
            }
        });
        assert!(
            answer
                .recv_timeout(std::time::Duration::from_millis(300))
                .is_err(),
            "the reader waits on the first publisher's lock"
        );
        std::fs::remove_file(heads_dir.join(&parent)).unwrap();
        drop(first_lock);

        let answer = answer
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("the reader answers");
        reader.join().unwrap();
        assert_eq!(
            answer,
            Ok(child.clone()),
            "the listing saw the second publication's first step"
        );
        added
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("the second publisher ran once the reader let go");
        finish.send(()).unwrap();
        let handle = publisher.lock().unwrap().take().expect("the hook ran");
        handle.join().unwrap();
        assert_eq!(op_heads(&store), vec![child]);
    }

    /// A writer that died between adding its head and removing its parent's
    /// leaves a head that is an ancestor of another. A reader answers from the
    /// descendant, as jj would, and leaves the stale file for the next writer;
    /// a pass that rewrites the log still refuses it.
    #[test]
    fn a_stale_ancestor_head_is_read_past_without_being_removed() {
        let (_dir, store, local, _) = conflicted_bookmark_fixture();
        let parent = op_heads(&store).remove(0);
        let commit = commit_with_bookmark(&store, &local, "after-crash");
        let child = op_heads(&store).remove(0);
        std::fs::write(store.join(".jj/repo/op_heads/heads").join(&parent), "").unwrap();
        let mut both = vec![parent, child.clone()];
        both.sort();
        assert_eq!(op_heads(&store), both);

        assert_eq!(
            runtime()
                .block_on(resolve_coordinate(&store, "after-crash"))
                .unwrap(),
            commit
        );
        assert_eq!(
            settled_operation(&store).unwrap(),
            SettledOperation::Single(child)
        );
        let workspace = load_workspace(&store).unwrap();
        let kept = runtime()
            .block_on(settled_head_of(
                workspace.repo_path(),
                workspace.repo_loader(),
                AncestorHeads::Keep,
            ))
            .unwrap();
        assert!(
            matches!(&kept, OperationHeads::Split(heads) if *heads == both),
            "log truncation still refuses a stale ancestor head"
        );
        assert_eq!(op_heads(&store), both, "reading past it removes nothing");
    }

    /// The pure operation query and the pinned read environments built on it,
    /// against the real jj CLI: a split log is reported, never merged, by the
    /// query and by every read probe run through a pinned environment, while
    /// the same probe unpinned merges it.
    #[test]
    fn pinned_reads_observe_a_split_operation_log_without_settling_it() {
        let Some(bin) = jj::testing::jj_bin() else {
            return;
        };
        let (dir, store, local, _) = conflicted_bookmark_fixture();
        let jj = jj::JjEnv::with_binary(bin, &dir.path().join("home"));

        // Settled: the query names the one head, and a pinned read answers.
        let settled = op_heads(&store);
        assert_eq!(settled.len(), 1);
        assert_eq!(
            settled_operation(&store).unwrap(),
            SettledOperation::Single(settled[0].clone())
        );
        let pinned = jj.pin_settled_read(&store).unwrap();
        assert_eq!(pinned.pinned_operation(), Some(settled[0].as_str()));
        assert_eq!(
            jj::bookmark_commit_checked(&pinned, &store, "keep-l").unwrap(),
            Some(local.clone())
        );
        assert_eq!(op_heads(&store), settled);

        // A candidate built and then undone is hidden, yet stays readable by its
        // full ID from the current operation: the landing validator's shape.
        let candidate = commit_with_bookmark(&store, &local, "candidate");
        jj.run(
            &store,
            &["op", "restore", &settled[0], "--ignore-working-copy"],
            "test: undo the candidate",
        )
        .unwrap();
        let restored = op_heads(&store);
        assert_eq!(restored.len(), 1);
        let reader = jj.pin_settled_read(&store).unwrap();
        assert_eq!(
            jj::revset_commit_checked(&reader, &store, &format!("{candidate} & visible()"))
                .unwrap(),
            None,
            "the undone candidate is hidden"
        );
        let reader = jj.pin_immutable_read(&store, &[&candidate]).unwrap();
        assert_eq!(
            jj::file_show(&reader, &store, &candidate, "f.txt").unwrap(),
            b"base\n"
        );
        assert_eq!(op_heads(&store), restored);

        // Split: the query reports both heads and writes nothing.
        let (left, right) = split_operations(&store, &local);
        let split = op_heads(&store);
        assert_eq!(split.len(), 2, "fixture must have concurrent operations");
        assert_eq!(
            settled_operation(&store).unwrap(),
            SettledOperation::Split(split.clone())
        );
        assert_eq!(op_heads(&store), split, "the query writes nothing");
        let _ = jj
            .pin_settled_read(&store)
            .err()
            .expect("a split log refuses a symbolic pin");
        assert_eq!(op_heads(&store), split);

        // An immutable read pins to a head that indexes what it reads: each side
        // holds only its own commit, both hold the shared history.
        let left_reader = jj.pin_immutable_read(&store, &[&left]).unwrap();
        let right_reader = jj.pin_immutable_read(&store, &[&right]).unwrap();
        assert_ne!(
            left_reader.pinned_operation(),
            right_reader.pinned_operation()
        );
        assert!(jj.pin_immutable_read(&store, &[&left, &right]).is_err());
        let shared = jj
            .pin_immutable_read(&store, &[&local, &candidate])
            .unwrap();
        assert_eq!(shared.pinned_operation(), Some(split[0].as_str()));
        assert_eq!(op_heads(&store), split);

        // Every read probe, pinned, leaves both heads.
        assert_eq!(
            jj::bookmark_commit_checked(&left_reader, &store, "left").unwrap(),
            Some(left.clone())
        );
        assert_eq!(op_heads(&store), split, "bookmark_commit_checked");
        assert_eq!(
            jj::bookmark_commit(&right_reader, &store, "right"),
            Some(right.clone())
        );
        assert_eq!(op_heads(&store), split, "bookmark_commit");
        assert!(jj::conflicted_commits_checked(
            &left_reader,
            &store,
            "::bookmarks(exact:\"left\")"
        )
        .unwrap()
        .is_empty());
        assert_eq!(op_heads(&store), split, "conflicted_commits_checked");
        assert!(!jj::branch_has_conflict(&left_reader, &store, "left").unwrap());
        assert_eq!(op_heads(&store), split, "branch_has_conflict");
        assert!(jj::revset_descends_from(
            &left_reader,
            &store,
            "bookmarks(exact:\"left\")",
            &local
        ));
        assert_eq!(op_heads(&store), split, "revset_descends_from");
        assert_eq!(
            jj::file_show(&shared, &store, &candidate, "f.txt").unwrap(),
            b"base\n"
        );
        assert_eq!(op_heads(&store), split, "file_show");

        // The same read unpinned is not a read: it merges the split log.
        assert_eq!(
            jj::bookmark_commit(&jj, &store, "keep-l"),
            Some(local.clone())
        );
        assert_eq!(
            op_heads(&store).len(),
            1,
            "jj 0.42 merges a split log on any unpinned load at head"
        );
    }

    /// The Git-object reads (tree hash, tree entries, own patch) find the
    /// store's backend from disk: on a split operation log they answer for exact
    /// commits and leave both heads, from the store itself, from a secondary
    /// workspace's pointer file, and from a plain Git checkout.
    #[test]
    fn git_object_reads_resolve_the_backend_without_loading_jj() {
        let Some(bin) = jj::testing::jj_bin() else {
            return;
        };
        let (dir, store, local, _) = conflicted_bookmark_fixture();
        let project = dir.path().join("project");
        let jj = jj::JjEnv::with_binary(bin, &dir.path().join("home"));
        let (left, _right) = split_operations(&store, &local);
        let split = op_heads(&store);
        assert_eq!(split.len(), 2, "fixture must have concurrent operations");

        // A secondary workspace names the store through a pointer file.
        let secondary = dir.path().join("secondary");
        std::fs::create_dir_all(secondary.join(".jj")).unwrap();
        std::fs::write(
            secondary.join(".jj/repo"),
            store.join(".jj/repo").to_string_lossy().as_bytes(),
        )
        .unwrap();

        let tree = git_rev(&project, &format!("{left}^{{tree}}"));
        for root in [&store, &secondary, &project] {
            assert_eq!(
                jj::sealed_tree_hash_via_git(&jj, root, &left).unwrap(),
                tree,
                "{}",
                root.display()
            );
            assert!(jj::tree_entries(&jj, root, &left)
                .unwrap()
                .iter()
                .any(|(path, _)| path == "f.txt"));
            let own = jj::own_patch_against(&jj, root, &left, &local).unwrap();
            assert_eq!(own.base, local);
            assert_eq!(
                op_heads(&store),
                split,
                "{} settled nothing",
                root.display()
            );
        }
        assert_eq!(
            jj::backend_git_dir(&secondary),
            jj::backend_git_dir(&store),
            "a workspace and its store share one backend"
        );

        // A `.jj` that names no readable store is an error, never a guess.
        let broken = dir.path().join("broken");
        std::fs::create_dir_all(broken.join(".jj")).unwrap();
        assert!(jj::sealed_tree_hash_via_git(&jj, &broken, &left).is_err());
    }

    #[test]
    fn literal_reads_refuse_divergent_operations_without_publishing_a_merge() {
        let (_dir, store, local, _) = conflicted_bookmark_fixture();
        runtime().block_on(async {
            let repo = load_repo_at_head(&store).await.unwrap();
            let parent_id = CommitId::try_from_hex(&local).unwrap();
            let parent = repo.store().get_commit(&parent_id).unwrap();
            let mut left = repo.start_transaction();
            let left_commit = left
                .repo_mut()
                .new_commit(vec![parent_id.clone()], parent.tree())
                .set_description("left operation only")
                .write()
                .await
                .unwrap();
            left.repo_mut().set_local_bookmark_target(
                RefName::new("left"),
                RefTarget::normal(left_commit.id().clone()),
            );
            let mut right = repo.start_transaction();
            let right_commit = right
                .repo_mut()
                .new_commit(vec![parent_id], parent.tree())
                .set_description("right operation only")
                .write()
                .await
                .unwrap();
            right.repo_mut().set_local_bookmark_target(
                RefName::new("right"),
                RefTarget::normal(right_commit.id().clone()),
            );
            left.commit("concurrent left").await.unwrap();
            right.commit("concurrent right").await.unwrap();
            let mut before = repo.op_heads_store().get_op_heads().await.unwrap();
            before.sort();
            assert_eq!(before.len(), 2, "fixture must have concurrent operations");

            let expected = before.iter().map(|head| head.hex()).collect::<Vec<_>>();
            for coordinate in ["main", "agent/x"] {
                let error = resolve_coordinate(&store, coordinate).await.unwrap_err();
                assert_eq!(
                    error,
                    CoordinateResolutionError::Unsettled {
                        heads: expected.clone()
                    }
                );
            }
            assert_eq!(resolve_coordinate(&store, &local).await.unwrap(), local);
            let ancestry = history::ancestry(
                &store,
                &local,
                &local,
                10,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert_eq!(ancestry.ahead.count, 0);
            assert_eq!(ancestry.behind.count, 0);
            assert!(ancestry.from_in_to && ancestry.to_in_from);
            for id in [left_commit.id().hex(), right_commit.id().hex()] {
                assert_eq!(resolve_coordinate(&store, &id).await.unwrap(), id);
            }
            let across = history::ancestry(
                &store,
                &left_commit.id().hex(),
                &right_commit.id().hex(),
                10,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
            assert_eq!(across.ahead.count, 1);
            assert_eq!(across.behind.count, 1);
            assert_eq!(across.merge_base.as_deref(), Some(local.as_str()));
            let mut after = repo.op_heads_store().get_op_heads().await.unwrap();
            after.sort();
            assert_eq!(
                after, before,
                "inspection must not reconcile operation heads"
            );
        });
    }

    /// Resolution as it was before names were answered from the view: the
    /// conflicted-name probe, `name@remote`, then jj's whole resolver.
    fn resolve_symbol_as_jj(
        repo: &ReadonlyRepo,
        coordinate: &str,
    ) -> Result<CommitId, CoordinateResolutionError> {
        if let Some(conflicted) = conflicted_local_bookmark(repo.view(), coordinate) {
            return Err(conflicted);
        }
        if let Some((name, remote)) = coordinate.rsplit_once('@') {
            if !name.is_empty() && !remote.is_empty() {
                let remote_ref = repo.view().get_remote_bookmark(RemoteRefSymbol {
                    name: name.as_ref(),
                    remote: remote.as_ref(),
                });
                return match remote_ref.target.as_resolved() {
                    Some(Some(id)) => Ok(id.clone()),
                    Some(None) => Err(CoordinateResolutionError::Absent {
                        coordinate: coordinate.to_string(),
                        diagnostic: "remote bookmark is absent".to_string(),
                    }),
                    None => Err(CoordinateResolutionError::Ambiguous(coordinate.to_string())),
                };
            }
        }
        resolve_with_symbol_resolver(repo, coordinate)
    }

    /// The view-only stage answers exactly what jj's resolver would, error
    /// variant and diagnostic included, across every kind of name it reads
    /// and every kind it hands back.
    #[test]
    fn view_resolution_agrees_with_jj_symbol_resolution() {
        let (dir, commit, _, ambiguous) = fixture();
        let path = dir.path().to_str().unwrap();
        let head = command("git", &["-C", path, "rev-parse", "HEAD"]);
        let parent = command("git", &["-C", path, "rev-parse", "HEAD~1"]);
        let id = |hex: &str| CommitId::try_from_hex(hex).unwrap();
        let conflicted = || RefTarget::from_legacy_form([], [id(&head), id(&parent)]);
        runtime().block_on(async {
            let repo = load_repo_at_head(dir.path()).await.unwrap();
            let mut tx = repo.start_transaction();
            let view = tx.repo_mut();
            view.set_local_tag_target(RefName::new("v1"), RefTarget::normal(id(&parent)));
            view.set_local_tag_target(RefName::new("ctag"), conflicted());
            // A tag shadows a bookmark of the same name, conflicted or not.
            view.set_local_tag_target(RefName::new("shadow"), RefTarget::normal(id(&parent)));
            view.set_local_bookmark_target(RefName::new("shadow"), RefTarget::normal(id(&head)));
            view.set_local_tag_target(RefName::new("cshadow"), conflicted());
            view.set_local_bookmark_target(RefName::new("cshadow"), RefTarget::normal(id(&head)));
            view.set_local_bookmark_target(RefName::new("cbm"), conflicted());
            view.set_git_ref_target(
                jj_lib::ref_name::GitRefName::new("refs/custom/x"),
                RefTarget::normal(id(&parent)),
            );
            view.set_git_ref_target(jj_lib::ref_name::GitRefName::new("refs/conf"), conflicted());
            view.set_remote_bookmark(
                RefName::new("rb").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                jj_lib::op_store::RemoteRef {
                    target: conflicted(),
                    state: jj_lib::op_store::RemoteRefState::New,
                },
            );
            tx.commit("differential fixture").await.unwrap();
        });
        let repo = runtime().block_on(load_repo_at_head(dir.path())).unwrap();
        let change = repo
            .store()
            .get_commit(&id(&commit))
            .unwrap()
            .change_id()
            .reverse_hex();
        let names = [
            "main",
            "feature",
            "v1",
            "ctag",
            "shadow",
            "cshadow",
            "cbm",
            "refs/custom/x",
            "custom/x",
            "refs/conf",
            "conf",
            "heads/main",
            "refs/heads/main",
            "main@origin",
            "nope@origin",
            "rb@origin",
            "absent-name",
            &commit[..12],
            &change[..8],
            &ambiguous,
        ];
        let mut answered_by_view = 0;
        for coordinate in names {
            if resolve_from_view(repo.view(), coordinate).is_some() {
                answered_by_view += 1;
            }
            assert_eq!(
                resolve_symbol_at(&repo, coordinate),
                resolve_symbol_as_jj(&repo, coordinate),
                "{coordinate}"
            );
        }
        assert!(
            answered_by_view >= 10,
            "the view stage answered only {answered_by_view} names"
        );
    }

    #[test]
    fn rejects_an_empty_coordinate_before_loading_a_repository() {
        let result = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(resolve_coordinate(Path::new("missing"), "  "));
        assert_eq!(
            result,
            Err(CoordinateResolutionError::Invalid(String::new()))
        );
    }

    /// The in-process precheck agrees with the CLI reads it stands in for: a
    /// settled bookmark reads its tip and resolves the destination, an absent
    /// one reads no tip, and a conflicted name is flagged so the reconcile runs
    /// its repair.
    #[test]
    fn the_bookmark_precheck_reads_settled_absent_and_conflicted_bookmarks() {
        let (dir, store, local, _git_side) = conflicted_bookmark_fixture();
        let main = git_rev(&dir.path().join("project"), "main");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let settled = runtime
            .block_on(bookmark_precheck(&store, "main", "keep-l"))
            .unwrap();
        assert_eq!(
            settled,
            BookmarkPrecheck {
                destination: Some(main),
                tip: Some(local),
                name_conflicted: false,
                divergent: false,
            }
        );
        assert!(settled.is_settled());

        let absent = runtime
            .block_on(bookmark_precheck(&store, "no-such-destination", "nowhere"))
            .unwrap();
        assert_eq!(absent.destination, None, "left to the CLI to resolve");
        assert_eq!(absent.tip, None);
        assert!(absent.is_settled());

        let conflicted = runtime
            .block_on(bookmark_precheck(&store, "main", "agent/x"))
            .unwrap();
        assert!(conflicted.name_conflicted);
        assert_eq!(conflicted.tip, None);
        assert!(!conflicted.is_settled());
    }
}
