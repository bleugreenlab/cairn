//! Publication records and store-native proofs of landed node ranges.

use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};

/// What one fast-forward publication puts on the target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", from = "PublicationWire")]
pub struct Publication {
    pub target_branch: String,
    /// What origin's target held when the publication was leased: the old
    /// value the remote update expects, and where recovery's proof stops.
    pub expected_old: String,
    /// What the store's target held: the exact commit the landing was
    /// prepared, bound and validated on, and the old value of the store's own
    /// target compare-and-swap. It differs from `expected_old` when the store
    /// holds target commits origin does not (an integration branch's
    /// unpublished or rewritten commits); on the default branch they are equal.
    pub target_before: String,
    pub landing_commit: String,
    pub landing_tree: String,
    pub source_branch: String,
    /// The exact prepared source head the landing was validated from.
    pub source_before: String,
    /// The commit the source bookmark is moved to once the target accepts the
    /// publication (the landing commit, for a squash the store re-points the
    /// source onto). This is what the record names for branch cleanup.
    pub source_after: String,
    /// How the landing commit relates to the expected old target. Intents
    /// journaled before this field existed are squashes.
    #[serde(default)]
    pub shape: PublicationShape,
    /// A [`PublicationShape::Merge`]'s second parent: the upstream commit the
    /// merge takes in. Every other shape has none, and a merge intent without
    /// it is never recognised as landed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_parent: Option<String>,
}

/// A journaled publication as written. Intents journaled before
/// `target_before` existed were prepared on the target origin held, so it
/// falls back to `expected_old`; before `shape`, every publication was a
/// squash.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublicationWire {
    target_branch: String,
    expected_old: String,
    #[serde(default)]
    target_before: Option<String>,
    landing_commit: String,
    landing_tree: String,
    source_branch: String,
    source_before: String,
    source_after: String,
    #[serde(default)]
    shape: PublicationShape,
    #[serde(default)]
    merge_parent: Option<String>,
}

impl From<PublicationWire> for Publication {
    fn from(wire: PublicationWire) -> Self {
        Self {
            target_before: wire
                .target_before
                .unwrap_or_else(|| wire.expected_old.clone()),
            target_branch: wire.target_branch,
            expected_old: wire.expected_old,
            landing_commit: wire.landing_commit,
            landing_tree: wire.landing_tree,
            source_branch: wire.source_branch,
            source_before: wire.source_before,
            source_after: wire.source_after,
            shape: wire.shape,
            merge_parent: wire.merge_parent,
        }
    }
}

/// How a publication's landing commit sits on the expected old target, which
/// decides how recovery recognises it in origin's history.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PublicationShape {
    /// One commit whose only parent is the expected old target, with the
    /// validated tree.
    #[default]
    Squash,
    /// The prepared head itself: the owner's own commits above the expected
    /// old target, preserved (an integration-branch child landing, or a fork
    /// that is only behind upstream taking upstream's tip).
    FastForward,
    /// One commit whose first parent is the expected old target and whose
    /// second is [`Publication::merge_parent`], upstream's commit, with the
    /// validated tree: a fork's default branch taking upstream in. Only an
    /// upstream sync lands this shape.
    Merge,
    /// A sealed merge-queue chain, recognised by exact landing ancestry.
    Chain,
}

/// The `executing` event's detail. `publication` must stay its first and only
/// key in legacy records; it remains first when routing and issue-generation
/// metadata follows, because journal queries recognise that prefix.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublicationDetail {
    pub publication: Publication,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub local: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issue_generation: Option<i64>,
    /// Whether the trusted preview policy matched the diff this publication
    /// lands (`previews::relevance::for_landing`): a fact for the adoption
    /// metric's denominator, never a condition the landing checked. Intents
    /// journaled before it existed, or whose diff could not be judged, omit
    /// it and stay unknown rather than not-relevant. Intents journaled while
    /// previews held merges spelled it `previewRequired`.
    #[serde(
        default,
        alias = "previewRequired",
        skip_serializing_if = "Option::is_none"
    )]
    pub preview_relevant: Option<bool>,
    /// An operator request's intent: who landed it, in place of a merge
    /// request. The journal writes it as the last key (`merge::journal_detail`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subject: Option<JournalSubject>,
}

/// The `subject` key of the journal rows of a landing no merge request owns:
/// an operator request's, or an upstream sync's (`merge::ownerless_subject`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalSubject {
    #[serde(default)]
    pub operator_request: Option<OperatorRequestSubject>,
    #[serde(default)]
    pub upstream_sync: Option<OperatorRequestSubject>,
    /// The publication of a sealed merge-queue batch, named by its source pin.
    #[serde(default)]
    pub merge_queue_batch: Option<OperatorRequestSubject>,
}

/// The ownerless attempt a journal row belongs to: an operator request's, or
/// an upstream sync's, each by the same four facts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorRequestSubject {
    pub attempt_id: String,
    pub project_id: String,
    pub source: String,
    pub target: String,
}

pub fn parse_intent(detail: &str) -> Option<Publication> {
    serde_json::from_str::<PublicationDetail>(detail)
        .ok()
        .map(|detail| detail.publication)
}

pub async fn recorded_publication(
    db: &LocalDb,
    mr_id: &str,
    commit: &str,
) -> Result<Option<Publication>, String> {
    let intents = db
        .query_all(
            "SELECT detail FROM merge_attempt_events
              WHERE merge_request_id = ?1 AND state = 'executing'
                AND detail LIKE '{\"publication\":%'
              ORDER BY created_at DESC, rowid DESC",
            params![mr_id.to_string()],
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("the merge journal is unreadable: {error}"))?;
    Ok(intents
        .iter()
        .filter_map(|detail| parse_intent(detail))
        .find(|publication| publication.landing_commit == commit))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeLandingRange {
    pub base: String,
    pub tip: String,
    pub target: String,
    pub source: String,
    /// The source bookmark that was consumed, even if it was not moved.
    pub source_tip: Option<String>,
}

#[derive(Default)]
pub struct LandingHistoryCache {
    targets: std::sync::Mutex<
        std::collections::HashMap<(std::path::PathBuf, String, String), TargetHistory>,
    >,
}

struct TargetHistory {
    next: Option<String>,
    seen: std::collections::HashSet<String>,
}

pub enum NodeLanding {
    NotLanded,
    NewLiveWork,
    Proved(NodeLandingRange),
}

/// The target delta of an accepted landing, unless the caller supplied a new
/// live tip. An error means a landing cannot be proved. A journal entry is
/// evidence only if it names the exact recorded merged commit.
pub async fn recorded_node_landing_range(
    db: &LocalDb,
    job_id: &str,
    repo: &std::path::Path,
    config_dir: &std::path::Path,
    history: std::sync::Arc<LandingHistoryCache>,
    live_tip: Option<&str>,
) -> Result<NodeLanding, String> {
    let landed = db
        .query_opt(
            "SELECT m.id, m.merged_commit, m.source_branch, m.target_branch,
                    m.merge_method, m.head_sha, m.project_id = j.project_id,
                    m.merged_source_commit
               FROM jobs j JOIN merge_requests m ON
                    (m.job_id = j.id OR m.job_id IN (
                        SELECT id FROM action_runs WHERE parent_job_id = j.id
                    ))
              WHERE j.id = ?1 AND m.status = 'merged'
              ORDER BY m.opened_at DESC, m.id DESC LIMIT 1",
            params![job_id.to_string()],
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.opt_text(5)?,
                    row.i64(6)? != 0,
                    row.opt_text(7)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("the node's landing is unreadable: {error}"))?;
    let Some((mr_id, commit, source, target, method, head, same_project, settled_source)) = landed
    else {
        return Ok(NodeLanding::NotLanded);
    };
    if !same_project {
        return Err(format!("merged request {mr_id} belongs to another project"));
    }
    let publication = match commit.as_deref() {
        Some(commit) => recorded_publication(db, &mr_id, commit).await?,
        None => None,
    };
    if publication
        .as_ref()
        .is_some_and(|intent| intent.source_branch != source || intent.target_branch != target)
    {
        return Err(format!(
            "publication for {mr_id} disagrees with its source or target"
        ));
    }
    let source_tip = publication
        .as_ref()
        .map(|intent| intent.source_before.clone())
        .or_else(|| settled_source.clone())
        .or(head);
    if let Some(live) = live_tip {
        if source_tip.as_deref().is_some_and(|source| source != live)
            && commit.as_deref() != Some(live)
            && settled_source.as_deref() != Some(live)
            && publication
                .as_ref()
                .is_none_or(|intent| intent.source_after != live)
        {
            return Ok(NodeLanding::NewLiveWork);
        }
    }
    let commit =
        commit.ok_or_else(|| format!("merged request {mr_id} records no merged commit"))?;
    if publication.is_none() && method != "squash" {
        return Err(format!(
            "merged request {mr_id} has no matching publication or recorded squash"
        ));
    }
    let repo_path = crate::jj::project_store_dir(config_dir, repo);
    let range = tokio::task::spawn_blocking(move || {
        use cairn_codec::objects::ObjectStore;
        let _lease = crate::jj::StoreObjectLease::for_store(&repo_path)?;
        let git_dir = crate::jj::store_git_dir(&repo_path).ok_or_else(|| {
            format!(
                "project store {} has no Git backing store",
                repo_path.display()
            )
        })?;
        let store = ObjectStore::new(&git_dir, None)?;
        let parents = store.commit_parents(&commit)?;
        let base = if let Some(ref publication) = publication {
            publication.target_before.clone()
        } else {
            let [parent] = parents.as_slice() else {
                return Err(format!(
                    "recorded squash {commit} does not have exactly one parent"
                ));
            };
            let target_head = crate::jj::read_local_branch_state(&repo_path, &target)?
                .bookmark
                .ok_or_else(|| format!("target bookmark {target} is missing"))?;
            let mut targets = history
                .targets
                .lock()
                .expect("landing history cache poisoned");
            let chain = targets
                .entry((repo_path, target.clone(), target_head.clone()))
                .or_insert_with(|| TargetHistory {
                    next: Some(target_head),
                    seen: Default::default(),
                });
            while !chain.seen.contains(&commit) {
                let Some(next) = chain.next.as_deref() else {
                    return Err(format!(
                        "{commit} is not on {target}'s first-parent history"
                    ));
                };
                if chain.seen.len() >= 100_000 {
                    return Err(format!(
                        "{target}'s first-parent proof exceeds 100,000 commits"
                    ));
                }
                let previous = store.commit_parents(next)?.into_iter().next();
                chain.seen.insert(next.to_string());
                chain.next = previous;
            }
            parent.clone()
        };
        store.commit_parents(&base)?;
        Ok(NodeLanding::Proved(NodeLandingRange {
            base,
            tip: commit,
            target,
            source,
            source_tip,
        }))
    })
    .await
    .map_err(|error| format!("reading landing objects: {error}"))?;
    range.map_err(|error| format!("cannot prove landing of {mr_id}: {error}"))
}
