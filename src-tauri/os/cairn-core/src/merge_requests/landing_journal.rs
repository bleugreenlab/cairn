//! Durable landing intents and outcome queries shared by PR and operator work.

use crate::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};
use uuid::Uuid;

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
    /// A merge-queue batch's sealed candidate, published unchanged: a chain of
    /// member and regeneration commits above the expected old target, none of
    /// whose trees but the last is the validated one. It is recognised only by
    /// exact identity: landed exactly when the landing commit is the target's
    /// tip or an ancestor of it.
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
/// an operator request's, an upstream sync's, or a merge-queue batch's
/// ([`ownerless_subject`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalSubject {
    #[serde(default)]
    pub operator_request: Option<OperatorRequestSubject>,
    #[serde(default)]
    pub upstream_sync: Option<OperatorRequestSubject>,
    /// A merge-queue batch's publication. Its `source` is the batch's pin
    /// (`transaction::merge_queue_pin_ref`), which names the batch.
    #[serde(default)]
    pub merge_queue_batch: Option<OperatorRequestSubject>,
}

/// The attempt-id prefix of a merge-queue batch's publication, which the
/// journal's `job_id` column carries as its owner.
pub const MERGE_QUEUE_ATTEMPT_PREFIX: &str = "mq-";

/// Whether `attempt_id` is a merge-queue batch's publication.
pub fn is_merge_queue_attempt(attempt_id: &str) -> bool {
    attempt_id.starts_with(MERGE_QUEUE_ATTEMPT_PREFIX)
}

/// The ownerless attempt a journal row belongs to: an operator request's, an
/// upstream sync's, or a merge-queue batch's, each by the same four facts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorRequestSubject {
    pub attempt_id: String,
    pub project_id: String,
    pub source: String,
    pub target: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationOutcome {
    /// Definitive refusal: no publication happened and no recovery hold is needed.
    Refused(String),
    /// The target no longer held the expected old commit, or the update was
    /// not a fast-forward. Nothing was published.
    TargetMoved { observed: Option<String> },
    /// The transport cannot say whether the update was applied.
    Unknown(String),
    /// The update was applied; `detail` is what the landing recorded beyond an
    /// ordinary one.
    Accepted { detail: Option<String> },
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

/// An ungated publication whose outcome was never settled.
pub struct PendingPublication {
    pub attempt_id: String,
    pub project_id: String,
    /// `None` for an operator request's publication.
    pub merge_request_id: Option<String>,
    /// The operator request a publication with no merge request belongs to,
    /// as its intent says.
    pub request: Option<OperatorRequestSubject>,
    /// The upstream sync a publication with no merge request belongs to.
    pub sync: Option<OperatorRequestSubject>,
    /// The merge-queue batch a publication with no merge request belongs to.
    pub batch: Option<OperatorRequestSubject>,
    pub job_id: String,
    pub target_ref: String,
    pub source_ref: String,
    pub policy_json: String,
    pub next_sequence: i64,
    pub publication: Publication,
    pub local: bool,
    pub generation: Option<i64>,
}

/// Whether operator request attempt `attempt_id` has a publication whose
/// outcome is not yet settled. Landing recovery settles it first; until then
/// the request's own recovery leaves the attempt claimed.
pub async fn request_publication_pending(db: &LocalDb, attempt_id: &str) -> Result<bool, String> {
    Ok(pending_publications(db, None).await?.iter().any(|pending| {
        pending.merge_request_id.is_none()
            && pending.sync.is_none()
            && pending.batch.is_none()
            && pending.job_id == attempt_id
    }))
}

/// Whether upstream sync attempt `attempt_id` has a publication whose outcome
/// is not yet settled. Until landing recovery settles it, its sync branch is
/// the recovery's to end, never the driver's.
pub async fn sync_publication_pending(db: &LocalDb, attempt_id: &str) -> Result<bool, String> {
    Ok(pending_publications(db, None)
        .await?
        .iter()
        .any(|pending| pending.sync.is_some() && pending.job_id == attempt_id))
}

/// Whether merge-queue batch `batch_id` has a publication whose outcome is not
/// yet settled. Until landing recovery settles it, the batch's landing is
/// unknown: the driver neither lands its members nor publishes it again.
pub async fn batch_publication_pending(db: &LocalDb, batch_id: &str) -> Result<bool, String> {
    let pin = crate::orchestrator::landing::transaction::merge_queue_pin_ref(batch_id);
    Ok(pending_publications(db, None).await?.iter().any(|pending| {
        pending
            .batch
            .as_ref()
            .is_some_and(|batch| batch.source == pin)
    }))
}

/// Where publication attempt `attempt_id` stands in the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptSettlement {
    /// No publication intent was journaled. A publication journals its
    /// intent before it pushes, so nothing was pushed.
    NoIntent,
    /// The intent is journaled and its outcome is not settled: landing
    /// recovery's to settle.
    Pending,
    /// Origin accepted it.
    Landed,
    /// It settled without landing.
    NotLanded,
}

/// How publication attempt `attempt_id` settled, from its journal.
pub async fn publication_settlement(
    db: &LocalDb,
    attempt_id: &str,
) -> Result<AttemptSettlement, String> {
    let latest = db
        .query_opt(
            "SELECT e.state FROM merge_attempt_events e
              WHERE e.attempt_id = ?1
                AND EXISTS (SELECT 1 FROM merge_attempt_events i
                             WHERE i.attempt_id = e.attempt_id AND i.state = 'executing'
                               AND i.detail LIKE '{\"publication\":%')
              ORDER BY e.sequence DESC LIMIT 1",
            params![attempt_id],
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("publication {attempt_id}'s journal is unreadable: {error}"))?;
    Ok(match latest.as_deref() {
        None => AttemptSettlement::NoIntent,
        Some("executing" | "indeterminate") => AttemptSettlement::Pending,
        Some("succeeded") => AttemptSettlement::Landed,
        Some(_) => AttemptSettlement::NotLanded,
    })
}

pub async fn pending_publications(
    db: &LocalDb,
    mr_id: Option<&str>,
) -> Result<Vec<PendingPublication>, String> {
    let rows = db
        .query_all(
            "SELECT e.attempt_id, e.project_id, e.merge_request_id, e.job_id, e.target_ref,
                    e.source_ref, e.policy_json, e.sequence,
                    (SELECT i.detail FROM merge_attempt_events i
                      WHERE i.attempt_id = e.attempt_id AND i.state = 'executing'
                        AND i.detail LIKE '{\"publication\":%'
                      ORDER BY i.sequence LIMIT 1)
               FROM merge_attempt_events e
              WHERE e.state IN ('executing', 'indeterminate')
                AND (?1 IS NULL OR e.merge_request_id = ?1)
                AND e.sequence = (SELECT MAX(l.sequence) FROM merge_attempt_events l
                                   WHERE l.attempt_id = e.attempt_id)
                AND EXISTS (SELECT 1 FROM merge_attempt_events i
                             WHERE i.attempt_id = e.attempt_id AND i.state = 'executing'
                               AND i.detail LIKE '{\"publication\":%')",
            params![mr_id.map(str::to_string)],
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.text(6)?,
                    row.i64(7)?,
                    row.opt_text(8)?,
                ))
            },
        )
        .await
        .map_err(|error| format!("unsettled publications are unreadable: {error}"))?;
    Ok(rows
        .into_iter()
        .filter_map(
            |(
                attempt_id,
                project_id,
                mr,
                job_id,
                target_ref,
                source_ref,
                policy,
                sequence,
                detail,
            )| {
                let publication = detail.as_deref().and_then(parse_intent);
                if publication.is_none() {
                    log::warn!(
                        "publication {attempt_id} is unsettled but its intent is unreadable"
                    );
                }
                let metadata = detail
                    .as_deref()
                    .and_then(|detail| serde_json::from_str::<PublicationDetail>(detail).ok());
                let local = metadata
                    .as_ref()
                    .and_then(|value| value.local)
                    .unwrap_or(false);
                let generation = metadata.as_ref().and_then(|value| value.issue_generation);
                let subject = metadata.and_then(|value| value.subject);
                let (request, sync, batch) = match subject {
                    Some(subject) => (
                        subject.operator_request,
                        subject.upstream_sync,
                        subject.merge_queue_batch,
                    ),
                    None => (None, None, None),
                };
                Some(PendingPublication {
                    local,
                    generation,
                    request,
                    sync,
                    batch,
                    attempt_id,
                    project_id,
                    merge_request_id: mr,
                    job_id,
                    target_ref,
                    source_ref,
                    policy_json: policy,
                    next_sequence: sequence + 1,
                    publication: publication?,
                })
            },
        )
        .collect())
}

/// Whether `mr_id` has a publication whose outcome Cairn does not yet know.
/// While it does, a closed pull request is not evidence the change did not
/// land.
pub async fn has_unsettled_landing(db: &LocalDb, mr_id: &str) -> bool {
    match pending_publications(db, Some(mr_id)).await {
        Ok(pending) => !pending.is_empty(),
        Err(error) => {
            // Unreadable is treated as unsettled: reading a real landing as a
            // close is the one error this guard exists to prevent.
            log::warn!("{error}");
            true
        }
    }
}

/// The identity every event of one merge attempt repeats.
#[derive(Debug, Clone, Copy)]
pub struct MergeAttemptJournal<'a> {
    pub attempt_id: &'a str,
    pub project_id: &'a str,
    /// `None` for an operator request's landing, which no merge request
    /// owns; its rows carry `subject.operatorRequest` in their detail instead.
    pub merge_request_id: Option<&'a str>,
    pub job_id: &'a str,
    pub target_ref: &'a str,
    pub source_ref: &'a str,
    pub policy_json: &'a str,
}

/// The optional columns of one merge attempt event: what was asked, of
/// which challenge, and the Human evidence the approval carried.
#[derive(Debug, Clone, Default)]
pub struct JournalEntry {
    pub detail: Option<String>,
    pub intent_digest_sha256: Option<String>,
    pub challenge_id: Option<String>,
    pub approval_id: Option<String>,
    pub human_principal_json: Option<String>,
    pub human_appearance_json: Option<String>,
    pub verification_json: Option<String>,
}

/// The `subject` key every row of an ownerless attempt carries, built from the
/// attempt's own identity: no merge request, and the attempt's id in `job_id`.
/// An upstream sync's attempt (`crate::jj::is_upstream_sync_attempt`) is
/// `upstreamSync`, a merge-queue batch's ([`is_merge_queue_attempt`])
/// `mergeQueueBatch`, every other one an operator request's `operatorRequest`.
/// `None` for a merge request's attempt.
fn ownerless_subject(attempt: &MergeAttemptJournal<'_>) -> Option<serde_json::Value> {
    attempt.merge_request_id.is_none().then(|| {
        let kind = if crate::jj::is_upstream_sync_attempt(attempt.job_id) {
            "upstreamSync"
        } else if is_merge_queue_attempt(attempt.job_id) {
            "mergeQueueBatch"
        } else {
            "operatorRequest"
        };
        serde_json::json!({
            kind: {
                "attemptId": attempt.job_id,
                "projectId": attempt.project_id,
                "source": attempt.source_ref,
                "target": attempt.target_ref,
            }
        })
    })
}

/// A row's `detail` as the journal stores it. A merge request's is unchanged.
/// An ownerless attempt's always carries `subject` ([`ownerless_subject`])
/// as its last key, so every reader tells a request row by what it says rather
/// than by a job lookup that comes back empty. An object detail keeps its own
/// keys first, so a publication intent still begins `{"publication":`; plain
/// text becomes its `message`.
fn journal_detail(attempt: &MergeAttemptJournal<'_>, detail: Option<&str>) -> Option<String> {
    let Some(subject) = ownerless_subject(attempt) else {
        return detail.map(str::to_string);
    };
    let subject_json = subject.to_string();
    Some(match detail {
        None => serde_json::json!({ "subject": subject }).to_string(),
        Some(text) => match serde_json::from_str::<serde_json::Value>(text) {
            Ok(serde_json::Value::Object(fields)) if fields.contains_key("subject") => {
                text.to_string()
            }
            Ok(serde_json::Value::Object(fields)) if fields.is_empty() => {
                serde_json::json!({ "subject": subject }).to_string()
            }
            Ok(serde_json::Value::Object(_)) => {
                let open = text.trim_end();
                let open = &open[..open.len() - 1];
                format!("{open},\"subject\":{subject_json}}}")
            }
            _ => serde_json::json!({ "message": text, "subject": subject }).to_string(),
        },
    })
}

/// Append one event to a merge attempt's immutable journal.
pub async fn journal_merge_attempt_event(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    sequence: i64,
    state: &str,
    entry: &JournalEntry,
) -> Result<(), String> {
    db.execute(
        "INSERT INTO merge_attempt_events (
            event_id, attempt_id, sequence, project_id, merge_request_id, job_id,
            state, target_ref, source_ref, intent_digest_sha256, challenge_id, approval_id,
            policy_json, human_principal_json, human_appearance_json, verification_json,
            detail, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
        params![
            Uuid::new_v4().to_string(),
            attempt.attempt_id,
            sequence,
            attempt.project_id,
            attempt.merge_request_id,
            attempt.job_id,
            state,
            attempt.target_ref,
            attempt.source_ref,
            entry.intent_digest_sha256.as_deref(),
            entry.challenge_id.as_deref(),
            entry.approval_id.as_deref(),
            attempt.policy_json,
            entry.human_principal_json.as_deref(),
            entry.human_appearance_json.as_deref(),
            entry.verification_json.as_deref(),
            journal_detail(attempt, entry.detail.as_deref()).as_deref(),
            chrono::Utc::now().timestamp(),
        ],
    )
    .await
    .map_err(|error| format!("Failed to journal merge attempt event: {error}"))?;
    Ok(())
}

pub async fn journal_policy_gate_event(
    db: &LocalDb,
    subject: &crate::merge_requests::context::LandingSubject,
    state: &str,
    stored_policy: &str,
    attribution: Option<&super::resolution::PrResolutionAttribution>,
    detail: Option<&str>,
) -> Result<String, String> {
    let authority_decision = attribution.map(|value| {
        serde_json::json!({
            "legacyActorKind": value.actor_kind,
            "legacyActorIdentity": value.actor_identity,
            "surface": value.surface,
        })
        .to_string()
    });
    let owner_id = subject.owner_id();
    let event_id = Uuid::new_v4().to_string();
    let detail = journal_detail(
        &MergeAttemptJournal {
            attempt_id: &event_id,
            project_id: &subject.project_id,
            merge_request_id: subject.merge_request_id(),
            job_id: owner_id,
            target_ref: &subject.target_branch,
            source_ref: &subject.source_branch,
            policy_json: stored_policy,
        },
        detail,
    );
    db.execute(
        "INSERT INTO merge_attempt_events (
            event_id, attempt_id, sequence, project_id, merge_request_id, job_id,
            state, target_ref, source_ref, policy_json, authority_decision_json,
            detail, created_at
         ) VALUES (?1, ?1, 0, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            event_id.as_str(),
            subject.project_id.as_str(),
            subject.merge_request_id(),
            owner_id,
            state,
            subject.target_branch.as_str(),
            subject.source_branch.as_str(),
            stored_policy,
            authority_decision.as_deref(),
            detail.as_deref(),
            chrono::Utc::now().timestamp(),
        ],
    )
    .await
    .map_err(|error| format!("Failed to journal merge policy decision: {error}"))?;
    Ok(event_id)
}

pub async fn journal_merge_attempt_terminal(
    db: &LocalDb,
    attempt: MergeAttemptJournal<'_>,
    state: &str,
    detail: Option<&str>,
) -> Result<(), String> {
    journal_merge_attempt_event(
        db,
        &attempt,
        1,
        state,
        &JournalEntry {
            detail: detail.map(str::to_string),
            ..JournalEntry::default()
        },
    )
    .await
}

/// An ungated publication's attempt is exactly two events: its intent, then
/// its outcome. Recovery appends after whatever is latest.
pub const INTENT_SEQUENCE: i64 = 1;
const OUTCOME_SEQUENCE: i64 = 2;

pub fn short(oid: &str) -> &str {
    &oid[..oid.len().min(12)]
}

// ─── In-flight attempts ────────────────────────────────────────────────────────────────

fn in_flight() -> &'static Mutex<HashSet<String>> {
    static IN_FLIGHT: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    IN_FLIGHT.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Marks an attempt as running in this process, so reconciliation leaves it
/// to the call that is still driving it.
pub struct InFlight(String);

impl InFlight {
    pub fn enter(attempt_id: &str) -> Self {
        if let Ok(mut set) = in_flight().lock() {
            set.insert(attempt_id.to_string());
        }
        Self(attempt_id.to_string())
    }

    /// Enter only when nothing in this process is driving the attempt, so two
    /// reconcilers that find the same unsettled attempt settle it once.
    pub fn try_enter(attempt_id: &str) -> Option<Self> {
        let mut set = in_flight().lock().ok()?;
        set.insert(attempt_id.to_string())
            .then(|| Self(attempt_id.to_string()))
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Ok(mut set) = in_flight().lock() {
            set.remove(&self.0);
        }
    }
}

pub fn is_in_flight(attempt_id: &str) -> bool {
    in_flight()
        .lock()
        .map(|set| set.contains(attempt_id))
        .unwrap_or(true)
}

/// A landing origin accepted, and the journal attempt that recorded its
/// intent. Its outcome is journaled once the landing is recorded.
#[derive(Debug, Clone)]
pub struct PublishedLanding {
    pub publication: Publication,
    pub attempt_id: String,
    /// Origin accepted the landing, but local recording or read-back remains unconfirmed.
    /// Its durable intent must stay executing until existing recovery completes it.
    pub recording_pending: Option<String>,
    /// Keeps the attempt in flight until the last copy is dropped, which the
    /// merge command does only after it has journaled the outcome.
    pub _driving: PublicationInFlight,
}

/// A publication attempt this process is driving, from its intent to its
/// outcome: landing recovery leaves it alone (`Busy`) for as long as any copy
/// is held. Without it, recovery reads a live publication's missing outcome as
/// a lost one and settles it under the command that is still recording it.
#[derive(Clone)]
pub struct PublicationInFlight {
    _held: Arc<InFlight>,
}

impl PublicationInFlight {
    /// Refused when something in this process already drives the attempt: a
    /// publication's attempt id is minted fresh, so that is a defect, and
    /// nothing has been pushed yet.
    pub fn enter(attempt_id: &str) -> Result<Self, String> {
        InFlight::try_enter(attempt_id)
            .map(|driving| Self {
                _held: Arc::new(driving),
            })
            .ok_or_else(|| {
                format!("publication attempt {attempt_id} is already being driven in this process")
            })
    }
}

impl std::fmt::Debug for PublicationInFlight {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PublicationInFlight")
    }
}

/// A landing the row records.
pub struct RecordedLanding {
    pub commit: String,
    pub target_branch: String,
    pub expected_old: Option<String>,
}

pub async fn recorded_landing(
    db: &LocalDb,
    mr_id: &str,
) -> Result<Option<RecordedLanding>, String> {
    let row = db
        .query_opt(
            "SELECT merged_commit, target_branch FROM merge_requests
              WHERE id = ?1 AND status = 'merged' AND merged_commit IS NOT NULL",
            params![mr_id.to_string()],
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| format!("the merge request is unreadable: {error}"))?;
    let Some((commit, target_branch)) = row else {
        return Ok(None);
    };
    let expected_old = recorded_publication(db, mr_id, &commit)
        .await?
        .map(|publication| publication.expected_old);
    Ok(Some(RecordedLanding {
        commit,
        target_branch,
        expected_old,
    }))
}

/// Journal that `publication` is about to be pushed. A publication whose
/// intent was not journaled must not be pushed: it would be a landing no
/// recovery could find. `preview_relevant` is whether this exact
/// publication's diff is previewable, when that could be judged.
pub async fn journal_publication_intent(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    preview_relevant: Option<bool>,
) -> Result<(), String> {
    journal_publication_intent_at(db, attempt, publication, false, preview_relevant).await
}

async fn journal_publication_intent_at(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    local: bool,
    preview_relevant: Option<bool>,
) -> Result<(), String> {
    // An operator request has no merge request, so no issue generation.
    let generation = match attempt.merge_request_id {
        None => None,
        Some(mr_id) => db
            .query_opt(
                "SELECT i.resolution_generation FROM merge_requests m
               JOIN issues i ON i.id = m.issue_id WHERE m.id = ?1",
                params![mr_id],
                |row| row.i64(0),
            )
            .await
            .map_err(|error| format!("landing generation is unreadable: {error}"))?,
    };
    // Keep publication first: the existing recovery census recognises this prefix.
    let detail = serde_json::to_string(&PublicationDetail {
        publication: publication.clone(),
        local: Some(local),
        issue_generation: generation,
        preview_relevant,
        subject: None,
    })
    .map_err(|error| error.to_string())?;
    journal_merge_attempt_event(
        db,
        attempt,
        INTENT_SEQUENCE,
        "executing",
        &JournalEntry {
            detail: Some(detail),
            ..JournalEntry::default()
        },
    )
    .await
}

/// Use the existing publication recovery protocol for a store-only install or
/// an approval's exact execution. The durable intent, not the reservation,
/// fences surviving writers if recording the merge later fails.
pub async fn begin_landing_publication(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: Publication,
    local: bool,
    preview_relevant: Option<bool>,
) -> Result<PublishedLanding, String> {
    let driving = PublicationInFlight::enter(attempt.attempt_id)?;
    journal_publication_intent_at(db, attempt, &publication, local, preview_relevant).await?;
    Ok(PublishedLanding {
        publication,
        attempt_id: attempt.attempt_id.to_string(),
        recording_pending: None,
        _driving: driving,
    })
}

/// Journal how the push of `publication` ended.
pub async fn journal_publication_outcome(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    outcome: &PublicationOutcome,
) -> Result<(), String> {
    let (state, detail) = match outcome {
        PublicationOutcome::Refused(reason) => ("failed", Some(format!("not landed: {reason}"))),
        PublicationOutcome::TargetMoved { observed } => (
            "failed",
            Some(format!(
                "target moved: `{}` no longer held {}{}",
                publication.target_branch,
                short(&publication.expected_old),
                observed
                    .as_deref()
                    .map(|now| format!(" (it holds {})", short(now)))
                    .unwrap_or_default()
            )),
        ),
        PublicationOutcome::Unknown(why) => (
            "indeterminate",
            Some(format!(
                "publishing {} to `{}` has no known outcome: {why}",
                short(&publication.landing_commit),
                publication.target_branch
            )),
        ),
        PublicationOutcome::Accepted { detail } => ("succeeded", detail.clone()),
    };
    journal_merge_attempt_event(
        db,
        attempt,
        OUTCOME_SEQUENCE,
        state,
        &JournalEntry {
            detail,
            ..JournalEntry::default()
        },
    )
    .await
}

/// Journal the outcome of a publication origin accepted, as the merge that
/// drove it records it. Recovery settles a publication only once nothing in
/// this process drives it, so finding its outcome already written means a
/// recovery pass got there first (another process, or a mark that lapsed).
/// The same landed commit is the same fact, recorded once: not an error. Any
/// other settlement contradicts what this merge landed, and is returned.
pub async fn journal_accepted_publication(
    db: &LocalDb,
    attempt: &MergeAttemptJournal<'_>,
    publication: &Publication,
    detail: Option<String>,
) -> Result<(), String> {
    // A successful transport is not a successful MR record. Leaving the
    // executing intent alive is both the publication fence and recovery handle.
    let Some(mr_id) = attempt.merge_request_id else {
        return Err(
            "an operator request's publication has no merge-request record to wait on; \
                    its landing journals the outcome itself"
                .to_string(),
        );
    };
    if recorded_landing(db, mr_id)
        .await?
        .is_none_or(|landing| landing.commit != publication.landing_commit)
    {
        return Err("landing is accepted but its merge-request record is pending".to_string());
    }
    let outcome = PublicationOutcome::Accepted { detail };
    let Err(error) = journal_publication_outcome(db, attempt, publication, &outcome).await else {
        return Ok(());
    };
    let settled = db
        .query_opt(
            "SELECT state, detail FROM merge_attempt_events
              WHERE attempt_id = ?1 AND sequence = ?2",
            params![attempt.attempt_id, OUTCOME_SEQUENCE],
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|read| format!("{error} (and its existing outcome is unreadable: {read})"))?;
    let Some((state, settled_detail)) = settled else {
        return Err(error);
    };
    let landed = settled_detail
        .as_deref()
        .and_then(|detail| serde_json::from_str::<serde_json::Value>(detail).ok())
        .and_then(|detail| detail.get("landedCommit")?.as_str().map(str::to_string));
    let ours = &publication.landing_commit;
    match (state.as_str(), landed.as_deref()) {
        ("succeeded", Some(commit)) if commit == ours => {
            log::info!(
                "landing: publication {} of {ours} was already settled as landed by recovery; \
                 its outcome stands as recorded",
                attempt.attempt_id
            );
            Ok(())
        }
        (state, landed) => Err(format!(
            "The merge landed {ours} on `{}`, but the journal already settles its publication {} \
             as `{state}` with landed commit {}. The two records contradict each other; the \
             landing on origin is what to check.",
            publication.target_branch,
            attempt.attempt_id,
            landed.unwrap_or("(none)"),
        )),
    }
}

/// A landed commit's shape, as the provider or the store reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedShape {
    pub parents: Vec<String>,
    pub tree: String,
}
