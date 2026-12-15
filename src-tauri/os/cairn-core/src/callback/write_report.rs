use super::target::{target_family, TargetFamily};
use crate::callback::types::{ChangeItem, ChangeMode};
use crate::resource_support::blocking::BlockingResult;
use crate::resource_support::values::ResourceAppliedChange;
use crate::resource_support::values::ResourceMutationFailure;
use crate::resource_support::values::ResourceTargetHash;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct ChangeReport {
    pub applied: Vec<AppliedChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocking: Option<BlockingResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<ChangeFailure>,
    /// Items a stopped or interrupted write left without an outcome: never
    /// started, prepared but not applied, or unconfirmed. None of them failed,
    /// so none is listed under `failures`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unsettled: Vec<UnsettledChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<CommitReport>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub partial_success: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub transactional: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub preview: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_uri: Option<String>,
    /// Set on a successful preview that has no `apply_uri`: explains why and
    /// how to retry the preview or apply directly. The preview itself succeeded,
    /// so its items are still in `applied` rather than `failures`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_unavailable: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_hashes: Vec<TargetHash>,
    /// Set only on a report returned for a re-delivered `write` call, naming it
    /// as such. A replay applies nothing, so the agent is told the report it is
    /// reading came from the first delivery rather than from this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<String>,
    /// What this write's commit barrier did with commits earlier batches on
    /// the branch sealed but could not publish. They are republished ahead of
    /// this write's own changes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_publications: Vec<String>,
    /// The base advance this write's preparation deferred: the commit landed
    /// on the branch's own head, and this says what is still owed and how to
    /// run it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advance_pending: Option<String>,
    /// `Adjusted:` lines for changes to the call that belong to no item the
    /// report lists.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adjustments: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppliedChange {
    pub index: usize,
    pub target: String,
    pub mode: String,
    pub kind: String,
    pub summary: String,
    /// Structured echo of the post-mutation state for UI renderers (e.g. the
    /// todos snapshot). Omitted on the wire when absent, so non-todos results
    /// are unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChangeFailure {
    pub index: usize,
    pub target: String,
    pub mode: String,
    pub kind: String,
    pub error: String,
}

/// An item of a report's `unsettled` list: its effect state (never `applied`
/// or `failed`) and a note saying what to do about it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnsettledChange {
    pub index: usize,
    pub target: String,
    pub mode: String,
    pub state: crate::callback::delivery::ItemState,
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub status: String,
    pub sha: Option<String>,
    pub pr_number: Option<i32>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TargetHash {
    pub target: String,
    pub kind: String,
    pub exists: bool,
    pub hash: String,
}

impl From<ResourceAppliedChange> for AppliedChange {
    fn from(change: ResourceAppliedChange) -> Self {
        Self {
            index: change.index,
            target: change.target,
            mode: change.mode,
            kind: change.kind,
            summary: change.summary,
            data: change.data,
        }
    }
}

impl From<ResourceTargetHash> for TargetHash {
    fn from(hash: ResourceTargetHash) -> Self {
        Self {
            target: hash.target,
            kind: hash.kind,
            exists: hash.exists,
            hash: hash.hash,
        }
    }
}

pub struct IndexedChange<'a> {
    pub index: usize,
    pub item: &'a ChangeItem,
}

#[derive(Debug)]
pub struct IndexedFailure {
    pub failure: ChangeFailure,
    pub commit: Option<CommitReport>,
}

pub type IndexedResult<T> = Result<T, Box<IndexedFailure>>;

pub fn resource_failure(failure: ResourceMutationFailure) -> Box<IndexedFailure> {
    Box::new(IndexedFailure {
        failure: ChangeFailure {
            index: failure.index,
            target: failure.target,
            mode: failure.mode,
            kind: failure.kind,
            error: failure.error,
        },
        commit: None,
    })
}

pub fn empty_change_report(
    applied: Vec<AppliedChange>,
    failures: Vec<ChangeFailure>,
    commit: Option<CommitReport>,
    partial_success: bool,
    transactional: bool,
) -> ChangeReport {
    ChangeReport {
        applied,
        blocking: None,
        failures,
        unsettled: Vec::new(),
        commit,
        partial_success,
        transactional,
        preview: false,
        event_uri: None,
        apply_uri: None,
        apply_unavailable: None,
        target_hashes: Vec::new(),
        replayed: None,
        held_publications: Vec::new(),
        advance_pending: None,
        adjustments: Vec::new(),
    }
}

fn change_kind_for_target(target: &str) -> &'static str {
    match target_family(target) {
        Ok(TargetFamily::Resource) => "resource",
        Ok(TargetFamily::File) => "file",
        Err(_) => "unknown",
    }
}

pub fn mode_name(mode: ChangeMode) -> &'static str {
    match mode {
        ChangeMode::Create => "create",
        ChangeMode::Append => "append",
        ChangeMode::Patch => "patch",
        ChangeMode::UnifiedPatch => "unified_patch",
        ChangeMode::Replace => "replace",
        ChangeMode::Delete => "delete",
        ChangeMode::Rename => "rename",
        ChangeMode::Apply => "apply",
        ChangeMode::Revert => "revert",
    }
}

/// Internal resource carriers retain the caller's identity for receipts.
pub fn resource_origin(item: &ChangeItem) -> Option<(&str, &str)> {
    let payload = item.payload.as_ref()?;
    payload.get("_resource_effects")?;
    Some((
        payload.get("_resource_target")?.as_str()?,
        payload.get("_resource_mode")?.as_str()?,
    ))
}

pub fn build_failure(
    index: usize,
    item: &ChangeItem,
    error: impl Into<String>,
) -> Box<IndexedFailure> {
    Box::new(IndexedFailure {
        failure: ChangeFailure {
            index,
            target: resource_origin(item)
                .map_or(item.target.as_str(), |origin| origin.0)
                .to_string(),
            mode: resource_origin(item)
                .map_or(mode_name(item.mode), |origin| origin.1)
                .to_string(),
            kind: if resource_origin(item).is_some() {
                "resource"
            } else {
                change_kind_for_target(&item.target)
            }
            .to_string(),
            error: error.into(),
        },
        commit: None,
    })
}

/// List every item of `changes` that is in neither `applied` nor `failures` as
/// a failure carrying `reason`. A write reports each of its items as applied or
/// failed, so a caller that stops early names what happened to the rest; it is
/// called only where those items are known not to have applied.
pub fn report_unreported_items(
    changes: &[crate::callback::types::ChangeItem],
    applied: &[AppliedChange],
    failures: &mut Vec<ChangeFailure>,
    reason: &str,
) {
    for (index, item) in changes.iter().enumerate() {
        let reported = applied.iter().any(|change| change.index == index)
            || failures.iter().any(|failure| failure.index == index);
        if !reported {
            let IndexedFailure { failure, .. } = *build_failure(index, item, reason);
            failures.push(failure);
        }
    }
    failures.sort_by_key(|failure| failure.index);
}

/// The report of a delivery refused before anything it could apply ran: every
/// item fails with `message`.
pub fn refused_delivery(changes: &[crate::callback::types::ChangeItem], message: &str) -> String {
    let mut failures = Vec::new();
    report_unreported_items(changes, &[], &mut failures, message);
    serde_json::to_string(&empty_change_report(
        Vec::new(),
        failures,
        None,
        false,
        false,
    ))
    .unwrap_or_else(|e| format!("Failed to serialize change report: {e}"))
}
