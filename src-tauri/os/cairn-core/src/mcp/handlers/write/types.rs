use super::super::target::{target_family, TargetFamily};
use crate::mcp::types::{ChangeItem, ChangeMode};
use crate::resource_support::blocking::BlockingResult;
use crate::resource_support::values::ResourceAppliedChange;
use crate::resource_support::values::ResourceMutationFailure;
use crate::resource_support::values::ResourceTargetHash;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct ChangeReport {
    pub(super) applied: Vec<AppliedChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) blocking: Option<BlockingResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) failures: Vec<ChangeFailure>,
    /// Items a stopped or interrupted write left without an outcome: never
    /// started, prepared but not applied, or unconfirmed. None of them failed,
    /// so none is listed under `failures`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) unsettled: Vec<UnsettledChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) commit: Option<CommitReport>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) partial_success: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) transactional: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) preview: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) event_uri: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) apply_uri: Option<String>,
    /// Set on a successful preview that has no `apply_uri`: one sentence saying
    /// why it cannot be applied by reference and that the call should be
    /// re-sent without `preview`. Never a failure, because the preview itself
    /// succeeded and the caller's items are all in `applied`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) apply_unavailable: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) target_hashes: Vec<TargetHash>,
    /// Set only on a report returned for a re-delivered `write` call, naming it
    /// as such. A replay applies nothing, so the agent is told the report it is
    /// reading came from the first delivery rather than from this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) replayed: Option<String>,
    /// What this write's commit barrier did with commits earlier batches on
    /// the branch sealed but could not publish. They are republished ahead of
    /// this write's own changes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) held_publications: Vec<String>,
    /// The base advance this write's preparation deferred: the commit landed
    /// on the branch's own head, and this says what is still owed and how to
    /// run it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) advance_pending: Option<String>,
    /// `Adjusted:` lines for changes to the call that belong to no item the
    /// report lists.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) adjustments: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct AppliedChange {
    pub(super) index: usize,
    pub(super) target: String,
    pub(super) mode: String,
    pub(super) kind: String,
    pub(super) summary: String,
    /// Structured echo of the post-mutation state for UI renderers (e.g. the
    /// todos snapshot). Omitted on the wire when absent, so non-todos results
    /// are unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) data: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ChangeFailure {
    pub(super) index: usize,
    pub(super) target: String,
    pub(super) mode: String,
    pub(super) kind: String,
    pub(super) error: String,
}

/// An item of a report's `unsettled` list: its effect state (never `applied`
/// or `failed`) and a note saying what to do about it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct UnsettledChange {
    pub(super) index: usize,
    pub(super) target: String,
    pub(super) mode: String,
    pub(super) state: crate::dispatch::ItemState,
    pub(super) note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct CommitReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) branch: Option<String>,
    pub(super) status: String,
    pub(super) sha: Option<String>,
    pub(super) pr_number: Option<i32>,
    pub(super) message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct TargetHash {
    pub(super) target: String,
    pub(super) kind: String,
    pub(super) exists: bool,
    pub(super) hash: String,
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

pub(super) struct IndexedChange<'a> {
    pub(super) index: usize,
    pub(super) item: &'a ChangeItem,
}

#[derive(Debug)]
pub(super) struct IndexedFailure {
    pub(super) failure: ChangeFailure,
    pub(super) commit: Option<CommitReport>,
}

pub(super) type IndexedResult<T> = Result<T, Box<IndexedFailure>>;

pub(super) fn resource_failure(failure: ResourceMutationFailure) -> Box<IndexedFailure> {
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

pub(super) fn empty_change_report(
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

pub(super) fn mode_name(mode: ChangeMode) -> &'static str {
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
pub(super) fn resource_origin(item: &ChangeItem) -> Option<(&str, &str)> {
    let payload = item.payload.as_ref()?;
    payload.get("_resource_effects")?;
    Some((
        payload.get("_resource_target")?.as_str()?,
        payload.get("_resource_mode")?.as_str()?,
    ))
}

pub(super) fn build_failure(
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
