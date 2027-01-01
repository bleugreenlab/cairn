use super::target::{target_family, TargetFamily};
use crate::callback::types::ChangeMode;
use cairn_common::contract::ChangeItem;
use cairn_core_base::resource_support::blocking::BlockingResult;
use cairn_core_base::resource_support::values::ResourceAppliedChange;
use cairn_core_base::resource_support::values::ResourceMutationFailure;
use cairn_core_base::resource_support::values::ResourceTargetHash;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct ChangeReport {
    pub applied: Vec<AppliedChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocking: Option<BlockingResult>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<ChangeFailure>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub apply_unavailable: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub target_hashes: Vec<TargetHash>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replayed: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub held_publications: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub advance_pending: Option<String>,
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

pub fn report_unreported_items(
    changes: &[cairn_common::contract::ChangeItem],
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

pub fn refused_delivery(changes: &[cairn_common::contract::ChangeItem], message: &str) -> String {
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
