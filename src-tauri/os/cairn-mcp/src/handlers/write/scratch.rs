//! Route executor replica addresses without resolving any host path.
use super::file_mutations::FileChangePayload;
use super::types::{mode_name, AppliedChange, TargetHash};
use cairn_common::executor_paths::parse_node_scratch_target;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::git::diff::parse_patch_envelope;
use cairn_core::internal::node_scratch::{
    owner::{self, NodeScratch},
    put::{put_checked, CheckedPutFile, PutBatch, PutMode, PutOptions},
};
use cairn_core::internal::orchestrator::Orchestrator;
use std::collections::BTreeMap;

pub(super) const HASH_KIND: &str = "node-scratch-head";
const UNSUPPORTED: &str =
    "Owned node scratch supports only write create and replace. Use run under $TMPDIR for other file operations.";

#[derive(Default)]
pub(super) struct Plan {
    pub(super) items: BTreeMap<usize, CheckedPutFile>,
    scratch: Option<NodeScratch>,
}

impl Plan {
    pub(super) async fn resolve(
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        changes: &[ChangeItem],
    ) -> Result<Self, (usize, String)> {
        let Some(first) = changes.iter().position(|item| {
            item.mode == ChangeMode::UnifiedPatch
                || item.target.strip_prefix("file:").is_some_and(|path| {
                    path.starts_with(['/', '\\']) || path.as_bytes().get(1) == Some(&b':')
                })
        }) else {
            return Ok(Self::default());
        };
        if request.run_id.as_deref().is_none_or(str::is_empty) {
            return Ok(Self::default());
        }
        let (run, db) =
            cairn_core::internal::callback::run_context::lookup_run_routed(&orch.db, request)
                .await
                .map_err(|error| (first, error))?;
        let Some(owner) = owner::owner_for_job(&db, &run.job_id)
            .await
            .map_err(|error| (first, error))?
        else {
            return Ok(Self::default());
        };
        let Some(scratch) = owner::open_by_uri(&orch.db.local, &owner.uri)
            .await
            .map_err(|error| (first, error.to_string()))?
        else {
            return Ok(Self::default());
        };

        let mut items = BTreeMap::new();
        for (index, item) in changes.iter().enumerate() {
            let Some(path) = item.target.strip_prefix("file:") else {
                continue;
            };
            if item.mode == ChangeMode::UnifiedPatch {
                if let Some(patch) = item.payload.as_ref().and_then(|p| p["patch"].as_str()) {
                    if let Ok(sections) = parse_patch_envelope(patch) {
                        for section in sections {
                            let path = section.path();
                            let path = path.strip_prefix("file:").unwrap_or(path);
                            if !matches!(parse_node_scratch_target(path, &scratch.id), Ok(None)) {
                                return Err((index, UNSUPPORTED.into()));
                            }
                        }
                    }
                }
            }
            let Some(path) = parse_node_scratch_target(path, &scratch.id)
                .map_err(|error| (index, error.to_string()))?
            else {
                continue;
            };
            let mode = match item.mode {
                ChangeMode::Create => PutMode::Create,
                ChangeMode::Replace => PutMode::Replace,
                _ => return Err((index, UNSUPPORTED.into())),
            };
            let payload: FileChangePayload = item
                .payload
                .clone()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| (index, format!("Invalid file payload: {error}")))?
                .unwrap_or_default();
            let bytes = payload
                .content
                .ok_or_else(|| (index, "Expected content".into()))?
                .into_bytes();
            items.insert(index, CheckedPutFile { path, bytes, mode });
        }
        Ok(Self {
            items,
            scratch: Some(scratch),
        })
    }

    pub(super) fn hash(&self, observed_seq: Option<u64>) -> Option<TargetHash> {
        let scratch = self.scratch.as_ref().filter(|_| !self.items.is_empty())?;
        Some(TargetHash {
            target: scratch.owner_uri.clone(),
            kind: HASH_KIND.into(),
            exists: true,
            hash: format!(
                "{}:{}",
                scratch.id,
                observed_seq.unwrap_or(scratch.head_seq)
            ),
        })
    }

    pub(super) fn head_seq(&self) -> Option<u64> {
        self.scratch.as_ref().map(|scratch| scratch.head_seq)
    }

    pub(super) async fn publish(
        &self,
        orch: &Orchestrator,
        indices: &[usize],
        options: PutOptions,
    ) -> Result<PutBatch, String> {
        let scratch = self
            .scratch
            .as_ref()
            .expect("scratch plan with items has an owner");
        let files = indices
            .iter()
            .map(|index| {
                let file = &self.items[index];
                CheckedPutFile {
                    path: file.path.clone(),
                    bytes: file.bytes.clone(),
                    mode: file.mode,
                }
            })
            .collect();
        put_checked(orch, &scratch.id, files, "write", options).await
    }
}

pub(super) fn report(index: usize, item: &ChangeItem, preview: bool) -> AppliedChange {
    AppliedChange {
        index,
        target: item.target.clone(),
        mode: mode_name(item.mode).into(),
        kind: "file".into(),
        summary: if preview {
            format!("Would {} node scratch file", mode_name(item.mode))
        } else {
            "Wrote node scratch file (visible at the next scratch sync)".into()
        },
        data: None,
    }
}
