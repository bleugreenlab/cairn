use super::types::{mode_name, AppliedChange, TargetHash};
use cairn_common::contract::ChangeItem;
use cairn_common::executor_paths::parse_node_scratch_target;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::node_scratch::{
    owner::{self, NodeScratch},
    put::{
        decode_mutation, put_checked, CheckedPutFile, PutBatch, PutOptions, UNSUPPORTED_MUTATION,
    },
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::git::diff::parse_patch_envelope;
use std::collections::BTreeMap;

pub(super) const HASH_KIND: &str = "node-scratch-head";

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
        let (run, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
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
                                return Err((index, UNSUPPORTED_MUTATION.into()));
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
            let file = decode_mutation(path, item.mode, item.payload.as_ref())
                .map_err(|error| (index, error))?;
            items.insert(index, file);
        }
        if let Some(index) = items.keys().next().copied() {
            let current = owner::synced_head(orch, &db, &owner)
                .await
                .map_err(|error| (index, error))?;
            if current.is_none_or(|row| row.id != scratch.id) {
                return Err((index, "This $TMPDIR belongs to an earlier scratch generation. Start a fresh run to write the current scratch.".into()));
            }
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
            .map(|index| self.items[index].clone())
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
        } else if item.mode == ChangeMode::Delete {
            "Deleted node scratch file (visible at the next scratch sync)".into()
        } else {
            "Wrote node scratch file (visible at the next scratch sync)".into()
        },
        data: None,
    }
}
