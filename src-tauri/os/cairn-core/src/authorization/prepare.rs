use cairn_common::authorization::AuthorityRequest;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_common::contract::ChangeItem;

// WHY: short-lived, one per batch item and almost always the request variant;
// boxing would allocate per item to shrink a refusal.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum Prepared {
    Authority(AuthorityRequest),
    Invalid(String),
    Refused(String),
}

pub async fn prepare_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    changes: &[ChangeItem],
    scratch_indices: &[usize],
) -> Vec<(usize, Prepared)> {
    let mut prepared = Vec::new();
    for (index, item) in changes.iter().enumerate() {
        // WHY: a routed scratch address's prefix is an alias, not a host path.
        if scratch_indices.contains(&index) {
            continue;
        }
        if let Some(refusal) = super::protected::structured_change_refusal(
            &orch.config_dir,
            std::path::Path::new(&request.cwd),
            item,
        ) {
            prepared.push((index, Prepared::Refused(refusal)));
            continue;
        }
        prepared.extend(
            orch.resources()
                .item_authorities(orch, request, item)
                .await
                .into_iter()
                .map(|outcome| (index, outcome)),
        );
    }
    prepared
}
