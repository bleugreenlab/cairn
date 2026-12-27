use cairn_common::read::{ReadSegment, SegmentKind};

use super::reads;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::home::{
    is_home_relative_target, resolve_home_relative_against,
};

pub async fn mark_opened_results(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    run_id: &str,
    segments: &[ReadSegment],
) {
    let records = orch.search_records();
    if !records.searched(run_id) {
        return;
    }
    let mut home: Option<Option<String>> = None;
    for segment in segments {
        if segment.meta.kind == SegmentKind::Error
            || matches!(
                cairn_common::query::status_projection(&segment.meta.uri),
                Ok(Some(_))
            )
        {
            continue;
        }
        let mut uri = segment.meta.uri.clone();
        if is_home_relative_target(&uri) {
            if home.is_none() {
                home = Some(
                    cairn_core_base::run_context::deictic_home_uri(&orch.db, request)
                        .await
                        .ok(),
                );
            }
            let Some(Some(home_uri)) = &home else {
                continue;
            };
            match resolve_home_relative_against(home_uri, &uri) {
                Some(resolved) => uri = resolved,
                None => continue,
            }
        }
        let at = reads::now_ms();
        if let Some((search_id, rank)) =
            records.note_open(run_id, &reads::normalise_for_match(&uri), at)
        {
            reads::mark_opened(orch.db.local.clone(), search_id, rank, at);
        }
    }
}
