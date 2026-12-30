use super::budget::CallDeadlines;
use super::durable::record_detached;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::control::{Background, BatchFacts};
use cairn_core::internal::runs::batches::records::BatchResidence;
use cairn_core::internal::runs::batches::{detached, BatchControl};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct BatchCoordinate {
    pub(super) branch: Option<String>,
    pub(super) verdict_only: bool,
    pub(super) own_coordinate: bool,
}

impl BatchCoordinate {
    pub(super) fn detached_residence(&self, page_call: bool) -> Option<BatchResidence> {
        (page_call || self.branch.is_some()).then_some(BatchResidence::Detached)
    }

    pub(super) fn decide(
        explicit: Option<String>,
        service_branch: Option<String>,
        tree_bound: bool,
    ) -> Result<Self, &'static str> {
        if explicit.is_some() && !tree_bound {
            return Err(
                "The branch option applies only to tree-bound shell or script batches; MCP-tool, response, model, and REPL batches run on the host. Drop `branch` to run this batch there.",
            );
        }
        let service = service_branch.is_some();
        let branch = explicit.or(service_branch.filter(|_| tree_bound));
        Ok(Self {
            verdict_only: branch.is_some() || service,
            own_coordinate: branch.is_none() && !service,
            branch,
        })
    }
}

pub async fn resolve_provisional_for_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    control: &BatchControl,
    has_process: bool,
    _deadlines: CallDeadlines,
) -> Result<cairn_core::internal::runs::branch::BranchResolution, String> {
    let location =
        cairn_core::internal::runs::branch::resolve_current_for_read(orch, request).await?;
    if cairn_core::internal::runs::durable_suspend::run_batch_holds_branch(
        control.commits,
        !has_process,
    ) {
        control.set_facts(BatchFacts {
            store_lock: Some(location.repository_path.clone()),
            host: false,
            may_park: true,
            verdict_only: false,
            background: Background::Never,
        });
        control.begin_placement("waiting to be placed".into());
        record_detached(orch, request, control, detached::INLINE_CAPTURE).await?;
    }
    Ok(location)
}
