//! The production [`ResourcePort`]: each method is the resource function it
//! names.

use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::adjustment::Adjustment;
use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use cairn_core::authorization::prepare::Prepared;
use cairn_core::config::pack;
use cairn_core::db_records::DbJob;
use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core::internal::resource_support::blocking::{BlockingGroupOutcome, BlockingKind};
use cairn_core::internal::resource_support::channels::ConversationRow;
use cairn_core::internal::resource_support::port::ResourcePort;
use cairn_core::internal::resource_support::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceTargetHash,
    SeedPolicy, ThreadSeed,
};
use cairn_core::internal::storage::{AdHocRead, DbResult, LocalDb};

/// The resource surface as the engine reaches it in production.
pub struct ResourcesHost;

#[async_trait]
impl ResourcePort for ResourcesHost {
    async fn read_resource(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        uri: &str,
    ) -> String {
        crate::read_cairn_resource(orch, request, uri).await
    }

    async fn produce_resource(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        uri: &str,
    ) -> RenderedResource {
        crate::produce_cairn_resource(orch, request, uri).await
    }

    async fn plan_file_changes(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        changes: &[ChangeItem],
        preview: bool,
        refused: &[usize],
    ) -> Result<
        Option<cairn_core::internal::resource_support::values::ResourceFilePlan>,
        ResourceMutationFailure,
    > {
        crate::mutations::library_plan::plan(orch, request, changes, preview, refused).await
    }

    async fn normalize_payloads(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        items: &mut [ChangeItem],
    ) -> (Vec<(usize, Adjustment)>, Vec<ResourceMutationFailure>) {
        crate::mutations::normalize_resource_payloads(orch, request, items).await
    }

    async fn dispatch_change(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        index: usize,
        item: &ChangeItem,
        dry_run: bool,
        held_store: Option<&JjStoreGuard>,
    ) -> ResourceMutationResult<ResourceAppliedChange> {
        crate::mutations::dispatch_resource_change_under_store(
            orch, request, index, item, dry_run, held_store,
        )
        .await
    }

    async fn hash_target(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        item: &ChangeItem,
    ) -> Result<ResourceTargetHash, String> {
        crate::mutations::hash_resource_target(orch, request, item).await
    }

    async fn project_write_crossing(
        &self,
        orch: &Orchestrator,
        item: &ChangeItem,
    ) -> Option<ProjectCrossing> {
        crate::mutations::project_write_crossing_path(orch, item).await
    }

    async fn run_blocking_group(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        changes: &[ChangeItem],
        indices: &[usize],
        kind: BlockingKind,
    ) -> BlockingGroupOutcome {
        crate::mutations::run_blocking_group(orch, request, changes, indices, kind).await
    }

    async fn item_authorities(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        item: &ChangeItem,
    ) -> Vec<Prepared> {
        let mut prepared = Vec::new();
        if let Some(request) = crate::mutations::workspace_mcp_authority(orch, request, item).await
        {
            prepared.push(match request {
                Ok(request) => Prepared::Authority(request),
                Err(error) => Prepared::Invalid(error),
            });
        }
        // A sign-in through `cairn://models/accounts` reaches the same place a
        // `cairn://settings` `accounts` patch does, so it is the same boundary.
        if let Some(request) = crate::mutations::models_account_authority(orch, item) {
            prepared.push(match request {
                Ok(request) => Prepared::Authority(request),
                Err(error) => Prepared::Invalid(error),
            });
        }
        // Cairn's own inference records say what its inference machines run,
        // shell included, which is the place the `inference` settings section
        // reaches.
        if let Some(request) = crate::mutations::inference_records_authority(item) {
            prepared.push(match request {
                Ok(request) => Prepared::Authority(request),
                Err(error) => Prepared::Invalid(error),
            });
        }
        // Minting, importing or granting remote use to a served-API client
        // widens who may spend this workspace's models: the `servedApi`
        // boundary, whichever carrier reaches it.
        if let Some(request) =
            crate::mutations::models_clients::models_client_authority(orch, item).await
        {
            prepared.push(match request {
                Ok(request) => Prepared::Authority(request),
                Err(error) => Prepared::Invalid(error),
            });
        }
        // Moving, parking or unparking work in the asking thread's queue slice
        // is the operator's to approve; a thread asks with a card.
        if let Some(outcome) = crate::mutations::queue_authority(orch, request, item).await {
            prepared.push(outcome);
        }
        // Removing a stored object deletes its bytes for every reader; only
        // the operator allows it, whoever owns the issue it was attached in.
        if let Some(outcome) =
            crate::mutations::attachment_removal_authority(orch, request, item).await
        {
            prepared.push(outcome);
        }
        // Selecting a machine service runs a standing process outside every
        // fence, so an agent's `machineServices` patch that widens what runs
        // on a machine asks the operator with a card for exactly that act.
        if let Some(outcome) =
            crate::mutations::machine_services_authority(orch, request, item).await
        {
            prepared.push(outcome);
        }
        // Exempting one branch from replay is the operator's to approve; an
        // agent's `catch-up-mode` write on a node's rebase page asks with a card.
        if let Some(outcome) = crate::mutations::rebase_authority(orch, request, item).await {
            prepared.push(outcome);
        }
        for request in crate::mutations::workspace_settings_authority(orch, item) {
            prepared.push(match request {
                Ok(request) => Prepared::Authority(request),
                Err(error) => Prepared::Invalid(error),
            });
        }
        // A request raised here suspends the caller's turn until the operator
        // answers, which the agent can only plan around if the action it read
        // said so. Every gate test that drives a write passes through here.
        #[cfg(debug_assertions)]
        {
            let raises = prepared
                .iter()
                .any(|outcome| matches!(outcome, Prepared::Authority(_)));
            if raises {
                if let Ok(resource) =
                    crate::mutations::target_resource_for_request(orch, request, item).await
                {
                    assert!(
                        cairn_common::contract::is_operator_gated(resource.kind(), item.mode),
                        "{:?} {} can raise an operator card, so its action must say it waits: \
                         list it in OPERATOR_GATED_MUTATIONS and build its label with operator_gated!",
                        resource.kind(),
                        item.mode.as_str()
                    );
                }
            }
        }
        prepared
    }

    async fn asking_thread_id(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
    ) -> Option<String> {
        crate::mutations::asking_thread_id(orch, request).await
    }

    async fn references_block(&self, orch: &Orchestrator, text: &str) -> Option<String> {
        crate::references::references_block(orch, text).await
    }

    async fn resolve_reference(&self, orch: &Orchestrator, uri: &str) -> Option<ReferenceEntry> {
        crate::references::resolve_reference(orch, uri).await
    }

    async fn run_condition_sql(
        &self,
        db: &LocalDb,
        sql: &str,
    ) -> DbResult<(String, usize, Option<usize>)> {
        crate::run_condition_sql(db, sql).await
    }

    async fn agent_sql_read(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        params: &[QueryParam],
    ) -> AdHocRead {
        crate::agent_sql_read(orch, request, params).await
    }

    async fn open_thread_store(
        &self,
        orch: &Orchestrator,
        project: &str,
        home: &cairn_uri::ThreadHome,
    ) -> Result<Option<Arc<LocalDb>>, String> {
        crate::open_thread_store(orch, project, home).await
    }

    async fn configured_conversations(&self, orch: &Orchestrator) -> Vec<ConversationRow> {
        crate::channels::configured_conversations(orch).await
    }

    async fn operator_read(&self, orch: &Orchestrator, target: &str) -> Result<String, String> {
        crate::channels::operator_read(orch, target).await
    }

    async fn operator_write(
        &self,
        orch: &Orchestrator,
        target: &str,
        mode: ChangeMode,
        payload: Option<serde_json::Value>,
    ) -> Result<String, String> {
        crate::channels::operator_write(orch, target, mode, payload).await
    }

    async fn compose_node_seed(
        &self,
        db: &LocalDb,
        job: &DbJob,
        budget_tokens: usize,
    ) -> Result<Option<NodeSeed>, String> {
        crate::compose_node_seed(db, job, budget_tokens).await
    }

    async fn compose_thread_seed_with_policy(
        &self,
        db: &LocalDb,
        job_id: &str,
        now: i64,
        policy: SeedPolicy,
        observer: &WorkObserver,
    ) -> Result<ThreadSeed, String> {
        crate::compose_thread_seed_with_policy(db, job_id, now, policy, observer).await
    }

    async fn compose_replacement_seed(
        &self,
        db: &LocalDb,
        job: &DbJob,
        cut: &cairn_core::internal::resource_support::values::ReplacementCut,
        now: i64,
        policy: SeedPolicy,
        observer: &WorkObserver,
    ) -> Result<String, String> {
        use cairn_core::internal::resource_support::values::ReplacementBoundary;
        let source = match &cut.boundary {
            ReplacementBoundary::Before {
                event_id,
                item_ordinal,
                cut_at,
            } => crate::thread_seed::ReplacementSourceCut::Before {
                boundary: crate::transcript::EventItemBoundary {
                    event_id,
                    item_ordinal: usize::try_from(*item_ordinal)
                        .map_err(|_| "a replacement cut has a negative item ordinal".to_string())?,
                },
                cut_at: *cut_at,
            },
            ReplacementBoundary::ActiveTip { revision } => {
                crate::thread_seed::ReplacementSourceCut::ActiveTip {
                    revision: *revision,
                }
            }
        };
        if cut.thread {
            crate::compose_replacement_thread_seed(db, &job.id, source, now, policy, observer).await
        } else {
            crate::compose_replacement_node_seed(db, job, source, policy.budget_tokens).await
        }
    }

    async fn reseed_verbatim_baseline_bytes(
        &self,
        db: &LocalDb,
        job_id: &str,
    ) -> Result<Option<i64>, String> {
        crate::reseed_verbatim_baseline_bytes(db, job_id).await
    }

    async fn era_source_digest(
        &self,
        db: &LocalDb,
        job_id: &str,
        start_block: i64,
        end_block: i64,
    ) -> Result<String, String> {
        crate::era_source_digest(db, job_id, start_block, end_block).await
    }

    async fn question_view(
        &self,
        orch: &Orchestrator,
        reference: QuestionRef<'_>,
    ) -> Result<serde_json::Value, String> {
        crate::node::question_view(orch, reference).await
    }

    fn install_library_entry(
        &self,
        orch: &Orchestrator,
        source: &pack::library::LibrarySource,
        verified: &pack::library::VerifiedIndex,
        entry_id: &str,
        existing: Option<&pack::PackLock>,
    ) -> Result<PackMutationResult, String> {
        crate::mutations::packs::install_library_entry(orch, source, verified, entry_id, existing)
    }
}
