//! The production [`ResourcePort`]: each method is the resource function it
//! names.

use std::sync::Arc;

use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;
use cairn_platform::stack::BoxFuture;

use cairn_core::authorization::prepare::Prepared;
use cairn_core::config::pack;
use cairn_core::db_records::DbJob;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core::internal::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core::internal::resource_support::blocking::{BlockingGroupOutcome, BlockingKind};
use cairn_core::internal::resource_support::channels::ConversationRow;
use cairn_core::internal::resource_support::port::{NormalizedPayloads, ResourcePort};
use cairn_core::internal::resource_support::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceTargetHash,
    SeedPolicy, ThreadSeed,
};
use cairn_core_base::storage::{AdHocRead, DbResult, LocalDb};

/// The resource surface as the engine reaches it in production.
pub struct ResourcesHost;

impl ResourcePort for ResourcesHost {
    fn read_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, String> {
        Box::pin(crate::read_cairn_resource(orch, request, uri))
    }

    fn produce_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, RenderedResource> {
        Box::pin(crate::produce_cairn_resource(orch, request, uri))
    }

    fn read_statuses<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        identities: &'a [&'a str],
    ) -> BoxFuture<'a, Vec<Result<String, String>>> {
        Box::pin(crate::status::read_statuses(orch, request, identities))
    }

    fn plan_file_changes<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        changes: &'a [ChangeItem],
        preview: bool,
        refused: &'a [usize],
    ) -> BoxFuture<
        'a,
        Result<
            Option<cairn_core::internal::resource_support::values::ResourceFilePlan>,
            ResourceMutationFailure,
        >,
    > {
        Box::pin(crate::mutations::library_plan::plan(
            orch, request, changes, preview, refused,
        ))
    }

    fn normalize_payloads<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        items: &'a mut [ChangeItem],
    ) -> BoxFuture<'a, NormalizedPayloads> {
        Box::pin(crate::mutations::normalize_resource_payloads(
            orch, request, items,
        ))
    }

    fn dispatch_change<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        index: usize,
        item: &'a ChangeItem,
        dry_run: bool,
        held_store: Option<&'a JjStoreGuard>,
    ) -> BoxFuture<'a, ResourceMutationResult<ResourceAppliedChange>> {
        Box::pin(crate::mutations::dispatch_resource_change_under_store(
            orch, request, index, item, dry_run, held_store,
        ))
    }

    fn hash_target<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Result<ResourceTargetHash, String>> {
        Box::pin(crate::mutations::hash_resource_target(orch, request, item))
    }

    fn project_write_crossing<'a>(
        &'a self,
        orch: &'a Orchestrator,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Option<ProjectCrossing>> {
        Box::pin(crate::mutations::project_write_crossing_path(orch, item))
    }

    fn run_blocking_group<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        changes: &'a [ChangeItem],
        indices: &'a [usize],
        kind: BlockingKind,
    ) -> BoxFuture<'a, BlockingGroupOutcome> {
        Box::pin(crate::mutations::run_blocking_group(
            orch, request, changes, indices, kind,
        ))
    }

    fn item_authorities<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Vec<Prepared>> {
        Box::pin(async move {
            let mut prepared = Vec::new();
            if let Some(request) =
                crate::mutations::workspace_mcp_authority(orch, request, item).await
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
            if let Some(outcome) = cairn_platform::stack::off_frame(|| {
                crate::mutations::bucket_write_authority(orch, request, item)
            })
            .await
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
            // Leasing a whole machine holds every other caller's work off it,
            // so an agent's acquire asks the operator once, unless a standing
            // grant covers its project or thread.
            if let Some(outcome) =
                crate::mutations::executor_lease_authority(orch, request, item).await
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
                         give its contract MutationSpec `Authority::OperatorApproval`",
                            resource.kind(),
                            item.mode.as_str()
                        );
                    }
                }
            }
            prepared
        })
    }

    fn asking_thread_id<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(crate::mutations::asking_thread_id(orch, request))
    }

    fn references_block<'a>(
        &'a self,
        orch: &'a Orchestrator,
        text: &'a str,
    ) -> BoxFuture<'a, Option<String>> {
        Box::pin(crate::references::references_block(orch, text))
    }

    fn resolve_reference<'a>(
        &'a self,
        orch: &'a Orchestrator,
        uri: &'a str,
    ) -> BoxFuture<'a, Option<ReferenceEntry>> {
        Box::pin(crate::references::resolve_reference(orch, uri))
    }

    fn run_condition_sql<'a>(
        &'a self,
        db: &'a LocalDb,
        sql: &'a str,
    ) -> BoxFuture<'a, DbResult<(String, usize, Option<usize>)>> {
        Box::pin(crate::run_condition_sql(db, sql))
    }

    fn agent_sql_read<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        params: &'a [QueryParam],
    ) -> BoxFuture<'a, AdHocRead> {
        Box::pin(crate::agent_sql_read(orch, request, params))
    }

    fn open_thread_store<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project: &'a str,
        home: &'a cairn_uri::ThreadHome,
    ) -> BoxFuture<'a, Result<Option<Arc<LocalDb>>, String>> {
        Box::pin(crate::open_thread_store(orch, project, home))
    }

    fn read_typed_sql<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        read: &'a cairn_core::internal::resource_support::sql_values::TypedSqlRead,
    ) -> BoxFuture<
        'a,
        Result<
            cairn_core::internal::resource_support::sql_values::TypedSqlRows,
            cairn_core::internal::resource_support::sql_values::TypedSqlError,
        >,
    > {
        Box::pin(crate::read_typed_sql(orch, request, read))
    }

    fn configured_conversations<'a>(
        &'a self,
        orch: &'a Orchestrator,
    ) -> BoxFuture<'a, Vec<ConversationRow>> {
        Box::pin(crate::channels::configured_conversations(orch))
    }

    fn operator_read<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(crate::channels::operator_read(orch, target))
    }

    fn operator_write<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
        mode: ChangeMode,
        payload: Option<serde_json::Value>,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(crate::channels::operator_write(orch, target, mode, payload))
    }

    fn compose_node_seed<'a>(
        &'a self,
        db: &'a LocalDb,
        job: &'a DbJob,
        budget_tokens: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>> {
        Box::pin(crate::compose_node_seed(db, job, budget_tokens))
    }

    fn compose_thread_seed_with_policy<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        now: i64,
        policy: SeedPolicy,
        observer: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<ThreadSeed, String>> {
        Box::pin(crate::compose_thread_seed_with_policy(
            db, job_id, now, policy, observer,
        ))
    }

    fn compose_replacement_seed<'a>(
        &'a self,
        db: &'a LocalDb,
        job: &'a DbJob,
        cut: &'a cairn_core::internal::resource_support::values::ReplacementCut,
        now: i64,
        policy: SeedPolicy,
        observer: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            use cairn_core::internal::resource_support::values::ReplacementBoundary;
            let source = match &cut.boundary {
                ReplacementBoundary::Before {
                    event_id,
                    item_ordinal,
                    cut_at,
                } => crate::thread_seed::ReplacementSourceCut::Before {
                    boundary: crate::transcript::EventItemBoundary {
                        event_id,
                        item_ordinal: usize::try_from(*item_ordinal).map_err(|_| {
                            "a replacement cut has a negative item ordinal".to_string()
                        })?,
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
                crate::compose_replacement_thread_seed(db, &job.id, source, now, policy, observer)
                    .await
            } else {
                crate::compose_replacement_node_seed(db, job, source, policy.budget_tokens).await
            }
        })
    }

    fn reseed_verbatim_baseline_bytes<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<i64>, String>> {
        Box::pin(crate::reseed_verbatim_baseline_bytes(db, job_id))
    }

    fn era_source_digest<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        start_block: i64,
        end_block: i64,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(crate::era_source_digest(db, job_id, start_block, end_block))
    }

    fn question_view<'a>(
        &'a self,
        orch: &'a Orchestrator,
        reference: QuestionRef<'a>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>> {
        Box::pin(crate::node::question_view(orch, reference))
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
