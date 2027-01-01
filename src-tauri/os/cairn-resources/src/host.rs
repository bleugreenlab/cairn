use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;
use cairn_platform::stack::BoxFuture;

use cairn_common::blocking_append::BlockingKind;
use cairn_common::contract::ChangeItem;
use cairn_core::authorization::prepare::Prepared;
use cairn_core::config::pack;
use cairn_core::db_records::DbJob;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::execution::jobs::liveness::WorkObserver;
use cairn_core::internal::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core::internal::resource_support::channels::ConversationRow;
use cairn_core::internal::resource_support::port::{NormalizedPayloads, ResourcePort};
use cairn_core_base::resource_support::blocking::BlockingGroupOutcome;
use cairn_core_base::resource_support::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceTargetHash,
    SeedPolicy, ThreadSeed,
};
use cairn_core_base::storage::{AdHocRead, DbResult, LocalDb};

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

    fn changes_definition_files(&self, item: &ChangeItem) -> bool {
        use cairn_uri::CairnResource::*;
        let Some(resource) = cairn_uri::parse_uri(&item.target) else {
            return false;
        };
        let mcp_definition = matches!(resource, Mcp { resource: None, .. })
            && matches!(
                item.mode,
                ChangeMode::Create | ChangeMode::Patch | ChangeMode::Delete
            )
            && (item.mode != ChangeMode::Patch
                || !crate::mutations::mcp::is_connection_action(item.payload.as_ref()));
        mcp_definition
            || crate::mutations::library_plan::changes_definition_files(item, &resource)
            || matches!(
                (resource, item.mode),
                (ProjectSettings { .. }, ChangeMode::Patch)
                    | (ProjectReferences { .. } | Packs, ChangeMode::Create)
                    | (
                        ProjectReference { .. } | Pack { .. },
                        ChangeMode::Patch | ChangeMode::Delete
                    )
                    | (Settings | SettingsSection { .. }, ChangeMode::Patch)
            )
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
            Option<cairn_core_base::resource_support::values::ResourceFilePlan>,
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
            if let Some(request) = crate::mutations::models_account_authority(orch, item) {
                prepared.push(match request {
                    Ok(request) => Prepared::Authority(request),
                    Err(error) => Prepared::Invalid(error),
                });
            }
            if let Some(request) = crate::mutations::inference_records_authority(item) {
                prepared.push(match request {
                    Ok(request) => Prepared::Authority(request),
                    Err(error) => Prepared::Invalid(error),
                });
            }
            if let Some(request) =
                crate::mutations::models_clients::models_client_authority(orch, request, item).await
            {
                prepared.push(match request {
                    Ok(request) => Prepared::Authority(request),
                    Err(error) => Prepared::Invalid(error),
                });
            }
            if let Some(outcome) = crate::mutations::queue_authority(orch, request, item).await {
                prepared.push(outcome);
            }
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
            if let Some(outcome) =
                crate::mutations::machine_services_authority(orch, request, item).await
            {
                prepared.push(outcome);
            }
            if let Some(outcome) =
                crate::mutations::node_profile_authority(orch, request, item).await
            {
                prepared.push(outcome);
            }
            if let Some(outcome) = cairn_platform::stack::off_frame(|| {
                crate::mutations::enrollment_authority(orch, request, item)
            })
            .await
            {
                prepared.push(outcome);
            }
            if let Some(outcome) =
                crate::mutations::executor_lease_authority(orch, request, item).await
            {
                prepared.push(outcome);
            }
            if let Some(outcome) = crate::mutations::rebase_authority(orch, request, item).await {
                prepared.push(outcome);
            }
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
        db: &'a dyn cairn_core_base::threads::namespace::SqlSource,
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
    ) -> BoxFuture<'a, Result<cairn_core_base::threads::db_store::ThreadStore, String>> {
        Box::pin(crate::open_thread_store(orch, project, home))
    }

    fn read_typed_sql<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        read: &'a cairn_core_base::resource_support::sql_values::TypedSqlRead,
    ) -> BoxFuture<
        'a,
        Result<
            cairn_core_base::resource_support::sql_values::TypedSqlRows,
            cairn_core_base::resource_support::sql_values::TypedSqlError,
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
        source_session_id: &'a str,
        budget_tokens: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>> {
        Box::pin(crate::compose_node_seed(
            db,
            job,
            source_session_id,
            budget_tokens,
        ))
    }

    fn compose_thread_seed_with_policy<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        job_id: &'a str,
        now: i64,
        policy: SeedPolicy,
        observer: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<ThreadSeed, String>> {
        Box::pin(crate::compose_thread_seed_with_policy(
            Some(orch),
            db,
            job_id,
            now,
            policy,
            observer,
        ))
    }

    fn compose_root_opening<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(crate::root_briefing::opening(db, job_id, now))
    }

    fn compose_replacement_seed<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        job: &'a DbJob,
        cut: &'a cairn_core_base::resource_support::values::ReplacementCut,
        now: i64,
        policy: SeedPolicy,
        observer: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(async move {
            use cairn_core_base::resource_support::values::ReplacementBoundary;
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
                crate::compose_replacement_thread_seed(
                    Some(orch),
                    db,
                    &job.id,
                    source,
                    now,
                    policy,
                    observer,
                )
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
