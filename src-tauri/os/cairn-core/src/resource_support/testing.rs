use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use cairn_platform::stack::BoxFuture;

use super::channels::ConversationRow;
use super::port::{NormalizedPayloads, ResourcePort};
use crate::authorization::prepare::Prepared;
use crate::callback::types::{ChangeMode, McpCallbackRequest};
use crate::config::pack;
use crate::db_records::DbJob;
use crate::execution::jobs::liveness::WorkObserver;
use crate::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_common::blocking_append::BlockingKind;
use cairn_common::contract::ChangeItem;
use cairn_core_base::resource_support::blocking::BlockingGroupOutcome;
use cairn_core_base::resource_support::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationResult, ResourceTargetHash, SeedPolicy, ThreadSeed,
};
use cairn_core_base::storage::{AdHocRead, DbResult, LocalDb};
use cairn_core_base::threads::db_store::ThreadStore;
use cairn_core_base::threads::namespace::SqlSource;

pub(crate) struct ResourceTripwire;

fn tripped(method: &str) -> ! {
    crate::surface_testing::tripped("resource", method)
}

impl ResourcePort for ResourceTripwire {
    fn read_resource<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a str,
    ) -> BoxFuture<'a, String> {
        tripped("read_resource")
    }
    fn produce_resource<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a str,
    ) -> BoxFuture<'a, RenderedResource> {
        tripped("produce_resource")
    }
    fn read_statuses<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a [&'a str],
    ) -> BoxFuture<'a, Vec<Result<String, String>>> {
        tripped("read_statuses")
    }
    fn normalize_payloads<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a mut [ChangeItem],
    ) -> BoxFuture<'a, NormalizedPayloads> {
        tripped("normalize_payloads")
    }
    fn dispatch_change<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: usize,
        _: &'a ChangeItem,
        _: bool,
        _: Option<&'a JjStoreGuard>,
    ) -> BoxFuture<'a, ResourceMutationResult<ResourceAppliedChange>> {
        tripped("dispatch_change")
    }
    fn hash_target<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a ChangeItem,
    ) -> BoxFuture<'a, Result<ResourceTargetHash, String>> {
        tripped("hash_target")
    }
    fn project_write_crossing<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a ChangeItem,
    ) -> BoxFuture<'a, Option<ProjectCrossing>> {
        tripped("project_write_crossing")
    }
    fn run_blocking_group<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a [ChangeItem],
        _: &'a [usize],
        _: BlockingKind,
    ) -> BoxFuture<'a, BlockingGroupOutcome> {
        tripped("run_blocking_group")
    }
    fn item_authorities<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a ChangeItem,
    ) -> BoxFuture<'a, Vec<Prepared>> {
        tripped("item_authorities")
    }
    fn asking_thread_id<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, Option<String>> {
        tripped("asking_thread_id")
    }
    fn references_block<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Option<String>> {
        tripped("references_block")
    }
    fn resolve_reference<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Option<ReferenceEntry>> {
        tripped("resolve_reference")
    }
    fn run_condition_sql<'a>(
        &'a self,
        _: &'a dyn SqlSource,
        _: &'a str,
    ) -> BoxFuture<'a, DbResult<(String, usize, Option<usize>)>> {
        tripped("run_condition_sql")
    }
    fn agent_sql_read<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a [QueryParam],
    ) -> BoxFuture<'a, AdHocRead> {
        tripped("agent_sql_read")
    }
    fn open_thread_store<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: &'a cairn_uri::ThreadHome,
    ) -> BoxFuture<'a, Result<ThreadStore, String>> {
        tripped("open_thread_store")
    }
    fn read_typed_sql<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a McpCallbackRequest,
        _: &'a cairn_core_base::resource_support::sql_values::TypedSqlRead,
    ) -> BoxFuture<
        'a,
        Result<
            cairn_core_base::resource_support::sql_values::TypedSqlRows,
            cairn_core_base::resource_support::sql_values::TypedSqlError,
        >,
    > {
        tripped("read_typed_sql")
    }
    fn configured_conversations<'a>(
        &'a self,
        _: &'a Orchestrator,
    ) -> BoxFuture<'a, Vec<ConversationRow>> {
        tripped("configured_conversations")
    }
    fn operator_read<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("operator_read")
    }
    fn operator_write<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: ChangeMode,
        _: Option<serde_json::Value>,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("operator_write")
    }
    fn compose_node_seed<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a DbJob,
        _: &'a str,
        _: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>> {
        tripped("compose_node_seed")
    }
    fn compose_thread_seed_with_policy<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a LocalDb,
        _: &'a str,
        _: i64,
        _: SeedPolicy,
        _: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<ThreadSeed, String>> {
        tripped("compose_thread_seed_with_policy")
    }
    fn compose_root_opening<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
        _: i64,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(async { Ok(None) })
    }
    fn compose_replacement_seed<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a LocalDb,
        _: &'a DbJob,
        _: &'a cairn_core_base::resource_support::values::ReplacementCut,
        _: i64,
        _: SeedPolicy,
        _: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("compose_replacement_seed")
    }
    fn reseed_verbatim_baseline_bytes<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<i64>, String>> {
        tripped("reseed_verbatim_baseline_bytes")
    }
    fn era_source_digest<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
        _: i64,
        _: i64,
    ) -> BoxFuture<'a, Result<String, String>> {
        tripped("era_source_digest")
    }
    fn question_view<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: QuestionRef<'a>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>> {
        tripped("question_view")
    }
    fn install_library_entry(
        &self,
        _: &Orchestrator,
        _: &pack::library::LibrarySource,
        _: &pack::library::VerifiedIndex,
        _: &str,
        _: Option<&pack::PackLock>,
    ) -> Result<PackMutationResult, String> {
        tripped("install_library_entry")
    }
}

pub struct EventSeedResourcePort;

impl ResourcePort for EventSeedResourcePort {
    fn read_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, String> {
        ResourceTripwire.read_resource(orch, req, uri)
    }
    fn produce_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, RenderedResource> {
        ResourceTripwire.produce_resource(orch, req, uri)
    }
    fn read_statuses<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        targets: &'a [&'a str],
    ) -> BoxFuture<'a, Vec<Result<String, String>>> {
        ResourceTripwire.read_statuses(orch, req, targets)
    }
    fn normalize_payloads<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        items: &'a mut [ChangeItem],
    ) -> BoxFuture<'a, NormalizedPayloads> {
        ResourceTripwire.normalize_payloads(orch, req, items)
    }
    fn dispatch_change<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        index: usize,
        item: &'a ChangeItem,
        preview: bool,
        guard: Option<&'a JjStoreGuard>,
    ) -> BoxFuture<'a, ResourceMutationResult<ResourceAppliedChange>> {
        ResourceTripwire.dispatch_change(orch, req, index, item, preview, guard)
    }
    fn hash_target<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Result<ResourceTargetHash, String>> {
        ResourceTripwire.hash_target(orch, req, item)
    }
    fn project_write_crossing<'a>(
        &'a self,
        orch: &'a Orchestrator,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Option<ProjectCrossing>> {
        ResourceTripwire.project_write_crossing(orch, item)
    }
    fn run_blocking_group<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        items: &'a [ChangeItem],
        indices: &'a [usize],
        kind: BlockingKind,
    ) -> BoxFuture<'a, BlockingGroupOutcome> {
        ResourceTripwire.run_blocking_group(orch, req, items, indices, kind)
    }
    fn item_authorities<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Vec<Prepared>> {
        ResourceTripwire.item_authorities(orch, req, item)
    }
    fn asking_thread_id<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, Option<String>> {
        ResourceTripwire.asking_thread_id(orch, req)
    }
    fn references_block<'a>(
        &'a self,
        orch: &'a Orchestrator,
        text: &'a str,
    ) -> BoxFuture<'a, Option<String>> {
        ResourceTripwire.references_block(orch, text)
    }
    fn resolve_reference<'a>(
        &'a self,
        orch: &'a Orchestrator,
        uri: &'a str,
    ) -> BoxFuture<'a, Option<ReferenceEntry>> {
        ResourceTripwire.resolve_reference(orch, uri)
    }
    fn run_condition_sql<'a>(
        &'a self,
        db: &'a dyn SqlSource,
        sql: &'a str,
    ) -> BoxFuture<'a, DbResult<(String, usize, Option<usize>)>> {
        ResourceTripwire.run_condition_sql(db, sql)
    }
    fn agent_sql_read<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        query: &'a [QueryParam],
    ) -> BoxFuture<'a, AdHocRead> {
        ResourceTripwire.agent_sql_read(orch, req, query)
    }
    fn open_thread_store<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        home: &'a cairn_uri::ThreadHome,
    ) -> BoxFuture<'a, Result<ThreadStore, String>> {
        ResourceTripwire.open_thread_store(orch, project_id, home)
    }
    fn read_typed_sql<'a>(
        &'a self,
        orch: &'a Orchestrator,
        req: &'a McpCallbackRequest,
        read: &'a cairn_core_base::resource_support::sql_values::TypedSqlRead,
    ) -> BoxFuture<
        'a,
        Result<
            cairn_core_base::resource_support::sql_values::TypedSqlRows,
            cairn_core_base::resource_support::sql_values::TypedSqlError,
        >,
    > {
        ResourceTripwire.read_typed_sql(orch, req, read)
    }
    fn configured_conversations<'a>(
        &'a self,
        orch: &'a Orchestrator,
    ) -> BoxFuture<'a, Vec<ConversationRow>> {
        ResourceTripwire.configured_conversations(orch)
    }
    fn operator_read<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
    ) -> BoxFuture<'a, Result<String, String>> {
        ResourceTripwire.operator_read(orch, target)
    }
    fn operator_write<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
        mode: ChangeMode,
        payload: Option<serde_json::Value>,
    ) -> BoxFuture<'a, Result<String, String>> {
        ResourceTripwire.operator_write(orch, target, mode, payload)
    }
    fn compose_node_seed<'a>(
        &'a self,
        db: &'a LocalDb,
        job: &'a DbJob,
        _source_session_id: &'a str,
        _budget_tokens: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>> {
        let job_id = job.id.clone();
        Box::pin(async move {
            let lines: Vec<String> = db
                .read(move |conn| {
                    let job_id = job_id.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT e.event_type, e.data
                                   FROM events e
                                   JOIN runs r ON r.id = e.run_id
                                  WHERE r.job_id = ?1
                                  ORDER BY e.sequence ASC, e.rowid ASC",
                                (job_id.as_str(),),
                            )
                            .await?;
                        let mut out = Vec::new();
                        while let Some(row) = rows.next().await? {
                            let kind: String = row.get(0)?;
                            let data: String = row.get(1)?;
                            out.push(format!("[{kind}] {data}"));
                        }
                        Ok(out)
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            if lines.is_empty() {
                return Ok(None);
            }
            Ok(Some(NodeSeed {
                content: lines.join("\n"),
                verbatim: cairn_core_base::resource_support::values::VerbatimTurns {
                    kept: vec![0],
                    total: 1,
                },
                handoff: None,
            }))
        })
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
        ResourceTripwire.compose_thread_seed_with_policy(orch, db, job_id, now, policy, observer)
    }
    fn compose_root_opening<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        ResourceTripwire.compose_root_opening(db, job_id, now)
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
        ResourceTripwire.compose_replacement_seed(orch, db, job, cut, now, policy, observer)
    }
    fn reseed_verbatim_baseline_bytes<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<i64>, String>> {
        ResourceTripwire.reseed_verbatim_baseline_bytes(db, job_id)
    }
    fn era_source_digest<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        from: i64,
        to: i64,
    ) -> BoxFuture<'a, Result<String, String>> {
        ResourceTripwire.era_source_digest(db, job_id, from, to)
    }
    fn question_view<'a>(
        &'a self,
        orch: &'a Orchestrator,
        question: QuestionRef<'a>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>> {
        ResourceTripwire.question_view(orch, question)
    }
    fn install_library_entry(
        &self,
        orch: &Orchestrator,
        source: &pack::library::LibrarySource,
        index: &pack::library::VerifiedIndex,
        id: &str,
        lock: Option<&pack::PackLock>,
    ) -> Result<PackMutationResult, String> {
        ResourceTripwire.install_library_entry(orch, source, index, id, lock)
    }
}
