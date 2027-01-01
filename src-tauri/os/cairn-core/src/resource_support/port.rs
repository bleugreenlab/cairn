use cairn_common::adjustment::Adjustment;
use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use cairn_platform::stack::BoxFuture;

use super::channels::ConversationRow;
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
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceTargetHash,
    SeedPolicy, ThreadSeed,
};
use cairn_core_base::storage::{AdHocRead, DbResult, LocalDb};
use cairn_core_base::threads::db_store::ThreadStore;
use cairn_core_base::threads::namespace::SqlSource;

pub type NormalizedPayloads = (Vec<(usize, Adjustment)>, Vec<ResourceMutationFailure>);

pub trait ResourcePort: Send + Sync {
    fn read_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, String>;
    fn produce_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, RenderedResource>;

    fn read_statuses<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        identities: &'a [&'a str],
    ) -> BoxFuture<'a, Vec<Result<String, String>>>;

    fn changes_definition_files(&self, _item: &ChangeItem) -> bool {
        false
    }

    fn plan_file_changes<'a>(
        &'a self,
        _orch: &'a Orchestrator,
        _request: &'a McpCallbackRequest,
        _changes: &'a [ChangeItem],
        _preview: bool,
        _refused: &'a [usize],
    ) -> BoxFuture<
        'a,
        Result<
            Option<cairn_core_base::resource_support::values::ResourceFilePlan>,
            ResourceMutationFailure,
        >,
    > {
        Box::pin(async { Ok(None) })
    }
    fn normalize_payloads<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        items: &'a mut [ChangeItem],
    ) -> BoxFuture<'a, NormalizedPayloads>;
    // WHY: Reuse held_store when supplied; the project store lock is not reentrant.
    fn dispatch_change<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        index: usize,
        item: &'a ChangeItem,
        dry_run: bool,
        held_store: Option<&'a JjStoreGuard>,
    ) -> BoxFuture<'a, ResourceMutationResult<ResourceAppliedChange>>;
    fn hash_target<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Result<ResourceTargetHash, String>>;
    fn project_write_crossing<'a>(
        &'a self,
        orch: &'a Orchestrator,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Option<ProjectCrossing>>;
    fn run_blocking_group<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        changes: &'a [ChangeItem],
        indices: &'a [usize],
        kind: BlockingKind,
    ) -> BoxFuture<'a, BlockingGroupOutcome>;

    fn item_authorities<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Vec<Prepared>>;
    fn asking_thread_id<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, Option<String>>;

    fn references_block<'a>(
        &'a self,
        orch: &'a Orchestrator,
        text: &'a str,
    ) -> BoxFuture<'a, Option<String>>;
    fn resolve_reference<'a>(
        &'a self,
        orch: &'a Orchestrator,
        uri: &'a str,
    ) -> BoxFuture<'a, Option<ReferenceEntry>>;

    fn run_condition_sql<'a>(
        &'a self,
        db: &'a dyn SqlSource,
        sql: &'a str,
    ) -> BoxFuture<'a, DbResult<(String, usize, Option<usize>)>>;
    fn agent_sql_read<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        params: &'a [QueryParam],
    ) -> BoxFuture<'a, AdHocRead>;
    fn open_thread_store<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project: &'a str,
        home: &'a cairn_uri::ThreadHome,
    ) -> BoxFuture<'a, Result<ThreadStore, String>>;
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
    >;

    fn configured_conversations<'a>(
        &'a self,
        orch: &'a Orchestrator,
    ) -> BoxFuture<'a, Vec<ConversationRow>>;
    fn operator_read<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
    ) -> BoxFuture<'a, Result<String, String>>;
    fn operator_write<'a>(
        &'a self,
        orch: &'a Orchestrator,
        target: &'a str,
        mode: ChangeMode,
        payload: Option<serde_json::Value>,
    ) -> BoxFuture<'a, Result<String, String>>;

    fn compose_node_seed<'a>(
        &'a self,
        db: &'a LocalDb,
        job: &'a DbJob,
        source_session_id: &'a str,
        budget_tokens: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>>;
    fn compose_thread_seed_with_policy<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        job_id: &'a str,
        now: i64,
        policy: SeedPolicy,
        observer: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<ThreadSeed, String>>;
    fn compose_root_opening<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        now: i64,
    ) -> BoxFuture<'a, Result<Option<String>, String>>;
    #[allow(clippy::too_many_arguments)]
    fn compose_replacement_seed<'a>(
        &'a self,
        orch: &'a Orchestrator,
        db: &'a LocalDb,
        job: &'a DbJob,
        cut: &'a cairn_core_base::resource_support::values::ReplacementCut,
        now: i64,
        policy: SeedPolicy,
        observer: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<String, String>>;
    fn reseed_verbatim_baseline_bytes<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<i64>, String>>;
    fn era_source_digest<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        start_block: i64,
        end_block: i64,
    ) -> BoxFuture<'a, Result<String, String>>;

    fn question_view<'a>(
        &'a self,
        orch: &'a Orchestrator,
        reference: QuestionRef<'a>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>>;

    fn install_library_entry(
        &self,
        orch: &Orchestrator,
        source: &pack::library::LibrarySource,
        verified: &pack::library::VerifiedIndex,
        entry_id: &str,
        existing: Option<&pack::PackLock>,
    ) -> Result<PackMutationResult, String>;
}
