//! The engine's one way into the resource surface.
//!
//! The readers and writers of `cairn://` resources sit above the engine: they
//! call down into it, never the other way. Where the engine itself has to read a
//! resource, dispatch a write, or compose a seed from a transcript, it goes
//! through the [`ResourcePort`] the orchestrator was built with. The port is pure
//! indirection: each method is the function it names, with the same arguments,
//! the same synchrony, and no lock or await of its own.

use std::sync::Arc;

use cairn_common::adjustment::Adjustment;
use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use cairn_platform::stack::BoxFuture;

use super::blocking::{BlockingGroupOutcome, BlockingKind};
use super::channels::ConversationRow;
use super::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceTargetHash,
    SeedPolicy, ThreadSeed,
};
use crate::authorization::prepare::Prepared;
use crate::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use crate::config::pack;
use crate::db_records::DbJob;
use crate::execution::jobs::liveness::WorkObserver;
use crate::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core_base::storage::{AdHocRead, DbResult, LocalDb};

/// What [`ResourcePort::normalize_payloads`] returns: the adjustments applied,
/// keyed by change index, and the items refused during normalization.
pub type NormalizedPayloads = (Vec<(usize, Adjustment)>, Vec<ResourceMutationFailure>);

pub trait ResourcePort: Send + Sync {
    // ── reads ──────────────────────────────────────────────
    /// A `cairn://` read rendered as text.
    fn read_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, String>;
    /// A `cairn://` read with its content, affordance and unit metadata apart.
    fn produce_resource<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        uri: &'a str,
    ) -> BoxFuture<'a, RenderedResource>;

    /// Read status projections without dispatching ordinary resource bodies.
    /// The results correspond one-to-one to the input identities.
    fn read_statuses<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        identities: &'a [&'a str],
    ) -> BoxFuture<'a, Vec<Result<String, String>>>;

    // ── writes ─────────────────────────────────────────────
    /// Plan file-backed resource writes without persisting anything. The engine
    /// publishes the returned relative file edits through its normal transaction.
    /// `refused` items were already refused on their own and are never planned.
    fn plan_file_changes<'a>(
        &'a self,
        _orch: &'a Orchestrator,
        _request: &'a McpCallbackRequest,
        _changes: &'a [ChangeItem],
        _preview: bool,
        _refused: &'a [usize],
    ) -> BoxFuture<'a, Result<Option<super::values::ResourceFilePlan>, ResourceMutationFailure>>
    {
        Box::pin(async { Ok(None) })
    }
    /// Normalize every resource item's payload keys against its contract.
    fn normalize_payloads<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        items: &'a mut [ChangeItem],
    ) -> BoxFuture<'a, NormalizedPayloads>;
    /// Dispatch one resource change. `held_store` is the store guard a caller
    /// already holds for the project it writes; the store lock is not reentrant.
    fn dispatch_change<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        index: usize,
        item: &'a ChangeItem,
        dry_run: bool,
        held_store: Option<&'a JjStoreGuard>,
    ) -> BoxFuture<'a, ResourceMutationResult<ResourceAppliedChange>>;
    /// The preview hash of a resource target.
    fn hash_target<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Result<ResourceTargetHash, String>>;
    /// A project write that reaches a path outside the worktree.
    fn project_write_crossing<'a>(
        &'a self,
        orch: &'a Orchestrator,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Option<ProjectCrossing>>;
    /// Run a validated blocking group.
    fn run_blocking_group<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        changes: &'a [ChangeItem],
        indices: &'a [usize],
        kind: BlockingKind,
    ) -> BoxFuture<'a, BlockingGroupOutcome>;

    // ── authority ──────────────────────────────────────────
    /// Every authority boundary a resource item crosses, in a fixed order.
    fn item_authorities<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        item: &'a ChangeItem,
    ) -> BoxFuture<'a, Vec<Prepared>>;
    /// The thread a queue write asks on behalf of.
    fn asking_thread_id<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, Option<String>>;

    // ── references ─────────────────────────────────────────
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

    // ── SQL and thread stores ──────────────────────────────
    /// A wake condition's SQL, as `(rows, shown, total)`.
    fn run_condition_sql<'a>(
        &'a self,
        db: &'a LocalDb,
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
    ) -> BoxFuture<'a, Result<Option<Arc<LocalDb>>, String>>;
    /// A read-only SQL read as typed rows: the database a `?sql=` read of
    /// `read.target` would query, under the same policy, bound and limits.
    fn read_typed_sql<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
        read: &'a super::sql_values::TypedSqlRead,
    ) -> BoxFuture<'a, Result<super::sql_values::TypedSqlRows, super::sql_values::TypedSqlError>>;

    // ── channels ───────────────────────────────────────────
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

    // ── seeds and transcripts ──────────────────────────────
    fn compose_node_seed<'a>(
        &'a self,
        db: &'a LocalDb,
        job: &'a DbJob,
        budget_tokens: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>>;
    fn compose_thread_seed_with_policy<'a>(
        &'a self,
        db: &'a LocalDb,
        job_id: &'a str,
        now: i64,
        policy: SeedPolicy,
        observer: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<ThreadSeed, String>>;
    /// The seed body a replacement session starts from: active history strictly
    /// before `cut`, with only context proven to predate it. Pure; the caller
    /// frames, persists and launches the text it returns, and delivers the
    /// corrected message separately.
    fn compose_replacement_seed<'a>(
        &'a self,
        db: &'a LocalDb,
        job: &'a DbJob,
        cut: &'a crate::resource_support::values::ReplacementCut,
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

    // ── nodes ──────────────────────────────────────────────
    fn question_view<'a>(
        &'a self,
        orch: &'a Orchestrator,
        reference: QuestionRef<'a>,
    ) -> BoxFuture<'a, Result<serde_json::Value, String>>;

    // ── library ────────────────────────────────────────────
    fn install_library_entry(
        &self,
        orch: &Orchestrator,
        source: &pack::library::LibrarySource,
        verified: &pack::library::VerifiedIndex,
        entry_id: &str,
        existing: Option<&pack::PackLock>,
    ) -> Result<PackMutationResult, String>;
}
