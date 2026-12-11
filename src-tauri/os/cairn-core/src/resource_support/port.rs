//! The engine's one way into the resource surface.
//!
//! The readers and writers of `cairn://` resources sit above the engine: they
//! call down into it, never the other way. Where the engine itself has to read a
//! resource, dispatch a write, or compose a seed from a transcript, it goes
//! through the [`ResourcePort`] the orchestrator was built with. The port is pure
//! indirection: each method is the function it names, with the same arguments,
//! the same synchrony, and no lock or await of its own.

use std::sync::Arc;

use async_trait::async_trait;
use cairn_common::adjustment::Adjustment;
use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use super::blocking::{BlockingGroupOutcome, BlockingKind};
use super::channels::ConversationRow;
use super::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationFailure, ResourceMutationResult, ResourceTargetHash,
    SeedPolicy, ThreadSeed,
};
use crate::authorization::prepare::Prepared;
use crate::config::pack;
use crate::db_records::DbJob;
use crate::execution::jobs::liveness::WorkObserver;
use crate::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use crate::orchestrator::{JjStoreGuard, Orchestrator};
use crate::storage::{AdHocRead, DbResult, LocalDb};

#[async_trait]
pub trait ResourcePort: Send + Sync {
    // ── reads ──────────────────────────────────────────────
    /// A `cairn://` read rendered as text.
    async fn read_resource(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        uri: &str,
    ) -> String;
    /// A `cairn://` read with its content, affordance and unit metadata apart.
    async fn produce_resource(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        uri: &str,
    ) -> RenderedResource;

    // ── writes ─────────────────────────────────────────────
    /// Plan file-backed resource writes without persisting anything. The engine
    /// publishes the returned relative file edits through its normal transaction.
    /// `refused` items were already refused on their own and are never planned.
    async fn plan_file_changes(
        &self,
        _orch: &Orchestrator,
        _request: &McpCallbackRequest,
        _changes: &[ChangeItem],
        _preview: bool,
        _refused: &[usize],
    ) -> Result<Option<super::values::ResourceFilePlan>, ResourceMutationFailure> {
        Ok(None)
    }
    /// Normalize every resource item's payload keys against its contract.
    async fn normalize_payloads(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        items: &mut [ChangeItem],
    ) -> (Vec<(usize, Adjustment)>, Vec<ResourceMutationFailure>);
    /// Dispatch one resource change. `held_store` is the store guard a caller
    /// already holds for the project it writes; the store lock is not reentrant.
    async fn dispatch_change(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        index: usize,
        item: &ChangeItem,
        dry_run: bool,
        held_store: Option<&JjStoreGuard>,
    ) -> ResourceMutationResult<ResourceAppliedChange>;
    /// The preview hash of a resource target.
    async fn hash_target(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        item: &ChangeItem,
    ) -> Result<ResourceTargetHash, String>;
    /// A project write that reaches a path outside the worktree.
    async fn project_write_crossing(
        &self,
        orch: &Orchestrator,
        item: &ChangeItem,
    ) -> Option<ProjectCrossing>;
    /// Run a validated blocking group.
    async fn run_blocking_group(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        changes: &[ChangeItem],
        indices: &[usize],
        kind: BlockingKind,
    ) -> BlockingGroupOutcome;

    // ── authority ──────────────────────────────────────────
    /// Every authority boundary a resource item crosses, in a fixed order.
    async fn item_authorities(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        item: &ChangeItem,
    ) -> Vec<Prepared>;
    /// The thread a queue write asks on behalf of.
    async fn asking_thread_id(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
    ) -> Option<String>;

    // ── references ─────────────────────────────────────────
    async fn references_block(&self, orch: &Orchestrator, text: &str) -> Option<String>;
    async fn resolve_reference(&self, orch: &Orchestrator, uri: &str) -> Option<ReferenceEntry>;

    // ── SQL and thread stores ──────────────────────────────
    /// A wake condition's SQL, as `(rows, shown, total)`.
    async fn run_condition_sql(
        &self,
        db: &LocalDb,
        sql: &str,
    ) -> DbResult<(String, usize, Option<usize>)>;
    async fn agent_sql_read(
        &self,
        orch: &Orchestrator,
        request: &McpCallbackRequest,
        params: &[QueryParam],
    ) -> AdHocRead;
    async fn open_thread_store(
        &self,
        orch: &Orchestrator,
        project: &str,
        home: &cairn_uri::ThreadHome,
    ) -> Result<Option<Arc<LocalDb>>, String>;

    // ── channels ───────────────────────────────────────────
    async fn configured_conversations(&self, orch: &Orchestrator) -> Vec<ConversationRow>;
    async fn operator_read(&self, orch: &Orchestrator, target: &str) -> Result<String, String>;
    async fn operator_write(
        &self,
        orch: &Orchestrator,
        target: &str,
        mode: ChangeMode,
        payload: Option<serde_json::Value>,
    ) -> Result<String, String>;

    // ── seeds and transcripts ──────────────────────────────
    async fn compose_node_seed(
        &self,
        db: &LocalDb,
        job: &DbJob,
        budget_tokens: usize,
    ) -> Result<Option<NodeSeed>, String>;
    async fn compose_thread_seed_with_policy(
        &self,
        db: &LocalDb,
        job_id: &str,
        now: i64,
        policy: SeedPolicy,
        observer: &WorkObserver,
    ) -> Result<ThreadSeed, String>;
    /// The seed body a replacement session starts from: active history strictly
    /// before `cut`, with only context proven to predate it. Pure; the caller
    /// frames, persists and launches the text it returns, and delivers the
    /// corrected message separately.
    async fn compose_replacement_seed(
        &self,
        db: &LocalDb,
        job: &DbJob,
        cut: &crate::resource_support::values::ReplacementCut,
        now: i64,
        policy: SeedPolicy,
        observer: &WorkObserver,
    ) -> Result<String, String>;
    async fn reseed_verbatim_baseline_bytes(
        &self,
        db: &LocalDb,
        job_id: &str,
    ) -> Result<Option<i64>, String>;
    async fn era_source_digest(
        &self,
        db: &LocalDb,
        job_id: &str,
        start_block: i64,
        end_block: i64,
    ) -> Result<String, String>;

    // ── nodes ──────────────────────────────────────────────
    async fn question_view(
        &self,
        orch: &Orchestrator,
        reference: QuestionRef<'_>,
    ) -> Result<serde_json::Value, String>;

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
