//! The resource port a test builds its orchestrator with.
//!
//! The resource surface lives above the engine, in cairn-resources, so a
//! cairn-core test cannot reach it. In a cairn-core test binary [`port`] is a
//! tripwire that panics the moment any method is called: a test that trips it
//! exercises the resource surface and belongs in cairn-resources. The
//! cairn-resources test binaries [`install`] the real port before any test
//! runs, so the cairn-core fixtures they share serve the surface instead.

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use cairn_common::adjustment::Adjustment;
use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use super::blocking::{BlockingGroupOutcome, BlockingKind};
use super::channels::ConversationRow;
use super::port::ResourcePort;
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

static INSTALLED: OnceLock<Arc<dyn ResourcePort>> = OnceLock::new();

/// Serve every orchestrator this test binary builds with `port`. Called once,
/// before any test runs, by a binary that links the real surface; a later
/// call is ignored.
pub fn install(port: Arc<dyn ResourcePort>) {
    let _ = INSTALLED.set(port);
}

/// The resource port a test passes to the orchestrator builder: the one its
/// binary installed, or the tripwire.
pub fn port() -> Arc<dyn ResourcePort> {
    INSTALLED
        .get()
        .cloned()
        .unwrap_or_else(|| Arc::new(Tripwire))
}

struct Tripwire;

fn tripped(method: &str) -> ! {
    panic!(
        "this cairn-core test reached the resource surface ({method}); it belongs in cairn-resources"
    )
}

#[async_trait]
impl ResourcePort for Tripwire {
    async fn read_resource(&self, _: &Orchestrator, _: &McpCallbackRequest, _: &str) -> String {
        tripped("read_resource")
    }
    async fn produce_resource(
        &self,
        _: &Orchestrator,
        _: &McpCallbackRequest,
        _: &str,
    ) -> RenderedResource {
        tripped("produce_resource")
    }
    async fn normalize_payloads(
        &self,
        _: &Orchestrator,
        _: &McpCallbackRequest,
        _: &mut [ChangeItem],
    ) -> (Vec<(usize, Adjustment)>, Vec<ResourceMutationFailure>) {
        tripped("normalize_payloads")
    }
    async fn dispatch_change(
        &self,
        _: &Orchestrator,
        _: &McpCallbackRequest,
        _: usize,
        _: &ChangeItem,
        _: bool,
        _: Option<&JjStoreGuard>,
    ) -> ResourceMutationResult<ResourceAppliedChange> {
        tripped("dispatch_change")
    }
    async fn hash_target(
        &self,
        _: &Orchestrator,
        _: &McpCallbackRequest,
        _: &ChangeItem,
    ) -> Result<ResourceTargetHash, String> {
        tripped("hash_target")
    }
    async fn project_write_crossing(
        &self,
        _: &Orchestrator,
        _: &ChangeItem,
    ) -> Option<ProjectCrossing> {
        tripped("project_write_crossing")
    }
    async fn run_blocking_group(
        &self,
        _: &Orchestrator,
        _: &McpCallbackRequest,
        _: &[ChangeItem],
        _: &[usize],
        _: BlockingKind,
    ) -> BlockingGroupOutcome {
        tripped("run_blocking_group")
    }
    async fn item_authorities(
        &self,
        _: &Orchestrator,
        _: &McpCallbackRequest,
        _: &ChangeItem,
    ) -> Vec<Prepared> {
        tripped("item_authorities")
    }
    async fn asking_thread_id(&self, _: &Orchestrator, _: &McpCallbackRequest) -> Option<String> {
        tripped("asking_thread_id")
    }
    async fn references_block(&self, _: &Orchestrator, _: &str) -> Option<String> {
        tripped("references_block")
    }
    async fn resolve_reference(&self, _: &Orchestrator, _: &str) -> Option<ReferenceEntry> {
        tripped("resolve_reference")
    }
    async fn run_condition_sql(
        &self,
        _: &LocalDb,
        _: &str,
    ) -> DbResult<(String, usize, Option<usize>)> {
        tripped("run_condition_sql")
    }
    async fn agent_sql_read(
        &self,
        _: &Orchestrator,
        _: &McpCallbackRequest,
        _: &[QueryParam],
    ) -> AdHocRead {
        tripped("agent_sql_read")
    }
    async fn open_thread_store(
        &self,
        _: &Orchestrator,
        _: &str,
        _: &cairn_uri::ThreadHome,
    ) -> Result<Option<Arc<LocalDb>>, String> {
        tripped("open_thread_store")
    }
    async fn configured_conversations(&self, _: &Orchestrator) -> Vec<ConversationRow> {
        tripped("configured_conversations")
    }
    async fn operator_read(&self, _: &Orchestrator, _: &str) -> Result<String, String> {
        tripped("operator_read")
    }
    async fn operator_write(
        &self,
        _: &Orchestrator,
        _: &str,
        _: ChangeMode,
        _: Option<serde_json::Value>,
    ) -> Result<String, String> {
        tripped("operator_write")
    }
    async fn compose_node_seed(
        &self,
        _: &LocalDb,
        _: &DbJob,
        _: usize,
    ) -> Result<Option<NodeSeed>, String> {
        tripped("compose_node_seed")
    }
    async fn compose_thread_seed_with_policy(
        &self,
        _: &LocalDb,
        _: &str,
        _: i64,
        _: SeedPolicy,
        _: &WorkObserver,
    ) -> Result<ThreadSeed, String> {
        tripped("compose_thread_seed_with_policy")
    }
    async fn compose_replacement_seed(
        &self,
        _: &LocalDb,
        _: &DbJob,
        _: &crate::resource_support::values::ReplacementCut,
        _: i64,
        _: SeedPolicy,
        _: &WorkObserver,
    ) -> Result<String, String> {
        tripped("compose_replacement_seed")
    }
    async fn reseed_verbatim_baseline_bytes(
        &self,
        _: &LocalDb,
        _: &str,
    ) -> Result<Option<i64>, String> {
        tripped("reseed_verbatim_baseline_bytes")
    }
    async fn era_source_digest(
        &self,
        _: &LocalDb,
        _: &str,
        _: i64,
        _: i64,
    ) -> Result<String, String> {
        tripped("era_source_digest")
    }
    async fn question_view(
        &self,
        _: &Orchestrator,
        _: QuestionRef<'_>,
    ) -> Result<serde_json::Value, String> {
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
