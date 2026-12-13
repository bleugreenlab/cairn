//! The resource port a test builds its orchestrator with.
//!
//! The resource surface lives above the engine, in cairn-resources, so a
//! cairn-core test cannot reach it. In a cairn-core test binary [`port`] is a
//! tripwire that panics the moment any method is called: a test that trips it
//! exercises the resource surface and belongs in cairn-resources. The
//! cairn-resources test binaries [`install`] the real port before any test
//! runs, so the cairn-core fixtures they share serve the surface instead.

use std::sync::{Arc, OnceLock};

use cairn_common::query::QueryParam;
use cairn_common::references::ReferenceEntry;

use cairn_platform::stack::BoxFuture;

use super::blocking::{BlockingGroupOutcome, BlockingKind};
use super::channels::ConversationRow;
use super::port::{NormalizedPayloads, ResourcePort};
use super::values::{
    NodeSeed, PackMutationResult, ProjectCrossing, QuestionRef, RenderedResource,
    ResourceAppliedChange, ResourceMutationResult, ResourceTargetHash, SeedPolicy, ThreadSeed,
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

impl ResourcePort for Tripwire {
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
        text: &'a str,
    ) -> BoxFuture<'a, Option<String>> {
        if cairn_common::references::reference_uris(text)
            .iter()
            .any(|uri| !uri.starts_with("file:"))
        {
            tripped("references_block");
        }
        Box::pin(async { None })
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
        _: &'a LocalDb,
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
    ) -> BoxFuture<'a, Result<Option<Arc<LocalDb>>, String>> {
        tripped("open_thread_store")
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
        _: usize,
    ) -> BoxFuture<'a, Result<Option<NodeSeed>, String>> {
        tripped("compose_node_seed")
    }
    fn compose_thread_seed_with_policy<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a str,
        _: i64,
        _: SeedPolicy,
        _: &'a WorkObserver,
    ) -> BoxFuture<'a, Result<ThreadSeed, String>> {
        tripped("compose_thread_seed_with_policy")
    }
    fn compose_replacement_seed<'a>(
        &'a self,
        _: &'a LocalDb,
        _: &'a DbJob,
        _: &'a crate::resource_support::values::ReplacementCut,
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
