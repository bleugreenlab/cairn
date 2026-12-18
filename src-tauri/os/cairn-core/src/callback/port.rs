use futures_util::future::BoxFuture;

use super::dispatch_types::DispatchOutput;
use super::types::McpCallbackRequest;
use crate::execution::terminal_refs::StopOutcome;
use crate::orchestrator::Orchestrator;
use crate::security::ObservedSafe;
use crate::transitions::Resolution;

pub trait CallbackPort: Send + Sync {
    fn dispatch_tool<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, ObservedSafe<DispatchOutput>>;

    fn replay_approved_callback<'a>(
        &'a self,
        orch: &'a Orchestrator,
        verb: &'a str,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String>;

    fn read_for_page_owner<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String>;

    fn write_gated_rows<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String>;

    fn stop_terminal_for_resolution<'a>(
        &'a self,
        orch: &'a Orchestrator,
        session_id: &'a str,
        resolution: Resolution,
    ) -> BoxFuture<'a, Result<StopOutcome, String>>;

    fn finalize_exited_terminal_capture<'a>(
        &'a self,
        orch: &'a Orchestrator,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, String>>;

    fn ensure_discord_thread_surface<'a>(
        &'a self,
        db: &'a cairn_core_base::storage::LocalDb,
        guild_id: u64,
        project_id: &'a str,
        thread_name: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn stop_terminal_by_session<'a>(
        &'a self,
        orch: &'a Orchestrator,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<StopOutcome, String>>;
}
