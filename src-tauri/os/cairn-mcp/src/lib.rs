//! Implements the engine's callback surface contract.

use cairn_core::internal::callback::dispatch_types::DispatchOutput;
use cairn_core::internal::callback::port::CallbackPort;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::execution::terminal_refs::StopOutcome;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::security::ObservedSafe;
use cairn_core::internal::storage::render::ArchivedFileRenderer;
use cairn_core::transitions::Resolution;
use futures_util::future::BoxFuture;

#[cfg(test)]
mod archival_tests;
pub mod bug_report;
pub mod channels;
pub mod dispatch;
pub mod handlers;
mod js_cell;
mod legacy_sse;
pub mod mcp_gateway;
pub mod oauth_probe;
pub mod repl;
pub mod repl_host;
pub mod terminal;
pub mod terminal_host;

pub struct CallbackHost;

impl CallbackHost {
    pub fn archived_file_renderer(&self) -> &'static dyn ArchivedFileRenderer {
        crate::handlers::read::archived_file_renderer()
    }
}

impl CallbackPort for CallbackHost {
    fn dispatch_tool<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, ObservedSafe<DispatchOutput>> {
        Box::pin(crate::dispatch::dispatch_tool(orch, request))
    }

    fn replay_approved_callback<'a>(
        &'a self,
        orch: &'a Orchestrator,
        verb: &'a str,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        Box::pin(async move {
            match verb {
                "read" => crate::handlers::read::handle_read_file(orch, request).await,
                "read_batch" => crate::handlers::read::handle_read_batch(orch, request).await,
                "write" | "change" => crate::handlers::write::handle_write(orch, request).await,
                "run" => crate::handlers::run::handle_run(orch, request).await,
                other => format!("Cannot re-execute unknown verb '{other}' after approval"),
            }
        })
    }

    fn read_for_page_owner<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        Box::pin(crate::handlers::read::read_batch(
            orch,
            request,
            cairn_core::internal::storage::render::ReadBudget::Whole,
        ))
    }

    fn write_gated_rows<'a>(
        &'a self,
        orch: &'a Orchestrator,
        request: &'a McpCallbackRequest,
    ) -> BoxFuture<'a, String> {
        crate::handlers::write::handle_write(orch, request)
    }

    fn stop_terminal_for_resolution<'a>(
        &'a self,
        orch: &'a Orchestrator,
        session_id: &'a str,
        resolution: Resolution,
    ) -> BoxFuture<'a, Result<StopOutcome, String>> {
        Box::pin(terminal::stop_terminal_for_resolution(
            orch, session_id, resolution,
        ))
    }

    fn finalize_exited_terminal_capture<'a>(
        &'a self,
        orch: &'a Orchestrator,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(terminal::finalize_exited_terminal_capture(orch, session_id))
    }

    fn ensure_discord_thread_surface<'a>(
        &'a self,
        db: &'a cairn_core::internal::storage::LocalDb,
        guild_id: u64,
        project_id: &'a str,
        thread_name: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(channels::ensure_discord_thread_surface(
            db,
            guild_id,
            project_id,
            thread_name,
        ))
    }

    fn stop_terminal_by_session<'a>(
        &'a self,
        orch: &'a Orchestrator,
        session_id: &'a str,
    ) -> BoxFuture<'a, Result<StopOutcome, String>> {
        Box::pin(terminal::stop_terminal_by_session(orch, session_id))
    }
}

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
        let mut ports = cairn_core::surface_testing::tripwires();
        ports.callbacks = std::sync::Arc::new(CallbackHost);
        cairn_core::surface_testing::install_surface_ports(ports);
    }
}
