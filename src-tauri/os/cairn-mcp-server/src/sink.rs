//! The seam between the MCP server and whatever executes its calls.
use std::future::Future;
use std::pin::Pin;

use cairn_common::protocol::CallbackRequest;

use crate::output::CallbackOutcome;

/// The future a [`CallbackSink`] method returns. This crate does not depend on
/// `cairn-platform`, so it names the same type as `cairn_platform::stack::BoxFuture`
/// locally; the reason the trait spells its futures out rather than using
/// `#[async_trait]` is written there.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Executes one tool call on the host and returns its outcome.
///
/// The server builds the [`CallbackRequest`] (tool, payload, run identity) and
/// renders the [`CallbackOutcome`]; a sink only carries the request to the
/// host's dispatcher and back. The stdio server's sink posts it to the runner's
/// HTTP callback, and the orchestrator's `/mcp` route calls the dispatcher in
/// process.
pub trait CallbackSink: Send + Sync + 'static {
    fn call<'a>(&'a self, request: &'a CallbackRequest) -> BoxFuture<'a, CallbackOutcome>;

    /// A non-secret label for the endpoint, named in transport-failure text.
    fn describe(&self) -> &str;
}

/// Who an HTTP request was authenticated as.
///
/// The orchestrator's `/mcp` route inserts this into the request's HTTP
/// extensions after verifying the request's credential. A
/// [`Caller::PerRequest`](crate::Caller::PerRequest) server reads it on every
/// call and refuses a request that lacks it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestCaller {
    /// A Cairn run, by its run bearer.
    Run { run_id: String },
    /// An enrolled outside agent, by its client key. It speaks for no run;
    /// the host judges every call it makes against the client profile.
    ApiClient(Box<cairn_common::protocol::ApiClientOrigin>),
}
