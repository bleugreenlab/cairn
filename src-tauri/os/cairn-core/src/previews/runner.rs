//! The preview runner: `cairn-orch --preview`.
//!
//! A preview runner serves a branch preview's frontend over a sanitized clone
//! of the operator's data, under the executor's preview confinement. It is
//! quiet by construction rather than by sandbox denials: it supervises no
//! executor, binds no listener but its own loopback port, runs no startup
//! maintenance (which is where agent CLIs would be downloaded and the secret
//! store opened), recovers no execution, and starts no agent. The confinement
//! is the boundary; this mode keeps a preview from spraying refusals against
//! it.

use std::sync::atomic::{AtomicBool, Ordering};

static PREVIEW_RUNNER: AtomicBool = AtomicBool::new(false);

/// Where a preview runner points `CAIRN_API_URL`: a port nothing serves, so
/// any cloud call fails at once even before the confinement refuses it.
pub const UNROUTABLE_API_URL: &str = "http://127.0.0.1:9";

/// What a preview says when something asks it to start an agent.
pub const AGENTS_REFUSED: &str = "This is a branch preview: no agent runs here. The data is a copy and nothing here is real; start agents in Cairn itself.";

/// Mark this process a preview runner, once, before its runtime is built.
pub fn mark_preview_runner() {
    PREVIEW_RUNNER.store(true, Ordering::SeqCst);
}

/// Whether this process is a preview runner.
pub fn is_preview_runner() -> bool {
    PREVIEW_RUNNER.load(Ordering::SeqCst)
}
