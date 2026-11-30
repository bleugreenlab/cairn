//! The agent tool surface shared by backend adapters.
//!
//! Every agent is granted exactly the three Cairn verbs, [`CORE_VERBS`], and
//! nothing else is grantable. Every tool Cairn offers is an MCP tool, and
//! provider built-ins never run (every Claude launch passes `--tools ""`).

use cairn_models::wire::claude_stream::init::builtin_tools;
use cairn_models::wire::claude_stream::Init;

/// The three core verbs, the entire working Cairn surface. Defined beside the
/// `init` predicate that requires them.
pub use cairn_models::wire::claude_stream::init::CORE_VERBS;

/// The log target of a Claude session whose declared tools broke the
/// `--tools ""` contract.
pub const TOOL_SURFACE_LOG_TARGET: &str = "cairn::claude_tool_surface";

/// Check the tool surface a Claude session declared in its `init` event,
/// returning every name outside Cairn's surface ([`builtin_tools`]) and
/// logging an error when there is any.
///
/// This is a tripwire, not a fence: `--tools ""` is what keeps built-ins off,
/// and nothing here feeds a later launch. It holds no memory, so every
/// violating session is reported. The `init` event itself is persisted as the
/// run's `system:init` event row, which keeps the evidence queryable.
pub fn report_declared_surface(run_id: &str, init: &Init) -> Vec<String> {
    let violations: Vec<String> = builtin_tools(init)
        .into_iter()
        .map(str::to_string)
        .collect();
    if !violations.is_empty() {
        log::error!(
            target: TOOL_SURFACE_LOG_TARGET,
            "Run {run_id}: the Claude CLI declared {} tool(s) outside Cairn's MCP surface: {}. \
             Every launch passes `--tools \"\"`, so the CLI broke that contract.",
            violations.len(),
            violations.join(", "),
        );
    }
    violations
}
