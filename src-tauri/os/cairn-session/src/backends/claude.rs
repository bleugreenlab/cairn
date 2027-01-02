mod admission;
mod diagnostics;
mod reader;
mod runtime;
mod streaming;
mod turn_result;
mod watchdog;

#[cfg(test)]
mod depletion_order_tests;
#[cfg(test)]
mod lease_phase_tests;
#[cfg(test)]
mod startup_inventory_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod watchdog_settlement_tests;

pub use admission::{
    claude_call_admission_line, log_claude_call_admission, CLAUDE_CALL_CONCURRENCY,
    CLAUDE_PROCESS_RSS_ESTIMATE,
};
pub use diagnostics::{sanitize_mcp_diagnostic, validate_claude_init, StderrWatch};
pub use runtime::{
    ClaudeEof, ClaudeHost, ClaudeRuntime, NativeCompaction, ProviderLimitReport,
    CLAUDE_BACKEND_NAME,
};
pub use streaming::{
    emit_streaming_delta, flush_pending_assistant_before_suppress, merge_pending_assistant,
    StreamingState,
};
pub use turn_result::{dispatch_claude_result, ClaudeResultContext, TERMINAL_429_REPROBE_AFTER};
pub use watchdog::{
    arm_claude_watchdog_lease, disarm_claude_watchdog_lease, record_claude_watchdog_lifecycle,
    update_claude_watchdog_lease,
};
pub(crate) use watchdog::{lease_misses_turn, served_turn, ClaudeTurnProgressWatchdog};
