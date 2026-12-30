#[cfg(test)]
mod adopted_settlement_tests;
mod attempts;
#[cfg(test)]
mod batch_cancel_tests;
#[cfg(test)]
mod batch_fixtures_tests;
#[cfg(test)]
mod bucket_projection_tests;
mod budget;
mod call_answer;
#[cfg(test)]
mod call_budget_tests;
#[cfg(test)]
mod cancel_running_tests;
mod capture;
mod classes;
mod correlation;
#[cfg(test)]
mod decide_door_tests;
mod durable;
mod embed;
mod entry;
#[cfg(test)]
mod entry_tests;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) mod grant_timeout_tests;
#[cfg(test)]
mod held_call_tests;
#[cfg(test)]
mod home_placement_tests;
#[cfg(test)]
mod home_routing_tests;
mod host_batch;
// WHY: `cairn-resources` tests import these fixtures through cairn-mcp's `test-utils` feature.
#[cfg(any(test, feature = "test-utils"))]
pub mod host_batch_testing;
#[cfg(test)]
mod host_output_tests;
mod hygiene;
#[cfg(test)]
mod item_status_tests;
mod machine_route;
mod mcp_progress;
mod media;
mod normalized;
mod page_call;
#[cfg(test)]
mod page_call_tests;
mod placement;
mod prepare;
mod process;
mod provisional;
mod read_equivalent;
mod redact;
mod resolve;
#[cfg(test)]
mod runner_handoff_tests;
mod selector;
mod serve;
#[cfg(any(test, feature = "test-utils"))]
pub mod slot_publication_testing;
#[cfg(test)]
mod slot_publication_tests;
#[cfg(test)]
mod steering_tests;
// WHY: `cairn-resources` tests import these fixtures through cairn-mcp's `test-utils` feature.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
mod tip;
mod tools;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::bounds::{
    clamp_host_item_timeout_ms, host_item_bound, response_item_bound, MAX_HOST_ITEM_TIMEOUT_MS,
};
use cairn_core::internal::runs::batches::types::RunSpec;
use cairn_core::internal::runs::batches::{detached, types};

pub(crate) use cairn_core::internal::runs::batches::occupancy;
pub(super) use correlation::claim_batch_tool_use_id;
pub(crate) use machine_route::{
    machine_os, serves as machine_service_serves,
    takes_named_call as machine_service_takes_named_call,
};
pub(crate) use tools::authorize_replay;

pub use budget::CallDeadlines;
pub use call_answer::CallAnswer;
pub(crate) use durable::known_own_call;
pub use durable::{
    record_detached, Arming, DetachedRecord, HeldCall, NO_RESUMABLE_CALL, TRANSPORT_CLOSED,
};
pub use entry::{handle_inline_child_run, handle_nested_run, handle_run, InlineChildRun};
pub(crate) use entry::{handle_shaped_run, is_suspension_marker, normalize_run_payload};
pub use host_batch::HostBatch;
#[cfg(any(test, feature = "test-utils"))]
pub use host_batch::{run_host_batch_declaring, run_suspendable_host_batch};
pub use placement::{home_wait_sentence, BatchPlacement};
pub use provisional::resolve_provisional_for_batch;
pub use serve::answer_call;
