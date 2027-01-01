mod dispatch;
mod firing;
mod preview;
mod sinks;
mod targets;
mod walk;

#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

pub use dispatch::dispatch_row;
#[doc(hidden)]
pub use firing::SinkDrop;
#[doc(hidden)]
pub use preview::{prepare_sink_text, sink_preview, PreparedText, RETIRED_CHANNEL_SINK};
pub use preview::{test_definition, RouteTestResult};
#[doc(hidden)]
pub use sinks::fire_issue_sink;
pub use targets::MAX_TARGETS_PER_SINK;
#[doc(hidden)]
pub use targets::{message_targets, resolve_message_target, MessageTarget, TargetPlan};
#[doc(hidden)]
pub use walk::{
    text_of, walk, Bindings, DecisionFuture, Delivery, ResponseFuture, RunResponse, Unrouted, Walk,
};

use std::path::Path;

#[cfg(any(test, feature = "test-utils"))]
pub const HANGING_RESPONSE: &str = "test-hang";

#[cfg(any(test, feature = "test-utils"))]
pub const HANG_AFTER_DELIVERY: &str = "test-hang-after-delivery";

#[derive(Debug, Clone)]
pub struct RouteContext<'a> {
    pub project_id: Option<&'a str>,
    pub project_path: Option<&'a Path>,
    pub event: Option<LoggedEvent<'a>>,
}

#[derive(Debug, Clone, Copy)]
pub struct LoggedEvent<'a> {
    pub id: i64,
    pub uri: &'a str,
}

pub const EVENT_PLACEHOLDER: &str = "<event: this dry run has no fact log row>";
