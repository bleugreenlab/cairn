#![deny(
    clippy::string_slice,
    reason = "a byte index inside a multi-byte character panics, and a panicking handler leaves its call unanswered"
)]

mod heartbeat;
mod lifecycle;
pub mod output;
mod panic_guard;
mod resolve;
pub mod schemas;
mod server;
mod sink;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod transport_tests;

pub use lifecycle::classic_stdio_transport;
pub use output::CallbackOutcome;
pub use server::{served_tools, CairnMcpServer, Caller};
pub use sink::{BoxFuture, CallbackSink, RequestCaller};
