pub mod api;
pub mod custody;
pub mod inbound;
pub mod milestones;
pub mod outbound;
pub mod previews;
pub mod routing;
pub mod sessions;
pub mod setup;
pub mod store;

#[cfg(test)]
pub(crate) mod tests;

pub const ENDPOINT_NAME: &str = "linear";
pub const PROVIDER: &str = "linear";
pub const SESSION_EVENT: &str = "agentsessionevent";

pub fn spawn(orch: cairn_core::internal::orchestrator::Orchestrator, urls: api::LinearUrls) {
    cairn_common::task::spawn(outbound::maintain(orch.clone(), urls));
    cairn_common::task::spawn(inbound::maintain(orch));
}
