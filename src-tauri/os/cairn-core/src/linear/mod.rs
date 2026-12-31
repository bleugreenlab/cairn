pub mod api;
pub mod custody;
pub mod inbound;
pub mod milestones;
pub mod outbound;
pub mod routing;
pub mod sessions;
pub mod setup;
pub mod store;

#[cfg(test)]
pub(crate) mod tests;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

pub const ENDPOINT_NAME: &str = "linear";
pub const PROVIDER: &str = "linear";
pub const SESSION_EVENT: &str = "agentsessionevent";

#[derive(Debug, Default)]
pub struct LinearSignals {
    inbound: Notify,
    outbound: Notify,
    refreshes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub(crate) sign_ins: Mutex<HashMap<String, setup::PendingSignIn>>,
}

impl LinearSignals {
    pub fn notify_inbound(&self) {
        self.inbound.notify_one();
    }

    pub fn notify_outbound(&self) {
        self.outbound.notify_one();
    }

    // WHY: Linear rotates the refresh token on use, so two concurrent refreshes of one project
    // would leave the loser holding a spent token.
    pub(crate) fn refresh_lock(&self, project_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.refreshes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(project_id.to_string())
            .or_default()
            .clone()
    }
}

pub fn spawn(orch: crate::orchestrator::Orchestrator, urls: api::LinearUrls) {
    cairn_common::task::spawn(outbound::maintain(orch.clone(), urls));
    cairn_common::task::spawn(inbound::maintain(orch));
}
