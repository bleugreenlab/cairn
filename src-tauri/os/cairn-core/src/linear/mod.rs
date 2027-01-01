use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

pub struct PendingSignIn {
    pub project_id: String,
    pub client_id: String,
    pub verifier: String,
    pub redirect_uri: String,
    pub created_at: i64,
}

impl std::fmt::Debug for PendingSignIn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingSignIn")
            .field("project_id", &self.project_id)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
pub struct LinearSignals {
    inbound: Notify,
    outbound: Notify,
    refreshes: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    pub sign_ins: Mutex<HashMap<String, PendingSignIn>>,
}

impl LinearSignals {
    pub fn notify_inbound(&self) {
        self.inbound.notify_one();
    }

    pub fn notify_outbound(&self) {
        self.outbound.notify_one();
    }

    pub async fn inbound_notified(&self) {
        self.inbound.notified().await;
    }

    pub async fn outbound_notified(&self) {
        self.outbound.notified().await;
    }

    // WHY: Linear rotates the refresh token on use, so two concurrent refreshes of one project
    // would leave the loser holding a spent token.
    pub fn refresh_lock(&self, project_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.refreshes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .entry(project_id.to_string())
            .or_default()
            .clone()
    }
}
