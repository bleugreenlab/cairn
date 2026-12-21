use std::{collections::BTreeSet, time::Duration};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteExecutorSummary {
    pub executor_id: String,
    pub name: String,
    pub platform: String,
    pub role: String,
    pub online: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum FleetTeardownIssueKind {
    ConfirmedRemoteSetMismatch,
    RemoteEnrollmentInProgress,
    ConfigurationFailed,
    UnsafeLocalRoot,
    LocalStopUnproven,
    ExecutionStopFailed,
    ResidentStopFailed,
    LeaseReleaseFailed,
    RevocationFailed,
    ListenerStopFailed,
    DeliveryUnobserved,
}

impl FleetTeardownIssueKind {
    pub const fn blocks_deletion(&self) -> bool {
        match self {
            Self::ConfirmedRemoteSetMismatch
            | Self::RemoteEnrollmentInProgress
            | Self::ConfigurationFailed
            | Self::UnsafeLocalRoot
            | Self::LocalStopUnproven
            | Self::ExecutionStopFailed
            | Self::ResidentStopFailed
            | Self::LeaseReleaseFailed
            | Self::RevocationFailed
            | Self::ListenerStopFailed => true,
            Self::DeliveryUnobserved => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FleetTeardownIssue {
    pub kind: FleetTeardownIssueKind,
    pub executor_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RemoteTeardownScope {
    #[default]
    LocalOnly,
    ConfirmedRemotes(BTreeSet<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FleetTeardownOptions {
    pub remote_scope: RemoteTeardownScope,
    pub reconnect_window: Duration,
}

impl FleetTeardownOptions {
    pub const MAX_RECONNECT_WINDOW: Duration = Duration::from_secs(15);

    pub fn bounded_reconnect_window(&self) -> Duration {
        self.reconnect_window.min(Self::MAX_RECONNECT_WINDOW)
    }
}

impl Default for FleetTeardownOptions {
    fn default() -> Self {
        Self {
            remote_scope: RemoteTeardownScope::LocalOnly,
            reconnect_window: Self::MAX_RECONNECT_WINDOW,
        }
    }
}

pub const WORKSPACE_TEARDOWN_FENCE_OWNER: &str = "workspace-teardown";
