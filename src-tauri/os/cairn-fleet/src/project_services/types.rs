use super::{
    declaration::{NativeLaunch, ServiceDeclaration},
    protocol::CallerFrame,
    ServiceOwner,
};
use async_trait::async_trait;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;

pub const PLACEMENT_RETRIES: u32 = 3;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ServiceState {
    #[default]
    Stopped,
    Starting,
    Recovering,
    Running,
    Backoff,
    Failed,
    UpdateFailed,
}

impl ServiceState {
    pub fn as_str(self) -> &'static str {
        match self {
            ServiceState::Stopped => "stopped",
            ServiceState::Starting => "starting",
            ServiceState::Recovering => "recovering",
            ServiceState::Running => "running",
            ServiceState::Backoff => "backoff",
            ServiceState::Failed => "failed",
            ServiceState::UpdateFailed => "update_failed",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallError {
    pub code: String,
    pub message: String,
}

impl CallError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}

pub const PLACEMENT_UNAVAILABLE: &str = "placement_unavailable";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchError {
    Unplaced(String),
    Failed(String),
}

impl From<String> for LaunchError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl LaunchError {
    pub fn into_call_error(self) -> CallError {
        let code = match &self {
            Self::Unplaced(_) => PLACEMENT_UNAVAILABLE,
            Self::Failed(_) => "start_failed",
        };
        CallError::new(code, format!("could not place the service: {self}"))
    }
}

impl std::fmt::Display for LaunchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unplaced(error) | Self::Failed(error) => f.write_str(error),
        }
    }
}

#[derive(Debug, Clone)]
pub struct LaunchSpec {
    pub project_id: String,
    pub project_key: String,
    pub owner: ServiceOwner,
    pub service: String,
    pub generation: u64,
    pub declaration: ServiceDeclaration,
    pub files: Vec<(String, Vec<u8>)>,
    pub env: Vec<(String, String)>,
    pub native: Option<NativeLaunch>,
    pub relay_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostEvent {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    MachineLost {
        executor_id: String,
    },
    Exited {
        code: Option<i32>,
        detail: String,
        executor_lost: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProbeOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub exit_code: Option<i32>,
}

#[async_trait]
pub trait HostInput: Send + Sync {
    async fn write(&self, bytes: &[u8]) -> Result<(), String>;
    async fn kill(&self);
}

pub struct HostProcess {
    pub input: Arc<dyn HostInput>,
    pub events: mpsc::UnboundedReceiver<HostEvent>,
    pub executor: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallRecord {
    pub at_ms: i64,
    pub method: String,
    pub caller_kind: String,
    pub acting_for: String,
    pub outcome: String,
    pub waited_ms: u64,
    pub ran_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementRetry {
    pub due: i64,
    pub refusals: u32,
    pub refusal: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceStatus {
    pub state: ServiceState,
    pub sticky_stop: bool,
    pub generation: Option<u64>,
    pub run_id: Option<String>,
    pub executor: Option<String>,
    pub source_hash: Option<String>,
    pub uptime_secs: Option<u64>,
    pub restarts: u64,
    pub last_error: Option<String>,
    pub pending_calls: usize,
    pub backoff_secs: Option<u64>,
    pub recent_calls: Vec<CallRecord>,
    pub idle_stop_after: Option<Duration>,
    pub placement_retries: BTreeMap<String, PlacementRetry>,
}

pub struct CallRequest {
    pub project_id: String,
    pub project_key: String,
    pub owner: ServiceOwner,
    pub service: String,
    pub method: String,
    pub params: Value,
    pub caller: CallerFrame,
    pub timeout: Option<Duration>,
}

pub struct CallOutcome {
    pub result: Result<Value, CallError>,
    pub writes: Vec<String>,
    pub batches: Vec<CallBatch>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallBatch {
    pub request: String,
    pub run: String,
    pub refusal: Option<String>,
}

impl CallBatch {
    pub fn describe(&self) -> String {
        match &self.refusal {
            None => format!("ran batch {} under run {}", self.request, self.run),
            Some(refusal) => format!(
                "batch {} under run {} did not run: {refusal}",
                self.request, self.run
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResidentCallback {
    Direct { url: String },
    Relayed { executor_id: String },
}

use cairn_common::executor_protocol::InstalledMachineService;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineView {
    pub name: String,
    pub target: Option<String>,
    pub installed: Vec<InstalledMachineService>,
    pub floors_service_residents: bool,
}
