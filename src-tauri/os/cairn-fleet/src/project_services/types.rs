use super::{
    declaration::{NativeLaunch, ServiceDeclaration},
    protocol::CallerFrame,
    ServiceOwner,
};
use async_trait::async_trait;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;

/// How many times a scheduled occurrence the placement substrate refused is
/// tried again, each at the schedule's recheck, before it is recorded as
/// failed: a substrate that stays away that long is news to the owner.
pub const PLACEMENT_RETRIES: u32 = 3;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ServiceState {
    #[default]
    Stopped,
    Starting,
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
            ServiceState::Running => "running",
            ServiceState::Backoff => "backoff",
            ServiceState::Failed => "failed",
            ServiceState::UpdateFailed => "update_failed",
        }
    }
}

/// Why a call or an action did not happen. `code` is the stable word a page
/// or an agent branches on.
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

/// The code of a call refused because the placement substrate would not grant
/// the service a residency, or could not route its start to the executor
/// holding one. The refusal says nothing about the service, so a scheduled
/// occurrence it refuses is retried rather than counted as the service's
/// failure.
pub const PLACEMENT_UNAVAILABLE: &str = "placement_unavailable";

/// Why a host did not start a service process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaunchError {
    /// The placement substrate refused without judging the service: it would
    /// not grant the service a residency, or could not route the start to the
    /// executor holding it. A fact about the substrate, not the service.
    Unplaced(String),
    /// Anything else: the launch itself failed.
    Failed(String),
}

impl From<String> for LaunchError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl LaunchError {
    /// The call this refusal ends, classified the same at every step of a
    /// start that places the service.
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

/// What a host is asked to start.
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
    /// A native service's executable on this machine; `None` for bun.
    pub native: Option<NativeLaunch>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostEvent {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
    /// The runner has judged this process's machine gone: unanswered past the
    /// lease grace. Says nothing about the process, which may wait with its
    /// machine or be ended and placed elsewhere next.
    MachineLost {
        executor_id: String,
    },
    /// `executor_lost`: the machine went away, which says nothing about the
    /// service.
    Exited {
        code: Option<i32>,
        detail: String,
        executor_lost: bool,
    },
}

/// What a probe one-shot printed.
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

/// The last calls, for the service's resource read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallRecord {
    pub at_ms: i64,
    pub method: String,
    pub caller_kind: String,
    pub acting_for: String,
    pub outcome: String,
    /// From the call's admission until a generation was serving it: start
    /// and placement, which the deadline does not count.
    pub waited_ms: u64,
    /// From then until the call ended: the span the deadline bounds.
    pub ran_ms: u64,
}

/// A scheduled occurrence the placement substrate refused and left due, to be
/// tried again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementRetry {
    /// The occurrence first refused, epoch seconds.
    pub due: i64,
    /// Refusals so far, the first included.
    pub refusals: u32,
    /// The latest refusal.
    pub refusal: String,
}

/// A service's status, for `/status` and the index.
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
    /// The serving incarnation's idle stop; `None` for a `launch` service or
    /// when nothing serves.
    pub idle_stop_after: Option<Duration>,
    /// Scheduled occurrences being retried after a placement refusal, by
    /// entry key. Held by this runner only: a restart finds the occurrence
    /// still due and runs it afresh.
    pub placement_retries: BTreeMap<String, PlacementRetry>,
}

/// One call to a service.
pub struct CallRequest {
    pub project_id: String,
    pub project_key: String,
    pub owner: ServiceOwner,
    pub service: String,
    pub method: String,
    pub params: Value,
    pub caller: CallerFrame,
    /// Shorter than the declared call timeout, never longer.
    pub timeout: Option<Duration>,
}

/// A call's answer, and the URIs the service wrote while serving it.
pub struct CallOutcome {
    pub result: Result<Value, CallError>,
    pub writes: Vec<String>,
    /// Every `run` batch the service started for the call, by request id.
    pub batches: Vec<CallBatch>,
}

/// A `run` batch a call started: its request and the delegated run it ran
/// under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallBatch {
    pub request: String,
    pub run: String,
    /// Why the batch never ran (a placement refusal names each machine and
    /// the edge or program it lacked), verbatim; `None` when it ran.
    pub refusal: Option<String>,
}

impl CallBatch {
    /// The batch as one clause of a call's log line.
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

/// Where a resident process's callbacks to this runner go.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResidentCallback {
    /// The process shares this runner's machine and calls its loopback.
    Direct { url: String },
    /// The process is on another machine and calls its executor's relay.
    Relayed { executor_id: String },
}

use cairn_common::executor_protocol::InstalledMachineService;

/// A machine as machine services see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineView {
    /// Its public name, the row's key.
    pub name: String,
    /// The artifact plane's target triple, when the machine runs one.
    pub target: Option<String>,
    /// What its executor reports holding.
    pub installed: Vec<InstalledMachineService>,
    /// Whether its executor keeps a service resident's credential floor. One
    /// that predates it runs every service resident unconfined, so no override
    /// is started there.
    pub floors_service_residents: bool,
}
