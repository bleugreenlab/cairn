use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionStatus {
    #[default]
    Running,
    Held,
    Superseded,
    Withdrawn,
    Cancelled,
    Complete,
    Failed,
}

impl std::fmt::Display for ExecutionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ExecutionStatus::Running => write!(f, "running"),
            ExecutionStatus::Held => write!(f, "held"),
            ExecutionStatus::Superseded => write!(f, "superseded"),
            ExecutionStatus::Withdrawn => write!(f, "withdrawn"),
            ExecutionStatus::Cancelled => write!(f, "cancelled"),
            ExecutionStatus::Complete => write!(f, "complete"),
            ExecutionStatus::Failed => write!(f, "failed"),
        }
    }
}

impl std::str::FromStr for ExecutionStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "running" => Ok(ExecutionStatus::Running),
            "held" => Ok(ExecutionStatus::Held),
            "superseded" => Ok(ExecutionStatus::Superseded),
            "withdrawn" => Ok(ExecutionStatus::Withdrawn),
            "cancelled" => Ok(ExecutionStatus::Cancelled),
            "complete" => Ok(ExecutionStatus::Complete),
            "failed" => Ok(ExecutionStatus::Failed),
            "paused" => Ok(ExecutionStatus::Running),
            other => Err(format!("unknown execution status: {}", other)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum JobStatus {
    #[default]
    Pending,
    Running,
    Complete,
    Failed,
    Blocked,
    Idle,
    Cancelled,
}

impl JobStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            JobStatus::Complete | JobStatus::Failed | JobStatus::Cancelled
        )
    }
}

impl std::fmt::Display for JobStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobStatus::Pending => write!(f, "pending"),
            JobStatus::Running => write!(f, "running"),
            JobStatus::Complete => write!(f, "complete"),
            JobStatus::Failed => write!(f, "failed"),
            JobStatus::Blocked => write!(f, "blocked"),
            JobStatus::Idle => write!(f, "idle"),
            JobStatus::Cancelled => write!(f, "cancelled"),
        }
    }
}

impl std::str::FromStr for JobStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "pending" => Ok(JobStatus::Pending),
            // WHY: rows from before the ready status was removed read back as Pending.
            "ready" => Ok(JobStatus::Pending),
            "running" => Ok(JobStatus::Running),
            "complete" => Ok(JobStatus::Complete),
            "failed" => Ok(JobStatus::Failed),
            "blocked" => Ok(JobStatus::Blocked),
            "idle" => Ok(JobStatus::Idle),
            "cancelled" => Ok(JobStatus::Cancelled),
            _ => Err(format!("Unknown job status: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Starting,
    Live,
    Exited,
    Crashed,
}

impl RunStatus {
    pub fn is_terminal(&self) -> bool {
        matches!(self, RunStatus::Exited | RunStatus::Crashed)
    }

    pub fn is_active(&self) -> bool {
        matches!(self, RunStatus::Starting | RunStatus::Live)
    }
}

impl std::fmt::Display for RunStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunStatus::Starting => write!(f, "starting"),
            RunStatus::Live => write!(f, "live"),
            RunStatus::Exited => write!(f, "exited"),
            RunStatus::Crashed => write!(f, "crashed"),
        }
    }
}

impl std::str::FromStr for RunStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "starting" => Ok(RunStatus::Starting),
            "live" => Ok(RunStatus::Live),
            "exited" => Ok(RunStatus::Exited),
            "crashed" => Ok(RunStatus::Crashed),
            // WHY: rows stored before the run-status migration still carry these names.
            "pending" => Ok(RunStatus::Starting),
            "running" | "idle" => Ok(RunStatus::Live),
            "complete" | "completed" => Ok(RunStatus::Exited),
            "failed" => Ok(RunStatus::Crashed),
            "paused" => Ok(RunStatus::Live),
            _ => Err(format!("Unknown status: {}", s)),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum TurnState {
    Pending,
    Running,
    Yielded,
    Complete,
    Failed,
    Interrupted,
    Cancelled,
}

impl TurnState {
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            TurnState::Yielded
                | TurnState::Complete
                | TurnState::Failed
                | TurnState::Interrupted
                | TurnState::Cancelled
        )
    }
}

impl std::fmt::Display for TurnState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TurnState::Pending => write!(f, "pending"),
            TurnState::Running => write!(f, "running"),
            TurnState::Yielded => write!(f, "yielded"),
            TurnState::Complete => write!(f, "complete"),
            TurnState::Failed => write!(f, "failed"),
            TurnState::Interrupted => write!(f, "interrupted"),
            TurnState::Cancelled => write!(f, "cancelled"),
        }
    }
}

impl std::str::FromStr for TurnState {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "pending" => Ok(TurnState::Pending),
            "running" => Ok(TurnState::Running),
            "yielded" => Ok(TurnState::Yielded),
            "complete" => Ok(TurnState::Complete),
            "failed" => Ok(TurnState::Failed),
            "interrupted" => Ok(TurnState::Interrupted),
            "cancelled" => Ok(TurnState::Cancelled),
            _ => Err(format!("Unknown turn state: {}", s)),
        }
    }
}

pub const PUBLISH_HANDLE: &str = "publish";
