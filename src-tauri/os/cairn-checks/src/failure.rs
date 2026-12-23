#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize, Copy)]
pub enum SubstrateFailureShape {
    Dispatch,
    Capacity,
    MachineUnreachable,
    NoReachableMachine,
    Draining,
    NoMachine,
    Preparation,
    EnvironmentRetired,
    Result,
    OutcomeUnknown,
    Storage,
    RunnerFault,
    CommandStalled,
    CommandPreempted,
    CommandOomKilled,
    BuildVolumeAbsent,
    BuildVolumeLost,
    MeasurementBlind,
}

impl SubstrateFailureShape {
    pub fn lead(self) -> &'static str {
        match self {
            Self::Dispatch => "Cairn could not start this check.",
            Self::Capacity => {
                "Cairn could not obtain the capacity to run this check before its deadline."
            }
            Self::MachineUnreachable => "Cairn lost contact with the machine running this check.",
            Self::NoReachableMachine => "Cairn had no reachable machine to hand this check to.",
            Self::Draining => {
                "The machine that runs checks is being taken out of service, so this check did not start."
            }
            Self::NoMachine => {
                "No machine available to Cairn can run this check's platform or toolchain."
            }
            Self::Preparation => {
                "Cairn could not prepare a working environment for this check."
            }
            Self::EnvironmentRetired => {
                "The working environment this check was given could not be made ready, so Cairn took it out of service."
            }
            Self::Result => "This check ran, but Cairn could not record its result.",
            Self::OutcomeUnknown => {
                "Cairn lost track of this check on the machine it was handed to, so whether it ran is unknown."
            }
            Self::Storage => "Cairn's own storage for this check failed.",
            Self::RunnerFault => {
                "Cairn's runner lost track of this check's result, which is a bug in Cairn rather than a machine failure."
            }
            Self::CommandStalled => {
                "This check stopped making progress, so Cairn stopped it before it produced a verdict."
            }
            Self::CommandPreempted => {
                "Cairn stopped this check before it produced a verdict to make room for an inference model loading on its machine. It is run again elsewhere; this is not a verdict on the code."
            }
            Self::CommandOomKilled => {
                "The machine ran out of memory while this check ran, and the kernel killed part of it. That is the machine's capacity, not a verdict on the code."
            }
            Self::BuildVolumeAbsent => {
                "The machine that would run this check keeps its cells on a volume that is not mounted, so this check did not start there."
            }
            Self::BuildVolumeLost => {
                "The volume holding this check's working tree went away while it ran, so whatever it reported is not a verdict on the code."
            }
            Self::MeasurementBlind => {
                "The machines that can run this check were refusing new work because Cairn could not read their current load, so this check did not start. That clears on its own when they report again."
            }
        }
    }

    // WHY: Stored shape tokens survive Rust variant renames.
    pub fn stored(self) -> &'static str {
        match self {
            Self::Dispatch => "dispatch",
            Self::Capacity => "capacity",
            Self::MachineUnreachable => "machine_unreachable",
            Self::NoReachableMachine => "no_reachable_machine",
            Self::Draining => "draining",
            Self::NoMachine => "no_machine",
            Self::Preparation => "preparation",
            Self::EnvironmentRetired => "environment_retired",
            Self::Result => "result",
            Self::OutcomeUnknown => "outcome_unknown",
            Self::Storage => "storage",
            Self::RunnerFault => "runner_fault",
            Self::CommandStalled => "command_stalled",
            Self::CommandPreempted => "command_preempted",
            Self::CommandOomKilled => "command_oom_killed",
            Self::BuildVolumeAbsent => "build_volume_absent",
            Self::BuildVolumeLost => "build_volume_lost",
            Self::MeasurementBlind => "measurement_blind",
        }
    }

    pub fn from_stored(token: &str) -> Option<Self> {
        Some(match token {
            "dispatch" => Self::Dispatch,
            "capacity" => Self::Capacity,
            "machine_unreachable" => Self::MachineUnreachable,
            "no_reachable_machine" => Self::NoReachableMachine,
            "draining" => Self::Draining,
            "no_machine" => Self::NoMachine,
            "preparation" => Self::Preparation,
            "environment_retired" => Self::EnvironmentRetired,
            "result" => Self::Result,
            "outcome_unknown" => Self::OutcomeUnknown,
            "storage" => Self::Storage,
            "runner_fault" => Self::RunnerFault,
            "command_stalled" => Self::CommandStalled,
            "command_preempted" => Self::CommandPreempted,
            "command_oom_killed" => Self::CommandOomKilled,
            "build_volume_absent" => Self::BuildVolumeAbsent,
            "build_volume_lost" => Self::BuildVolumeLost,
            "measurement_blind" => Self::MeasurementBlind,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckFailureKind {
    TimedOut,
    SpawnError,
    Killed,
    Infrastructure,
    Environment,
    Unclassified,
    Selection,
    Prerequisite,
    Capacity,
    RunnerError,
    NotPlaceable,
    UnknownExecutorName,
    ConfigUnreadable,
    Cancelled,
    BaseCompileHeld,
}

impl CheckFailureKind {
    pub fn is_infrastructure(self) -> bool {
        matches!(
            self,
            CheckFailureKind::TimedOut
                | CheckFailureKind::SpawnError
                | CheckFailureKind::Infrastructure
                | CheckFailureKind::Capacity
                | CheckFailureKind::RunnerError
                | CheckFailureKind::NotPlaceable
                | CheckFailureKind::UnknownExecutorName
                | CheckFailureKind::ConfigUnreadable
        )
    }

    pub fn attempted_nothing(self) -> bool {
        matches!(
            self,
            CheckFailureKind::NotPlaceable
                | CheckFailureKind::UnknownExecutorName
                | CheckFailureKind::ConfigUnreadable
        )
    }

    pub fn is_verdict_about_the_code(self) -> bool {
        !self.is_infrastructure()
            && !matches!(
                self,
                CheckFailureKind::Cancelled | CheckFailureKind::BaseCompileHeld
            )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            CheckFailureKind::TimedOut => "timed_out",
            CheckFailureKind::SpawnError => "spawn_error",
            CheckFailureKind::Killed => "killed",
            CheckFailureKind::Infrastructure => "infrastructure",
            CheckFailureKind::Environment => "environment",
            CheckFailureKind::Unclassified => "unclassified",
            CheckFailureKind::Selection => "selection",
            CheckFailureKind::Prerequisite => "prerequisite",
            CheckFailureKind::Capacity => "capacity",
            CheckFailureKind::RunnerError => "runner_error",
            CheckFailureKind::NotPlaceable => "not_placeable",
            CheckFailureKind::UnknownExecutorName => "unknown_executor_name",
            CheckFailureKind::ConfigUnreadable => "config_unreadable",
            CheckFailureKind::Cancelled => "cancelled",
            CheckFailureKind::BaseCompileHeld => "base_compile_held",
        }
    }

    pub fn from_stored(s: &str) -> Option<Self> {
        match s {
            "timed_out" => Some(CheckFailureKind::TimedOut),
            "spawn_error" => Some(CheckFailureKind::SpawnError),
            "killed" => Some(CheckFailureKind::Killed),
            "infrastructure" => Some(CheckFailureKind::Infrastructure),
            "environment" => Some(CheckFailureKind::Environment),
            "unclassified" => Some(CheckFailureKind::Unclassified),
            "selection" => Some(CheckFailureKind::Selection),
            "prerequisite" => Some(CheckFailureKind::Prerequisite),
            "capacity" => Some(CheckFailureKind::Capacity),
            "runner_error" => Some(CheckFailureKind::RunnerError),
            "not_placeable" => Some(CheckFailureKind::NotPlaceable),
            "unknown_executor_name" => Some(CheckFailureKind::UnknownExecutorName),
            "config_unreadable" => Some(CheckFailureKind::ConfigUnreadable),
            "cancelled" => Some(CheckFailureKind::Cancelled),
            _ => None,
        }
    }

    pub fn describe(self, duration_ms: i64) -> String {
        match self {
            CheckFailureKind::TimedOut => {
                format!("timed out after {}", format_timeout_budget(duration_ms))
            }
            CheckFailureKind::SpawnError => "failed to spawn".to_string(),
            CheckFailureKind::Killed => "killed (signal)".to_string(),
            CheckFailureKind::Infrastructure => "infrastructure/toolchain failure".to_string(),
            CheckFailureKind::Environment => {
                "environment cannot build this crate cone on this machine — unverified".to_string()
            }
            CheckFailureKind::Unclassified => {
                "failure could not be classified — needs investigation".to_string()
            }
            CheckFailureKind::Selection => "test selection matched no tests".to_string(),
            CheckFailureKind::Prerequisite => {
                "a prerequisite step failed before the suite ran — not the suite's verdict"
                    .to_string()
            }
            CheckFailureKind::Capacity => "executor capacity unavailable".to_string(),
            CheckFailureKind::RunnerError => "test runner failed".to_string(),
            CheckFailureKind::NotPlaceable => {
                "not placeable — no machine in the fleet can run it".to_string()
            }
            CheckFailureKind::UnknownExecutorName => {
                "Configuration error: unknown executor.name".to_string()
            }
            CheckFailureKind::ConfigUnreadable => {
                "not run — this build cannot read the project's .cairn/config.yaml".to_string()
            }
            CheckFailureKind::Cancelled => "cancelled".to_string(),
            CheckFailureKind::BaseCompileHeld => "held by a main compile break".to_string(),
        }
    }
}

pub fn format_timeout_budget(duration_ms: i64) -> String {
    if duration_ms >= 60_000 {
        format!("{}m", (duration_ms as f64 / 60_000.0).round() as i64)
    } else {
        format!("{}s", (duration_ms as f64 / 1000.0).round() as i64)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RustcSpan {
    pub file: String,
    pub line: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RustcDiagnostic {
    pub code: Option<String>,
    pub message: String,
    #[serde(default)]
    pub package: Option<String>,
    pub primary: RustcSpan,
    #[serde(default)]
    pub secondary: Vec<RustcSpan>,
}
