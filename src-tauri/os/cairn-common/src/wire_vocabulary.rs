//! The serde vocabulary that cairn-common's base modules and the executor wire
//! both speak. It imports nothing from this crate. Every item is part of the
//! executor protocol, and the executor-protocol check watches this file. It
//! holds vocabulary only (types, constants, and `describe_executor_bound`);
//! behaviour does not move here without the confirmation of the execution and
//! devops threads.

use serde::{Deserialize, Serialize};

/// Environment names read directly by the independently installed executor.
/// Runner launch and probe builders use these same constants so one side
/// cannot silently rename an input without the other.
pub const EXECUTOR_RUNNER_URL_ENV: &str = "CAIRN_EXECUTOR_RUNNER_URL";
pub const EXECUTOR_AUTH_TOKEN_ENV: &str = "CAIRN_MCP_AUTH_TOKEN";
pub const EXECUTOR_CAIRN_HOME_ENV: &str = "CAIRN_HOME";
pub const EXECUTOR_ID_ENV: &str = "CAIRN_EXECUTOR_ID";
pub const EXECUTOR_DEVICE_ID_ENV: &str = "CAIRN_EXECUTOR_DEVICE_ID";
pub const EXECUTOR_DISPLAY_NAME_ENV: &str = "CAIRN_EXECUTOR_DISPLAY_NAME";
/// The executor's public name, as `cairn://executors` lists it, which the
/// executor sets on every command it launches so a command's own report can
/// name the machine it ran on.
pub const EXECUTOR_NAME_ENV: &str = "CAIRN_EXECUTOR_NAME";
pub const BATCH_PROGRESS_ENV: &str = "CAIRN_BATCH_PROGRESS";
pub const EXECUTOR_PROJECTS_ENV: &str = "CAIRN_EXECUTOR_PROJECTS";
pub const EXECUTOR_ENROLLMENT_TOKEN_ENV: &str = "CAIRN_EXECUTOR_ENROLLMENT_TOKEN";
pub const EXECUTOR_RUNNER_DEVICE_ID_ENV: &str = "CAIRN_EXECUTOR_RUNNER_DEVICE_ID";
/// The value a supervisor hands one launch of an executor, so that launch can
/// later be told apart from any other process running the same binary. A
/// colocated executor presents it in its enrollment; the runner admits only the
/// one it last issued.
pub const EXECUTOR_SUPERVISION_NONCE_ENV: &str = "CAIRN_EXECUTOR_SUPERVISION_NONCE";

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ProcessSandboxMode {
    /// Cairn's own process: a dev-instance runtime or a service. Nothing
    /// applied.
    #[default]
    Unconfined,
    Confined,
    /// The externally owned checkout stays readable but is never writable,
    /// including after a fence grant. Temp and toolchain cache roots remain writable.
    ReadOnlyCheckout,
    /// Agent work the fence leaves unconfined. The executor applies only the
    /// operator credential boundary (`cairn_sandbox::operator_credential`), which
    /// every agent spawn carries whatever its fence says; `Confined` and
    /// `ReadOnlyCheckout` carry it inside their profiles.
    CredentialFloor,
    /// Branch code Cairn runs as its own verification: a check cadence or a
    /// project-declared check. The executor applies the operator credential
    /// boundary when its machine holds an operator credential, and nothing
    /// otherwise, so a suite that starts its own sandbox keeps working where
    /// there is no credential to protect.
    BranchCode,
    /// Code a page's service call runs. The executor gives it a per-batch
    /// directory under its build root as cwd, `HOME` and `TMPDIR`, clears the
    /// environment to a fixed set, and spawns it under the page-call policy:
    /// reads only the system roots, the resolved interpreter's own tree, and
    /// that directory; writes only that directory; on macOS no socket but the
    /// relay. It is only ever sent with an envelope requiring
    /// `EdgeId::PageCallFilesystemRead`, so it reaches no machine that has
    /// not proven the policy (see `docs/worktree-fence.md`).
    PageCall,
    /// An accepted operator act spawned with no Seatbelt profile at all: a
    /// run request the operator filed with `sandbox: "none"`, or Cairn's one
    /// rerun of a floored act a sandbox refused. Valid only on a batch whose
    /// every item runs in the operator's login-shell environment and names no
    /// mode of its own. Deliberately not [`Self::Unconfined`], the default
    /// for Cairn's own processes: its authority is the operator's per-act
    /// acceptance, so it is constructed only on the operator-act path.
    OperatorUnsandboxed,
    /// A branch preview's process: its Vite, its `bun install`, its
    /// `cargo build`, or its runner. The executor builds the policy itself
    /// (`cairn_sandbox::SandboxPolicy::for_preview`) from the directories and
    /// ports the batch or resident names in its `preview` field, every one of
    /// which must lie beneath the executor's own build root: writes only
    /// there, reads withheld from the operator's home, every Cairn home and
    /// the build root, and loopback on its own ports only. macOS only.
    Preview,
}

impl ProcessSandboxMode {
    /// Whether a process spawned in this mode runs under a fence profile (a
    /// `cairn_sandbox::SandboxPolicy`), which a machine must be able to apply:
    /// on Linux, a kernel with Landlock at the write floor. The other modes
    /// apply at most the operator credential boundary, which needs no fence.
    pub const fn applies_fence(self) -> bool {
        match self {
            Self::Confined | Self::ReadOnlyCheckout | Self::PageCall | Self::Preview => true,
            Self::Unconfined
            | Self::CredentialFloor
            | Self::BranchCode
            | Self::OperatorUnsandboxed => false,
        }
    }
}

/// Which way a Seatbelt profile refused a command, recognised from what the
/// command printed. Each is a refusal no fence answer lifts: the tool refuses
/// inside any profile at all.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ProfileRefusalSignature {
    /// `Cannot run while sandboxed`: the tool asked `sandbox_check` and
    /// refused (Apple's `log`, exit 64).
    CannotRunWhileSandboxed,
    /// `Trying to invoke <tool> from a sandboxed process` (`brctl`,
    /// `fileproviderctl`).
    InvokedFromSandboxedProcess,
    /// `Operation not permitted from sandbox` (`tccutil`).
    NotPermittedFromSandbox,
    /// `sandbox-exec: sandbox_apply: Operation not permitted`: a tool that
    /// starts its own profile, which macOS refuses inside another.
    NestedSandboxApply,
    /// A launcher's exec-failure line naming a setuid binary, which macOS
    /// never lets a sandboxed process execute.
    SetuidExec,
}

/// A command's output showing a Seatbelt profile refused it, as the spawn
/// that ran it recognised it. Present only when the spawn attached a profile.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProfileRefusal {
    pub signature: ProfileRefusalSignature,
    /// The output line that matched, capped at a few hundred bytes.
    pub line: String,
    /// The refused tool, when the line names it (the setuid binary's path).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
}

/// What a sandbox refused one subprocess: a path, or a denial the executor
/// could tie only to the command.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "scope", content = "path", rename_all = "camelCase")]
pub enum SandboxDenial {
    Path(String),
    Command,
}

/// A sandbox denial observed while executing one concrete subprocess.
///
/// Pure-verdict callers keep this evidence without replacing the subprocess's
/// own exit-code verdict. Interactive callers continue to adjudicate `denial`
/// through the runner callback.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SandboxDenialEvidence {
    pub denial: SandboxDenial,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    pub command: String,
    pub stream_id: String,
}

/// Which login-shell environment an operator act ran with: where it came
/// from, and the names (never the values) of the variables passed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OperatorEnvironment {
    /// `login shell /opt/homebrew/bin/fish`, or why the probe fell back to
    /// the executor's own environment.
    pub source: String,
    /// Sorted.
    #[serde(default)]
    pub names: Vec<String>,
}

/// The bounds a service manager enforces on an executor, as the kernel
/// reports them. Each is `None` when it is unbounded or could not be read.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServiceBounds {
    /// The unit cgroup's `memory.max`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_max_bytes: Option<u64>,
    /// Its `memory.swap.max`; zero means the unit never swaps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_max_bytes: Option<u64>,
    /// Its `pids.max`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tasks_max: Option<u64>,
    /// The watchdog interval systemd armed for the daemon.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchdog_secs: Option<u64>,
    /// The machine's own memory, which the memory bound sits below. The
    /// machine reading says the same where it is the host's; this one is the
    /// host's whatever that reading measures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_memory_bytes: Option<u64>,
}

impl ServiceBounds {
    /// Whether any bound was read. The host's memory is context, not a bound.
    pub fn is_empty(&self) -> bool {
        self.memory_max_bytes.is_none()
            && self.swap_max_bytes.is_none()
            && self.tasks_max.is_none()
            && self.watchdog_secs.is_none()
    }

    /// `memory 11.25 GiB of 15.4 GiB (swap 0), tasks 18714, watchdog 180 s`:
    /// each bound that was read.
    pub fn describe(&self) -> String {
        const GIB: f64 = (1u64 << 30) as f64;
        let mut parts = Vec::new();
        if let Some(max) = self.memory_max_bytes {
            let mut memory = format!("memory {:.2} GiB", max as f64 / GIB);
            if let Some(host) = self.host_memory_bytes {
                memory.push_str(&format!(" of {:.1} GiB", host as f64 / GIB));
            }
            match self.swap_max_bytes {
                Some(0) => memory.push_str(" (swap 0)"),
                Some(swap) => memory.push_str(&format!(" (swap {:.2} GiB)", swap as f64 / GIB)),
                None => {}
            }
            parts.push(memory);
        }
        if let Some(tasks) = self.tasks_max {
            parts.push(format!("tasks {tasks}"));
        }
        if let Some(secs) = self.watchdog_secs {
            parts.push(format!("watchdog {secs} s"));
        }
        parts.join(", ")
    }
}

/// The executor-bound line a page shows for a machine on `os` that reported
/// `bounds`. A macOS or Windows executor has no service-level bound to
/// report, and says why rather than nothing.
pub fn describe_executor_bound(os: &str, bounds: Option<&ServiceBounds>) -> String {
    match bounds {
        Some(bounds) if !bounds.is_empty() => bounds.describe(),
        _ if os.eq_ignore_ascii_case("macos") => {
            "no service-level bound: launchd has no memory accounting; admission is the only bound"
                .to_string()
        }
        _ if os.eq_ignore_ascii_case("windows") => {
            "no service-level bound; admission only".to_string()
        }
        _ => "no unit bound (unbounded install or not under systemd)".to_string(),
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "camelCase")]
pub enum CellPriority {
    ReviewCheck,
    WriteCheck,
    AgentInteractive,
}

/// The runner's routing name for one resident process's relay.
///
/// Random and minted fresh for every start, so it names one incarnation of one
/// process and nothing else. It is not the credential the process presents,
/// but it is the path that process's calls arrive on, so it is kept out of
/// `Debug` output and the logs built from it.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ResidentRelayId(pub String);

impl std::fmt::Debug for ResidentRelayId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ResidentRelayId(<redacted>)")
    }
}

impl ResidentRelayId {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Decoded payload bytes per file, independent of its JSON wire representation.
pub const MAX_RESIDENT_RUNTIME_ASSET_BYTES: usize = 4 * 1024 * 1024;
/// Decoded payload bytes per collection. Full launch-frame admission is an
/// additional requirement; a collection within this cap may not fit the link.
pub const MAX_RESIDENT_RUNTIME_ASSETS_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_RESIDENT_RUNTIME_ASSETS: usize = 256;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResidentRuntimeAsset {
    pub path: String,
    pub data: Vec<u8>,
}

/// What an admission request is asking the fleet for: a cell to run a command
/// batch in, or a cell to hold as a residency.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum CellAdmissionKind {
    #[default]
    Command,
    Residency,
}

/// Why a measurement is absent.
///
/// A consumer renders a named gap from one of these rather than inventing a
/// meaning for a null. The codes are stable because both the operator panel and
/// the placement seam branch on them: "this platform cannot answer" and "this
/// platform tried and failed" are different facts about the same machine.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub enum MeasurementGap {
    /// No implementation exists for this reading on this platform.
    UnsupportedPlatform,
    /// The platform API exists, was called, and failed.
    SamplingFailed,
    /// The reading requires a permission this executor does not hold.
    PermissionDenied,
    /// No attempt has completed yet. This is the state a freshly started
    /// executor is honestly in, and it is what a defaulted measurement means.
    NotSampled,
    /// The reading is of the build volume, and that volume is not mounted.
    BuildVolumeAbsent,
}

impl MeasurementGap {
    /// Why there is no value, in the words every surface uses. One home for the
    /// vocabulary, so a placement rejection and the operator panel cannot come
    /// to describe the same gap differently.
    pub fn describe(self) -> &'static str {
        match self {
            Self::UnsupportedPlatform => "this platform has no reading",
            Self::SamplingFailed => "sampling failed",
            Self::PermissionDenied => "permission denied",
            Self::NotSampled => "not sampled yet",
            Self::BuildVolumeAbsent => "the build volume is not mounted",
        }
    }
}

/// The outcome of one attempt to take a reading: a value, or a named reason
/// there is none.
///
/// Deliberately not `Option<T>`. A null cannot say whether the platform has no
/// implementation, refused the call, or has simply not been asked yet, and the
/// three lead to different actions.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MeasurementReading<T> {
    Measured {
        value: T,
    },
    Unavailable {
        reason: MeasurementGap,
        /// Bounded diagnostic text where the reason alone is not enough to act
        /// on — an OS error string, say. Never a path on the executor's disk.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

/// One machine reading, carrying when it was taken.
///
/// The timestamp belongs to the *attempt*, not to the heartbeat that ships it:
/// a fresh beat cannot freshen a cached fact, and a failed refresh publishes an
/// unavailable reading stamped for the failure rather than resending the last
/// good value under a new time. Consumers compute age from
/// `measured_at_unix_ms` and never from the beat.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "camelCase")]
pub struct Measurement<T> {
    pub measured_at_unix_ms: u64,
    pub reading: MeasurementReading<T>,
}

impl<T> Default for Measurement<T> {
    fn default() -> Self {
        Self {
            measured_at_unix_ms: 0,
            reading: MeasurementReading::Unavailable {
                reason: MeasurementGap::NotSampled,
                detail: None,
            },
        }
    }
}

impl<T> Measurement<T> {
    pub fn measured(measured_at_unix_ms: u64, value: T) -> Self {
        Self {
            measured_at_unix_ms,
            reading: MeasurementReading::Measured { value },
        }
    }

    pub fn unavailable(measured_at_unix_ms: u64, reason: MeasurementGap) -> Self {
        Self {
            measured_at_unix_ms,
            reading: MeasurementReading::Unavailable {
                reason,
                detail: None,
            },
        }
    }

    pub fn unavailable_with(
        measured_at_unix_ms: u64,
        reason: MeasurementGap,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            measured_at_unix_ms,
            reading: MeasurementReading::Unavailable {
                reason,
                detail: Some(detail.into()),
            },
        }
    }

    pub fn value(&self) -> Option<&T> {
        match &self.reading {
            MeasurementReading::Measured { value } => Some(value),
            MeasurementReading::Unavailable { .. } => None,
        }
    }

    pub fn gap(&self) -> Option<MeasurementGap> {
        match &self.reading {
            MeasurementReading::Measured { .. } => None,
            MeasurementReading::Unavailable { reason, .. } => Some(*reason),
        }
    }

    /// How long ago this reading was taken, relative to a capture instant.
    /// Distinct from heartbeat age, which describes the link rather than the
    /// fact.
    pub fn age_ms(&self, now_unix_ms: u64) -> u64 {
        now_unix_ms.saturating_sub(self.measured_at_unix_ms)
    }
}

/// A preparation step of a rendered inference start other than fetching
/// weights: what a start's events name (`inference_start_events`) and what
/// the executor reports of them.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
pub enum PrepareStep {
    /// Checking out the profile's pinned source files.
    Source,
    /// Pulling the container image.
    Image,
    /// Fetching and installing a native engine's pinned artifact.
    Runtime,
}

/// Why a command ended without a result about itself, when neither its own
/// exit nor its elapsed-time bound decided it: the executor ended it, or the
/// kernel took part of its process tree.
///
/// A stop is never a result about the command's tree, and readers must not
/// turn it into one: a stalled check is a named non-verdict, a cancelled one is
/// a withdrawal, and an out-of-memory kill is the machine's capacity.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "cause",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandStop {
    /// The command's process tree wrote no output, burned less than the
    /// executor's progress threshold of CPU, and moved less than its threshold
    /// of storage I/O for `quiet_ms`, with no member waiting on storage when
    /// the stop was decided and nothing on the executor's side holding it up.
    Silent {
        quiet_ms: u64,
        /// When the command last wrote anything. `None` when it wrote nothing
        /// at all after it started.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_output_unix_ms: Option<u64>,
        /// CPU the whole tree used across the quiet window, as sampled.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_ms_in_window: Option<u64>,
        /// Bytes the whole tree read from or wrote to storage across the quiet
        /// window, as sampled. `None` from an executor that does not measure it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_io_bytes_in_window: Option<u64>,
        /// The tree as the executor read it just before ending it, waiting
        /// members first, so a hung tree and a disk-bound one read differently
        /// after the fact. Bounded; empty when it could not be read.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tree: Vec<StoppedProcess>,
    },
    /// The request the command belonged to was withdrawn while it ran.
    Cancelled,
    /// The executor was stopping, because its runner shut it down or it was
    /// sent a stop signal, and ended the command rather than abandon it.
    ExecutorStopping {
        /// Why the executor was stopping, as its runner or the signal said.
        reason: String,
    },
    /// The kernel's out-of-memory killer killed a process of the command's tree
    /// while it ran, and the command then failed. Whatever exit code the leader
    /// chose afterwards (a cargo whose rustc was killed exits 101) is the
    /// consequence of the kill, not a verdict on the code.
    ///
    /// Named from the executor's cgroup `oom_kill` counter and the tree member
    /// that left when it advanced, never from the exit code alone.
    OomKilled {
        pid: u32,
        /// The victim's largest size the executor saw: resident plus swapped
        /// where the platform reports swap per process.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rss_bytes: Option<u64>,
        /// The machine's physical memory.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        machine_total_bytes: Option<u64>,
        /// The victim's short name (`rustc`), when the executor read it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        process_name: Option<String>,
        /// The executor's own memory bound, when that bound is what the kill
        /// enforced: the unit's cgroup counted an out-of-memory event of its
        /// own alongside the kill. `None` for a kill the whole machine
        /// running out made.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bound_bytes: Option<u64>,
    },
}

/// One process of a stalled command's tree, read just before the stop ended it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct StoppedProcess {
    pub pid: u32,
    /// The kernel's state letter for it: `D` is an uninterruptible wait,
    /// almost always on storage. `None` where the platform does not say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// The kernel function it was sleeping in (Linux `/proc/<pid>/wchan`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wchan: Option<String>,
    /// CPU it had used since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_ms: Option<u64>,
    /// Bytes it had read from or written to storage since it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_io_bytes: Option<u64>,
    /// Its command line, truncated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
}

/// A signal a command's teardown sent its process tree.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TeardownSignal {
    #[serde(rename = "SIGTERM")]
    Term,
    #[serde(rename = "SIGKILL")]
    Kill,
}

/// What the executor's teardown did to a command it ended, as only the
/// executor can know it: the signals it sent, whether the tree was gone
/// before the grace ran out, and whether it verified nothing was left.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct CommandTeardown {
    /// When the teardown began.
    pub at_unix_ms: u64,
    /// The SIGTERM-to-SIGKILL grace it allowed.
    pub grace_ms: u64,
    /// The signals it sent, in order. Empty when the tree had already ended.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub signals: Vec<TeardownSignal>,
    /// Whether every process of the tree ended before the grace ran out, so
    /// no SIGKILL was needed and the command's own exit handlers could run.
    pub exited_within_grace: bool,
    /// Whether the executor verified that no process of the tree it could
    /// attribute was left alive.
    pub tree_confirmed_gone: bool,
}

/// The platform names a selector's `os` may state, as executors advertise them.
pub const EXECUTOR_PLATFORMS: [&str; 3] = ["linux", "macos", "windows"];
