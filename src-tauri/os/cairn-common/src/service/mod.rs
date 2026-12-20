//! Per-user OS-service registration, shared by the Cairn daemons that install
//! themselves on a machine.
//!
//! Two daemons need this: `cairn-orch` (the always-on local runner) and
//! `cairn-exec` (the resident executor a bootstrapped machine runs). Both want
//! the same thing from an operating system — a per-user autostart entry that
//! survives logout and reboot — and the platforms express it differently: a
//! launchd LaunchAgent plist, a systemd user unit, and on Windows one of two
//! shapes ([`WindowsAutostart`]). The runner keeps an HKCU Run-key value, which
//! starts it at the user's logon. The executor runs on a headless account that
//! never logs on, so it is a Task Scheduler task an administrator registers
//! once per machine and the executor account then operates
//! ([`windows_task`]). On macOS the executor is a LaunchAgent where its account
//! has a login session, and otherwise a system-domain LaunchDaemon registered
//! and operated the same way as the Windows task ([`MacosAutostart`],
//! [`launchd_daemon`]). What differs between the two daemons is otherwise the
//! [`ServiceSpec`]: the identity it registers under, the command it launches,
//! and how the service manager should supervise it.
//!
//! Only the pure unit *generators* ([`plist_contents`], [`systemd_unit_contents`],
//! [`windows_run_command`], [`windows_task::executor_task_xml`]) and the task
//! sequencing are compiled on every platform so they can be asserted
//! cross-platform; the side-effectful register/unregister/query code is
//! `cfg`-gated to the platform that owns the relevant service manager and reached
//! through the [`sys`] alias.
//!
//! What is deliberately NOT here: liveness. Whether the registered process is
//! doing its job is a question only the daemon can answer (the runner holds a
//! single-owner lock and serves a health endpoint; the executor asserts presence
//! by heartbeat over its own link), so status probes live with their daemons.
//! What IS here is the service manager's own accounting of the process it
//! supervises — [`runtime`] and [`recent_log`] — because that is the manager's
//! fact, and the only witness to a daemon that died before it could say why.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub mod launchd_daemon;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
mod other;
pub mod sd_notify;
pub mod supervision;
#[cfg(target_os = "windows")]
mod windows;
pub mod windows_task;

// The active platform's service-manager backend. Every backend exposes the same
// surface: `install`, `restart`, `uninstall`, `is_installed`, `is_loaded`,
// `location`. macOS and Windows additionally expose a stale-registration
// self-heal, reached through the `cfg`-gated wrappers at the bottom of this file.
#[cfg(target_os = "linux")]
use linux as sys;
#[cfg(target_os = "macos")]
use macos as sys;
#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
use other as sys;
#[cfg(target_os = "windows")]
use windows as sys;

/// Everything a generated unit needs. One spec produces the launchd plist, the
/// systemd unit, and the Windows autostart for a single daemon identity.
#[derive(Debug, Clone)]
pub struct ServiceSpec {
    /// launchd LaunchAgent label / reverse-DNS service id (macOS).
    pub label: String,
    /// systemd user unit file name, including the `.service` suffix (Linux).
    pub unit_name: String,
    /// How the daemon starts on Windows.
    pub windows: WindowsAutostart,
    /// Whether the daemon may run as a system-domain LaunchDaemon on macOS.
    pub macos: MacosAutostart,
    /// systemd `Description=`.
    pub description: String,
    /// Absolute path to the executable the unit launches.
    pub exe: PathBuf,
    /// Arguments passed to that executable.
    pub args: Vec<String>,
    /// Ordered environment pairs baked into the unit. A launchd/systemd service
    /// has no login shell, so anything the daemon needs from the environment
    /// must ride in the unit itself.
    pub env: Vec<(String, String)>,
    /// Directory for the service's stdout/stderr logs (launchd needs explicit
    /// paths; a shell-less agent has nowhere else to send them).
    pub log_dir: PathBuf,
    /// Basename for those logs, e.g. `orch` produces `orch.out.log`.
    pub log_prefix: String,
    /// `NumberOfFiles` / `LimitNOFILE`. Children inherit this ceiling.
    pub file_descriptor_limit: u32,
    /// How the service manager should react when the process exits.
    pub supervision: Supervision,
    /// A previous identity to stop and remove before registering this one.
    pub legacy: Option<LegacyIdentity>,
    /// The resource bounds the systemd unit enforces on the daemon and
    /// everything it runs. `None` writes no bound lines; only systemd can
    /// express them (see [`systemd_unit_contents`] and [`plist_contents`]).
    pub bounds: Option<UnitBounds>,
}

/// What the executor's unit bounds are computed from, read from the host
/// rather than from any cgroup, so a bound never feeds on itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MachineFacts {
    /// `MemTotal` from `/proc/meminfo`.
    pub mem_total_bytes: u64,
    /// `/proc/sys/kernel/threads-max`.
    pub threads_max: u64,
    /// `/proc/sys/kernel/pid_max`.
    pub pid_max: u64,
}

/// The bounds a systemd unit puts around a daemon and every process it runs.
///
/// Computed from the machine each time the unit is generated, at install and
/// at every self-rewrite, so there is no figure to configure and a machine
/// whose memory changes gets a matching bound at its next start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitBounds {
    /// `MemoryMax=`: the most memory, page cache included, the unit's cgroup
    /// may hold before the kernel kills inside it.
    pub memory_max_bytes: u64,
    /// `TasksMax=`.
    pub tasks_max: u64,
    /// `WatchdogSec=`.
    pub watchdog_secs: u64,
}

const GIB: u64 = 1 << 30;

/// The memory a bounded unit leaves to the rest of the host: a quarter of it,
/// at least 4 GiB and at most 16 GiB, and never more than half the machine.
/// The floor keeps the host's own daemons (networkd renewing a lease, sshd,
/// a CI runner) out of a long starvation on a small box; the cap stops a
/// large one from idling a quarter of its memory; the half keeps a machine
/// smaller than 8 GiB able to run anything at all.
const fn host_reserve_bytes(mem_total_bytes: u64) -> u64 {
    let quarter = mem_total_bytes / 4;
    let reserve = if quarter < 4 * GIB {
        4 * GIB
    } else if quarter > 16 * GIB {
        16 * GIB
    } else {
        quarter
    };
    let half = mem_total_bytes / 2;
    if reserve > half {
        half
    } else {
        reserve
    }
}

/// The granule `MemoryMax=` is rounded down to, so a kernel update that moves
/// `MemTotal` by a few MiB does not change the unit's text and rewrite it.
const UNIT_MEMORY_GRANULE_BYTES: u64 = 256 << 20;

/// `TasksMax=` as a share of the kernel's own task ceiling, in percent: the
/// share systemd applies implicitly today, written so it no longer depends on
/// a distribution's default.
const UNIT_TASKS_PERCENT: u64 = 15;

impl UnitBounds {
    /// The bounds for a machine with `facts`, watched every `watchdog_secs`.
    pub fn for_machine(facts: MachineFacts, watchdog_secs: u64) -> Self {
        let memory = facts
            .mem_total_bytes
            .saturating_sub(host_reserve_bytes(facts.mem_total_bytes));
        Self {
            memory_max_bytes: memory / UNIT_MEMORY_GRANULE_BYTES * UNIT_MEMORY_GRANULE_BYTES,
            tasks_max: facts.threads_max.min(facts.pid_max) * UNIT_TASKS_PERCENT / 100,
            watchdog_secs,
        }
    }
}

/// This host's [`MachineFacts`], or `None` where they cannot be read (not
/// Linux, or no procfs). A daemon that cannot read them installs unbounded
/// rather than guessing.
pub fn machine_facts() -> Option<MachineFacts> {
    #[cfg(target_os = "linux")]
    {
        let read =
            |path: &str| -> Option<u64> { std::fs::read_to_string(path).ok()?.trim().parse().ok() };
        return Some(MachineFacts {
            mem_total_bytes: crate::memory::host_total_bytes()?,
            threads_max: read("/proc/sys/kernel/threads-max")?,
            pid_max: read("/proc/sys/kernel/pid_max")?,
        });
    }
    #[allow(unreachable_code)]
    None
}

/// The bounds the kernel enforces on this process's unit, read back from the
/// cgroup `/proc/self/cgroup` names and the watchdog systemd armed, so what
/// is reported is what is enforced rather than what a template meant. `None`
/// where nothing bounds it, including everywhere but Linux.
pub fn enforced_bounds() -> Option<crate::wire_vocabulary::ServiceBounds> {
    #[cfg(target_os = "linux")]
    {
        let cgroup = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        return read_enforced_bounds(
            Path::new(crate::memory::CGROUP_ROOT),
            &cgroup,
            sd_notify::watchdog().map(sd_notify::SystemdWatchdog::interval),
        )
        .map(|bounds| crate::wire_vocabulary::ServiceBounds {
            host_memory_bytes: crate::memory::host_total_bytes(),
            ..bounds
        });
    }
    #[allow(unreachable_code)]
    None
}

/// [`enforced_bounds`] over the cgroup tree at `root`. A limit file that
/// reads `max`, or cannot be read, is `None`.
#[cfg(any(target_os = "linux", test))]
fn read_enforced_bounds(
    root: &Path,
    proc_self_cgroup: &str,
    watchdog: Option<std::time::Duration>,
) -> Option<crate::wire_vocabulary::ServiceBounds> {
    let relative = crate::memory::unified_cgroup_path(proc_self_cgroup)?.trim_start_matches('/');
    let unit = root.join(relative);
    let limit = |file: &str| -> Option<u64> {
        std::fs::read_to_string(unit.join(file))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    let bounds = crate::wire_vocabulary::ServiceBounds {
        memory_max_bytes: limit("memory.max"),
        swap_max_bytes: limit("memory.swap.max"),
        tasks_max: limit("pids.max"),
        watchdog_secs: watchdog.map(|interval| interval.as_secs()),
        host_memory_bytes: None,
    };
    (!bounds.is_empty()).then_some(bounds)
}

/// A daemon's Windows autostart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowsAutostart {
    /// An HKCU Run value of this name, which Explorer starts at the user's
    /// logon: the runner, which serves a person who logs on.
    RunValue(String),
    /// The scheduled task of this name, running `supervise --config <config>`
    /// from the executor-task template: the executor, whose account never logs
    /// on. Registered by an administrator, operated by the account.
    ScheduledTask { name: String, config: PathBuf },
}

impl WindowsAutostart {
    /// The name the registration goes by on Windows.
    pub fn name(&self) -> &str {
        match self {
            Self::RunValue(name) | Self::ScheduledTask { name, .. } => name,
        }
    }
}

/// A daemon's macOS autostart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MacosAutostart {
    /// Always the per-user LaunchAgent [`ServiceSpec::label`] in `gui/<uid>`:
    /// the runner, which serves a person who logs in.
    LaunchAgent,
    /// This account's LaunchDaemon when root has registered one, otherwise the
    /// LaunchAgent (see [`launchd_daemon::launchd_registration`]): the
    /// executor, which may run on an account that never logs in. The daemon
    /// runs [`ServiceSpec::exe`] against `config`.
    AgentOrDaemon { config: PathBuf },
}

/// A pre-rename identity that must be evicted before the current one starts, so
/// two generations never run against the same data directory.
#[derive(Debug, Clone, Default)]
pub struct LegacyIdentity {
    pub label: Option<String>,
    pub unit_name: Option<String>,
    pub run_value: Option<String>,
}

impl LegacyIdentity {
    fn of(label: &str, unit_name: &str, run_value: &str) -> Self {
        Self {
            label: Some(label.to_string()),
            unit_name: Some(unit_name.to_string()),
            run_value: Some(run_value.to_string()),
        }
    }

    /// The name this platform's service manager knows it by.
    pub fn platform_name(&self) -> Option<&str> {
        if cfg!(target_os = "macos") {
            self.label.as_deref()
        } else if cfg!(windows) {
            self.run_value.as_deref()
        } else {
            self.unit_name.as_deref()
        }
    }
}

/// The resident executor's service identity. Owned here rather than by
/// `cairn-exec` because the runner names it too, in what a removal reports is
/// still registered on a host.
pub const EXECUTOR_LABEL: &str = "computer.cairn.exec";
pub const EXECUTOR_UNIT: &str = "cairn-exec.service";
pub const EXECUTOR_TASK_PREFIX: &str = "CairnExecutor";

pub fn account_segment(account: &str) -> String {
    account
        .bytes()
        .map(|byte| {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-') {
                char::from(byte)
            } else {
                '_'
            }
        })
        .collect()
}

pub fn executor_task_name(account: &str) -> String {
    format!("{EXECUTOR_TASK_PREFIX}.{}", account_segment(account))
}

pub fn windows_account() -> Option<String> {
    std::env::var("USERNAME")
        .ok()
        .filter(|name| !name.trim().is_empty())
}
/// The HKCU Run value the executor registered before it was a scheduled task.
/// Kept only so an install or uninstall can remove it and end what it started.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) const RETIRED_EXECUTOR_RUN_VALUE: &str = "CairnExec";

/// The runner's service identity (cairn/4377 onward).
pub const RUNNER_LABEL: &str = "computer.cairn.orch";
pub const RUNNER_UNIT: &str = "cairn-orch.service";
pub const RUNNER_RUN_VALUE: &str = "CairnOrch";
/// The identity the runner registered under before cairn/4377. On a machine
/// enrolled before the transport inversion it is also what supervised the
/// executor that machine ran, which is why the executor's own retirement keys
/// on it.
pub const PRE_RENAME_RUNNER_LABEL: &str = "computer.cairn.runner";
pub const PRE_RENAME_RUNNER_UNIT: &str = "cairn-runner.service";
pub const PRE_RENAME_RUNNER_RUN_VALUE: &str = "CairnRunner";

pub fn runner_identity() -> LegacyIdentity {
    LegacyIdentity::of(RUNNER_LABEL, RUNNER_UNIT, RUNNER_RUN_VALUE)
}

pub fn pre_rename_runner_identity() -> LegacyIdentity {
    LegacyIdentity::of(
        PRE_RENAME_RUNNER_LABEL,
        PRE_RENAME_RUNNER_UNIT,
        PRE_RENAME_RUNNER_RUN_VALUE,
    )
}

/// A process ended through a held handle, with the creation time it was
/// verified by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminatedProcess {
    pub pid: u32,
    pub start_token: String,
    /// Its command line, where the process listing gave one.
    pub command_line: Option<String>,
}

/// What an install or uninstall did beyond the registration itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServiceChange {
    /// Processes it ended because nothing else would: an earlier generation's
    /// Run-value daemon, or a stray instance of the executor.
    pub ended: Vec<TerminatedProcess>,
    /// A registration the uninstall stopped but could not remove, because only
    /// root can: the command that removes it. The macOS LaunchDaemon's.
    pub retained_registration: Option<String>,
}

/// The launchd job a daemon is registered as: its label and plist.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServiceRegistration {
    pub label: String,
    pub path: PathBuf,
}

/// Which launchd registration a daemon runs under, and how it differs from
/// what this binary needs. Empty off macOS and when the spec has none.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegistrationReport {
    /// `system` for the LaunchDaemon, `gui/<uid>` for the LaunchAgent.
    pub launchd_domain: Option<String>,
    pub registration: Option<ServiceRegistration>,
    /// Each way the registration has drifted, with its remedy. Only the
    /// LaunchDaemon reports drift: a LaunchAgent rewrites itself.
    pub drift: Vec<String>,
}

/// What a registration says it launches, read from the registration itself.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnitDescription {
    pub program: Option<PathBuf>,
    pub args: Vec<String>,
    /// The Cairn home it runs against: `CAIRN_HOME` in its environment, or
    /// `--data-dir` in its arguments.
    pub cairn_home: Option<PathBuf>,
}

/// A service registered on this machine under some identity, with the service
/// manager's account of its process.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredUnit {
    /// The identity's name on this platform.
    pub name: String,
    /// The registration file, where the platform keeps one.
    pub location: Option<PathBuf>,
    /// Its program, arguments, and home. Default when the registration is
    /// loaded but its file is gone.
    pub description: UnitDescription,
    pub runtime: Option<ServiceRuntime>,
    /// The literal registration value, where it is one (the Windows Run
    /// value), which is how the process it launched is recognized.
    pub command_line: Option<String>,
}

/// Split a command line into words, honoring double quotes. Backslashes are
/// literal, which is what both a systemd `ExecStart=` path and a Windows Run
/// value need.
fn split_command_line(line: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut started = false;
    for ch in line.chars() {
        match ch {
            '"' => {
                quoted = !quoted;
                started = true;
            }
            ch if ch.is_whitespace() && !quoted => {
                if started {
                    words.push(std::mem::take(&mut current));
                    started = false;
                }
            }
            ch => {
                current.push(ch);
                started = true;
            }
        }
    }
    if started {
        words.push(current);
    }
    words
}

/// Read a launchd plist as `plutil -convert json -o - <plist>` renders it.
pub fn parse_launchd_plist_json(json: &str) -> Result<UnitDescription, String> {
    let value: serde_json::Value =
        serde_json::from_str(json).map_err(|error| format!("parse plist json: {error}"))?;
    let mut words: Vec<String> = value
        .get("ProgramArguments")
        .and_then(serde_json::Value::as_array)
        .map(|args| {
            args.iter()
                .filter_map(|arg| arg.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default();
    let program = value
        .get("Program")
        .and_then(serde_json::Value::as_str)
        .map(PathBuf::from)
        .or_else(|| (!words.is_empty()).then(|| PathBuf::from(words.remove(0))));
    let cairn_home = value
        .get("EnvironmentVariables")
        .and_then(|env| env.get("CAIRN_HOME"))
        .and_then(serde_json::Value::as_str)
        .filter(|home| !home.is_empty())
        .map(PathBuf::from)
        .or_else(|| data_dir_argument(&words));
    Ok(UnitDescription {
        program,
        args: words,
        cairn_home,
    })
}

/// Read a systemd unit's `ExecStart=` and `Environment=CAIRN_HOME=`.
pub fn parse_systemd_unit(unit: &str) -> UnitDescription {
    let mut description = UnitDescription::default();
    let mut env_home = None;
    for line in unit.lines() {
        let line = line.trim();
        if let Some(command) = line.strip_prefix("ExecStart=") {
            // systemd's executable prefixes (`-`, `@`, `+`, `!`, `:`) are not
            // part of the path.
            let command = command.trim_start_matches(['-', '@', '+', '!', ':']);
            let mut words = split_command_line(command);
            if !words.is_empty() {
                description.program = Some(PathBuf::from(words.remove(0)));
            }
            description.args = words;
        } else if let Some(assignments) = line.strip_prefix("Environment=") {
            for assignment in split_command_line(assignments) {
                if let Some(home) = assignment.strip_prefix("CAIRN_HOME=") {
                    env_home =
                        Some(PathBuf::from(home)).filter(|home| !home.as_os_str().is_empty());
                }
            }
        }
    }
    description.cairn_home = env_home.or_else(|| data_dir_argument(&description.args));
    description
}

/// Read a Windows Run-key value: a quoted program path and its arguments.
pub fn parse_run_value(value: &str) -> UnitDescription {
    let mut words = split_command_line(value);
    let program = (!words.is_empty()).then(|| PathBuf::from(words.remove(0)));
    UnitDescription {
        program,
        cairn_home: data_dir_argument(&words),
        args: words,
    }
}

fn data_dir_argument(args: &[String]) -> Option<PathBuf> {
    args.iter().enumerate().find_map(|(index, arg)| {
        if arg == "--data-dir" {
            args.get(index + 1).map(PathBuf::from)
        } else {
            arg.strip_prefix("--data-dir=").map(PathBuf::from)
        }
    })
}

/// What the service manager does when the supervised process exits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Supervision {
    /// Restart even after a clean (status 0) exit. launchd expresses this as
    /// `KeepAlive: true` versus `KeepAlive: {SuccessfulExit: false}`, systemd
    /// as `Restart=always` versus `Restart=on-failure`.
    pub restart_after_clean_exit: bool,
    /// Seconds the manager waits before restarting a failed process
    /// (systemd `RestartSec`).
    pub restart_delay_secs: u64,
    /// launchd `ThrottleInterval`. `None` leaves launchd's 10-second default in
    /// place and omits the key entirely.
    pub launchd_throttle_interval_secs: Option<u64>,
    /// systemd `TimeoutStopSec`: how long a stop waits between SIGTERM and
    /// SIGKILL. `None` keeps systemd's 90-second default. Only a daemon that
    /// bounds its own orderly exit may name a shorter one; the runner's
    /// retirement ceremony needs up to `SERVICE_MANAGER_EXIT_TIMEOUT_MS`.
    pub stop_timeout_secs: Option<u64>,
}

impl Supervision {
    /// Always-on: any exit, clean or not, is restarted promptly. The shape of a
    /// daemon whose exit is never a considered decision.
    pub fn always_on() -> Self {
        Self {
            restart_after_clean_exit: true,
            restart_delay_secs: 5,
            launchd_throttle_interval_secs: None,
            stop_timeout_secs: None,
        }
    }

    /// Restart only after a failure, at one shared cadence both managers
    /// express: systemd's `RestartSec` and launchd's `ThrottleInterval` are set
    /// from the same number, so a daemon cannot be patient on one platform and
    /// frantic on the other.
    ///
    /// A clean exit is left alone, so `service uninstall`-less shutdowns and
    /// deliberate stops stay stopped.
    pub fn retry_on_failure(delay_secs: u64) -> Self {
        Self {
            restart_after_clean_exit: false,
            restart_delay_secs: delay_secs,
            launchd_throttle_interval_secs: Some(delay_secs),
            stop_timeout_secs: None,
        }
    }

    /// Name the window between the stop signal and SIGKILL, for a daemon whose
    /// orderly exit is bounded in-process well inside it.
    pub fn with_stop_timeout(self, secs: u64) -> Self {
        Self {
            stop_timeout_secs: Some(secs),
            ..self
        }
    }
}

impl ServiceSpec {
    fn exe_display(&self) -> String {
        self.exe.display().to_string()
    }

    /// The command line as a POSIX service manager wants it: program then
    /// arguments, space separated.
    fn command_line(&self) -> String {
        let mut out = self.exe_display();
        for arg in &self.args {
            out.push(' ');
            out.push_str(arg);
        }
        out
    }

    fn log_path(&self, stream: &str) -> String {
        service_log_file(&self.log_dir, &self.log_prefix, stream)
            .display()
            .to_string()
    }
}

/// The file a launchd unit sends one of the service's streams (`out`, `err`)
/// to: `<log_dir>/<log_prefix>.<stream>.log`. The systemd unit sets no
/// `StandardOutput=`/`StandardError=`, so on Linux both streams go to the user
/// journal and these files are never written.
pub fn service_log_file(log_dir: &Path, log_prefix: &str, stream: &str) -> PathBuf {
    log_dir.join(format!("{log_prefix}.{stream}.log"))
}

/// The runner service's log basename, so its launchd logs are
/// `<home>/orch.out.log` and `<home>/orch.err.log`.
pub const RUNNER_LOG_PREFIX: &str = "orch";

/// The runner service's stderr log under the Cairn home `home`: the plist's
/// `StandardErrorPath`. The runner's own rotation and the desktop's status view
/// both read it through here, so the three can never name different files.
pub fn runner_stderr_log(home: &Path) -> PathBuf {
    service_log_file(home, RUNNER_LOG_PREFIX, "err")
}

// ─── Pure unit generators (compiled on every platform, asserted by tests) ────

/// launchd LaunchAgent property list. `RunAtLoad` plus the spec's `KeepAlive`
/// policy make it a per-user agent; the env block carries whatever the daemon
/// would otherwise have inherited from a login shell.
///
/// `ProcessType` is `Interactive`, never `Background`: launchd's darwinbg band
/// (throttled CPU scheduling + low-priority disk I/O) is inherited by every
/// child the daemon spawns — agent sessions, cargo builds, git, the sccache
/// daemon. These are interactive-latency execution engines, and under
/// `Background` those children measured glacial in prod (15-60s worktree
/// creation, 12s exec registration).
///
/// [`ServiceSpec::bounds`] has no launchd counterpart, so a plist never
/// carries one. launchd cannot bound a job's memory: `HardResourceLimits`'
/// resident-set limit is not enforced and would be per process anyway, and
/// macOS's memory-pressure kills (jetsam) choose processes, not jobs.
/// `ProcessType=Background` and `LowPriorityIO` bound nothing and would slow
/// every child, as above. On macOS the executor's admission is its only
/// bound. Windows is the same today: a job object's memory limit fails
/// allocations rather than killing, so wrapping the daemon in one would fail
/// the daemon's own allocations; the shape that fits is a job per command.
pub fn plist_contents(spec: &ServiceSpec) -> String {
    let mut env_block = String::new();
    if !spec.env.is_empty() {
        env_block.push_str("\t<key>EnvironmentVariables</key>\n\t<dict>\n");
        for (k, v) in &spec.env {
            env_block.push_str(&format!(
                "\t\t<key>{}</key>\n\t\t<string>{}</string>\n",
                xml_escape(k),
                xml_escape(v)
            ));
        }
        env_block.push_str("\t</dict>\n");
    }

    let mut program_args = format!("\t\t<string>{}</string>\n", xml_escape(&spec.exe_display()));
    for arg in &spec.args {
        program_args.push_str(&format!("\t\t<string>{}</string>\n", xml_escape(arg)));
    }

    let keep_alive = if spec.supervision.restart_after_clean_exit {
        "\t<key>KeepAlive</key>\n\t<true/>\n".to_string()
    } else {
        // A clean exit is a decision; only failures are restarted.
        "\t<key>KeepAlive</key>\n\t<dict>\n\t\t<key>SuccessfulExit</key>\n\t\t<false/>\n\t</dict>\n"
            .to_string()
    };
    let throttle = match spec.supervision.launchd_throttle_interval_secs {
        Some(secs) => format!("\t<key>ThrottleInterval</key>\n\t<integer>{secs}</integer>\n"),
        None => String::new(),
    };

    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n\
<plist version=\"1.0\">\n\
<dict>\n\
\t<key>Label</key>\n\
\t<string>{label}</string>\n\
\t<key>ProgramArguments</key>\n\
\t<array>\n\
{program_args}\
\t</array>\n\
{env_block}\
\t<key>RunAtLoad</key>\n\
\t<true/>\n\
{keep_alive}\
{throttle}\
\t<key>ProcessType</key>\n\
\t<string>Interactive</string>\n\
\t<key>SoftResourceLimits</key>\n\
\t<dict>\n\
\t\t<key>NumberOfFiles</key>\n\
\t\t<integer>{file_descriptor_limit}</integer>\n\
\t</dict>\n\
\t<key>HardResourceLimits</key>\n\
\t<dict>\n\
\t\t<key>NumberOfFiles</key>\n\
\t\t<integer>{file_descriptor_limit}</integer>\n\
\t</dict>\n\
\t<key>StandardOutPath</key>\n\
\t<string>{out}</string>\n\
\t<key>StandardErrorPath</key>\n\
\t<string>{err}</string>\n\
</dict>\n\
</plist>\n",
        label = xml_escape(&spec.label),
        program_args = program_args,
        env_block = env_block,
        keep_alive = keep_alive,
        throttle = throttle,
        file_descriptor_limit = spec.file_descriptor_limit,
        out = xml_escape(&spec.log_path("out")),
        err = xml_escape(&spec.log_path("err")),
    )
}

/// systemd user unit. `WantedBy=default.target` makes it a per-user service
/// enabled at login; the restart policy comes from the spec.
///
/// Deliberately absent: `RestartPreventExitStatus`. A daemon that exits refusing
/// its configuration is fixed by editing that configuration on the machine, and
/// a stopped unit would make picking the fix up require someone to log in and
/// start it again. Both managers therefore retry rather than latching off.
///
/// Deliberately present, for every daemon:
///
/// - `OOMPolicy=continue`. Both daemons supervise children (cargo, rustc, agent
///   sessions) in their own cgroup, and systemd's default `stop` answers the
///   kernel killing ONE of them by stopping the whole unit. A child's
///   out-of-memory kill is that child's batch's problem, named on its result;
///   ending the daemon turns it into every batch on the machine (cairn/5135).
/// - `StartLimitIntervalSec=0`. The "retry, never latch off" policy above,
///   made explicit: with a restart delay of a few seconds, systemd's default
///   start limit (5 starts in 10 s) could otherwise park the unit as failed.
///
/// `TimeoutStopSec` is written only when the spec names one
/// ([`Supervision::stop_timeout_secs`]), because a short window is only safe
/// for a daemon that bounds its own exit.
///
/// The launchd plist has no counterpart to `OOMPolicy`, and needs none:
/// launchd has no cgroup memory accounting, so a child the kernel kills is an
/// ordinary child exit and the job stays loaded. macOS's own memory-pressure
/// kills (jetsam) pick processes, not jobs.
///
/// When the spec carries [`UnitBounds`] (the executor's does, on Linux), the
/// unit also says:
///
/// - `MemoryMax=` and `MemorySwapMax=0`. The unit's memory is bounded below
///   the machine's, so a command that outgrows it is killed inside the unit,
///   named on its result, while the host's own daemons keep the rest. With no
///   swap, an over-budget compile becomes a fast kill instead of minutes of
///   host-wide thrash, and the daemon's own pages stay resident. User units
///   are enforced: `user@.service` delegates the memory controller.
/// - `TasksMax=`, explicit rather than the distribution's implicit default.
/// - `WatchdogSec=` with `NotifyAccess=main`. The daemon tells systemd it is
///   alive from a task on its runtime, so a wedged runtime stops telling it,
///   and systemd ends the process (`SIGABRT`, so a core is left where
///   `LimitCORE` permits) and the unit's `Restart=` policy restarts it: a
///   watchdog timeout is a failure in systemd's restart table, so both
///   `always` and `on-failure` cover it. `Type=simple` stays:
///   the watchdog arms at start, and no readiness protocol is needed.
///
/// And deliberately not:
///
/// - `MemoryHigh=`. Above `memory.high` the kernel throttles every task that
///   charges memory, and the daemon shares its cgroup with its commands and
///   allocates constantly. With swap off, a command above it can crawl
///   without ever reaching `MemoryMax`, and the throttled daemon would then
///   miss its watchdog. Its place is a per-command cgroup, once commands have
///   one.
/// - `CPUWeight=`. Weights compete only among siblings, and a user unit's
///   siblings are the user's other units, not sshd or a CI runner in
///   `system.slice`. It would change nothing it is meant to.
/// - `KillMode=`. The default `control-group` ends every command with the
///   daemon, and the next generation re-adopts cells, never commands, so a
///   mode that left them running would only leave orphans for it to reap.
pub fn systemd_unit_contents(spec: &ServiceSpec) -> String {
    let mut env_lines = String::new();
    for (k, v) in &spec.env {
        env_lines.push_str(&format!("Environment=\"{k}={v}\"\n"));
    }
    let restart = if spec.supervision.restart_after_clean_exit {
        "always"
    } else {
        "on-failure"
    };
    let stop_timeout = match spec.supervision.stop_timeout_secs {
        Some(secs) => format!("TimeoutStopSec={secs}\n"),
        None => String::new(),
    };
    let delegation = if spec.unit_name == EXECUTOR_UNIT {
        "Delegate=cpu\nDelegateSubgroup=supervisor\n"
    } else {
        ""
    };
    let bounds = match spec.bounds {
        Some(bounds) => format!(
            "MemoryMax={}\nMemorySwapMax=0\nTasksMax={}\nWatchdogSec={}\nNotifyAccess=main\n",
            bounds.memory_max_bytes, bounds.tasks_max, bounds.watchdog_secs
        ),
        None => String::new(),
    };
    format!(
        "[Unit]\n\
Description={description}\n\
Documentation=https://cairn.computer\n\
After=network-online.target\n\
Wants=network-online.target\n\
StartLimitIntervalSec=0\n\
\n\
[Service]\n\
Type=simple\n\
ExecStart={command}\n\
{env_lines}\
LimitNOFILE={file_descriptor_limit}\n\
Restart={restart}\n\
RestartSec={restart_delay}\n\
{stop_timeout}\
OOMPolicy=continue\n\
{bounds}{delegation}\
\n\
[Install]\n\
WantedBy=default.target\n",
        description = spec.description,
        command = spec.command_line(),
        env_lines = env_lines,
        file_descriptor_limit = spec.file_descriptor_limit,
        restart = restart,
        restart_delay = spec.supervision.restart_delay_secs,
        stop_timeout = stop_timeout,
        bounds = bounds,
    )
}

/// Whether `/proc/self/cgroup` places this process in `unit_name`'s own
/// cgroup: the unified (v2) `0::` line, or a v1 hierarchy's `name=systemd`
/// line, whose last path component is the unit.
///
/// The Linux analogue of launchd's `getppid() == 1`: the only process that may
/// rewrite an installed unit is one that unit started. A dev or manual run sits
/// in a session scope and never matches.
#[cfg(any(target_os = "linux", test))]
fn cgroup_is_unit(proc_self_cgroup: &str, unit_name: &str) -> bool {
    proc_self_cgroup.lines().any(|line| {
        let mut fields = line.trim().splitn(3, ':');
        let (Some(_), Some(controllers), Some(path)) =
            (fields.next(), fields.next(), fields.next())
        else {
            return false;
        };
        (controllers.is_empty() || controllers == "name=systemd")
            && (path.rsplit('/').next() == Some(unit_name)
                || (unit_name == EXECUTOR_UNIT
                    && path
                        .strip_suffix("/supervisor")
                        .and_then(|parent| parent.rsplit('/').next())
                        == Some(unit_name)))
    })
}

/// What a systemd refresh found.
#[cfg(any(target_os = "linux", test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SystemdRefresh {
    /// This process is not the unit's own, so the unit is not its to rewrite.
    NotTheUnit,
    /// No unit file is installed.
    NotInstalled,
    /// The installed unit already says what this binary generates.
    Current,
    /// The file was current but the user manager had not loaded it (an
    /// earlier reload failed), so it was reloaded.
    Reloaded,
    /// The unit was rewritten and the user manager reloaded.
    Rewritten,
}

/// Rewrite the installed unit at `unit_path` when it has drifted from what
/// [`systemd_unit_contents`] generates, then `reload` the user manager. A
/// current file the manager reports it has not loaded (`needs_reload`) is
/// reloaded too, so a reload that failed once is not stranded until a reboot.
///
/// No restart here: after `daemon-reload`, systemd applies `OOMPolicy`,
/// `Restart*`, `TimeoutStopSec` and the cgroup limits to the running unit, so
/// the very process that rewrote its unit is already supervised by them. The
/// watchdog is the exception: systemd arms it only when a service starts, so
/// the caller restarts itself when the rewrite added one (see
/// [`must_restart_to_arm_watchdog`]). The executor rewrites at startup after
/// a self-update, which drains the machine first, so lowering a limit cannot
/// kill work in flight.
///
/// The program the installed unit names is kept whenever it resolves to the
/// running binary. On Linux `current_exe` is `/proc/self/exe`, symlinks
/// resolved, while the headless runner's unit deliberately launches through
/// its stable `current/cairn-orch` symlink so an activation swap takes effect;
/// comparing paths textually would pin that unit to one version's directory.
#[cfg(any(target_os = "linux", test))]
fn refresh_systemd_unit(
    spec: &ServiceSpec,
    own_cgroup: Option<&str>,
    unit_path: &std::path::Path,
    needs_reload: impl FnOnce() -> bool,
    reload: impl FnOnce() -> Result<(), String>,
) -> Result<SystemdRefresh, String> {
    if !own_cgroup.is_some_and(|cgroup| cgroup_is_unit(cgroup, &spec.unit_name)) {
        return Ok(SystemdRefresh::NotTheUnit);
    }
    let Ok(existing) = std::fs::read_to_string(unit_path) else {
        return Ok(SystemdRefresh::NotInstalled);
    };
    let mut spec = spec.clone();
    if let Some(installed) = parse_systemd_unit(&existing).program {
        if installed != spec.exe && same_file(&installed, &spec.exe) {
            spec.exe = installed;
        }
    }
    let desired = systemd_unit_contents(&spec);
    if existing == desired {
        if needs_reload() {
            reload()?;
            return Ok(SystemdRefresh::Reloaded);
        }
        return Ok(SystemdRefresh::Current);
    }
    std::fs::write(unit_path, desired)
        .map_err(|error| format!("write {}: {error}", unit_path.display()))?;
    reload()?;
    Ok(SystemdRefresh::Rewritten)
}

/// Whether two paths name the same file once every symlink is resolved.
#[cfg(any(target_os = "linux", test))]
fn same_file(left: &std::path::Path, right: &std::path::Path) -> bool {
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

/// Windows per-user Run-key command value. Explorer evaluates this REG_SZ at
/// logon, giving the daemon the same zero-elevation autostart shape as a launchd
/// LaunchAgent or systemd user unit, but without Task Scheduler's admin-owned
/// task store.
///
/// Two consequences of that mechanism, both real limitations rather than parity
/// gaps to paper over: the Run key expresses NO restart policy at all (a crashed
/// daemon stays down until the next logon), and it carries no environment. A
/// daemon that needs configuration on Windows must therefore take it in
/// arguments, which is why the command is generated from [`ServiceSpec::args`]
/// and not from the env block.
///
/// Arguments containing a space or a path separator are quoted; bare
/// subcommands and option flags are not, which is exactly the shape Windows
/// command-line parsing needs.
pub fn windows_run_command(spec: &ServiceSpec) -> String {
    let mut out = format!("\"{}\"", spec.exe_display());
    for arg in &spec.args {
        out.push(' ');
        if arg.contains(' ') || arg.contains('/') || arg.contains('\\') {
            out.push('"');
            out.push_str(arg);
            out.push('"');
        } else {
            out.push_str(arg);
        }
    }
    out
}

/// Ordered systemd operations for a full install. The final restart is
/// load-bearing: `enable --now` does not replace an already-active generation.
pub fn systemd_install_steps(unit_name: &str) -> Vec<Vec<String>> {
    vec![
        vec!["daemon-reload".to_string()],
        vec![
            "enable".to_string(),
            "--now".to_string(),
            unit_name.to_string(),
        ],
        vec!["restart".to_string(), unit_name.to_string()],
    ]
}

/// What a service manager reports about the process it supervises.
///
/// The manager's account rather than the daemon's: it is what still speaks for a
/// daemon that crashed, panicked, or failed before it could record anything of
/// its own.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServiceRuntime {
    /// The manager has a live process for the service right now.
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    /// The status the supervised process last exited with, when it has exited
    /// since the service was loaded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_exit_status: Option<i32>,
    /// How many times the manager has started it again since it was loaded,
    /// when the manager counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarts: Option<u32>,
}

/// Read `launchctl print gui/<uid>/<label>`.
///
/// Only the job's own top-level keys are read; nested blocks (endpoints, event
/// triggers, the environment) reuse names like `state` for other things.
/// `runs` counts every spawn since the job was bootstrapped, so a job spawned
/// once has restarted zero times.
pub fn parse_launchctl_print(output: &str) -> ServiceRuntime {
    let mut runtime = ServiceRuntime::default();
    let mut depth = 0usize;
    for line in output.lines() {
        let line = line.trim();
        if line == "}" {
            depth = depth.saturating_sub(1);
            continue;
        }
        let opens = line.ends_with('{');
        if depth == 1 {
            if let Some((key, value)) = line.split_once(" = ") {
                match key.trim() {
                    "state" => runtime.running = value.trim() == "running",
                    "pid" => runtime.pid = value.trim().parse().ok(),
                    "runs" => {
                        runtime.restarts = value
                            .trim()
                            .parse::<u32>()
                            .ok()
                            .map(|runs| runs.saturating_sub(1))
                    }
                    // `78: EX_CONFIG`, or `(never exited)`.
                    "last exit code" => {
                        runtime.last_exit_status = value
                            .split(':')
                            .next()
                            .and_then(|code| code.trim().parse().ok())
                    }
                    _ => {}
                }
            }
        }
        if opens {
            depth += 1;
        }
    }
    runtime
}

/// The properties [`parse_systemctl_show`] reads.
pub const SYSTEMCTL_RUNTIME_PROPERTIES: &str =
    "ActiveState,SubState,MainPID,ExecMainCode,ExecMainStatus,NRestarts";

/// Read `systemctl --user show <unit> --property=`[`SYSTEMCTL_RUNTIME_PROPERTIES`].
///
/// `ExecMainCode` is 0 while the main process has not exited, and otherwise
/// says how it ended; only then is `ExecMainStatus` an exit status.
pub fn parse_systemctl_show(output: &str) -> ServiceRuntime {
    let mut runtime = ServiceRuntime::default();
    let (mut active, mut sub, mut exited) = (false, false, false);
    let mut status = None;
    for line in output.lines() {
        let Some((key, value)) = line.trim().split_once('=') else {
            continue;
        };
        match key {
            "ActiveState" => active = value == "active",
            "SubState" => sub = value == "running",
            "MainPID" => runtime.pid = value.parse().ok().filter(|pid| *pid != 0),
            "ExecMainCode" => exited = value != "0",
            "ExecMainStatus" => status = value.parse().ok(),
            "NRestarts" => runtime.restarts = value.parse().ok(),
            _ => {}
        }
    }
    runtime.running = active && sub;
    runtime.last_exit_status = if exited { status } else { None };
    runtime
}

/// The last `lines` lines of `text`.
#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
pub(crate) fn tail_lines(text: &str, lines: usize) -> String {
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

/// Fill `@NAME@` placeholders in one pass, so a value that itself contains
/// `@NAME@` is never substituted again. Shared by the committed unit templates
/// ([`windows_task::EXECUTOR_TASK_TEMPLATE`],
/// [`launchd_daemon::EXECUTOR_DAEMON_TEMPLATE`]).
pub(crate) fn fill_placeholders(template: &str, values: &[(&str, String)]) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(at) = rest.find('@') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        match values
            .iter()
            .find(|(name, _)| after.starts_with(name) && after[name.len()..].starts_with('@'))
        {
            Some((name, value)) => {
                out.push_str(value);
                rest = &after[name.len() + 1..];
            }
            None => {
                out.push('@');
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

/// Escape the five XML predefined entities. `&` first so later replacements do
/// not double-escape it.
pub(crate) fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

/// Per-user directory a unit is written into, overridable via
/// `CAIRN_SERVICE_UNIT_DIR` (tests point it at a temp dir so they never touch the
/// real `~/Library/LaunchAgents` or `~/.config/systemd/user`).
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub(crate) fn resolved_unit_dir(default_rel: &[&str]) -> Result<PathBuf, String> {
    if let Some(over) = std::env::var_os("CAIRN_SERVICE_UNIT_DIR") {
        return Ok(PathBuf::from(over));
    }
    let mut dir = std::env::var_os("HOME")
        .map(PathBuf::from)
        .ok_or_else(|| "cannot resolve HOME directory".to_string())?;
    for seg in default_rel {
        dir.push(seg);
    }
    Ok(dir)
}

// ─── systemd linger ──────────────────────────────────────────────────────────

/// logind's per-user linger, which decides whether a systemd user manager —
/// and every user unit it runs — outlives the user's last session. Without it
/// the manager stops at logout, taking the service and `/run/user/<uid>` with
/// it, so a user unit only meets this module's "survives logout" promise for a
/// lingering user. A seam so the ensure-then-verify sequence is provable
/// without logind; the real control is `SystemLinger` on Linux.
pub trait Linger {
    fn linger_enabled(&self, user: &str) -> Result<bool, String>;
    fn enable_linger(&self, user: &str) -> Result<(), String>;
}

/// Linger was off and could not be turned on from this session. Its display
/// names the one command that fixes it; callers add what to re-run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LingerRefusal {
    pub user: String,
    pub cause: String,
}

impl LingerRefusal {
    pub fn command(&self) -> String {
        format!("sudo loginctl enable-linger {}", self.user)
    }
}

impl std::fmt::Display for LingerRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "systemd stops {user}'s user services at logout unless lingering is enabled for \
             {user}, and enabling it from here failed ({cause}). Run:\n\n  {command}\n",
            user = self.user,
            cause = self.cause,
            command = self.command(),
        )
    }
}

/// Make `user` linger, or refuse. Already lingering is left alone; otherwise
/// linger is enabled and then read back, because `enable-linger` succeeding is
/// not the same fact as logind recording it.
pub fn ensure_linger<L: Linger + ?Sized>(host: &L, user: &str) -> Result<(), LingerRefusal> {
    let refusal = |cause: String| LingerRefusal {
        user: user.to_string(),
        cause,
    };
    if host.linger_enabled(user).map_err(refusal)? {
        return Ok(());
    }
    // polkit lets a user enable their own linger from an ordinary login or ssh
    // session; a `su` or container shell usually cannot, which is the refusal.
    host.enable_linger(user).map_err(refusal)?;
    if host.linger_enabled(user).map_err(refusal)? {
        Ok(())
    } else {
        Err(refusal("loginctl still reports Linger=no".to_string()))
    }
}

#[cfg(target_os = "linux")]
pub use linux::{current_user, SystemLinger};

// ─── Public lifecycle API (dispatches to the active `sys` backend) ───────────

/// Register the daemon as a per-user OS service and start it. For a Windows
/// scheduled task, which only an administrator can register, this confirms
/// the registration instead and starts the daemon through it.
pub fn install(spec: &ServiceSpec) -> Result<ServiceChange, String> {
    #[cfg(any(windows, target_os = "macos"))]
    return sys::install(spec);
    #[cfg(not(any(windows, target_os = "macos")))]
    sys::install(spec).map(|()| ServiceChange::default())
}

/// Unregister and remove the per-user OS service. A registration only root
/// can remove (the macOS LaunchDaemon) is stopped instead, and the change
/// names the command that removes it.
pub fn uninstall(spec: &ServiceSpec) -> Result<ServiceChange, String> {
    #[cfg(any(windows, target_os = "macos"))]
    return sys::uninstall(spec);
    #[cfg(not(any(windows, target_os = "macos")))]
    sys::uninstall(spec).map(|()| ServiceChange::default())
}

/// Remove the registration from inside the process it supervises, which is
/// about to exit. The difference from [`uninstall`] is the Windows task's and
/// the macOS LaunchDaemon's: neither is ended, since that would end the caller,
/// nor deleted, since the account could never register it again. Withdrawing
/// the installed marker is what keeps either from starting anything. Elsewhere
/// the two are the same.
pub fn unregister_from_within(spec: &ServiceSpec) -> Result<(), String> {
    #[cfg(any(windows, target_os = "macos"))]
    return sys::unregister_from_within(spec);
    #[cfg(not(any(windows, target_os = "macos")))]
    sys::uninstall(spec)
}

/// Why a resident daemon this registration started must not run: on macOS,
/// the executor's LaunchDaemon is registered and its installed marker is
/// absent, so the process is a start nothing asked for (a stray `launchctl
/// kickstart`, or launchd seeing the marker an instant before it went). It
/// exits 0, and launchd, with the marker gone, does not start it again.
/// `None` everywhere else.
pub fn registration_withdrawn(spec: &ServiceSpec) -> Option<String> {
    #[cfg(target_os = "macos")]
    return sys::registration_withdrawn(spec);
    #[allow(unreachable_code)]
    {
        let _ = spec;
        None
    }
}

/// Which launchd registration `spec` is under on this machine, and its drift.
pub fn registration_report(spec: &ServiceSpec) -> RegistrationReport {
    #[cfg(target_os = "macos")]
    return sys::registration_report(spec);
    #[allow(unreachable_code)]
    {
        let _ = spec;
        RegistrationReport::default()
    }
}

/// Stop the running service and keep its manager from restarting it, without
/// removing the registration. The pre-rename identity is stopped too, so a
/// mixed install cannot keep a second generation alive. A service that is not
/// loaded is already stopped and is not an error.
///
/// This is the transient half of a stop: the next login or install starts the
/// service again. What makes a person's stop durable is the marker in
/// [`crate::operator_stop`], which the caller records first.
///
/// On Windows a Run value has no supervisor to tell: it acts only at logon, so
/// the caller ends the running process itself. A scheduled task's instance is
/// ended, and its next tick starts it again.
pub fn stop(spec: &ServiceSpec) -> Result<(), String> {
    sys::stop(spec)
}

/// Stop each named identity, attempting every one before reporting, so one
/// failure cannot leave a later identity running.
#[cfg_attr(
    not(any(target_os = "macos", target_os = "linux", test)),
    allow(dead_code)
)]
fn stop_each<'a>(
    names: impl IntoIterator<Item = &'a str>,
    mut stop_one: impl FnMut(&str) -> Result<(), String>,
) -> Result<(), String> {
    let errors: Vec<String> = names
        .into_iter()
        .filter_map(|name| stop_one(name).err())
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

/// The `launchctl` answers [`replace_launchd_job`] sequences, so the sequence is
/// tested on every host without touching launchd.
#[cfg(any(target_os = "macos", test))]
trait Launchctl {
    /// `launchctl bootout <target>`; an error carries launchctl's stderr.
    fn bootout(&self, target: &str) -> Result<(), String>;
    /// `launchctl print <target>`: its output while the job is loaded.
    fn print(&self, target: &str) -> Option<String>;
    /// `launchctl bootstrap <domain> <plist>`; an error carries launchctl's stderr.
    fn bootstrap(&self, domain: &str, plist: &str) -> Result<(), String>;
    fn pause(&self, interval: std::time::Duration);
}

#[cfg(any(target_os = "macos", test))]
const BOOTOUT_SETTLE_BOUND: std::time::Duration = std::time::Duration::from_secs(10);
#[cfg(any(target_os = "macos", test))]
const BOOTOUT_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// Boot out whatever `target` has loaded, wait until launchd has finished
/// unloading it, then bootstrap `plist`.
///
/// `bootout` returns before launchd has always removed the job, and a bootstrap
/// that overlaps the removal fails `5: Input/output error` (cairn/3599). The
/// wait is bounded, and a job still loaded at the bound is refused by name
/// rather than bootstrapped over. A failing bootstrap reports what `launchctl
/// print` says right after it, so its cause is evidence rather than a guess.
/// Nothing here retries a bootstrap.
#[cfg(any(target_os = "macos", test))]
fn replace_launchd_job(
    launchctl: &impl Launchctl,
    domain: &str,
    target: &str,
    plist: &str,
) -> Result<(), String> {
    // Nothing loaded is an error from launchctl and not one here; a job still
    // loaded afterwards is, whatever bootout said.
    let booted_out = launchctl.bootout(target);
    let polls = BOOTOUT_SETTLE_BOUND.as_millis() / BOOTOUT_POLL.as_millis();
    let mut waited = 0;
    while launchctl.print(target).is_some() {
        if waited == polls {
            let bound = BOOTOUT_SETTLE_BOUND.as_secs();
            return Err(match booted_out {
                Ok(()) => format!("launchctl bootout {target} left it loaded after {bound}s"),
                Err(error) => {
                    format!("launchctl bootout {target} left it loaded after {bound}s: {error}")
                }
            });
        }
        launchctl.pause(BOOTOUT_POLL);
        waited += 1;
    }
    launchctl.bootstrap(domain, plist).map_err(|error| {
        let state = match launchctl.print(target) {
            None => "not loaded".to_string(),
            Some(printed) => {
                let runtime = parse_launchctl_print(&printed);
                format!(
                    "loaded, {}, pid {}",
                    if runtime.running {
                        "running"
                    } else {
                        "not running"
                    },
                    runtime
                        .pid
                        .map_or_else(|| "none".to_string(), |pid| pid.to_string())
                )
            }
        };
        format!(
            "launchctl bootstrap failed: {error} (afterwards launchctl print {target}: {state})"
        )
    })
}

/// Bounce the installed service in place WITHOUT rewriting the unit file, so
/// local edits survive and the restart is atomic where the platform allows it.
/// Falls back to [`install`] when nothing is registered, so a repair path still
/// works.
pub fn restart(spec: &ServiceSpec) -> Result<(), String> {
    if !sys::is_installed(spec) {
        return install(spec).map(|_| ());
    }
    sys::restart(spec)
}

/// The unit file / registry value exists.
pub fn is_installed(spec: &ServiceSpec) -> bool {
    sys::is_installed(spec)
}

/// The service manager has the unit loaded (bootstrapped / enabled / present).
pub fn is_loaded(spec: &ServiceSpec) -> bool {
    sys::is_loaded(spec)
}

/// On-disk unit location, when the platform uses a file.
pub fn location(spec: &ServiceSpec) -> Option<PathBuf> {
    sys::location(spec)
}

/// The service manager's account of the supervised process. `None` where the
/// platform has no manager that tracks one (the Windows Run key starts a
/// process at logon and forgets it), or the manager could not be asked. For a
/// Windows scheduled task it is the scheduler's account of the supervisor's
/// instance; the daemon's own pid and restarts are the supervisor's to add.
pub fn runtime(spec: &ServiceSpec) -> Option<ServiceRuntime> {
    sys::runtime(spec)
}

/// The last `lines` lines the service's process wrote to its error stream, as
/// the platform keeps them: launchd's error log, the systemd user journal, or
/// the error log a Windows supervisor writes the daemon's stderr to.
pub fn recent_log(spec: &ServiceSpec, lines: usize) -> Option<String> {
    sys::recent_log(spec, lines).filter(|log| !log.trim().is_empty())
}

/// The service registered on this machine under `identity`, if any, read from
/// its registration and its manager. Present when either the registration file
/// exists or the manager has it loaded.
pub fn describe_unit(identity: &LegacyIdentity) -> Result<Option<RegisteredUnit>, String> {
    sys::describe_unit(identity)
}

/// Stop the service registered under `identity` and remove its registration.
/// The same path the runner's install takes for its pre-rename identity, and
/// what the executor's legacy retirement takes for that identity's supervisor.
/// Nothing registered is not an error.
pub fn evict_legacy(identity: &LegacyIdentity) -> Result<(), String> {
    sys::evict_legacy(identity)
}

/// End the processes a Windows Run value started, matched on executable and
/// argument tail. Windows only, because removing a Run value stops nothing.
#[cfg(windows)]
pub fn terminate_run_value_processes(command_line: &str) -> Result<Vec<TerminatedProcess>, String> {
    sys::terminate_run_value_processes(command_line)
}

/// Self-heal an installed registration that has drifted from what this binary
/// generates — a launchd plist or systemd unit whose template changed, or a
/// Windows Run value pointing at a stale executable path. Only the process the
/// registration itself started ever rewrites it, so a dev or manual run never
/// clobbers an installed service.
///
/// Without this, a machine keeps the supervision policy of whichever binary
/// last ran `service install`, however many self-updates later.
///
/// Returns whether this process rewrote a systemd unit, which is what
/// [`must_restart_to_arm_watchdog`] needs to know.
pub fn refresh_if_stale(spec: &ServiceSpec) -> bool {
    #[cfg(target_os = "linux")]
    return sys::refresh_if_stale(spec);
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    sys::refresh_if_stale(spec);
    #[allow(unreachable_code)]
    {
        let _ = spec;
        false
    }
}

/// Whether a daemon that just rewrote its own unit must exit so systemd
/// starts it again under that unit, before it takes on any work.
///
/// `daemon-reload` applies a rewritten unit's cgroup limits to the running
/// process, but not its watchdog: systemd records the watchdog interval when
/// a service starts (`watchdog_original_usec`), keeps that record across
/// reloads, and hands the process its `WATCHDOG_USEC` only at start. So the
/// generation that first writes `WatchdogSec=` runs unwatched until its next
/// start, which after a self-update may not come for weeks. Restarting at
/// once closes that window. It keys on this process having rewritten the
/// unit, never on the watchdog being absent alone, so the restarted
/// generation (which finds the unit current) cannot loop even on a systemd
/// that, for whatever reason, does not arm it.
pub fn must_restart_to_arm_watchdog(
    spec: &ServiceSpec,
    rewrote_unit: bool,
    process_has_watchdog: bool,
) -> bool {
    rewrote_unit && spec.bounds.is_some() && !process_has_watchdog
}

#[cfg(test)]
mod tests;
