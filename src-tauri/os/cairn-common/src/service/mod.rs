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

#[cfg(target_os = "linux")]
use linux as sys;
#[cfg(target_os = "macos")]
use macos as sys;
#[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
use other as sys;
#[cfg(target_os = "windows")]
use windows as sys;

#[derive(Debug, Clone)]
pub struct ServiceSpec {
    pub label: String,
    pub unit_name: String,
    pub windows: WindowsAutostart,
    pub macos: MacosAutostart,
    pub description: String,
    pub exe: PathBuf,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub log_dir: PathBuf,
    pub log_prefix: String,
    pub file_descriptor_limit: u32,
    pub supervision: Supervision,
    pub legacy: Option<LegacyIdentity>,
    pub bounds: Option<UnitBounds>,
}

// WHY: Read from the host, never from a cgroup, so a bound never feeds on itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MachineFacts {
    pub mem_total_bytes: u64,
    pub threads_max: u64,
    pub pid_max: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitBounds {
    pub memory_max_bytes: u64,
    pub tasks_max: u64,
    pub watchdog_secs: u64,
}

const GIB: u64 = 1 << 30;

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

const UNIT_MEMORY_GRANULE_BYTES: u64 = 256 << 20;

const UNIT_TASKS_PERCENT: u64 = 15;

impl UnitBounds {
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

#[cfg(any(target_os = "linux", test))]
fn read_enforced_bounds(
    root: &Path,
    proc_self_cgroup: &str,
    watchdog: Option<std::time::Duration>,
) -> Option<crate::wire_vocabulary::ServiceBounds> {
    let relative = crate::memory::unified_cgroup_path(proc_self_cgroup)?.trim_start_matches('/');
    let leaf = root.join(relative);
    // WHY: under `DelegateSubgroup=` this process sits in a subgroup that holds only the
    // delegated controllers; the unit's limits live on an ancestor, as may a slice's tighter one.
    let limit = |file: &str| -> Option<u64> {
        leaf.ancestors()
            .take_while(|dir| dir.starts_with(root))
            .filter_map(|dir| {
                std::fs::read_to_string(dir.join(file))
                    .ok()?
                    .trim()
                    .parse()
                    .ok()
            })
            .min()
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowsAutostart {
    RunValue(String),
    ScheduledTask { name: String, config: PathBuf },
}

impl WindowsAutostart {
    pub fn name(&self) -> &str {
        match self {
            Self::RunValue(name) | Self::ScheduledTask { name, .. } => name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MacosAutostart {
    LaunchAgent,
    AgentOrDaemon { config: PathBuf },
}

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

// WHY: Owned here rather than by `cairn-exec` because the runner names it too, in what a removal
// reports is still registered on a host.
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
// WHY: Kept only so an install or uninstall can remove the Run value the executor registered before
// it was a scheduled task, and end what it started.
#[cfg_attr(not(windows), allow(dead_code))]
pub(crate) const RETIRED_EXECUTOR_RUN_VALUE: &str = "CairnExec";

pub const RUNNER_LABEL: &str = "computer.cairn.orch";
pub const RUNNER_UNIT: &str = "cairn-orch.service";
pub const RUNNER_RUN_VALUE: &str = "CairnOrch";
// WHY: On a machine enrolled before the transport inversion this identity also supervised the
// executor that machine ran, which is why the executor's own retirement keys on it.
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminatedProcess {
    pub pid: u32,
    pub start_token: String,
    pub command_line: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServiceChange {
    pub ended: Vec<TerminatedProcess>,
    pub retained_registration: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServiceRegistration {
    pub label: String,
    pub path: PathBuf,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegistrationReport {
    pub launchd_domain: Option<String>,
    pub registration: Option<ServiceRegistration>,
    pub drift: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnitDescription {
    pub program: Option<PathBuf>,
    pub args: Vec<String>,
    pub cairn_home: Option<PathBuf>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RegisteredUnit {
    pub name: String,
    pub location: Option<PathBuf>,
    pub description: UnitDescription,
    pub runtime: Option<ServiceRuntime>,
    pub command_line: Option<String>,
}

// WHY: Backslashes stay literal, which is what both a systemd `ExecStart=` path and a Windows Run
// value need.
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

pub fn parse_systemd_unit(unit: &str) -> UnitDescription {
    let mut description = UnitDescription::default();
    let mut env_home = None;
    for line in unit.lines() {
        let line = line.trim();
        if let Some(command) = line.strip_prefix("ExecStart=") {
            // WHY: systemd's executable prefixes (`-`, `@`, `+`, `!`, `:`) are not part of the
            // path.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Supervision {
    pub restart_after_clean_exit: bool,
    pub restart_delay_secs: u64,
    pub launchd_throttle_interval_secs: Option<u64>,
    pub stop_timeout_secs: Option<u64>,
}

impl Supervision {
    pub fn always_on() -> Self {
        Self {
            restart_after_clean_exit: true,
            restart_delay_secs: 5,
            launchd_throttle_interval_secs: None,
            stop_timeout_secs: None,
        }
    }

    pub fn retry_on_failure(delay_secs: u64) -> Self {
        Self {
            restart_after_clean_exit: false,
            restart_delay_secs: delay_secs,
            launchd_throttle_interval_secs: Some(delay_secs),
            stop_timeout_secs: None,
        }
    }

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

pub fn service_log_file(log_dir: &Path, log_prefix: &str, stream: &str) -> PathBuf {
    log_dir.join(format!("{log_prefix}.{stream}.log"))
}

pub const RUNNER_LOG_PREFIX: &str = "orch";

pub fn runner_stderr_log(home: &Path) -> PathBuf {
    service_log_file(home, RUNNER_LOG_PREFIX, "err")
}

// WHY: `ProcessType` is `Interactive`, never `Background`: launchd's darwinbg band (throttled CPU,
// low-priority disk I/O) is inherited by every child the daemon spawns, and under it worktree
// creation measured 15-60 s.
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

// WHY: Deliberately no `RestartPreventExitStatus`: a refusal is fixed by editing configuration on
// the machine, and a latched-off unit would need someone to log in to start it again.
// `OOMPolicy=continue` keeps the kernel killing one child from stopping the whole unit, and
// `StartLimitIntervalSec=0` keeps a few-second restart delay from parking it. No `MemoryHigh=`:
// with swap off it throttles the daemon, which shares the cgroup with its commands, until it misses
// its watchdog.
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

#[cfg(target_os = "linux")]
pub fn this_process_is_the_executor_unit() -> bool {
    std::fs::read_to_string("/proc/self/cgroup")
        .is_ok_and(|cgroup| cgroup_is_unit(&cgroup, EXECUTOR_UNIT))
}

#[cfg(any(target_os = "linux", test))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SystemdRefresh {
    NotTheUnit,
    NotInstalled,
    Current,
    Reloaded,
    Rewritten,
}

// WHY: The installed program is kept whenever it resolves to the running binary: `current_exe` is
// `/proc/self/exe` with symlinks resolved, while the headless runner's unit launches through its
// stable `current/cairn-orch` symlink, so a textual comparison would pin that unit to one version's
// directory.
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

#[cfg(any(target_os = "linux", test))]
fn same_file(left: &std::path::Path, right: &std::path::Path) -> bool {
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

// WHY: A Run value carries no environment and no restart policy, so configuration rides in
// arguments.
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

// WHY: The final restart is load-bearing: `enable --now` does not replace an already-active
// generation.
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

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServiceRuntime {
    pub running: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_exit_status: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarts: Option<u32>,
}

// WHY: Only the job's top-level keys are read; nested blocks (endpoints, event triggers, the
// environment) reuse names like `state`. `runs` counts every spawn since bootstrap, so a job
// spawned once has restarted zero times.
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

pub const SYSTEMCTL_RUNTIME_PROPERTIES: &str =
    "ActiveState,SubState,MainPID,ExecMainCode,ExecMainStatus,NRestarts";

// WHY: `ExecMainCode` is 0 while the main process has not exited; only otherwise is
// `ExecMainStatus` an exit status.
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

#[cfg_attr(not(any(target_os = "macos", target_os = "linux")), allow(dead_code))]
pub(crate) fn tail_lines(text: &str, lines: usize) -> String {
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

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

pub(crate) fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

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

pub trait Linger {
    fn linger_enabled(&self, user: &str) -> Result<bool, String>;
    fn enable_linger(&self, user: &str) -> Result<(), String>;
}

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

// WHY: Linger is read back after enabling because `enable-linger` succeeding is not the same fact
// as logind recording it.
pub fn ensure_linger<L: Linger + ?Sized>(host: &L, user: &str) -> Result<(), LingerRefusal> {
    let refusal = |cause: String| LingerRefusal {
        user: user.to_string(),
        cause,
    };
    if host.linger_enabled(user).map_err(refusal)? {
        return Ok(());
    }
    // WHY: polkit lets a user enable their own linger from an ordinary login or ssh session; a `su`
    // or container shell usually cannot, which is the refusal.
    host.enable_linger(user).map_err(refusal)?;
    if host.linger_enabled(user).map_err(refusal)? {
        Ok(())
    } else {
        Err(refusal("loginctl still reports Linger=no".to_string()))
    }
}

#[cfg(target_os = "linux")]
pub use linux::{current_user, SystemLinger};

pub fn install(spec: &ServiceSpec) -> Result<ServiceChange, String> {
    #[cfg(any(windows, target_os = "macos"))]
    return sys::install(spec);
    #[cfg(not(any(windows, target_os = "macos")))]
    sys::install(spec).map(|()| ServiceChange::default())
}

pub fn uninstall(spec: &ServiceSpec) -> Result<ServiceChange, String> {
    #[cfg(any(windows, target_os = "macos"))]
    return sys::uninstall(spec);
    #[cfg(not(any(windows, target_os = "macos")))]
    sys::uninstall(spec).map(|()| ServiceChange::default())
}

// WHY: Neither the Windows task nor the macOS LaunchDaemon is ended, since that would end the
// caller, nor deleted, since the account could never register it again; withdrawing the installed
// marker keeps either from starting anything.
pub fn unregister_from_within(spec: &ServiceSpec) -> Result<(), String> {
    #[cfg(any(windows, target_os = "macos"))]
    return sys::unregister_from_within(spec);
    #[cfg(not(any(windows, target_os = "macos")))]
    sys::uninstall(spec)
}

pub fn registration_withdrawn(spec: &ServiceSpec) -> Option<String> {
    #[cfg(target_os = "macos")]
    return sys::registration_withdrawn(spec);
    #[allow(unreachable_code)]
    {
        let _ = spec;
        None
    }
}

pub fn registration_report(spec: &ServiceSpec) -> RegistrationReport {
    #[cfg(target_os = "macos")]
    return sys::registration_report(spec);
    #[allow(unreachable_code)]
    {
        let _ = spec;
        RegistrationReport::default()
    }
}

// WHY: A Windows Run value has no supervisor to tell, so the caller ends the running process
// itself.
pub fn stop(spec: &ServiceSpec) -> Result<(), String> {
    sys::stop(spec)
}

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

#[cfg(any(target_os = "macos", test))]
trait Launchctl {
    fn bootout(&self, target: &str) -> Result<(), String>;
    fn print(&self, target: &str) -> Option<String>;
    fn bootstrap(&self, domain: &str, plist: &str) -> Result<(), String>;
    fn pause(&self, interval: std::time::Duration);
}

#[cfg(any(target_os = "macos", test))]
const BOOTOUT_SETTLE_BOUND: std::time::Duration = std::time::Duration::from_secs(10);
#[cfg(any(target_os = "macos", test))]
const BOOTOUT_POLL: std::time::Duration = std::time::Duration::from_millis(100);

// WHY: `bootout` returns before launchd has always removed the job, and a bootstrap that overlaps
// the removal fails `5: Input/output error`, so the wait is bounded and a job still loaded at the
// bound is refused rather than bootstrapped over.
#[cfg(any(target_os = "macos", test))]
fn replace_launchd_job(
    launchctl: &impl Launchctl,
    domain: &str,
    target: &str,
    plist: &str,
) -> Result<(), String> {
    // WHY: Nothing loaded is an error from launchctl and not one here; a job still loaded
    // afterwards is, whatever bootout said.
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

pub fn restart(spec: &ServiceSpec) -> Result<(), String> {
    if !sys::is_installed(spec) {
        return install(spec).map(|_| ());
    }
    sys::restart(spec)
}

pub fn is_installed(spec: &ServiceSpec) -> bool {
    sys::is_installed(spec)
}

pub fn is_loaded(spec: &ServiceSpec) -> bool {
    sys::is_loaded(spec)
}

pub fn location(spec: &ServiceSpec) -> Option<PathBuf> {
    sys::location(spec)
}

pub fn runtime(spec: &ServiceSpec) -> Option<ServiceRuntime> {
    sys::runtime(spec)
}

pub fn recent_log(spec: &ServiceSpec, lines: usize) -> Option<String> {
    sys::recent_log(spec, lines).filter(|log| !log.trim().is_empty())
}

pub fn describe_unit(identity: &LegacyIdentity) -> Result<Option<RegisteredUnit>, String> {
    sys::describe_unit(identity)
}

pub fn evict_legacy(identity: &LegacyIdentity) -> Result<(), String> {
    sys::evict_legacy(identity)
}

// WHY: Windows only, because removing a Run value stops nothing.
#[cfg(windows)]
pub fn terminate_run_value_processes(command_line: &str) -> Result<Vec<TerminatedProcess>, String> {
    sys::terminate_run_value_processes(command_line)
}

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

pub fn must_restart_to_arm_watchdog(
    spec: &ServiceSpec,
    rewrote_unit: bool,
    process_has_watchdog: bool,
) -> bool {
    rewrote_unit && spec.bounds.is_some() && !process_has_watchdog
}

#[cfg(test)]
mod tests;
