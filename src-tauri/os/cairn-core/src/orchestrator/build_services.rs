use std::collections::{BTreeMap, HashMap};
use std::io::Read;
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use cairn_common::executor_protocol::{CompileCacheHealth, CompileCacheState, CompileCacheStats};
use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};
use sha2::{Digest, Sha256};

use crate::config::build_services::{
    cell_build_root, managed_build_roots, managed_root_containing, BuildServiceConfig,
    LaunchFingerprint, ReadyProbe, Templates,
};
use crate::config::settings;
use cairn_core_base::services::sandbox::{self, SandboxPolicy};
use cairn_core_base::services::{ChildProcess, ProcessSpawner, SpawnConfig};

use super::Orchestrator;

const BUILD_SERVICE_UNFIT_ENV: &str = "CAIRN_BUILD_SERVICE_UNFIT";

const BUILD_SERVICE_CLIENT_ENV: &str = "CAIRN_BUILD_SERVICE_CLIENT";

const BUNDLED_CACHE_WRAPPER: &str = include_str!("../../../../../scripts/cache-wrapper.sh");

const WRAPPER_OUT_DIR_GATE: &str = "cairn-cache-wrapper-capability: out-dir-gate";

const WRAPPER_ENV_KEYS: [&str; 2] = ["RUSTC_WRAPPER", "CARGO_BUILD_RUSTC_WRAPPER"];

fn installed_wrapper_path(templates: &Templates) -> PathBuf {
    templates.cairn_home.join("bin").join("cache-wrapper.sh")
}

fn wrapper_has_gate(path: &Path) -> bool {
    std::fs::read_to_string(path).is_ok_and(|content| content.contains(WRAPPER_OUT_DIR_GATE))
}

fn install_cache_wrapper(path: &Path) -> Result<bool, String> {
    if wrapper_has_gate(path) {
        return Ok(false);
    }
    let parent = path
        .parent()
        .ok_or_else(|| format!("{} has no parent", path.display()))?;
    std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    let staging = path.with_extension(format!("{}.staging", std::process::id()));
    std::fs::write(&staging, BUNDLED_CACHE_WRAPPER)
        .map_err(|e| format!("write {}: {e}", staging.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&staging, std::fs::Permissions::from_mode(0o755))
            .map_err(|e| format!("chmod {}: {e}", staging.display()))?;
    }
    std::fs::rename(&staging, path).map_err(|e| {
        let _ = std::fs::remove_file(&staging);
        format!("install {}: {e}", path.display())
    })?;
    Ok(true)
}

fn wrapper_enforces_gate(env: &HashMap<String, String>) -> bool {
    if !env.contains_key(BUILD_SERVICE_CLIENT_ENV) {
        return true;
    }
    let wrappers: Vec<&String> = WRAPPER_ENV_KEYS
        .iter()
        .filter_map(|key| env.get(*key))
        .filter(|value| !value.is_empty())
        .collect();
    !wrappers.is_empty()
        && wrappers
            .iter()
            .all(|wrapper| wrapper_has_gate(Path::new(wrapper.as_str())))
}

fn routing_the_wrapper_can_enforce(routing: Routing, env: &HashMap<String, String>) -> Routing {
    if wrapper_enforces_gate(env) {
        routing
    } else {
        Routing {
            daemon_unfit: true,
            roots: Vec::new(),
        }
    }
}

const BUILD_SERVICE_ROOTS_ENV: &str = "CAIRN_BUILD_SERVICE_ROOTS";

const TCP_PROBE_TIMEOUT: Duration = Duration::from_millis(300);

const HEALTH_ROUND_TRIP_DEADLINE: Duration = Duration::from_secs(5);

const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(25);

const CHILD_REAP_TIMEOUT: Duration = Duration::from_secs(2);

// WHY: macOS launchctl exits as soon as launchd accepts the job, before the daemon necessarily
// binds its socket.
const STARTUP_RECONCILE_TIMEOUT: Duration = Duration::from_secs(15);

// WHY: Each failed sccache launch appends to the daemon's error log; unbounded retries grew one to
// 5.4 MB of a single repeated line.
const RESTART_BACKOFF_MIN: Duration = Duration::from_secs(5);
const RESTART_BACKOFF_MAX: Duration = Duration::from_secs(300);

const RECOVERY_FAILED_AFTER: u32 = 5;

const DESTRUCTIVE_ATTEMPT_LIMIT: u32 = 3;

const DIAGNOSTIC_BYTES: usize = 600;
const CACHE_QUARANTINE_FILE_LIMIT: usize = 100_000;

const PROBE_OUTPUT_BYTES: u64 = 16_384;

fn reset_recovery_for_changed_config(
    state: &mut BuildServiceRuntimeDiagnostic,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    now_ms: u64,
) -> bool {
    let current = service_config_fingerprint(cfg);
    if !recovery_exhausted(state.consecutive_failures)
        || state
            .failure_config
            .as_deref()
            .is_none_or(|failed| failed == current)
    {
        return false;
    }
    state.consecutive_failures = 0;
    state.next_attempt_unix_ms = None;
    state.current_failure = None;
    state.failure_config = None;
    state.enter("degraded", now_ms);
    clear_recovery_failure(cfg, templates);
    true
}

const RECOVERY_FAILURE_FILE: &str = ".cairn-recovery-failed.json";

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedRecoveryFailure {
    config_fingerprint: String,
    consecutive_failures: u32,
    diagnosis: String,
}

fn recovery_failure_path(cfg: &BuildServiceConfig, templates: &Templates) -> Option<PathBuf> {
    cfg.expanded_state_dir(templates)
        .map(|dir| dir.join(RECOVERY_FAILURE_FILE))
}

fn read_recovery_failure(
    cfg: &BuildServiceConfig,
    templates: &Templates,
) -> Option<PersistedRecoveryFailure> {
    let path = recovery_failure_path(cfg, templates)?;
    let bytes = std::fs::read(path).ok()?;
    let persisted: PersistedRecoveryFailure = serde_json::from_slice(&bytes).ok()?;
    (persisted.config_fingerprint == service_config_fingerprint(cfg)).then_some(persisted)
}

fn write_recovery_failure(
    cfg: &BuildServiceConfig,
    templates: &Templates,
    consecutive_failures: u32,
    diagnosis: &str,
) -> Result<(), String> {
    let Some(path) = recovery_failure_path(cfg, templates) else {
        return Ok(());
    };
    let parent = path
        .parent()
        .ok_or_else(|| "recovery failure path has no parent".to_string())?;
    std::fs::create_dir_all(parent).map_err(|e| format!("create recovery state dir: {e}"))?;
    let record = PersistedRecoveryFailure {
        config_fingerprint: service_config_fingerprint(cfg),
        consecutive_failures,
        diagnosis: bounded_tail(diagnosis),
    };
    let bytes = serde_json::to_vec(&record).map_err(|e| format!("encode recovery state: {e}"))?;
    let temporary = path.with_extension("json.tmp");
    std::fs::write(&temporary, bytes).map_err(|e| format!("write recovery state: {e}"))?;
    std::fs::rename(&temporary, &path).map_err(|e| format!("commit recovery state: {e}"))
}

fn clear_recovery_failure(cfg: &BuildServiceConfig, templates: &Templates) {
    if let Some(path) = recovery_failure_path(cfg, templates) {
        if let Err(error) = std::fs::remove_file(path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                log::warn!("clear build service recovery state: {error}");
            }
        }
    }
}

fn may_launch_service(
    cfg: &BuildServiceConfig,
    templates: &Templates,
    runner_is_confined: bool,
) -> bool {
    let _ = (cfg, templates);
    !runner_is_confined
}

const NO_SERVICE_SANDBOX: &str =
    "this host has no service sandbox, so builds compile uncached by design";

const LANDLOCK_CANNOT_CONFINE_A_COMPILE_CACHE: &str = "Linux Landlock cannot confine a compile cache to each managed root's target/ trees, so no daemon runs here and builds compile uncached by design";

pub(super) fn service_sandbox_unsupported() -> Option<&'static str> {
    if !sandbox::is_available() {
        Some(NO_SERVICE_SANDBOX)
    } else if sandbox::glob_write_grants_unenforceable().is_some() {
        Some(LANDLOCK_CANNOT_CONFINE_A_COMPILE_CACHE)
    } else {
        None
    }
}

fn warn_unsupported_services_once(reason: &str, services: &HashMap<String, BuildServiceConfig>) {
    static WARNED: std::sync::Once = std::sync::Once::new();
    let mut enabled: Vec<&str> = services
        .iter()
        .filter(|(_, cfg)| cfg.enabled)
        .map(|(name, _)| name.as_str())
        .collect();
    if enabled.is_empty() {
        return;
    }
    enabled.sort_unstable();
    WARNED.call_once(|| {
        log::warn!(
            "build services [{}] are not launched: {reason}",
            enabled.join(", ")
        );
    });
}

fn build_service_spawn_config(
    cfg: &BuildServiceConfig,
    templates: &Templates,
    roots: &[PathBuf],
    deny_read: Vec<PathBuf>,
) -> Option<SpawnConfig> {
    let start = cfg.expanded_start(templates);
    let (program, args) = start.split_first()?;
    let write_globs = cfg.launch_grant(templates, roots);
    let state_dir = cfg
        .expanded_state_dir(templates)
        .unwrap_or_else(|| templates.cairn_home.clone());

    let confinement = sandbox::Confinement::Fenced(SandboxPolicy::for_service(
        &state_dir,
        &write_globs,
        deny_read,
    ));
    let mut config = SpawnConfig::new(program)
        .args(args.iter().cloned())
        // WHY: Never inherit the runner's cwd: the installed app directory is replaced during
        // rebuilds and build-slot directories are reclaimed, either of which leaves rustc unable to
        // resolve the daemon's working directory.
        .cwd(&state_dir.to_string_lossy())
        .confinement(confinement);
    config.capture_stdout = false;
    config.capture_stderr = false;
    for (k, v) in cfg.expanded_env(templates) {
        config = config.env(&k, &v);
    }
    for (k, v) in cfg.expanded_launch_env(templates) {
        config = config.env(&k, &v);
    }
    Some(config)
}

const DAEMON_TEMP_ENV: [&str; 3] = ["TMPDIR", "TMP", "TEMP"];

fn daemon_temp_dirs(cfg: &BuildServiceConfig, templates: &Templates) -> Vec<PathBuf> {
    let launch_env = cfg.expanded_launch_env(templates);
    let mut dirs: Vec<PathBuf> = Vec::new();
    for key in DAEMON_TEMP_ENV {
        if let Some(dir) = launch_env.get(key).map(PathBuf::from) {
            if !dirs.contains(&dir) {
                dirs.push(dir);
            }
        }
    }
    dirs
}

// WHY: The daemon keeps its pinned temp directories for life, and sccache aborts a compile outright
// when that path is missing, so they must exist before the process does.
fn launch_service(
    spawner: &dyn ProcessSpawner,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    roots: &[PathBuf],
    deny_read: Vec<PathBuf>,
) -> Result<Box<dyn ChildProcess>, String> {
    let config = build_service_spawn_config(cfg, templates, roots, deny_read)
        .ok_or_else(|| "build service has an empty start command".to_string())?;
    for dir in daemon_temp_dirs(cfg, templates) {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            log::warn!("create build service temp dir {dir:?}: {e}");
        }
    }
    spawner.spawn(config)
}

const DAEMON_GRANT_FILE: &str = ".cairn-daemon-grant.json";

const GRANT_ROOTS_DIR: &str = "grant-roots";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DaemonGrantRecord {
    pub(crate) pid: u32,
    pub(crate) start_token: String,
    pub(crate) launch_fingerprint: LaunchFingerprint,
    pub(crate) roots: Vec<String>,
    pub(crate) write_globs: Vec<String>,
    pub(crate) launcher_cairn_home: String,
    pub(crate) launched_at_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct RootRegistration {
    cairn_home: String,
    roots: Vec<String>,
    runner_pid: u32,
    runner_start_token: Option<String>,
    updated_at_unix_ms: u64,
}

fn grant_state_dir(cfg: &BuildServiceConfig, templates: &Templates, name: &str) -> PathBuf {
    cfg.expanded_state_dir(templates).unwrap_or_else(|| {
        templates
            .home
            .join(".cache")
            .join(format!("cairn-build-service-{name}"))
    })
}

fn root_strings(roots: &[PathBuf]) -> Vec<String> {
    roots
        .iter()
        .map(|root| root.display().to_string())
        .collect()
}

fn write_json_atomically<T: serde::Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| format!("{} has no parent", path.display()))?;
    std::fs::create_dir_all(parent).map_err(|e| format!("create {}: {e}", parent.display()))?;
    let bytes = serde_json::to_vec_pretty(value).map_err(|e| format!("encode: {e}"))?;
    let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
    std::fs::write(&temporary, bytes).map_err(|e| format!("write {}: {e}", temporary.display()))?;
    std::fs::rename(&temporary, path).map_err(|e| {
        let _ = std::fs::remove_file(&temporary);
        format!("commit {}: {e}", path.display())
    })
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_slice(&std::fs::read(path).ok()?).ok()
}

fn read_grant_record(dir: &Path) -> Option<DaemonGrantRecord> {
    read_json(&dir.join(DAEMON_GRANT_FILE))
}

fn write_grant_record(dir: &Path, record: &DaemonGrantRecord) -> Result<(), String> {
    write_json_atomically(&dir.join(DAEMON_GRANT_FILE), record)
}

fn registration_path(dir: &Path, cairn_home: &Path) -> PathBuf {
    let digest = Sha256::digest(cairn_home.to_string_lossy().as_bytes());
    let key: String = digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    dir.join(GRANT_ROOTS_DIR).join(format!("{key}.json"))
}

fn register_runner_roots(
    dir: &Path,
    templates: &Templates,
    roots: &[String],
) -> Result<(), String> {
    let path = registration_path(dir, &templates.cairn_home);
    let cairn_home = templates.cairn_home.display().to_string();
    let runner_pid = std::process::id();
    let runner_start_token = cairn_common::process_identity::process_start_token(runner_pid);
    let unchanged = read_json::<RootRegistration>(&path).is_some_and(|current| {
        current.cairn_home == cairn_home
            && current.roots == roots
            && current.runner_pid == runner_pid
            && current.runner_start_token == runner_start_token
    });
    if unchanged {
        return Ok(());
    }
    write_json_atomically(
        &path,
        &RootRegistration {
            cairn_home,
            roots: roots.to_vec(),
            runner_pid,
            runner_start_token,
            updated_at_unix_ms: unix_ms(),
        },
    )
}

fn registered_runner_gone(registration: &RootRegistration) -> bool {
    match &registration.runner_start_token {
        Some(token) => {
            cairn_common::process_identity::process_presence(registration.runner_pid, token)
                .is_gone()
        }
        None => !cairn_common::process_identity::process_is_alive(registration.runner_pid),
    }
}

fn live_registered_roots(dir: &Path, own: &[String]) -> Vec<String> {
    let mut others: Vec<String> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(dir.join(GRANT_ROOTS_DIR)) {
        for path in entries.flatten().map(|entry| entry.path()) {
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let Some(registration) = read_json::<RootRegistration>(&path) else {
                continue;
            };
            if registered_runner_gone(&registration) {
                log::debug!(
                    "pruning the build-service root registration of {} (runner pid {} is gone)",
                    registration.cairn_home,
                    registration.runner_pid
                );
                let _ = std::fs::remove_file(&path);
                continue;
            }
            others.extend(registration.roots);
        }
    }
    others.sort();
    let mut roots = own.to_vec();
    for root in others {
        if !roots.contains(&root) {
            roots.push(root);
        }
    }
    roots
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GrantVerdict {
    Covered(DaemonGrantRecord),
    Stale(GrantStale),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GrantStale {
    pub(crate) reason: String,
    pub(crate) record: Option<DaemonGrantRecord>,
}

fn running_grant_verdict(
    control: &dyn ListenerProcessControl,
    addr: &str,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    dir: &Path,
) -> GrantVerdict {
    let stale = |reason: String, record: Option<DaemonGrantRecord>| {
        GrantVerdict::Stale(GrantStale { reason, record })
    };
    let listener = match control.listener(addr) {
        Ok(Some(listener)) => listener,
        Ok(None) => {
            return stale(
                format!("launch grant changed (no listener on {addr} could be identified)"),
                None,
            )
        }
        Err(e) => {
            return stale(
                format!(
                    "launch grant changed (the listener on {addr} could not be identified: {e})"
                ),
                None,
            )
        }
    };
    let Some(record) = read_grant_record(dir) else {
        return stale("launch grant changed (no grant record)".to_string(), None);
    };
    let token = control.start_token(listener.pid);
    if record.pid != listener.pid || token.as_deref() != Some(record.start_token.as_str()) {
        return stale(
            format!(
                "launch grant changed (the grant record describes pid {} started {}, not the listening pid {} started {})",
                record.pid,
                record.start_token,
                listener.pid,
                token.as_deref().unwrap_or("at an unreadable time")
            ),
            None,
        );
    }
    let own = root_strings(&managed_build_roots(templates));
    if let Some(missing) = own.iter().find(|root| !record.roots.contains(root)) {
        let reason = format!("launch grant changed (missing root {missing})");
        return stale(reason, Some(record));
    }
    if record.launcher_cairn_home == templates.cairn_home.display().to_string() {
        let changed = cfg
            .launch_fingerprint(templates)
            .changed_parts(&record.launch_fingerprint);
        if !changed.is_empty() {
            let reason = format!("launch fingerprint changed ({})", changed.join(", "));
            return stale(reason, Some(record));
        }
    }
    GrantVerdict::Covered(record)
}

struct LaunchGrant<'a> {
    dir: &'a Path,
    roots: &'a [PathBuf],
    condemned: Option<&'a (u32, String)>,
}

fn adoption_refusal(
    control: &dyn ListenerProcessControl,
    addr: &str,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    grant: &LaunchGrant<'_>,
) -> Option<String> {
    match running_grant_verdict(control, addr, cfg, templates, grant.dir) {
        GrantVerdict::Covered(record) => grant
            .condemned
            .filter(|(pid, token)| *pid == record.pid && *token == record.start_token)
            .map(|_| {
                format!(
                    "listener pid {} is the incarnation already proven unable to serve",
                    record.pid
                )
            }),
        GrantVerdict::Stale(stale) => Some(stale.reason),
    }
}

fn command_probe_ok(cmd: &[String]) -> bool {
    let Some((prog, args)) = cmd.split_first() else {
        return false;
    };
    cairn_platform::process::observed_output(crate::env::command(prog).args(args))
        .map(|o| o.status.success())
        .unwrap_or(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServiceHealth {
    Healthy,
    Wedged,
    Down,
}

// WHY: sccache's protocol has no per-request timeout, so a wedged daemon accepts a connect and then
// blocks the request forever; the round-trip deadline is enforced here because a shell `timeout` is
// absent on macOS.
fn probe_service(
    spawner: &dyn ProcessSpawner,
    probe: &ReadyProbe,
    env: &HashMap<String, String>,
    deadline: Duration,
) -> ServiceObservation {
    let live = match (&probe.tcp, &probe.command) {
        (Some(addr), _) => tcp_reachable(addr),
        (None, Some(cmd)) => command_probe_ok(cmd),
        (None, None) => true,
    };
    if !live {
        return ServiceObservation {
            health: ServiceHealth::Down,
            round_trip: None,
            unfit: None,
            grant: None,
        };
    }
    let Some(cmd) = &probe.round_trip else {
        return ServiceObservation {
            health: ServiceHealth::Healthy,
            round_trip: None,
            unfit: None,
            grant: None,
        };
    };
    let round_trip = run_round_trip(spawner, cmd, env, deadline);
    ServiceObservation {
        health: if round_trip.healthy() {
            ServiceHealth::Healthy
        } else {
            ServiceHealth::Wedged
        },
        round_trip: Some(round_trip),
        unfit: None,
        grant: None,
    }
}

fn probe_health(
    spawner: &dyn ProcessSpawner,
    probe: &ReadyProbe,
    env: &HashMap<String, String>,
    deadline: Duration,
) -> ServiceHealth {
    probe_service(spawner, probe, env, deadline).health
}

#[derive(Debug)]
pub(crate) struct ServiceObservation {
    pub(crate) health: ServiceHealth,
    pub(crate) round_trip: Option<RoundTrip>,
    pub(crate) unfit: Option<String>,
    pub(crate) grant: Option<GrantVerdict>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RoundTripOutcome {
    Exited { success: bool, code: Option<i32> },
    TimedOut,
    Unrunnable,
}

#[derive(Debug, Clone)]
pub(crate) struct RoundTrip {
    pub(crate) outcome: RoundTripOutcome,
    pub(crate) elapsed: Duration,
    pub(crate) stdout: String,
    pub(crate) diagnostic: String,
}

impl RoundTrip {
    fn healthy(&self) -> bool {
        matches!(self.outcome, RoundTripOutcome::Exited { success: true, .. })
    }

    fn summary(&self) -> String {
        let ms = self.elapsed.as_millis();
        let what = match &self.outcome {
            RoundTripOutcome::Exited { success: true, .. } => "answered".to_string(),
            RoundTripOutcome::Exited { code, .. } => match code {
                Some(code) => format!("failed with status {code}"),
                None => "failed without a status".to_string(),
            },
            RoundTripOutcome::TimedOut => "never answered (killed at the deadline)".to_string(),
            RoundTripOutcome::Unrunnable => "could not be run".to_string(),
        };
        if self.diagnostic.trim().is_empty() {
            format!("health round trip {what} in {ms} ms")
        } else {
            format!(
                "health round trip {what} in {ms} ms: {}",
                self.diagnostic.trim()
            )
        }
    }
}

// WHY: `sccache --show-stats` can block writing its report when nobody reads it: undrained, 11 of
// 20 probes hit a 6 s deadline, drained concurrently none did. The daemon-only launch env is
// excluded because `SCCACHE_START_SERVER` makes `--show-stats` refuse to run.
fn run_round_trip(
    spawner: &dyn ProcessSpawner,
    cmd: &[String],
    env: &HashMap<String, String>,
    deadline: Duration,
) -> RoundTrip {
    let started = std::time::Instant::now();
    let Some((program, args)) = cmd.split_first() else {
        return RoundTrip {
            outcome: RoundTripOutcome::Exited {
                success: true,
                code: Some(0),
            },
            elapsed: Duration::ZERO,
            stdout: String::new(),
            diagnostic: String::new(),
        };
    };
    let mut config = SpawnConfig::new(program).args(args.iter().cloned());
    config.capture_stdout = true;
    config.capture_stderr = true;
    for (k, v) in env {
        config = config.env(k, v);
    }
    let mut child = match spawner.spawn(config) {
        Ok(child) => child,
        Err(e) => {
            log::debug!("health round-trip spawn failed: {e}");
            return RoundTrip {
                outcome: RoundTripOutcome::Unrunnable,
                elapsed: started.elapsed(),
                stdout: String::new(),
                diagnostic: bounded_tail(&e),
            };
        }
    };
    let stdout_drain = child.take_stdout().map(drain_in_background);
    let stderr_drain = child.take_stderr().map(drain_in_background);
    let mut wait_error = String::new();
    let outcome = loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                break RoundTripOutcome::Exited {
                    success: status.success(),
                    code: status.code(),
                }
            }
            Ok(None) => {
                if started.elapsed() >= deadline {
                    let _ = child.kill();
                    break RoundTripOutcome::TimedOut;
                }
                std::thread::sleep(HEALTH_POLL_INTERVAL);
            }
            Err(e) => {
                wait_error = e.to_string();
                break RoundTripOutcome::Unrunnable;
            }
        }
    };
    let elapsed = started.elapsed();
    let stdout = collect_drained(stdout_drain);
    let stderr = collect_drained(stderr_drain);
    let diagnostic = if wait_error.is_empty() {
        bounded_tail(&stderr)
    } else {
        bounded_tail(&format!("{wait_error}; {stderr}"))
    };
    RoundTrip {
        outcome,
        elapsed,
        stdout,
        diagnostic,
    }
}

fn drain_in_background(
    stream: Box<dyn std::io::BufRead + Send>,
) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        let mut buffer = Vec::new();
        let _ = stream.take(PROBE_OUTPUT_BYTES).read_to_end(&mut buffer);
        String::from_utf8_lossy(&buffer).into_owned()
    })
}

fn collect_drained(drain: Option<std::thread::JoinHandle<String>>) -> String {
    drain
        .map(|handle| handle.join().unwrap_or_default())
        .unwrap_or_default()
}

fn bounded_tail(text: &str) -> String {
    let trimmed = text.trim();
    if trimmed.len() <= DIAGNOSTIC_BYTES {
        return trimmed.to_string();
    }
    let mut start = trimmed.len() - DIAGNOSTIC_BYTES;
    while start < trimmed.len() && !trimmed.is_char_boundary(start) {
        start += 1;
    }
    format!("\u{2026}{}", &trimmed[start..])
}

fn describe_exit(status: &std::process::ExitStatus) -> String {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return format!("killed by signal {signal}");
        }
    }
    match status.code() {
        Some(code) => format!("exited with status {code}"),
        None => "exited without a status".to_string(),
    }
}

fn reap_child_briefly(child: &mut dyn ChildProcess) {
    let start = std::time::Instant::now();
    while start.elapsed() < CHILD_REAP_TIMEOUT {
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => break,
            Ok(None) => std::thread::sleep(HEALTH_POLL_INTERVAL),
        }
    }
}

fn any_tcp_endpoint_reachable(addrs: impl IntoIterator<Item = std::net::SocketAddr>) -> bool {
    addrs
        .into_iter()
        .any(|addr| TcpStream::connect_timeout(&addr, TCP_PROBE_TIMEOUT).is_ok())
}

fn tcp_reachable(addr: &str) -> bool {
    addr.to_socket_addrs()
        .map(any_tcp_endpoint_reachable)
        .unwrap_or(false)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ListenerProcess {
    pid: u32,
    executable: PathBuf,
}

trait ListenerProcessControl: Send + Sync {
    fn listener(&self, addr: &str) -> Result<Option<ListenerProcess>, String>;
    fn terminate(&self, pid: u32) -> Result<(), String>;
    fn environ(&self, pid: u32) -> Result<HashMap<String, String>, String>;
    fn start_token(&self, pid: u32) -> Option<String>;
}

struct OsListenerProcessControl;

impl ListenerProcessControl for OsListenerProcessControl {
    fn start_token(&self, pid: u32) -> Option<String> {
        cairn_common::process_identity::process_start_token(pid)
    }

    fn listener(&self, addr: &str) -> Result<Option<ListenerProcess>, String> {
        let resolved: Vec<_> = addr
            .to_socket_addrs()
            .map_err(|e| format!("resolve TCP address '{addr}': {e}"))?
            .collect();
        let port = resolved
            .first()
            .map(|addr| addr.port().to_string())
            .ok_or_else(|| format!("TCP address '{addr}' resolved to no endpoints"))?;
        let endpoints: Vec<String> = resolved.iter().map(ToString::to_string).collect();
        let output = cairn_platform::process::observed_output(crate::env::command("lsof").args([
            "-nP",
            &format!("-iTCP:{port}"),
            "-sTCP:LISTEN",
            "-Fpn",
        ]))
        .map_err(|e| format!("inspect listener on {addr}: {e}"))?;
        if !output.status.success() && output.stdout.is_empty() {
            return Ok(None);
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        let Some(pid) = listener_pid_from_lsof(&stdout, &endpoints)? else {
            return Ok(None);
        };
        let executable = process_executable(pid)?;
        Ok(Some(ListenerProcess { pid, executable }))
    }

    fn environ(&self, pid: u32) -> Result<HashMap<String, String>, String> {
        process_environ(pid)
    }

    fn terminate(&self, pid: u32) -> Result<(), String> {
        #[cfg(unix)]
        {
            nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(pid as i32),
                nix::sys::signal::Signal::SIGKILL,
            )
            .map_err(|e| format!("terminate listener pid {pid}: {e}"))?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
            Err("listener termination is unsupported on this platform".to_string())
        }
    }
}

fn listener_pid_from_lsof(output: &str, endpoints: &[String]) -> Result<Option<u32>, String> {
    let mut current_pid = None;
    let mut matches = Vec::new();
    for line in output.lines() {
        if let Some(pid) = line
            .strip_prefix('p')
            .and_then(|pid| pid.parse::<u32>().ok())
        {
            current_pid = Some(pid);
            continue;
        }
        let Some(name) = line.strip_prefix('n') else {
            continue;
        };
        let endpoint = name
            .strip_prefix("TCP ")
            .unwrap_or(name)
            .strip_suffix(" (LISTEN)")
            .unwrap_or(name);
        if endpoints.iter().any(|expected| expected == endpoint) {
            if let Some(pid) = current_pid {
                matches.push(pid);
            }
        }
    }
    matches.sort_unstable();
    matches.dedup();
    match matches.as_slice() {
        [] => Ok(None),
        [pid] => Ok(Some(*pid)),
        _ => Err(format!(
            "multiple listener processes matched configured endpoints {}: {:?}",
            endpoints.join(", "),
            matches
        )),
    }
}

fn parse_env_assignment(token: &str) -> Option<(String, String)> {
    let (key, value) = token.split_once('=')?;
    let portable = !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    portable.then(|| (key.to_string(), value.to_string()))
}

#[cfg(target_os = "linux")]
fn process_environ(pid: u32) -> Result<HashMap<String, String>, String> {
    let raw = std::fs::read(format!("/proc/{pid}/environ"))
        .map_err(|e| format!("read environment for listener pid {pid}: {e}"))?;
    Ok(String::from_utf8_lossy(&raw)
        .split('\0')
        .filter_map(parse_env_assignment)
        .collect())
}

// WHY: BSD `ps` prints the command line and environment as one whitespace-joined blob, so a value
// containing a space is truncated; consumers act only on what they can positively confirm.
#[cfg(not(target_os = "linux"))]
fn process_environ(pid: u32) -> Result<HashMap<String, String>, String> {
    let output = cairn_platform::process::observed_output(crate::env::command("ps").args([
        "eww",
        "-p",
        &pid.to_string(),
        "-o",
        "command=",
    ]))
    .map_err(|e| format!("read environment for listener pid {pid}: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "read environment for listener pid {pid}: ps failed"
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .filter_map(parse_env_assignment)
        .collect())
}

// WHY: A daemon whose launch temp directory was reclaimed still answers health round trips but
// fails every compile with `Failed to create temp dir`, which also suppresses the client wrapper's
// fallback.
fn listener_temp_dir_live(control: &dyn ListenerProcessControl, addr: &str) -> bool {
    let listener = match control.listener(addr) {
        Ok(Some(listener)) => listener,
        Ok(None) => return true,
        Err(e) => {
            log::debug!("inspect listener on {addr}: {e}");
            return true;
        }
    };
    let environ = match control.environ(listener.pid) {
        Ok(environ) => environ,
        Err(e) => {
            log::debug!("{e}");
            return true;
        }
    };
    DAEMON_TEMP_ENV.iter().all(|key| match environ.get(*key) {
        Some(dir) if dir.starts_with('/') => {
            let live = Path::new(dir).is_dir();
            if !live {
                log::warn!(
                    "listener pid {} on {addr} holds a {key} that no longer exists: {dir}",
                    listener.pid
                );
            }
            live
        }
        _ => true,
    })
}

const ADOPTION_ENV_KEYS: [&str; 5] = [
    "SCCACHE_DIR",
    "SCCACHE_SERVER_PORT",
    "TMPDIR",
    "TMP",
    "TEMP",
];

fn listener_environment_mismatch(
    control: &dyn ListenerProcessControl,
    addr: &str,
    cfg: &BuildServiceConfig,
    templates: &Templates,
) -> Option<String> {
    let listener = control.listener(addr).ok().flatten()?;
    let observed = control.environ(listener.pid).ok()?;
    let mut expected = cfg.expanded_env(templates);
    expected.extend(cfg.expanded_launch_env(templates));
    ADOPTION_ENV_KEYS.iter().find_map(|key| {
        let expected = expected.get(*key)?;
        let observed = observed.get(*key)?;
        (observed != expected).then(|| {
            format!(
                "listener pid {} at {} has {key}={observed:?}, expected {expected:?}",
                listener.pid,
                listener.executable.display()
            )
        })
    })
}

fn capability_probe_dir(root: &Path) -> PathBuf {
    root.join(".compile-cache-probe").join("target")
}

const CAPABILITY_PROBE_DEADLINE: Duration = Duration::from_secs(60);

const PROBE_RETRY_MIN: Duration = Duration::from_secs(60);
const PROBE_RETRY_MAX: Duration = Duration::from_secs(30 * 60);

fn probe_retry_after(attempts: u32) -> Duration {
    PROBE_RETRY_MIN
        .saturating_mul(1u32 << attempts.saturating_sub(1).min(5))
        .min(PROBE_RETRY_MAX)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RootFitness {
    Proven,
    Unfit { summary: String, detail: String },
    Inconclusive(String),
}

#[derive(Debug, Default)]
struct FitnessReport {
    roots: BTreeMap<String, RootFitness>,
    daemon_unfit: Option<String>,
}

enum HitLeg {
    Served,
    Failed(String),
}

fn probe_nonce() -> String {
    static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let sequence = SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{}_{}_{sequence}", unix_ms(), std::process::id())
}

fn unfit_summary(attempt: &RoundTrip) -> String {
    if attempt.diagnostic.contains("Operation not permitted") {
        "write refused".to_string()
    } else {
        "compile failed".to_string()
    }
}

fn probe_daemon_fitness(
    spawner: &dyn ProcessSpawner,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    env: &HashMap<String, String>,
    roots: &[String],
    deadline: Duration,
) -> FitnessReport {
    let mut report = FitnessReport::default();
    let Some(client) = cfg.expanded_start(templates).into_iter().next() else {
        return report;
    };
    let mut probe_env = env.clone();
    probe_env.insert("CARGO_INCREMENTAL".to_string(), "0".to_string());
    let mut hit_settled = false;
    for root in roots {
        let (fitness, hit) = probe_root(
            spawner,
            &client,
            Path::new(root),
            &probe_env,
            deadline,
            !hit_settled,
        );
        match hit {
            Some(HitLeg::Served) => hit_settled = true,
            Some(HitLeg::Failed(reason)) => {
                hit_settled = true;
                report.daemon_unfit = Some(reason);
            }
            None => {}
        }
        report.roots.insert(root.clone(), fitness);
    }
    report
}

// WHY: sccache refuses an incremental invocation with exit 1 before running anything, so
// `CARGO_INCREMENTAL=0` is set explicitly. A probe still running at the deadline proves nothing:
// the daemon runs one compile per core and queues the probe behind the machine's builds.
fn probe_root(
    spawner: &dyn ProcessSpawner,
    client: &str,
    root: &Path,
    env: &HashMap<String, String>,
    deadline: Duration,
    with_hit: bool,
) -> (RootFitness, Option<HitLeg>) {
    let dir = capability_probe_dir(root);
    if let Err(e) = std::fs::create_dir_all(&dir) {
        return (
            RootFitness::Inconclusive(format!("could not create {}: {e}", dir.display())),
            None,
        );
    }
    let nonce = probe_nonce();
    let source = dir.join(format!("probe_{nonce}.rs"));
    if let Err(e) = std::fs::write(&source, format!("pub const PROBE: &str = \"{nonce}\";\n")) {
        return (
            RootFitness::Inconclusive(format!("could not write {}: {e}", source.display())),
            None,
        );
    }

    let out = dir.join(format!("out_{nonce}"));
    let cleanup = || {
        let _ = std::fs::remove_file(&source);
        let _ = std::fs::remove_dir_all(&out);
    };
    if let Err(e) = std::fs::create_dir_all(&out) {
        cleanup();
        return (
            RootFitness::Inconclusive(format!("could not create {}: {e}", out.display())),
            None,
        );
    }

    let rustc_args: Vec<String> = [
        "--crate-name",
        "cairn_compile_cache_probe",
        "--edition=2021",
        "--crate-type",
        "rlib",
        "--emit=dep-info,metadata,link",
        "-C",
        "debuginfo=0",
        "--out-dir",
    ]
    .iter()
    .map(|s| s.to_string())
    .chain([out.to_string_lossy().to_string()])
    .chain([source.to_string_lossy().to_string()])
    .collect();

    let mut through_daemon = vec![client.to_string(), "rustc".to_string()];
    through_daemon.extend(rustc_args.iter().cloned());
    let direct_control = || {
        let mut directly = vec!["rustc".to_string()];
        directly.extend(rustc_args.iter().cloned());
        run_round_trip(spawner, &directly, &HashMap::new(), deadline)
    };
    let queued = |attempt: &RoundTrip| {
        RootFitness::Inconclusive(format!(
            "the daemon had not finished a trivial compile when the probe gave up, which on a \
             busy machine is a queue ({})",
            attempt.summary()
        ))
    };
    let toolchain = |control: &RoundTrip| {
        RootFitness::Inconclusive(format!(
            "rustc could not compile the probe source directly either ({})",
            control.summary()
        ))
    };

    let miss = run_round_trip(spawner, &through_daemon, env, deadline);
    if !miss.healthy() {
        if miss.outcome == RoundTripOutcome::TimedOut {
            cleanup();
            return (queued(&miss), None);
        }
        let control = direct_control();
        cleanup();
        if !control.healthy() {
            return (toolchain(&control), None);
        }
        return (
            RootFitness::Unfit {
                summary: unfit_summary(&miss),
                detail: format!(
                    "the daemon could not compile a trivially valid crate into {}, which rustc \
                     compiled directly without complaint: {}",
                    out.display(),
                    miss.summary()
                ),
            },
            None,
        );
    }
    if !with_hit {
        cleanup();
        return (RootFitness::Proven, None);
    }
    let hit = run_round_trip(spawner, &through_daemon, env, deadline);
    if hit.healthy() {
        cleanup();
        return (RootFitness::Proven, Some(HitLeg::Served));
    }
    if hit.outcome == RoundTripOutcome::TimedOut {
        cleanup();
        return (queued(&hit), None);
    }
    let control = direct_control();
    cleanup();
    if !control.healthy() {
        return (toolchain(&control), None);
    }
    (
        RootFitness::Proven,
        Some(HitLeg::Failed(format!(
            "the daemon could not serve the cache entry it had just written into {}, which rustc \
             compiled directly without complaint — so the compile cache is failing work it \
             accepts rather than serving it: {}",
            out.display(),
            hit.summary()
        ))),
    )
}

#[derive(Clone, Copy)]
struct GrantContext<'a> {
    cfg: &'a BuildServiceConfig,
    templates: &'a Templates,
    dir: &'a Path,
}

fn assess_service(
    spawner: &dyn ProcessSpawner,
    control: &dyn ListenerProcessControl,
    probe: &ReadyProbe,
    env: &HashMap<String, String>,
    deadline: Duration,
    grant: Option<GrantContext<'_>>,
) -> ServiceObservation {
    let mut observation = probe_service(spawner, probe, env, deadline);
    if observation.health != ServiceHealth::Healthy {
        return observation;
    }
    let Some(addr) = probe.tcp.as_deref() else {
        return observation;
    };
    if !listener_temp_dir_live(control, addr) {
        observation.health = ServiceHealth::Wedged;
        return observation;
    }
    if let Some(context) = grant {
        observation.grant = Some(running_grant_verdict(
            control,
            addr,
            context.cfg,
            context.templates,
            context.dir,
        ));
    }
    observation
}

fn assess_health(
    spawner: &dyn ProcessSpawner,
    control: &dyn ListenerProcessControl,
    probe: &ReadyProbe,
    env: &HashMap<String, String>,
    deadline: Duration,
) -> ServiceHealth {
    assess_service(spawner, control, probe, env, deadline, None).health
}

#[cfg(target_os = "linux")]
fn process_executable(pid: u32) -> Result<PathBuf, String> {
    std::fs::read_link(format!("/proc/{pid}/exe"))
        .map_err(|e| format!("resolve executable for listener pid {pid}: {e}"))
}

#[cfg(not(target_os = "linux"))]
fn process_executable(pid: u32) -> Result<PathBuf, String> {
    let output = cairn_platform::process::observed_output(crate::env::command("ps").args([
        "-p",
        &pid.to_string(),
        "-o",
        "comm=",
    ]))
    .map_err(|e| format!("resolve executable for listener pid {pid}: {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "resolve executable for listener pid {pid}: ps failed"
        ));
    }
    let executable = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if executable.is_empty() {
        return Err(format!(
            "resolve executable for listener pid {pid}: empty path"
        ));
    }
    Ok(PathBuf::from(executable))
}

fn expected_service_executable(cfg: &BuildServiceConfig, templates: &Templates) -> Option<PathBuf> {
    let program = cfg.expanded_start(templates).into_iter().next()?;
    let path = PathBuf::from(&program);
    let resolved = if path.is_absolute() {
        path
    } else {
        PathBuf::from(crate::env::find_binary(&program).ok()?)
    };
    Some(std::fs::canonicalize(&resolved).unwrap_or(resolved))
}

// WHY: cairn-workspace-hack enables serde_json's `preserve_order`, so `Value::Object` keeps the
// hash-map iteration order of `env` and `launchEnv`, which differs between loads.
fn service_config_fingerprint(cfg: &BuildServiceConfig) -> String {
    fn sorted(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut entries: Vec<(String, serde_json::Value)> = map.into_iter().collect();
                entries.sort_by(|(left, _), (right, _)| left.cmp(right));
                serde_json::Value::Object(
                    entries
                        .into_iter()
                        .map(|(key, value)| (key, sorted(value)))
                        .collect(),
                )
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(sorted).collect())
            }
            other => other,
        }
    }
    serde_json::to_value(cfg)
        .map(|value| sorted(value).to_string())
        .unwrap_or_else(|_| format!("{cfg:?}"))
}

// WHY: On macOS `ps -o comm=` reports the name a process was invoked with, so a bare-invoked
// `sccache` can never canonicalize to the launch path; a bare name is compared on its file name
// alone.
fn same_executable(actual: &Path, expected: &Path) -> bool {
    if actual.is_absolute() {
        let actual = std::fs::canonicalize(actual).unwrap_or_else(|_| actual.to_path_buf());
        let expected = std::fs::canonicalize(expected).unwrap_or_else(|_| expected.to_path_buf());
        return actual == expected;
    }
    let bare = actual
        .parent()
        .is_none_or(|parent| parent.as_os_str().is_empty());
    bare && actual.file_name().is_some() && actual.file_name() == expected.file_name()
}

fn parse_cache_stats(report: &str) -> Option<CompileCacheStats> {
    let fields: HashMap<&str, &str> = report.lines().filter_map(split_stats_line).collect();
    let count = |label: &str| {
        fields
            .get(label)
            .and_then(|value| value.trim().parse::<u64>().ok())
    };
    Some(CompileCacheStats {
        compile_requests: count("Compile requests")?,
        cache_hits: count("Cache hits").unwrap_or(0),
        cache_misses: count("Cache misses").unwrap_or(0),
        // WHY: sccache releases have changed which spelling they emit, and a missing label reads as
        // zero.
        non_cacheable: count("Non-cacheable calls").unwrap_or(0)
            + count("Non-cacheable compilations").unwrap_or(0),
        cache_errors: count("Cache read errors").unwrap_or(0)
            + count("Cache write errors").unwrap_or(0)
            + count("Cache errors").unwrap_or(0),
        // WHY: sccache's `Compilations` counts only the compiles that succeeded.
        compiles_executed: count("Compile requests executed").unwrap_or(0),
        compilations: count("Compilations").unwrap_or(0),
        compile_failures: count("Compilation failures").unwrap_or(0),
        cache_size_bytes: fields
            .get("Cache size")
            .and_then(|value| parse_bytes(value)),
        max_cache_size_bytes: fields
            .get("Max cache size")
            .and_then(|value| parse_bytes(value)),
    })
}

fn split_stats_line(line: &str) -> Option<(&str, &str)> {
    let split = line.find("  ")?;
    let label = line[..split].trim();
    let value = line[split..].trim();
    (!label.is_empty() && !value.is_empty()).then_some((label, value))
}

fn parse_bytes(value: &str) -> Option<u64> {
    let mut parts = value.split_whitespace();
    let amount: f64 = parts.next()?.parse().ok()?;
    if !amount.is_finite() || amount < 0.0 {
        return None;
    }
    let scale: u64 = match parts.next().unwrap_or("B") {
        "B" | "bytes" | "byte" => 1,
        "KiB" => 1 << 10,
        "MiB" => 1 << 20,
        "GiB" => 1 << 30,
        "TiB" => 1 << 40,
        "kB" => 1_000,
        "MB" => 1_000_000,
        "GB" => 1_000_000_000,
        "TB" => 1_000_000_000_000,
        _ => return None,
    };
    Some((amount * scale as f64) as u64)
}

// WHY: Several runners on one machine supervise the same daemon, and without jitter their retries
// converge into a synchronized launch storm.
fn restart_backoff(consecutive_failures: u32, jitter: f64) -> Duration {
    let steps = consecutive_failures.saturating_sub(1).min(8);
    let base = RESTART_BACKOFF_MIN
        .saturating_mul(1u32 << steps)
        .min(RESTART_BACKOFF_MAX);
    let spread = if jitter.is_finite() {
        jitter.clamp(0.0, 1.0)
    } else {
        0.0
    };
    base.mul_f64(1.0 + spread * 0.5)
}

fn clock_jitter() -> f64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.subsec_nanos())
        .unwrap_or(0);
    f64::from(nanos % 1_000) / 1_000.0
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_millis() as u64)
        .unwrap_or(0)
}

fn recover_listener_conflict(
    control: &dyn ListenerProcessControl,
    addr: &str,
    expected_executable: &Path,
) -> Result<u32, String> {
    let listener = control
        .listener(addr)?
        .ok_or_else(|| format!("sccache port conflict: no listener found on {addr}"))?;
    if !same_executable(&listener.executable, expected_executable) {
        return Err(format!(
            "sccache port conflict: refusing to terminate pid {} at {} (expected {})",
            listener.pid,
            listener.executable.display(),
            expected_executable.display()
        ));
    }
    control.terminate(listener.pid)?;
    Ok(listener.pid)
}

fn launch_child_exit_ends_startup(submitted_to_user_service: bool, success: bool) -> bool {
    !submitted_to_user_service || !success
}

fn recovery_exhausted(consecutive_failures: u32) -> bool {
    consecutive_failures >= RECOVERY_FAILED_AFTER
}

fn reconcile_launched_service(
    spawner: &dyn ProcessSpawner,
    control: &dyn ListenerProcessControl,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    grant: &LaunchGrant<'_>,
    deny_read: Vec<PathBuf>,
    may_destroy: bool,
) -> Result<Option<Box<dyn ChildProcess>>, String> {
    reconcile_launched_service_with_timeout(
        spawner,
        control,
        cfg,
        templates,
        grant,
        deny_read,
        may_destroy,
        STARTUP_RECONCILE_TIMEOUT,
    )
}

#[allow(clippy::too_many_arguments)]
fn reconcile_launched_service_with_timeout(
    spawner: &dyn ProcessSpawner,
    control: &dyn ListenerProcessControl,
    cfg: &BuildServiceConfig,
    templates: &Templates,
    grant: &LaunchGrant<'_>,
    deny_read: Vec<PathBuf>,
    may_destroy: bool,
    startup_timeout: Duration,
) -> Result<Option<Box<dyn ChildProcess>>, String> {
    let mut child = launch_service(spawner, cfg, templates, grant.roots, deny_read.clone())?;
    let submitted_to_user_service = false;
    let Some(probe) = cfg.ready.as_ref() else {
        return Ok(Some(child));
    };
    let client_env = cfg.expanded_env(templates);
    let deadline = std::time::Instant::now() + startup_timeout;
    let mut submission_completed = false;
    loop {
        if submitted_to_user_service && !submission_completed {
            match child.try_wait() {
                Ok(Some(status)) if status.success() => submission_completed = true,
                Ok(Some(status)) => {
                    return Err(format!(
                        "launchd submission exited before the service became healthy: {}",
                        describe_exit(&status)
                    ));
                }
                Ok(None) | Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(HEALTH_POLL_INTERVAL);
                    continue;
                }
                Ok(None) | Err(_) => {
                    return Err(format!(
                        "launchd did not finish accepting the service within {} seconds",
                        startup_timeout.as_secs()
                    ));
                }
            }
        }
        if probe_health(spawner, probe, &client_env, HEALTH_ROUND_TRIP_DEADLINE)
            == ServiceHealth::Healthy
        {
            if probe
                .tcp
                .as_deref()
                .is_none_or(|addr| listener_temp_dir_live(control, addr))
            {
                if submitted_to_user_service {
                    // WHY: `child` is launchctl, not the daemon: a successful submit hands lifetime
                    // ownership to launchd.
                    return Ok(None);
                }
                if !matches!(child.try_wait(), Ok(Some(_))) {
                    return Ok(Some(child));
                }
                match probe
                    .tcp
                    .as_deref()
                    .and_then(|addr| adoption_refusal(control, addr, cfg, templates, grant))
                {
                    None => return Ok(None),
                    Some(refusal) => {
                        log::info!("not adopting the build service's listener: {refusal}");
                    }
                }
            }
            break;
        }
        if let Ok(Some(status)) = child.try_wait() {
            if launch_child_exit_ends_startup(submitted_to_user_service, status.success()) {
                if submitted_to_user_service {
                    return Err(format!(
                        "launchd submission exited before the service became healthy: {}",
                        describe_exit(&status)
                    ));
                }
                break;
            }
            // WHY: Exit 0 is launchd accepting the job, not the daemon exiting; launching again
            // would boot out the first job while it starts.
            submission_completed = true;
        }
        if std::time::Instant::now() >= deadline {
            if submitted_to_user_service && submission_completed {
                return Err(format!(
                    "launchd accepted the service, but it did not prove a healthy round trip within {} seconds",
                    STARTUP_RECONCILE_TIMEOUT.as_secs()
                ));
            }
            break;
        }
        std::thread::sleep(HEALTH_POLL_INTERVAL);
    }

    let Some(addr) = probe.tcp.as_deref() else {
        return Err("build service exited before becoming healthy".to_string());
    };
    let expected = expected_service_executable(cfg, templates).ok_or_else(|| {
        "sccache port conflict: launch executable could not be resolved".to_string()
    })?;

    let environment_mismatch = listener_environment_mismatch(control, addr, cfg, templates);
    let grant_refusal = if environment_mismatch.is_none()
        && assess_health(
            spawner,
            control,
            probe,
            &client_env,
            HEALTH_ROUND_TRIP_DEADLINE,
        ) == ServiceHealth::Healthy
    {
        match adoption_refusal(control, addr, cfg, templates, grant) {
            None => return Ok(None),
            Some(refusal) => Some(refusal),
        }
    } else {
        None
    };
    if !tcp_reachable(addr) {
        return launch_service(spawner, cfg, templates, grant.roots, deny_read).map(Some);
    }

    if !may_destroy {
        if let Some(mismatch) = environment_mismatch {
            return Err(format!(
                "refusing to adopt the reachable build-service daemon because {mismatch}; leaving it in place"
            ));
        }
        if let Some(refusal) = grant_refusal {
            return Err(format!(
                "refusing to adopt the reachable build-service daemon because its grant does \
                 not cover this runner ({refusal}); leaving it in place"
            ));
        }
        return Err(format!(
            "a TCP connection to {addr} succeeded at the termination decision, but this \
             runner's health probe has not earned the confidence to terminate that listener; \
             leaving it in place"
        ));
    }
    recover_listener_conflict(control, addr, &expected)?;
    let reap_deadline = std::time::Instant::now() + CHILD_REAP_TIMEOUT;
    while tcp_reachable(addr) && std::time::Instant::now() < reap_deadline {
        std::thread::sleep(HEALTH_POLL_INTERVAL);
    }
    launch_service(spawner, cfg, templates, grant.roots, deny_read).map(Some)
}

#[derive(Debug, Clone, Copy)]
enum ClientBuild<'a> {
    At(&'a Path),
    Cell,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Routing {
    pub(crate) daemon_unfit: bool,
    pub(crate) roots: Vec<String>,
}

// WHY: cargo fingerprints `RUSTC_WRAPPER`, so the service env is always injected for an admitted
// build and routing changes ride only in the roots and unfit variables.
fn client_env_for(
    services: &HashMap<String, BuildServiceConfig>,
    templates: &Templates,
    build: ClientBuild<'_>,
    routing: &Routing,
) -> HashMap<String, String> {
    let root = match build {
        ClientBuild::At(build_dir) => match managed_root_containing(templates, build_dir) {
            Some(root) => root,
            None => return HashMap::new(),
        },
        ClientBuild::Cell => cell_build_root(templates),
    };
    let mut env = merge_client_env(services, templates);
    if env.is_empty() {
        return env;
    }
    env.insert(BUILD_SERVICE_ROOTS_ENV.to_string(), routing.roots.join(":"));
    let root = root.display().to_string();
    if routing.daemon_unfit || !routing.roots.contains(&root) {
        env.insert(BUILD_SERVICE_UNFIT_ENV.to_string(), "1".to_string());
    }
    env
}

fn merge_client_env(
    services: &HashMap<String, BuildServiceConfig>,
    templates: &Templates,
) -> HashMap<String, String> {
    let mut env = HashMap::new();
    for cfg in services.values().filter(|c| c.enabled) {
        for (k, v) in cfg.expanded_env(templates) {
            env.insert(k, v);
        }
    }
    env
}

#[derive(Debug, Clone, Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildServiceRuntimeDiagnostic {
    pub(crate) last_health: Option<String>,
    pub(crate) last_checked_at: Option<i64>,
    pub(crate) last_restart_at: Option<i64>,
    pub(crate) last_restart_reason: Option<String>,
    pub(crate) current_failure: Option<String>,
    pub(crate) failure_config: Option<String>,
    pub(crate) generation: u64,
    pub(crate) restart_count: u64,
    pub(crate) consecutive_failures: u32,
    pub(crate) next_attempt_unix_ms: Option<u64>,
    pub(crate) state_changed_at_unix_ms: u64,
    pub(crate) lifecycle: Option<String>,
    pub(crate) supervised_pid: Option<u32>,
    pub(crate) launched_at_unix_ms: Option<u64>,
    pub(crate) launcher_cairn_home: Option<String>,
    pub(crate) launcher_pid: Option<u32>,
    pub(crate) launcher_confined: Option<bool>,
    pub(crate) last_probe: Option<String>,
    pub(crate) last_exit: Option<String>,
    pub(crate) last_exit_at_unix_ms: Option<u64>,
    pub(crate) stats: Option<CompileCacheStats>,
    pub(crate) stats_at_unix_ms: Option<u64>,
    pub(crate) stats_gap: Option<String>,
    pub(crate) unfit: Option<String>,
    #[serde(skip)]
    pub(crate) unresolved_corruption: bool,
    pub(crate) round_trip_proven: bool,
    pub(crate) incarnation: Option<(u32, String)>,
    pub(crate) own_roots: Vec<String>,
    pub(crate) granted_roots: Vec<String>,
    pub(crate) proven_roots: Vec<String>,
    pub(crate) unfit_roots: BTreeMap<String, String>,
    pub(crate) inconclusive_retry_at: BTreeMap<String, u64>,
    #[serde(skip)]
    pub(crate) inconclusive_attempts: BTreeMap<String, u32>,
    pub(crate) incarnation_unfit: Option<String>,
    pub(crate) grant_stale: Option<GrantStaleNote>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct GrantStaleNote {
    pub(crate) reason: String,
    pub(crate) relaunching: bool,
}

impl BuildServiceRuntimeDiagnostic {
    fn observe_incarnation(&mut self, incarnation: Option<(u32, String)>, granted: &[String]) {
        if self.incarnation != incarnation {
            self.incarnation = incarnation;
            self.proven_roots.clear();
            self.unfit_roots.clear();
            self.inconclusive_retry_at.clear();
            self.inconclusive_attempts.clear();
            self.incarnation_unfit = None;
        }
        self.granted_roots = granted.to_vec();
    }

    fn roots_awaiting_probe(&self, now_ms: u64) -> Vec<String> {
        if self.incarnation.is_none() || self.incarnation_unfit.is_some() {
            return Vec::new();
        }
        self.own_roots
            .iter()
            .filter(|root| self.granted_roots.contains(root))
            .filter(|root| !self.proven_roots.contains(root))
            .filter(|root| !self.unfit_roots.contains_key(*root))
            .filter(|root| {
                self.inconclusive_retry_at
                    .get(*root)
                    .is_none_or(|at| now_ms >= *at)
            })
            .cloned()
            .collect()
    }

    fn apply_fitness(&mut self, report: FitnessReport, now_ms: u64) {
        for (root, fitness) in report.roots {
            match fitness {
                RootFitness::Proven => {
                    self.inconclusive_retry_at.remove(&root);
                    self.inconclusive_attempts.remove(&root);
                    if !self.proven_roots.contains(&root) {
                        self.proven_roots.push(root);
                    }
                }
                RootFitness::Unfit { summary, .. } => {
                    self.inconclusive_retry_at.remove(&root);
                    self.inconclusive_attempts.remove(&root);
                    self.unfit_roots.insert(root, summary);
                }
                RootFitness::Inconclusive(_) => {
                    let attempts = self.inconclusive_attempts.entry(root.clone()).or_default();
                    *attempts = attempts.saturating_add(1);
                    let wait = probe_retry_after(*attempts).as_millis() as u64;
                    self.inconclusive_retry_at.insert(root, now_ms + wait);
                }
            }
        }
        if report.daemon_unfit.is_some() {
            self.incarnation_unfit = report.daemon_unfit;
        }
    }

    fn routable_roots(&self) -> Vec<String> {
        if self.unfit.is_some() || self.incarnation_unfit.is_some() || self.incarnation.is_none() {
            return Vec::new();
        }
        self.proven_roots
            .iter()
            .filter(|root| self.granted_roots.contains(root))
            .filter(|root| !self.unfit_roots.contains_key(*root))
            .cloned()
            .collect()
    }

    pub(crate) fn routing(&self) -> Routing {
        Routing {
            daemon_unfit: self.unfit.is_some() || self.incarnation_unfit.is_some(),
            roots: self.routable_roots(),
        }
    }

    pub(crate) fn fitness(&self) -> Vec<String> {
        if let Some(reason) = self.unfit.as_ref().or(self.incarnation_unfit.as_ref()) {
            return vec![format!(
                "unfit for every managed root ({}); clients compile directly",
                bounded_tail(reason)
            )];
        }
        if self.incarnation.is_none() && self.grant_stale.is_none() {
            return Vec::new();
        }
        let routable = self.routable_roots();
        self.own_roots
            .iter()
            .filter(|root| !routable.contains(root))
            .map(|root| {
                if let Some(reason) = self.unfit_roots.get(root) {
                    return format!("unfit for {root} ({reason}); clients compile directly");
                }
                if !self.granted_roots.contains(root) {
                    let next = match &self.grant_stale {
                        Some(note) if note.relaunching => "relaunch pending",
                        _ => "clients compile directly",
                    };
                    return format!("{root} is not in the running daemon's grant; {next}");
                }
                if self.inconclusive_retry_at.contains_key(root) {
                    return format!(
                        "fitness for {root} is unproven (the last probe was inconclusive); \
                         clients compile directly"
                    );
                }
                format!("fitness for {root} is not yet proven; clients compile directly")
            })
            .collect()
    }

    fn may_destroy(&self) -> bool {
        let limit = if self.round_trip_proven {
            DESTRUCTIVE_ATTEMPT_LIMIT
        } else {
            1
        };
        self.consecutive_failures < limit
    }

    fn clear_unfit_after_healthy_probe(&mut self, now_ms: u64) -> bool {
        if !self.unresolved_corruption {
            self.unfit = None;
            return true;
        }
        let reason = self
            .unfit
            .clone()
            .unwrap_or_else(|| "compile-cache corruption remains unresolved".to_string());
        self.last_health = Some("wedged".to_string());
        self.last_probe = Some(reason.clone());
        self.stats_gap = Some(reason.clone());
        self.current_failure = Some(reason);
        self.enter("degraded", now_ms);
        false
    }

    fn enter(&mut self, lifecycle: &str, now_ms: u64) {
        if self.lifecycle.as_deref() != Some(lifecycle) {
            self.lifecycle = Some(lifecycle.to_string());
            self.state_changed_at_unix_ms = now_ms;
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildServiceDiagnosticSnapshot {
    pub(crate) name: String,
    pub(crate) configured: bool,
    pub(crate) enabled: bool,
    pub(crate) supervised_child: bool,
    pub(crate) config_fingerprint: Option<String>,
    pub(crate) state_dir: Option<String>,
    pub(crate) error_log_tail: Option<String>,
    pub(crate) runtime: BuildServiceRuntimeDiagnostic,
}

impl BuildServiceDiagnosticSnapshot {
    pub(crate) fn current_failure(&self) -> Option<&str> {
        (self.enabled && self.runtime.failure_config == self.config_fingerprint)
            .then_some(self.runtime.current_failure.as_deref())
            .flatten()
    }

    pub(crate) fn agent_advisory(&self) -> Option<String> {
        if !self.enabled {
            return None;
        }
        let unhealthy = self.current_failure().is_some()
            || matches!(
                self.runtime.last_health.as_deref(),
                Some("wedged") | Some("down")
            );
        unhealthy.then(|| {
            format!(
                "Cairn's shared build-cache service ({}) is unhealthy right now, which commonly \
                 causes failures of this kind. This is Cairn's infrastructure, not your change; \
                 the details are in Cairn's operator log.",
                self.name
            )
        })
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildServiceStatus {
    pub name: String,
    pub enabled: bool,
    pub installed: bool,
    pub reachable: bool,
    start: Vec<String>,
    write: Vec<String>,
    state_dir: Option<String>,
    env_keys: Vec<String>,
    config: BuildServiceConfig,
    pub fitness: Vec<String>,
}

struct MachineReconcileLock {
    file: std::fs::File,
}

// WHY: An `flock` lock lives on the open file description, which `fork` duplicates into children
// until they `exec`, so `close` alone may not release it; `LOCK_UN` releases it for every copy.
// Relying on close flaked about two runs in three under contention.
impl Drop for MachineReconcileLock {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: `self.file` owns the descriptor for the duration of the
            // call, and `flock` only reads it.
            unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
        }
    }
}

fn machine_lock_path(cfg: &BuildServiceConfig, templates: &Templates, name: &str) -> PathBuf {
    match cfg.expanded_state_dir(templates) {
        Some(dir) => dir.join(".cairn-reconcile.lock"),
        None => templates
            .home
            .join(".cache")
            .join(format!("cairn-build-service-{name}.lock")),
    }
}

enum ReconcileOwnership {
    Owned(MachineReconcileLock),
    HeldElsewhere,
    Unavailable,
}

fn lock_service_machine_wide(path: &Path) -> ReconcileOwnership {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let file = match std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path)
    {
        Ok(file) => file,
        Err(e) => {
            log::debug!("build service reconcile lock {path:?} is unusable: {e}");
            return ReconcileOwnership::Unavailable;
        }
    };
    #[cfg(unix)]
    {
        use std::os::unix::io::AsRawFd;
        // SAFETY: `file` owns the descriptor for the duration of the call, and
        // `flock` only reads it. `LOCK_NB` makes this a try-lock that never
        // blocks the supervisor thread.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return ReconcileOwnership::HeldElsewhere;
        }
    }
    ReconcileOwnership::Owned(MachineReconcileLock { file })
}

fn cache_change_is_news(
    previous: Option<&CompileCacheHealth>,
    current: Option<&CompileCacheHealth>,
) -> bool {
    match (previous, current) {
        (None, None) => false,
        (Some(previous), Some(current)) => previous.materially_differs(current),
        _ => true,
    }
}

fn quarantine_zero_length_cache_entries(state_dir: &Path) -> Vec<PathBuf> {
    let mut removed = Vec::new();
    let mut pending = vec![(state_dir.to_path_buf(), 0usize)];
    let mut visited = 0usize;
    while let Some((dir, depth)) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
            if visited >= CACHE_QUARANTINE_FILE_LIMIT {
                return removed;
            }
            visited += 1;
            let path = entry.path();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() && depth < 8 {
                pending.push((path, depth + 1));
            } else if kind.is_file()
                && depth >= 2
                && entry.metadata().is_ok_and(|metadata| metadata.len() == 0)
                && std::fs::remove_file(&path).is_ok()
            {
                log::warn!(
                    "quarantined zero-length compile-cache entry {}",
                    path.display()
                );
                removed.push(path);
            }
        }
    }
    removed
}

struct GrantSite {
    dir: PathBuf,
    own_roots: Vec<String>,
    launch_roots: Vec<PathBuf>,
}

// WHY: sccache creates SCCACHE_ERROR_LOG under stateDir before starting the server, and a missing
// parent directory takes the whole server down on a fresh machine.
fn ensure_state_dir(
    cfg: &BuildServiceConfig,
    templates: &Templates,
    build_root: Option<&cairn_common::executor_paths::BuildRootDeclaration>,
) {
    if let Some(dir) = cfg.expanded_state_dir(templates) {
        if let Err(reason) = cairn_common::executor_paths::ensure_exported_dir(&dir, build_root) {
            log::warn!("build service state dir {}: {reason}", dir.display());
        }
    }
}

fn record_stats_sample(
    state: &mut BuildServiceRuntimeDiagnostic,
    observation: &ServiceObservation,
    now_ms: u64,
) {
    match observation.round_trip.as_ref() {
        Some(round_trip) => match parse_cache_stats(&round_trip.stdout) {
            Some(stats) => {
                state.stats = Some(stats);
                state.stats_at_unix_ms = Some(now_ms);
                state.stats_gap = None;
            }
            None => {
                state.stats_gap = Some(
                    "the health round trip answered with no readable statistics report".to_string(),
                );
            }
        },
        None => {
            state.stats_gap =
                Some("this service has no statistics round trip configured".to_string())
        }
    }
}

fn compile_cache_service(
    services: &HashMap<String, BuildServiceConfig>,
) -> Option<(String, BuildServiceConfig)> {
    let mut names: Vec<&String> = services.keys().collect();
    names.sort();
    let chosen = names
        .iter()
        .find(|name| name.as_str() == "sccache")
        .or(names.first())?;
    services
        .get(*chosen)
        .map(|cfg| ((*chosen).clone(), cfg.clone()))
}

fn service_on_path(cfg: &BuildServiceConfig) -> bool {
    match cfg.start.first() {
        Some(prog) => Path::new(prog).is_absolute() || crate::env::find_binary(prog).is_ok(),
        None => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ObservedCompileCacheService {
    pub(crate) name: String,
    pub(crate) enabled: bool,
    pub(crate) installed: bool,
}

fn observe_compile_cache_service(
    services: &HashMap<String, BuildServiceConfig>,
) -> Option<ObservedCompileCacheService> {
    compile_cache_service(services).map(|(name, cfg)| ObservedCompileCacheService {
        name,
        enabled: cfg.enabled,
        installed: service_on_path(&cfg),
    })
}

impl Orchestrator {
    fn build_service_templates(&self) -> Templates {
        settings::build_service_templates(&self.config_dir, None)
    }

    pub(crate) fn report_compile_cache_corruption(&self, evidence: &str) -> Vec<PathBuf> {
        let services = settings::load_build_services(&self.config_dir);
        let Some((name, cfg)) = compile_cache_service(&services) else {
            return Vec::new();
        };
        let templates = self.build_service_templates();
        let removed = cfg
            .expanded_state_dir(&templates)
            .map(|dir| quarantine_zero_length_cache_entries(&dir))
            .unwrap_or_default();
        let reason = bounded_tail(&format!("compile-cache corruption reported: {evidence}"));
        let mut diagnostics = self.build_service_runtime.lock().unwrap();
        let state = diagnostics.entry(name).or_default();
        state.last_health = Some("wedged".to_string());
        state.last_probe = Some(reason.clone());
        state.current_failure = Some(reason.clone());
        state.failure_config = Some(service_config_fingerprint(&cfg));
        state.stats_gap = Some(reason.clone());
        state.unfit = Some(reason);
        state.unresolved_corruption = true;
        state.enter("degraded", unix_ms());
        removed
    }

    fn launchable_services(
        services: HashMap<String, BuildServiceConfig>,
    ) -> Vec<(String, BuildServiceConfig)> {
        services
            .into_iter()
            .filter(|(_, c)| c.enabled && service_on_path(c))
            .collect()
    }

    fn publish_compile_cache_service(&self, services: &HashMap<String, BuildServiceConfig>) {
        let observation = observe_compile_cache_service(services);
        if let Ok(mut published) = self.compile_cache_service.write() {
            *published = observation;
        }
    }

    pub(crate) fn observed_compile_cache_service(&self) -> Option<ObservedCompileCacheService> {
        self.compile_cache_service
            .read()
            .ok()
            .and_then(|published| published.clone())
    }

    pub fn start_build_services(&self) {
        self.ensure_build_services_ready();
    }

    pub fn ensure_build_services_ready(&self) {
        self.ensure_build_services_ready_given(service_sandbox_unsupported());
    }

    fn ensure_build_services_ready_given(&self, unsupported: Option<&'static str>) {
        let services = settings::load_build_services(&self.config_dir);
        self.publish_compile_cache_service(&services);
        self.deliver_cache_wrapper(&services);
        if let Some(reason) = unsupported {
            warn_unsupported_services_once(reason, &services);
            return;
        }
        let Ok(_reconciling) = self.build_service_reconcile.try_lock() else {
            log::debug!("build service reconcile already in flight; skipping");
            return;
        };
        let templates = self.build_service_templates();
        let deny_read = self.sandbox_deny_read();
        let own_roots = root_strings(&managed_build_roots(&templates));
        for (name, cfg) in Self::launchable_services(services) {
            let _owned = match lock_service_machine_wide(&machine_lock_path(
                &cfg, &templates, &name,
            )) {
                ReconcileOwnership::HeldElsewhere => {
                    log::debug!("build service '{name}' is being reconciled by another runner");
                    continue;
                }
                ReconcileOwnership::Owned(lock) => Some(lock),
                ReconcileOwnership::Unavailable => {
                    log::warn!(
                            "build service '{name}' reconcile lock is unavailable; refusing to launch without machine-wide ownership"
                        );
                    continue;
                }
            };
            self.reconcile_registered_service(
                &OsListenerProcessControl,
                &name,
                &cfg,
                &templates,
                &own_roots,
                deny_read.clone(),
                may_launch_service(&cfg, &templates, sandbox::current_process_is_confined()),
            );
        }
    }

    fn deliver_cache_wrapper(&self, services: &HashMap<String, BuildServiceConfig>) {
        let templates = self.build_service_templates();
        let path = installed_wrapper_path(&templates);
        let named = services.values().filter(|cfg| cfg.enabled).any(|cfg| {
            let env = cfg.expanded_env(&templates);
            WRAPPER_ENV_KEYS
                .iter()
                .any(|key| env.get(*key).is_some_and(|value| Path::new(value) == path))
        });
        if !named {
            return;
        }
        match install_cache_wrapper(&path) {
            Ok(true) => log::info!("installed the cache wrapper at {}", path.display()),
            Ok(false) => {}
            Err(e) => log::warn!("could not install the cache wrapper: {e}"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reconcile_registered_service(
        &self,
        control: &dyn ListenerProcessControl,
        name: &str,
        cfg: &BuildServiceConfig,
        templates: &Templates,
        own_roots: &[String],
        deny_read: Vec<PathBuf>,
        may_launch: bool,
    ) {
        let dir = grant_state_dir(cfg, templates, name);
        if let Err(e) = register_runner_roots(&dir, templates, own_roots) {
            log::warn!(
                "build service '{name}' could not register this runner's managed roots: {e}"
            );
        }
        let launch_roots = live_registered_roots(&dir, own_roots)
            .into_iter()
            .map(PathBuf::from)
            .collect();
        let site = GrantSite {
            dir,
            own_roots: own_roots.to_vec(),
            launch_roots,
        };
        self.reconcile_build_service(control, name, cfg, templates, &site, deny_read, may_launch);
    }

    #[allow(clippy::too_many_arguments)]
    fn reconcile_build_service(
        &self,
        control: &dyn ListenerProcessControl,
        name: &str,
        cfg: &BuildServiceConfig,
        templates: &Templates,
        site: &GrantSite,
        deny_read: Vec<PathBuf>,
        may_launch: bool,
    ) {
        let now_ms = unix_ms();
        let may_destroy;
        let condemned;
        {
            let mut diagnostics = self.build_service_runtime.lock().unwrap();
            let state = diagnostics.entry(name.to_string()).or_default();
            state.own_roots = site.own_roots.clone();
            if reset_recovery_for_changed_config(state, cfg, templates, now_ms) {
                log::info!(
                    "build service '{name}' configuration changed; resetting exhausted recovery budget"
                );
            }
            if state.consecutive_failures == 0 {
                if let Some(persisted) = read_recovery_failure(cfg, templates) {
                    state.consecutive_failures = persisted.consecutive_failures;
                    state.current_failure = Some(persisted.diagnosis);
                    state.failure_config = Some(persisted.config_fingerprint);
                    state.next_attempt_unix_ms = None;
                    state.enter("recoveryFailed", now_ms);
                }
            }
        }
        if let Some(exit) = self.observe_child_exit(name) {
            log::warn!("build service '{name}' {exit}");
            let mut diagnostics = self.build_service_runtime.lock().unwrap();
            let state = diagnostics.entry(name.to_string()).or_default();
            state.last_exit = Some(exit);
            state.last_exit_at_unix_ms = Some(now_ms);
            state.supervised_pid = None;
        }

        let client_env = cfg.expanded_env(templates);
        let supervised = self
            .build_service_children
            .lock()
            .unwrap()
            .contains_key(name);
        let mut observation = match &cfg.ready {
            Some(probe) => assess_service(
                self.services.process.as_ref(),
                control,
                probe,
                &client_env,
                HEALTH_ROUND_TRIP_DEADLINE,
                Some(GrantContext {
                    cfg,
                    templates,
                    dir: &site.dir,
                }),
            ),
            None => ServiceObservation {
                health: if supervised {
                    ServiceHealth::Healthy
                } else {
                    ServiceHealth::Down
                },
                round_trip: None,
                unfit: None,
                grant: None,
            },
        };
        match observation.grant.take() {
            Some(GrantVerdict::Stale(stale)) if observation.health == ServiceHealth::Healthy => {
                self.reconcile_stale_grant(
                    control,
                    name,
                    cfg,
                    templates,
                    site,
                    deny_read,
                    may_launch,
                    &observation,
                    stale,
                    now_ms,
                );
                return;
            }
            Some(GrantVerdict::Covered(record)) => {
                if let Some(reason) = self.prove_incarnation_fitness(
                    name,
                    cfg,
                    templates,
                    &client_env,
                    &record,
                    now_ms,
                ) {
                    observation.health = ServiceHealth::Wedged;
                    observation.unfit = Some(format!("listener pid {}: {reason}", record.pid));
                }
            }
            _ => {}
        }
        let health_name = match observation.health {
            ServiceHealth::Healthy => "healthy",
            ServiceHealth::Wedged => "wedged",
            ServiceHealth::Down => "down",
        };

        {
            let mut diagnostics = self.build_service_runtime.lock().unwrap();
            let state = diagnostics.entry(name.to_string()).or_default();
            state.last_health = Some(health_name.to_string());
            state.last_checked_at = Some(chrono::Utc::now().timestamp());
            state.last_probe = observation
                .unfit
                .clone()
                .or_else(|| observation.round_trip.as_ref().map(RoundTrip::summary));
            if observation.health == ServiceHealth::Healthy {
                record_stats_sample(state, &observation, now_ms);
                state.consecutive_failures = 0;
                state.next_attempt_unix_ms = None;
                state.grant_stale = None;
                if !state.clear_unfit_after_healthy_probe(now_ms) {
                    log::warn!(
                        "build service '{name}' answered a generic health probe, but reported cache corruption remains unresolved"
                    );
                    return;
                }
                state.current_failure = None;
                state.failure_config = None;
                clear_recovery_failure(cfg, templates);
                if state.generation == 0 {
                    state.generation = 1;
                }
                state.round_trip_proven |= observation
                    .round_trip
                    .as_ref()
                    .is_some_and(RoundTrip::healthy);
                state.enter("healthy", now_ms);
                log::debug!("build service '{name}' healthy; not relaunching");
                return;
            }
            state.stats_gap = Some(match observation.unfit.as_deref() {
                Some(reason) => reason.to_string(),
                None => format!("the compile cache is {health_name}"),
            });
            if observation.health == ServiceHealth::Wedged {
                let reason = observation
                    .unfit
                    .as_deref()
                    .unwrap_or("the reachable daemon is wedged and cannot safely accept builds");
                log::warn!("build service '{name}' is unfit: {reason}");
                state.current_failure = Some(bounded_tail(reason));
                state.failure_config = Some(service_config_fingerprint(cfg));
                state.unfit = Some(bounded_tail(reason));
            }
            if recovery_exhausted(state.consecutive_failures)
                && state.next_attempt_unix_ms.is_none_or(|next| now_ms >= next)
            {
                if state.next_attempt_unix_ms.is_some() {
                    let reason = format!(
                        "the service remained {health_name} after {} consecutive launch attempts; automatic recovery is stopped while passive health observation continues",
                        state.consecutive_failures
                    );
                    log::error!("build service '{name}' recovery stopped: {reason}");
                    state.current_failure = Some(reason.clone());
                    state.failure_config = Some(service_config_fingerprint(cfg));
                    if let Err(error) =
                        write_recovery_failure(cfg, templates, state.consecutive_failures, &reason)
                    {
                        log::error!(
                            "build service '{name}' could not persist recovery exhaustion: {error}"
                        );
                        state.current_failure = Some(format!(
                            "{reason}; additionally failed to persist this diagnosis: {error}"
                        ));
                    }
                    state.next_attempt_unix_ms = None;
                }
                state.enter("recoveryFailed", now_ms);
                return;
            }
            if let Some(next) = state.next_attempt_unix_ms {
                if now_ms < next {
                    let lifecycle = if state.consecutive_failures >= RECOVERY_FAILED_AFTER {
                        "recoveryFailed"
                    } else {
                        "restarting"
                    };
                    state.enter(lifecycle, now_ms);
                    log::debug!(
                        "build service '{name}' {health_name}; next launch attempt in {} ms",
                        next.saturating_sub(now_ms)
                    );
                    return;
                }
            }
            if !may_launch {
                log::warn!(
                    "build service '{name}' is {health_name}, but runner pid {} under {} is confined; refusing machine-wide daemon recovery or launch",
                    std::process::id(),
                    templates.cairn_home.display()
                );
                state.current_failure = Some(
                    "this runner is confined and may not launch the machine-wide build service"
                        .to_string(),
                );
                state.failure_config = Some(service_config_fingerprint(cfg));
                state.enter("degraded", now_ms);
                return;
            }
            state.enter("degraded", now_ms);
            state.last_restart_at = Some(chrono::Utc::now().timestamp());
            state.last_restart_reason = Some(health_name.to_string());
            // WHY: Counted and scheduled before the attempt, so every exit (a launch error, a
            // launch that dies later, a panic) leaves the service backing off.
            may_destroy = state.may_destroy();
            state.consecutive_failures = state.consecutive_failures.saturating_add(1);
            let wait = restart_backoff(state.consecutive_failures, clock_jitter());
            state.next_attempt_unix_ms = Some(now_ms + wait.as_millis() as u64);
            condemned = state
                .incarnation_unfit
                .is_some()
                .then(|| state.incarnation.clone())
                .flatten();
        }

        if observation.health == ServiceHealth::Wedged {
            if !may_destroy {
                log::warn!(
                    "build service '{name}' reads wedged, but this runner's health probe has \
                     not earned the confidence to kill it; leaving it running"
                );
                let mut diagnostics = self.build_service_runtime.lock().unwrap();
                let state = diagnostics.entry(name.to_string()).or_default();
                state.current_failure = Some(
                    "the daemon reads wedged and recovery has already been attempted without \
                     producing health; leaving it in place rather than killing it repeatedly"
                        .to_string(),
                );
                state.failure_config = Some(service_config_fingerprint(cfg));
                state.enter("recoveryFailed", now_ms);
                return;
            }
            // WHY: A wedged daemon keeps its port and `sccache --stop-server` hangs against it, so
            // the held child handle is killed directly.
            log::warn!("build service '{name}' wedged; killing and relaunching");
            self.kill_build_service_child(name);
        } else {
            log::info!("build service '{name}' down; launching");
        }
        ensure_state_dir(
            cfg,
            templates,
            settings::load_fleet(&self.config_dir)
                .colocated_build_root
                .as_ref(),
        );

        let grant = LaunchGrant {
            dir: &site.dir,
            roots: &site.launch_roots,
            condemned: condemned.as_ref(),
        };
        let launched = reconcile_launched_service(
            self.services.process.as_ref(),
            control,
            cfg,
            templates,
            &grant,
            deny_read,
            may_destroy,
        );
        match launched {
            Ok(child) => self.record_launch(control, name, cfg, templates, site, child),
            Err(e) => {
                log::warn!("failed to start build service '{name}': {e}");
                let mut diagnostics = self.build_service_runtime.lock().unwrap();
                let state = diagnostics.entry(name.to_string()).or_default();
                state.current_failure = Some(bounded_tail(&e));
                state.failure_config = Some(service_config_fingerprint(cfg));
                state.supervised_pid = None;
                if state.consecutive_failures >= RECOVERY_FAILED_AFTER {
                    state.enter("recoveryFailed", unix_ms());
                } else {
                    state.enter("restarting", unix_ms());
                }
            }
        }
        let mut diagnostics = self.build_service_runtime.lock().unwrap();
        let state = diagnostics.entry(name.to_string()).or_default();
        if recovery_exhausted(state.consecutive_failures) {
            let reason = state.current_failure.clone().unwrap_or_else(|| {
                format!(
                    "the service did not prove health after {} consecutive launch attempts; automatic recovery is stopped while passive health observation continues",
                    state.consecutive_failures
                )
            });
            if let Err(error) =
                write_recovery_failure(cfg, templates, state.consecutive_failures, &reason)
            {
                log::error!(
                    "build service '{name}' could not persist recovery exhaustion: {error}"
                );
                state.current_failure = Some(format!(
                    "{reason}; additionally failed to persist this diagnosis: {error}"
                ));
            } else {
                state.current_failure = Some(reason);
            }
            state.failure_config = Some(service_config_fingerprint(cfg));
            state.next_attempt_unix_ms = None;
            state.enter("recoveryFailed", unix_ms());
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn reconcile_stale_grant(
        &self,
        control: &dyn ListenerProcessControl,
        name: &str,
        cfg: &BuildServiceConfig,
        templates: &Templates,
        site: &GrantSite,
        deny_read: Vec<PathBuf>,
        may_launch: bool,
        observation: &ServiceObservation,
        stale: GrantStale,
        now_ms: u64,
    ) {
        let relaunch = {
            let mut diagnostics = self.build_service_runtime.lock().unwrap();
            let state = diagnostics.entry(name.to_string()).or_default();
            state.last_health = Some("healthy".to_string());
            state.last_checked_at = Some(chrono::Utc::now().timestamp());
            state.last_probe = observation.round_trip.as_ref().map(RoundTrip::summary);
            record_stats_sample(state, observation, now_ms);
            state.round_trip_proven |= observation
                .round_trip
                .as_ref()
                .is_some_and(RoundTrip::healthy);
            if state.generation == 0 {
                state.generation = 1;
            }
            match &stale.record {
                Some(record) => state.observe_incarnation(
                    Some((record.pid, record.start_token.clone())),
                    &record.roots,
                ),
                None => state.observe_incarnation(None, &[]),
            }
            if state.clear_unfit_after_healthy_probe(now_ms) {
                state.current_failure = None;
                state.failure_config = None;
                clear_recovery_failure(cfg, templates);
            }
            let may_relaunch = may_launch
                && state.may_destroy()
                && !recovery_exhausted(state.consecutive_failures);
            let due = state.next_attempt_unix_ms.is_none_or(|next| now_ms >= next);
            let note = GrantStaleNote {
                reason: stale.reason.clone(),
                relaunching: may_relaunch,
            };
            if state.grant_stale.as_ref() != Some(&note) {
                if may_relaunch {
                    log::warn!("build service '{name}' {}; relaunching", stale.reason);
                } else {
                    log::warn!(
                        "build service '{name}' grant stale ({}); clients compile directly",
                        stale.reason
                    );
                }
            }
            state.grant_stale = Some(note);
            state.enter("degraded", now_ms);
            let relaunch = may_relaunch && due;
            if relaunch {
                state.last_restart_at = Some(chrono::Utc::now().timestamp());
                state.last_restart_reason = Some(stale.reason.clone());
                state.consecutive_failures = state.consecutive_failures.saturating_add(1);
                let wait = restart_backoff(state.consecutive_failures, clock_jitter());
                state.next_attempt_unix_ms = Some(now_ms + wait.as_millis() as u64);
            }
            relaunch
        };

        if !relaunch {
            if let Some(record) = &stale.record {
                let client_env = cfg.expanded_env(templates);
                if let Some(reason) = self.prove_incarnation_fitness(
                    name,
                    cfg,
                    templates,
                    &client_env,
                    record,
                    now_ms,
                ) {
                    log::warn!(
                        "build service '{name}' listener pid {} cannot serve: {reason}",
                        record.pid
                    );
                }
            }
            return;
        }

        self.kill_build_service_child(name);
        ensure_state_dir(
            cfg,
            templates,
            settings::load_fleet(&self.config_dir)
                .colocated_build_root
                .as_ref(),
        );
        let grant = LaunchGrant {
            dir: &site.dir,
            roots: &site.launch_roots,
            condemned: None,
        };
        match reconcile_launched_service(
            self.services.process.as_ref(),
            control,
            cfg,
            templates,
            &grant,
            deny_read,
            true,
        ) {
            Ok(child) => self.record_launch(control, name, cfg, templates, site, child),
            Err(e) => {
                log::warn!("build service '{name}' could not be relaunched for its grant: {e}");
                let mut diagnostics = self.build_service_runtime.lock().unwrap();
                let state = diagnostics.entry(name.to_string()).or_default();
                state.grant_stale = Some(GrantStaleNote {
                    reason: format!("{}; relaunch failed: {}", stale.reason, bounded_tail(&e)),
                    relaunching: false,
                });
                if !self
                    .build_service_children
                    .lock()
                    .unwrap()
                    .contains_key(name)
                {
                    state.supervised_pid = None;
                }
            }
        }
    }

    fn prove_incarnation_fitness(
        &self,
        name: &str,
        cfg: &BuildServiceConfig,
        templates: &Templates,
        env: &HashMap<String, String>,
        record: &DaemonGrantRecord,
        now_ms: u64,
    ) -> Option<String> {
        let incarnation = Some((record.pid, record.start_token.clone()));
        let awaiting: Vec<String> = {
            let mut diagnostics = self.build_service_runtime.lock().unwrap();
            let state = diagnostics.entry(name.to_string()).or_default();
            state.observe_incarnation(incarnation.clone(), &record.roots);
            state.roots_awaiting_probe(now_ms)
        }
        .into_iter()
        .filter(|root| Path::new(root).is_dir())
        .collect();
        if !awaiting.is_empty() {
            let report = probe_daemon_fitness(
                self.services.process.as_ref(),
                cfg,
                templates,
                env,
                &awaiting,
                CAPABILITY_PROBE_DEADLINE,
            );
            for (root, fitness) in &report.roots {
                match fitness {
                    RootFitness::Proven => {
                        log::info!("build service '{name}' proved it can compile into {root}")
                    }
                    RootFitness::Unfit { detail, .. } => log::warn!(
                        "build service '{name}' is unfit for {root}; builds there compile directly: {detail}"
                    ),
                    RootFitness::Inconclusive(why) => log::debug!(
                        "build service '{name}' fitness probe for {root} was inconclusive: {why}"
                    ),
                }
            }
            let mut diagnostics = self.build_service_runtime.lock().unwrap();
            let state = diagnostics.entry(name.to_string()).or_default();
            if state.incarnation == incarnation {
                state.apply_fitness(report, now_ms);
            }
        }
        self.build_service_runtime
            .lock()
            .unwrap()
            .get(name)
            .and_then(|state| state.incarnation_unfit.clone())
    }

    #[allow(clippy::too_many_arguments)]
    fn record_launch(
        &self,
        control: &dyn ListenerProcessControl,
        name: &str,
        cfg: &BuildServiceConfig,
        templates: &Templates,
        site: &GrantSite,
        child: Option<Box<dyn ChildProcess>>,
    ) {
        let pid = child.as_ref().map(|child| child.id());
        let record = pid.and_then(|pid| {
            let Some(start_token) = control.start_token(pid) else {
                log::warn!(
                    "build service '{name}' launched pid {pid}, but its start token could not be read, so its grant cannot be recorded"
                );
                return None;
            };
            Some(DaemonGrantRecord {
                pid,
                start_token,
                launch_fingerprint: cfg.launch_fingerprint(templates),
                roots: root_strings(&site.launch_roots),
                write_globs: cfg.launch_grant(templates, &site.launch_roots),
                launcher_cairn_home: templates.cairn_home.display().to_string(),
                launched_at_unix_ms: unix_ms(),
            })
        });
        if let Some(record) = &record {
            if let Err(e) = write_grant_record(&site.dir, record) {
                log::warn!("build service '{name}' could not record its launch grant: {e}");
            }
        }
        let mut diagnostics = self.build_service_runtime.lock().unwrap();
        let state = diagnostics.entry(name.to_string()).or_default();
        match &child {
            Some(_) => log::info!("started build service '{name}'"),
            None => log::info!("adopted existing healthy build service '{name}'"),
        }
        state.current_failure = None;
        state.failure_config = None;
        state.grant_stale = None;
        state.unfit = None;
        if pid.is_some() {
            match &record {
                Some(record) => state.observe_incarnation(
                    Some((record.pid, record.start_token.clone())),
                    &record.roots,
                ),
                None => state.observe_incarnation(None, &[]),
            }
        }
        state.restart_count += 1;
        state.generation += 1;
        state.stats = None;
        state.stats_at_unix_ms = None;
        state.stats_gap =
            Some("the compile cache has just restarted and has not been sampled".to_string());
        state.supervised_pid = pid;
        state.launched_at_unix_ms = Some(unix_ms());
        state.launcher_cairn_home = Some(templates.cairn_home.display().to_string());
        state.launcher_pid = Some(std::process::id());
        state.launcher_confined = Some(false);
        // WHY: Launched, not proven: declaring health on spawn would let a spawn-then-exit loop
        // reset its own backoff and never reach recoveryFailed.
        state.enter(
            if state.consecutive_failures >= RECOVERY_FAILED_AFTER {
                "recoveryFailed"
            } else {
                "restarting"
            },
            unix_ms(),
        );
        drop(diagnostics);
        if let Some(child) = child {
            self.build_service_children
                .lock()
                .unwrap()
                .insert(name.to_string(), child);
        }
    }

    fn observe_child_exit(&self, name: &str) -> Option<String> {
        let mut children = self.build_service_children.lock().unwrap();
        let exit = match children.get_mut(name)?.try_wait() {
            Ok(Some(status)) => describe_exit(&status),
            Err(e) => format!("could not be waited on: {e}"),
            Ok(None) => return None,
        };
        children.remove(name);
        Some(exit)
    }

    fn kill_build_service_child(&self, name: &str) {
        let child = self.build_service_children.lock().unwrap().remove(name);
        let Some(mut child) = child else {
            return;
        };
        if let Err(e) = child.kill() {
            log::debug!("kill build service '{name}': {e}");
        }
        reap_child_briefly(&mut *child);
    }

    pub fn spawn_build_service_supervisor(&self) {
        const TICK_INTERVAL: Duration = Duration::from_secs(15);
        let orch = self.clone();
        cairn_common::task::spawn(async move {
            let mut reported: Option<CompileCacheHealth> = None;
            loop {
                tokio::time::sleep(TICK_INTERVAL).await;
                let ticking = orch.clone();
                if let Err(e) =
                    tokio::task::spawn_blocking(move || ticking.ensure_build_services_ready()).await
                {
                    log::warn!("build service supervisor tick failed: {e}");
                }
                let current = orch.compile_cache_health();
                if cache_change_is_news(reported.as_ref(), current.as_ref()) {
                    let _ = orch
                        .services
                        .emitter
                        .emit("substrate-health-change", serde_json::json!({}));
                    reported = current;
                }
            }
        });
    }

    pub fn stop_build_services(&self) {
        let children: Vec<(String, Box<dyn ChildProcess>)> = self
            .build_service_children
            .lock()
            .unwrap()
            .drain()
            .collect();
        for (name, mut child) in children {
            if let Err(e) = child.kill() {
                log::debug!("stop build service '{name}': {e}");
            }
            reap_child_briefly(&mut *child);
        }
    }

    pub fn build_service_statuses(&self) -> Vec<BuildServiceStatus> {
        self.build_service_statuses_from_config(settings::load_build_services(&self.config_dir))
    }

    pub fn build_service_statuses_from_config(
        &self,
        configs: HashMap<String, BuildServiceConfig>,
    ) -> Vec<BuildServiceStatus> {
        let templates = self.build_service_templates();
        let mut out: Vec<BuildServiceStatus> = configs
            .into_iter()
            .map(|(name, cfg)| {
                let mut env_keys: Vec<String> = cfg.env.keys().cloned().collect();
                env_keys.sort();
                let reachable = cfg
                    .ready
                    .as_ref()
                    .map(|probe| {
                        assess_health(
                            self.services.process.as_ref(),
                            &OsListenerProcessControl,
                            probe,
                            &cfg.expanded_env(&templates),
                            HEALTH_ROUND_TRIP_DEADLINE,
                        ) == ServiceHealth::Healthy
                    })
                    .unwrap_or(false);
                let fitness = if cfg.enabled {
                    let mut fitness: Vec<String> = self
                        .build_service_runtime
                        .lock()
                        .unwrap()
                        .get(&name)
                        .map(BuildServiceRuntimeDiagnostic::fitness)
                        .unwrap_or_default();
                    if !wrapper_enforces_gate(&cfg.expanded_env(&templates)) {
                        fitness.push(
                            "the cache wrapper builds run predates the output-directory gate; \
                             clients compile directly"
                                .to_string(),
                        );
                    }
                    fitness
                } else {
                    Vec::new()
                };
                BuildServiceStatus {
                    fitness,
                    name,
                    enabled: cfg.enabled,
                    installed: service_on_path(&cfg),
                    reachable,
                    start: cfg.expanded_start(&templates),
                    write: cfg.expanded_write(&templates),
                    state_dir: cfg
                        .expanded_state_dir(&templates)
                        .map(|p| p.to_string_lossy().to_string()),
                    env_keys,
                    config: cfg,
                }
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub(crate) fn build_service_diagnostic_snapshot(
        &self,
        service_name: &str,
    ) -> BuildServiceDiagnosticSnapshot {
        const ERROR_TAIL_CHARS: usize = 2_000;
        let templates = self.build_service_templates();
        let config = settings::load_build_services(&self.config_dir)
            .into_iter()
            .find(|(name, _)| name == service_name)
            .map(|(_, config)| config);
        let state_dir = config
            .as_ref()
            .and_then(|config| config.expanded_state_dir(&templates));
        let error_log_tail = state_dir
            .as_ref()
            .and_then(|dir| std::fs::read_to_string(dir.join("sccache-error.log")).ok())
            .map(|contents| {
                let chars: Vec<char> = contents.chars().collect();
                chars[chars.len().saturating_sub(ERROR_TAIL_CHARS)..]
                    .iter()
                    .collect()
            });
        BuildServiceDiagnosticSnapshot {
            name: service_name.to_string(),
            configured: config.is_some(),
            enabled: config.as_ref().is_some_and(|config| config.enabled),
            config_fingerprint: config.as_ref().map(service_config_fingerprint),
            supervised_child: self
                .build_service_children
                .lock()
                .unwrap()
                .contains_key(service_name),
            state_dir: state_dir.map(|dir| dir.to_string_lossy().to_string()),
            error_log_tail,
            runtime: self
                .build_service_runtime
                .lock()
                .unwrap()
                .get(service_name)
                .cloned()
                .unwrap_or_default(),
        }
    }

    pub fn compile_cache_health(&self) -> Option<CompileCacheHealth> {
        self.compile_cache_health_given(service_sandbox_unsupported())
    }

    fn compile_cache_health_given(
        &self,
        unsupported: Option<&'static str>,
    ) -> Option<CompileCacheHealth> {
        let observed = self.observed_compile_cache_service()?;
        let name = observed.name;
        let now_ms = unix_ms();
        let runtime = self
            .build_service_runtime
            .lock()
            .unwrap()
            .get(&name)
            .cloned()
            .unwrap_or_default();

        let (state, unsupervised) = if !observed.enabled {
            (CompileCacheState::Disabled, None)
        } else if let Some(reason) = unsupported {
            (CompileCacheState::Disabled, Some(reason))
        } else if !observed.installed {
            (CompileCacheState::NotInstalled, None)
        } else {
            match runtime.lifecycle.as_deref() {
                Some("healthy") => (CompileCacheState::Healthy, None),
                Some("restarting") => (CompileCacheState::Restarting, None),
                Some("recoveryFailed") => (CompileCacheState::RecoveryFailed, None),
                Some("degraded") => (CompileCacheState::Degraded, None),
                _ => (
                    CompileCacheState::Degraded,
                    Some("the supervisor has not observed this service yet"),
                ),
            }
        };

        let stats = match (runtime.stats, runtime.stats_at_unix_ms) {
            (Some(stats), Some(measured_at)) if state == CompileCacheState::Healthy => {
                Measurement::measured(measured_at, stats)
            }
            _ => Measurement::unavailable_with(
                runtime.stats_at_unix_ms.unwrap_or(now_ms),
                MeasurementGap::NotSampled,
                runtime
                    .stats_gap
                    .clone()
                    .unwrap_or_else(|| "no sample has been taken yet".to_string()),
            ),
        };

        let fitness = (!runtime.fitness().is_empty()).then(|| runtime.fitness().join("; "));
        let condition = match state {
            CompileCacheState::Healthy => fitness,
            CompileCacheState::Disabled | CompileCacheState::NotInstalled => {
                unsupervised.map(str::to_string)
            }
            _ => unsupervised
                .map(str::to_string)
                .or_else(|| runtime.current_failure.clone())
                .or(fitness)
                .or_else(|| runtime.last_exit.clone())
                .or_else(|| runtime.last_probe.clone()),
        };

        Some(CompileCacheHealth {
            service: name,
            state,
            generation: runtime.generation,
            restart_count: runtime.restart_count,
            consecutive_failures: runtime.consecutive_failures,
            next_attempt_unix_ms: runtime.next_attempt_unix_ms,
            state_changed_at_unix_ms: runtime.state_changed_at_unix_ms,
            stats,
            condition,
        })
    }

    pub fn build_service_client_env(&self, build_dir: &Path) -> HashMap<String, String> {
        let templates =
            settings::build_service_templates(&self.config_dir, Some(build_dir.to_path_buf()));
        let services = settings::load_build_services(&self.config_dir);
        let routing = routing_the_wrapper_can_enforce(
            compile_cache_routing(&self.build_service_runtime, &services),
            &merge_client_env(&services, &templates),
        );
        client_env_for(&services, &templates, ClientBuild::At(build_dir), &routing)
    }

    pub fn compile_cache_fitness(&self) -> Vec<String> {
        let Some(observed) = self.observed_compile_cache_service() else {
            return Vec::new();
        };
        if !observed.enabled {
            return Vec::new();
        }
        self.build_service_runtime
            .lock()
            .unwrap()
            .get(&observed.name)
            .map(BuildServiceRuntimeDiagnostic::fitness)
            .unwrap_or_default()
    }
}

fn compile_cache_routing(
    runtime: &Mutex<HashMap<String, BuildServiceRuntimeDiagnostic>>,
    services: &HashMap<String, BuildServiceConfig>,
) -> Routing {
    let Some((name, _)) = compile_cache_service(services) else {
        return Routing::default();
    };
    runtime
        .lock()
        .unwrap()
        .get(&name)
        .map(BuildServiceRuntimeDiagnostic::routing)
        .unwrap_or_default()
}

pub(super) fn cell_build_service_client_env(
    config_dir: &std::path::Path,
    runtime: &Mutex<HashMap<String, BuildServiceRuntimeDiagnostic>>,
) -> HashMap<String, String> {
    let services = settings::load_build_services(config_dir);
    let templates = settings::build_service_templates(config_dir, None);
    let routing = routing_the_wrapper_can_enforce(
        compile_cache_routing(runtime, &services),
        &merge_client_env(&services, &templates),
    );
    client_env_for(&services, &templates, ClientBuild::Cell, &routing)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::config::build_services::{canonical_path, target_grant_glob};
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::{
        MockChildProcess, MockProcessSpawner, TestServicesBuilder,
    };
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    fn default_sccache_service() -> BuildServiceConfig {
        BuildServiceConfig {
            enabled: true,
            start: vec!["sccache".into()],
            ready: Some(ReadyProbe {
                tcp: Some("127.0.0.1:4227".into()),
                command: None,
                round_trip: Some(vec!["sccache".into(), "--show-stats".into()]),
            }),
            state_dir: Some("{home}/.cache/sccache-cairn".into()),
            write: vec!["{worktrees}/**/target/**".into()],
            env: HashMap::from([
                ("SCCACHE_SERVER_PORT".into(), "4227".into()),
                ("SCCACHE_DIR".into(), "{home}/.cache/sccache-cairn".into()),
                (
                    "RUSTC_WRAPPER".into(),
                    "{cairnHome}/bin/cache-wrapper.sh".into(),
                ),
                (BUILD_SERVICE_CLIENT_ENV.into(), "1".into()),
            ]),
            launch_env: HashMap::from([
                ("SCCACHE_START_SERVER".into(), "1".into()),
                ("TMPDIR".into(), "{home}/.cache/sccache-cairn-tmp".into()),
                ("TMP".into(), "{home}/.cache/sccache-cairn-tmp".into()),
                ("TEMP".into(), "{home}/.cache/sccache-cairn-tmp".into()),
            ]),
        }
    }

    fn templates() -> Templates {
        Templates {
            home: PathBuf::from("/home/u"),
            cache_home: PathBuf::from("/home/u"),
            cairn_home: PathBuf::from("/home/u/.cairn"),
            build_root: PathBuf::from("/home/u/.cairn"),
            worktrees: PathBuf::from("/home/u/.cairn/worktrees"),
            worktree: None,
        }
    }

    #[test]
    fn merge_client_env_includes_enabled_excludes_disabled() {
        let mut services = HashMap::new();
        services.insert("sccache".to_string(), default_sccache_service());
        let mut disabled = default_sccache_service();
        disabled.enabled = false;
        disabled
            .env
            .insert("DISABLED_ONLY".to_string(), "1".to_string());
        services.insert("other".to_string(), disabled);

        let env = merge_client_env(&services, &templates());
        assert_eq!(
            env.get("SCCACHE_SERVER_PORT").map(String::as_str),
            Some("4227")
        );
        assert_eq!(
            env.get(BUILD_SERVICE_CLIENT_ENV).map(String::as_str),
            Some("1")
        );
        assert_eq!(
            env.get("SCCACHE_DIR").map(String::as_str),
            Some("/home/u/.cache/sccache-cairn")
        );
        assert!(!env.contains_key("DISABLED_ONLY"));
    }

    #[test]
    fn the_config_fingerprint_does_not_depend_on_map_order() {
        let cfg = default_sccache_service();
        let fingerprints: std::collections::BTreeSet<String> = (0..16)
            .map(|_| {
                let mut copy = cfg.clone();
                copy.env = cfg.env.clone().into_iter().collect();
                copy.launch_env = cfg.launch_env.clone().into_iter().collect();
                service_config_fingerprint(&copy)
            })
            .chain([service_config_fingerprint(&cfg)])
            .collect();
        assert_eq!(fingerprints.len(), 1, "{fingerprints:?}");
    }

    #[test]
    fn recovery_exhaustion_survives_runtime_state_recreation() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = default_sccache_service();
        cfg.state_dir = Some(root.path().display().to_string());
        let templates = templates_in(root.path());
        let diagnosis = "the service remained down after 5 consecutive launch attempts";

        write_recovery_failure(&cfg, &templates, RECOVERY_FAILED_AFTER, diagnosis).unwrap();
        let restored = read_recovery_failure(&cfg, &templates).unwrap();
        assert_eq!(restored.consecutive_failures, RECOVERY_FAILED_AFTER);
        assert_eq!(restored.diagnosis, diagnosis);

        let failed_fingerprint = restored.config_fingerprint;
        cfg.env.insert("CONFIG_CHANGED".into(), "1".into());
        assert!(
            read_recovery_failure(&cfg, &templates).is_none(),
            "a changed service definition must ignore the stale persisted failure"
        );

        let mut runtime = BuildServiceRuntimeDiagnostic {
            consecutive_failures: RECOVERY_FAILED_AFTER,
            lifecycle: Some("recoveryFailed".into()),
            current_failure: Some(diagnosis.into()),
            failure_config: Some(failed_fingerprint),
            ..BuildServiceRuntimeDiagnostic::default()
        };
        assert!(reset_recovery_for_changed_config(
            &mut runtime,
            &cfg,
            &templates,
            99
        ));
        assert_eq!(runtime.consecutive_failures, 0);
        assert_eq!(runtime.lifecycle.as_deref(), Some("degraded"));
        assert!(runtime.current_failure.is_none());
    }

    pub(crate) struct FakeListenerControl {
        socket: std::sync::Arc<std::sync::Mutex<Option<std::net::TcpListener>>>,
        listening: std::sync::Mutex<bool>,
        process: std::sync::Mutex<ListenerProcess>,
        environ: Result<HashMap<String, String>, String>,
        terminated: std::sync::Mutex<Vec<u32>>,
    }

    fn fake_token(pid: u32) -> String {
        format!("start-{pid}")
    }

    impl FakeListenerControl {
        fn new(socket: Option<std::net::TcpListener>, pid: u32, executable: PathBuf) -> Self {
            Self {
                listening: std::sync::Mutex::new(socket.is_some()),
                socket: std::sync::Arc::new(std::sync::Mutex::new(socket)),
                process: std::sync::Mutex::new(ListenerProcess { pid, executable }),
                environ: Ok(HashMap::new()),
                terminated: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn is_listening(&self) -> bool {
            *self.listening.lock().unwrap()
        }

        fn relisten(&self, addr: &str, pid: u32) {
            *self.socket.lock().unwrap() = Some(std::net::TcpListener::bind(addr).unwrap());
            self.process.lock().unwrap().pid = pid;
            *self.listening.lock().unwrap() = true;
        }

        fn set_pid(&self, pid: u32) {
            self.process.lock().unwrap().pid = pid;
        }

        fn detached(pid: u32, executable: PathBuf) -> Self {
            let control = Self::new(None, pid, executable);
            *control.listening.lock().unwrap() = true;
            control
        }

        fn with_env(mut self, key: &str, value: &str) -> Self {
            self.environ
                .as_mut()
                .unwrap()
                .insert(key.to_string(), value.to_string());
            self
        }

        fn with_unreadable_environ(mut self) -> Self {
            self.environ = Err("read environment for listener pid 1: denied".to_string());
            self
        }
    }

    impl ListenerProcessControl for FakeListenerControl {
        fn listener(&self, _addr: &str) -> Result<Option<ListenerProcess>, String> {
            Ok(self
                .listening
                .lock()
                .unwrap()
                .then(|| self.process.lock().unwrap().clone()))
        }

        fn start_token(&self, pid: u32) -> Option<String> {
            Some(fake_token(pid))
        }

        fn environ(&self, _pid: u32) -> Result<HashMap<String, String>, String> {
            self.environ.clone()
        }

        fn terminate(&self, pid: u32) -> Result<(), String> {
            self.terminated.lock().unwrap().push(pid);
            *self.listening.lock().unwrap() = false;
            self.socket.lock().unwrap().take();
            Ok(())
        }
    }

    #[test]
    fn lsof_listener_selection_matches_exact_configured_address() {
        let output = concat!(
            "p100\n",
            "nTCP 0.0.0.0:4227 (LISTEN)\n",
            "p200\n",
            "nTCP 127.0.0.1:4227 (LISTEN)\n",
            "p300\n",
            "nTCP [::1]:4227 (LISTEN)\n",
        );
        assert_eq!(
            listener_pid_from_lsof(output, &["127.0.0.1:4227".to_string()]).unwrap(),
            Some(200)
        );
        assert_eq!(
            listener_pid_from_lsof(output, &["[::1]:4227".to_string()]).unwrap(),
            Some(300)
        );
    }

    #[test]
    fn lsof_listener_selection_refuses_ambiguous_exact_matches() {
        let output = "p100\nn127.0.0.1:4227\np200\nn127.0.0.1:4227\n";
        listener_pid_from_lsof(output, &["127.0.0.1:4227".to_string()]).unwrap_err();
    }

    fn sccache_services() -> HashMap<String, BuildServiceConfig> {
        HashMap::from([("sccache".to_string(), default_sccache_service())])
    }

    fn fit_routing(templates: &Templates) -> Routing {
        Routing {
            daemon_unfit: false,
            roots: root_strings(&managed_build_roots(templates)),
        }
    }

    #[test]
    fn a_build_inside_a_managed_root_is_pointed_at_the_daemon() {
        let routing = fit_routing(&templates());
        for build_dir in [
            "/home/u/.cairn/worktrees/cairn-1/src-tauri",
            "/home/u/.cairn/build-slots/cairn/slot-3",
        ] {
            let env = client_env_for(
                &sccache_services(),
                &templates(),
                ClientBuild::At(Path::new(build_dir)),
                &routing,
            );
            assert_eq!(
                env.get("SCCACHE_SERVER_PORT").map(String::as_str),
                Some("4227"),
                "{build_dir} builds where the daemon may write, so it should use it"
            );
            assert_eq!(
                env.get(BUILD_SERVICE_CLIENT_ENV).map(String::as_str),
                Some("1")
            );
            assert_eq!(
                env.get(BUILD_SERVICE_ROOTS_ENV).cloned(),
                Some(routing.roots.join(":"))
            );
            assert!(!env.contains_key(BUILD_SERVICE_UNFIT_ENV), "{env:?}");
        }
    }

    #[test]
    fn a_build_is_routed_only_from_a_root_the_daemon_may_serve() {
        let t = templates();
        let worktrees = canonical_path(Path::new("/home/u/.cairn/worktrees"))
            .display()
            .to_string();
        let routing = Routing {
            daemon_unfit: false,
            roots: vec![worktrees.clone()],
        };
        let cell = client_env_for(&sccache_services(), &t, ClientBuild::Cell, &routing);
        assert_eq!(
            cell.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
            Some("1")
        );
        assert_eq!(cell.get(BUILD_SERVICE_ROOTS_ENV), Some(&worktrees));
        let worktree = client_env_for(
            &sccache_services(),
            &t,
            ClientBuild::At(Path::new("/home/u/.cairn/worktrees/cairn-1")),
            &routing,
        );
        assert!(
            !worktree.contains_key(BUILD_SERVICE_UNFIT_ENV),
            "{worktree:?}"
        );
        let unproven = client_env_for(
            &sccache_services(),
            &t,
            ClientBuild::Cell,
            &Routing::default(),
        );
        assert_eq!(
            unproven.get(BUILD_SERVICE_ROOTS_ENV).map(String::as_str),
            Some("")
        );
        assert_eq!(
            unproven.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
            Some("1")
        );
    }

    #[test]
    fn a_build_outside_the_managed_roots_is_left_to_its_own_cache() {
        let env = client_env_for(
            &sccache_services(),
            &templates(),
            ClientBuild::At(Path::new("/home/u/projects/cairn")),
            &fit_routing(&templates()),
        );
        assert!(
            env.is_empty(),
            "the developer's own checkout must keep sccache's defaults and its own \
             unconfined server, not attach to the confined daemon: {env:?}"
        );
    }

    #[test]
    fn an_executor_cell_is_admitted_without_a_path() {
        let env = client_env_for(
            &sccache_services(),
            &templates(),
            ClientBuild::Cell,
            &fit_routing(&templates()),
        );
        assert_eq!(
            env.get("SCCACHE_SERVER_PORT").map(String::as_str),
            Some("4227")
        );
        assert_eq!(
            env.get(BUILD_SERVICE_CLIENT_ENV).map(String::as_str),
            Some("1")
        );
        assert!(!env.contains_key(BUILD_SERVICE_UNFIT_ENV), "{env:?}");
    }

    #[test]
    fn no_enabled_service_names_no_daemon() {
        let mut disabled = default_sccache_service();
        disabled.enabled = false;
        let services = HashMap::from([("sccache".to_string(), disabled)]);

        assert!(client_env_for(
            &services,
            &templates(),
            ClientBuild::Cell,
            &Routing::default()
        )
        .is_empty());
    }

    #[test]
    fn an_unrelated_service_does_not_claim_the_compile_cache_port() {
        let mut sccache = default_sccache_service();
        sccache.enabled = false;
        let mut other = BuildServiceConfig {
            enabled: true,
            ..default_sccache_service()
        };
        other.env = HashMap::from([("FOO".to_string(), "bar".to_string())]);
        let services = HashMap::from([
            ("sccache".to_string(), sccache),
            ("mycache".to_string(), other),
        ]);

        let env = client_env_for(
            &services,
            &templates(),
            ClientBuild::Cell,
            &fit_routing(&templates()),
        );
        assert_eq!(env.get("FOO").map(String::as_str), Some("bar"));
        assert!(
            !env.contains_key(BUILD_SERVICE_CLIENT_ENV),
            "only a service that supervises a compile-cache daemon may claim its \
             port against client auto-start: {env:?}"
        );
    }

    #[test]
    fn launch_service_spawns_expected_command() {
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .withf(|cfg| {
                cfg.program == "sccache"
                    && cfg.args.is_empty()
                    && cfg.env.get("SCCACHE_START_SERVER").map(String::as_str) == Some("1")
                    && cfg.env.get("SCCACHE_SERVER_PORT").map(String::as_str) == Some("4227")
                    && cfg.confinement.is_fenced()
            })
            .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(7, vec![]))));

        let child = launch_service(
            &spawner,
            &default_sccache_service(),
            &templates(),
            &[],
            vec![],
        )
        .expect("launch should succeed");
        assert_eq!(child.id(), 7);
    }

    #[test]
    fn a_daemon_is_granted_every_managed_roots_target_tree_by_construction() {
        let mut cfg = default_sccache_service();
        cfg.write.clear();
        let t = Templates {
            build_root: PathBuf::from("/Volumes/Builds/x"),
            ..templates()
        };
        let roots = managed_build_roots(&t);
        let expected: Vec<String> = roots
            .iter()
            .map(|root| sandbox::glob_to_regex(&target_grant_glob(root)))
            .collect();
        assert!(expected
            .iter()
            .any(|regex| regex.ends_with("/build-slots/.*/target/.*")));
        assert!(expected
            .iter()
            .any(|regex| regex.ends_with("/worktrees/.*/target/.*")));
        let config = build_service_spawn_config(&cfg, &t, &roots, vec![]).unwrap();
        let sandbox::Confinement::Fenced(policy) = &config.confinement else {
            panic!("a build service always launches fenced");
        };
        assert_eq!(policy.writable_regex, expected);
        for root in &roots {
            let grant =
                regex::Regex::new(&sandbox::glob_to_regex(&target_grant_glob(root))).unwrap();
            assert!(grant.is_match(
                &capability_probe_dir(root)
                    .join("out_1/probe.d")
                    .to_string_lossy()
            ));
            assert!(!grant.is_match(&root.join("cairn-1/src/lib.rs").to_string_lossy()));
        }
    }

    fn templates_in(root: &Path) -> Templates {
        Templates {
            home: root.to_path_buf(),
            cache_home: root.to_path_buf(),
            cairn_home: root.join(".cairn"),
            build_root: root.join(".cairn"),
            worktrees: root.join(".cairn").join("worktrees"),
            worktree: None,
        }
    }

    #[test]
    fn launch_service_creates_the_pinned_daemon_temp_dir() {
        let root = tempfile::tempdir().unwrap();
        let templates = templates_in(root.path());
        let cfg = default_sccache_service();
        let dirs = daemon_temp_dirs(&cfg, &templates);
        assert!(
            !dirs.is_empty(),
            "the default sccache service must pin a daemon temp dir"
        );
        for dir in &dirs {
            assert!(!dir.exists(), "precondition: {dir:?} should not exist yet");
        }

        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(7, vec![]))));
        launch_service(&spawner, &cfg, &templates, &[], vec![]).expect("launch should succeed");

        for dir in &dirs {
            assert!(dir.is_dir(), "daemon temp dir {dir:?} was not created");
        }
    }

    #[test]
    #[serial_test::serial(build_service_port)]
    fn startup_bind_conflict_adopts_healthy_compatible_server() {
        use mockall::Sequence;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = default_sccache_service();
        cfg.ready.as_mut().unwrap().tcp = Some(addr);

        let mut sequence = Sequence::new();
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::failing(10, "bind conflict", 1))));
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::failing(11, "", 0))));

        let control =
            FakeListenerControl::new(Some(listener), 42, PathBuf::from("/unused/sccache"));
        let grant_dir = tempfile::tempdir().unwrap();
        let t = templates();
        write_grant_record(
            grant_dir.path(),
            &grant_record(
                42,
                root_strings(&managed_build_roots(&t)),
                &cfg,
                &t,
                "/other",
            ),
        )
        .unwrap();
        let child = reconcile_launched_service(
            &spawner,
            &control,
            &cfg,
            &t,
            &unrecorded(&grant_dir),
            vec![],
            true,
        )
        .expect("healthy server should be adopted");
        assert!(child.is_none());
        assert!(control.terminated.lock().unwrap().is_empty());
    }

    fn grant_record(
        pid: u32,
        roots: Vec<String>,
        cfg: &BuildServiceConfig,
        templates: &Templates,
        launcher: &str,
    ) -> DaemonGrantRecord {
        DaemonGrantRecord {
            pid,
            start_token: fake_token(pid),
            launch_fingerprint: cfg.launch_fingerprint(templates),
            roots,
            write_globs: Vec::new(),
            launcher_cairn_home: launcher.to_string(),
            launched_at_unix_ms: 1,
        }
    }

    fn unrecorded(dir: &tempfile::TempDir) -> LaunchGrant<'_> {
        LaunchGrant {
            dir: dir.path(),
            roots: &[],
            condemned: None,
        }
    }

    #[test]
    #[serial_test::serial(build_service_port)]
    fn a_healthy_server_without_a_covering_grant_is_never_adopted() {
        let temp = tempfile::tempdir().unwrap();
        let executable = temp.path().join("sccache");
        std::fs::write(&executable, "fake").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = default_sccache_service();
        cfg.start = vec![executable.to_string_lossy().to_string()];
        cfg.ready.as_mut().unwrap().tcp = Some(addr);
        let mut spawner = MockProcessSpawner::new();
        spawner.expect_spawn().returning(|config| {
            Ok(Box::new(
                if config.env.contains_key("SCCACHE_START_SERVER") {
                    MockChildProcess::failing(10, "Address already in use", 1)
                } else {
                    MockChildProcess::failing(11, "", 0)
                },
            ))
        });
        let control = FakeListenerControl::new(Some(listener), 42, executable);
        let grant_dir = tempfile::tempdir().unwrap();
        match reconcile_launched_service(
            &spawner,
            &control,
            &cfg,
            &templates(),
            &unrecorded(&grant_dir),
            vec![],
            false,
        ) {
            Err(refused) => refused,
            Ok(_) => panic!("a daemon with no grant record must not be adopted"),
        };
        assert!(control.terminated.lock().unwrap().is_empty());
    }

    #[test]
    #[serial_test::serial(build_service_port)]
    fn startup_bind_conflict_terminates_verified_orphan_then_relaunches() {
        use mockall::Sequence;

        let temp = tempfile::tempdir().unwrap();
        let executable = temp.path().join("sccache");
        std::fs::write(&executable, "fake").unwrap();
        let executable = std::fs::canonicalize(executable).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = default_sccache_service();
        cfg.start = vec![executable.to_string_lossy().to_string()];
        cfg.ready.as_mut().unwrap().tcp = Some(addr);

        let mut sequence = Sequence::new();
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::failing(20, "bind conflict", 1))));
        for id in [21, 22] {
            spawner
                .expect_spawn()
                .times(1)
                .in_sequence(&mut sequence)
                .returning(move |_| Ok(Box::new(MockChildProcess::failing(id, "unhealthy", 1))));
        }
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(23, vec![]))));

        let control = FakeListenerControl::new(Some(listener), 4242, executable);
        let grant_dir = tempfile::tempdir().unwrap();
        let child = reconcile_launched_service(
            &spawner,
            &control,
            &cfg,
            &templates(),
            &unrecorded(&grant_dir),
            vec![],
            true,
        )
        .expect("verified orphan should be replaced")
        .expect("replacement should be supervised");
        assert_eq!(child.id(), 23);
        assert_eq!(*control.terminated.lock().unwrap(), vec![4242]);
    }

    #[test]
    fn listener_temp_dir_liveness_acts_only_on_confirmed_evidence() {
        let live = tempfile::tempdir().unwrap();
        let live = live.path().to_string_lossy().to_string();
        let reclaimed = tempfile::tempdir().unwrap();
        let reclaimed = reclaimed.path().to_string_lossy().to_string();
        std::fs::remove_dir_all(&reclaimed).unwrap();
        let sccache = PathBuf::from("/unused/sccache");
        let bound = || FakeListenerControl::detached(1, sccache.clone());

        let poisoned = bound().with_env("TMPDIR", &reclaimed);
        assert!(!listener_temp_dir_live(&poisoned, "127.0.0.1:1"));

        for (case, control) in [
            ("a live temp dir", bound().with_env("TMPDIR", &live)),
            ("no temp dir in the environment", bound()),
            (
                "a relative value BSD ps may have truncated",
                bound().with_env("TMPDIR", "folders"),
            ),
            (
                "an unreadable environment",
                bound().with_unreadable_environ(),
            ),
            (
                "no listener at all",
                FakeListenerControl::new(None, 1, sccache.clone()),
            ),
        ] {
            assert!(
                listener_temp_dir_live(&control, "127.0.0.1:1"),
                "{case} proves nothing and must not condemn the daemon"
            );
        }
    }

    #[test]
    #[serial_test::serial(build_service_port)]
    fn startup_bind_conflict_replaces_a_daemon_that_cannot_use_its_temp_dir() {
        use mockall::Sequence;

        let temp = tempfile::tempdir().unwrap();
        let executable = temp.path().join("sccache");
        std::fs::write(&executable, "fake").unwrap();
        let executable = std::fs::canonicalize(executable).unwrap();
        let reclaimed = tempfile::tempdir().unwrap();
        let reclaimed = reclaimed.path().to_string_lossy().to_string();
        std::fs::remove_dir_all(&reclaimed).unwrap();

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = default_sccache_service();
        cfg.start = vec![executable.to_string_lossy().to_string()];
        cfg.ready.as_mut().unwrap().tcp = Some(addr);

        let mut sequence = Sequence::new();
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::failing(30, "bind conflict", 1))));
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::failing(31, "", 0))));
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(33, vec![]))));

        let control = FakeListenerControl::new(Some(listener), 777, executable)
            .with_env("TMPDIR", &reclaimed);
        let grant_dir = tempfile::tempdir().unwrap();
        let child = reconcile_launched_service(
            &spawner,
            &control,
            &cfg,
            &templates(),
            &unrecorded(&grant_dir),
            vec![],
            true,
        )
        .expect("a daemon that cannot use its temp dir must be replaced")
        .expect("the replacement should be supervised");
        assert_eq!(child.id(), 33);
        assert_eq!(*control.terminated.lock().unwrap(), vec![777]);
    }

    #[test]
    #[serial_test::serial(build_service_port)]
    fn an_unvouched_verdict_never_terminates_a_listening_daemon() {
        let temp = tempfile::tempdir().unwrap();
        let executable = temp.path().join("sccache");
        std::fs::write(&executable, "fake").unwrap();
        let executable = std::fs::canonicalize(executable).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = default_sccache_service();
        cfg.start = vec![executable.to_string_lossy().to_string()];
        cfg.ready.as_mut().unwrap().tcp = Some(addr);

        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(MockChildProcess::failing(40, "unhealthy", 1))));

        let control = FakeListenerControl::new(Some(listener), 4242, executable);
        let grant_dir = tempfile::tempdir().unwrap();
        match reconcile_launched_service(
            &spawner,
            &control,
            &cfg,
            &templates(),
            &unrecorded(&grant_dir),
            vec![],
            false,
        ) {
            Err(refused) => refused,
            Ok(_) => panic!("an unvouched verdict must not authorize termination"),
        };
        assert!(
            control.terminated.lock().unwrap().is_empty(),
            "a daemon this runner cannot vouch for was killed anyway"
        );
    }

    #[test]
    #[serial_test::serial(build_service_port)]
    fn a_listener_that_dies_during_health_assessment_is_not_a_bind_conflict() {
        use mockall::Sequence;

        let root = tempfile::tempdir().unwrap();
        let executable = root.path().join("sccache");
        std::fs::write(&executable, "fake").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let mut cfg = default_sccache_service();
        cfg.start = vec![executable.to_string_lossy().to_string()];
        cfg.ready.as_mut().unwrap().tcp = Some(addr);
        let control = FakeListenerControl::new(Some(listener), 50, executable);
        let socket = control.socket.clone();

        let mut sequence = Sequence::new();
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::failing(50, "startup failed", 1))));
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(move |_| {
                socket.lock().unwrap().take();
                Ok(Box::new(MockChildProcess::failing(51, "unhealthy", 1)))
            });
        spawner
            .expect_spawn()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(52, vec![]))));

        let child = reconcile_launched_service(
            &spawner,
            &control,
            &cfg,
            &templates_in(root.path()),
            &unrecorded(&root),
            vec![],
            false,
        )
        .expect("a port which is free at decision time must permit another launch")
        .expect("the replacement launch must be supervised");
        assert_eq!(child.id(), 52);
        assert!(control.terminated.lock().unwrap().is_empty());
    }

    #[test]
    fn tcp_reachability_checks_every_resolved_address() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let live = listener.local_addr().unwrap();
        let closed: std::net::SocketAddr = CLOSED_ADDR.parse().unwrap();

        assert!(
            any_tcp_endpoint_reachable([closed, live]),
            "a closed first address must not hide a live address family"
        );
        assert!(
            !any_tcp_endpoint_reachable([closed]),
            "all closed addresses must report the endpoint free"
        );
    }

    #[test]
    fn destruction_authority_is_bounded_and_reset_only_by_health() {
        let mut state = BuildServiceRuntimeDiagnostic::default();
        assert!(state.may_destroy(), "the first attempt is always allowed");
        state.consecutive_failures = 1;
        assert!(
            !state.may_destroy(),
            "an unproven probe must not keep killing a daemon it cannot vouch for"
        );

        state.round_trip_proven = true;
        assert!(state.may_destroy());
        state.consecutive_failures = DESTRUCTIVE_ATTEMPT_LIMIT;
        assert!(!state.may_destroy());

        state.consecutive_failures = 0;
        assert!(state.may_destroy());
    }

    #[test]
    fn repeated_spawn_then_exit_reaches_backoff_and_recovery_failed() {
        let mut state = BuildServiceRuntimeDiagnostic::default();
        let mut waits = Vec::new();
        for attempt in 1..=RECOVERY_FAILED_AFTER {
            state.consecutive_failures = state.consecutive_failures.saturating_add(1);
            waits.push(restart_backoff(state.consecutive_failures, 0.0));
            state.restart_count += 1;
            state.generation += 1;
            state.enter(
                if state.consecutive_failures >= RECOVERY_FAILED_AFTER {
                    "recoveryFailed"
                } else {
                    "restarting"
                },
                u64::from(attempt),
            );
        }
        assert_eq!(state.consecutive_failures, RECOVERY_FAILED_AFTER);
        assert_eq!(state.lifecycle.as_deref(), Some("recoveryFailed"));
        assert!(waits.windows(2).all(|pair| pair[1] > pair[0]), "{waits:?}");
        assert!(waits.last().unwrap() >= &(RESTART_BACKOFF_MIN * 8));
        assert!(!state.may_destroy());
        assert!(recovery_exhausted(state.consecutive_failures));

        state.consecutive_failures = 0;
        state.round_trip_proven = true;
        state.enter("healthy", 99);
        assert!(state.may_destroy());
    }

    #[test]
    fn the_machine_wide_lock_admits_one_reconciler_and_releases_on_drop() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("state").join(".cairn-reconcile.lock");

        let owned = match lock_service_machine_wide(&path) {
            ReconcileOwnership::Owned(lock) => lock,
            _ => panic!("the first runner must take the lock"),
        };
        assert!(
            matches!(
                lock_service_machine_wide(&path),
                ReconcileOwnership::HeldElsewhere
            ),
            "a second runner must not reconcile the same service concurrently"
        );
        drop(owned);
        assert!(
            matches!(
                lock_service_machine_wide(&path),
                ReconcileOwnership::Owned(_)
            ),
            "the lock must be reusable once its holder is gone, or this runner \
             would stop reconciling after its first tick"
        );

        let blocked = temp.path().join("not-a-directory");
        std::fs::write(&blocked, "").unwrap();
        assert!(
            matches!(
                lock_service_machine_wide(&blocked.join("nested.lock")),
                ReconcileOwnership::Unavailable
            ),
            "an unusable lock must report itself, not masquerade as another owner"
        );

        let cfg = default_sccache_service();
        let dev = Templates {
            cairn_home: PathBuf::from("/home/u/.cairn-dev-agent-cairn-1-builder-0"),
            ..templates()
        };
        assert_eq!(
            machine_lock_path(&cfg, &templates(), "sccache"),
            machine_lock_path(&cfg, &dev, "sccache")
        );
    }

    #[test]
    fn foreign_listener_is_never_terminated() {
        let temp = tempfile::tempdir().unwrap();
        let expected = temp.path().join("sccache");
        let foreign = temp.path().join("postgres");
        std::fs::write(&expected, "fake").unwrap();
        std::fs::write(&foreign, "fake").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let control = FakeListenerControl::new(Some(listener), 99, foreign);
        let error = recover_listener_conflict(&control, &addr, &expected).unwrap_err();
        assert!(error.contains("refusing to terminate pid 99"));
        assert!(control.terminated.lock().unwrap().is_empty());
    }

    // WHY: A released ephemeral port can be rebound by any test or process before the probe; port 1
    // is never ephemeral and needs root to bind, so a connect to it is always refused.
    const CLOSED_ADDR: &str = "127.0.0.1:1";

    #[test]
    fn probe_health_tcp_liveness_healthy_when_listening_down_when_closed() {
        let spawner = MockProcessSpawner::new();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        assert_eq!(
            probe_health(
                &spawner,
                &ReadyProbe::tcp(addr),
                &HashMap::new(),
                Duration::from_secs(1),
            ),
            ServiceHealth::Healthy,
            "a listening port must probe healthy"
        );
        drop(listener);

        assert_eq!(
            probe_health(
                &spawner,
                &ReadyProbe::tcp(CLOSED_ADDR.to_string()),
                &HashMap::new(),
                Duration::from_secs(1),
            ),
            ServiceHealth::Down,
            "a closed port must probe down"
        );
    }

    #[test]
    fn probe_health_command_probe_down_on_failure_healthy_on_success() {
        let spawner = MockProcessSpawner::new();
        let failing = ReadyProbe {
            tcp: None,
            command: Some(vec!["false".to_string()]),
            round_trip: None,
        };
        assert_eq!(
            probe_health(&spawner, &failing, &HashMap::new(), Duration::from_secs(1)),
            ServiceHealth::Down
        );
        let ok = ReadyProbe {
            tcp: None,
            command: Some(vec!["true".to_string()]),
            round_trip: None,
        };
        assert_eq!(
            probe_health(&spawner, &ok, &HashMap::new(), Duration::from_secs(1)),
            ServiceHealth::Healthy
        );
    }

    fn round_trip_cmd() -> Vec<String> {
        vec!["sccache".to_string(), "--show-stats".to_string()]
    }

    #[test]
    fn round_trip_reports_the_outcome_behind_its_verdict() {
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(MockChildProcess::failing(1, "", 0))));
        let answered = run_round_trip(
            &spawner,
            &round_trip_cmd(),
            &HashMap::new(),
            Duration::from_secs(1),
        );
        assert!(answered.healthy());
        assert_eq!(
            answered.outcome,
            RoundTripOutcome::Exited {
                success: true,
                code: Some(0)
            }
        );

        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(MockChildProcess::failing(1, "boom", 1))));
        let refused = run_round_trip(
            &spawner,
            &round_trip_cmd(),
            &HashMap::new(),
            Duration::from_secs(1),
        );
        assert!(!refused.healthy());
        assert_eq!(
            refused.outcome,
            RoundTripOutcome::Exited {
                success: false,
                code: Some(1)
            }
        );
        assert!(refused.diagnostic.contains("boom"), "{refused:?}");

        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(1, vec![]))));
        let hung = run_round_trip(
            &spawner,
            &round_trip_cmd(),
            &HashMap::new(),
            Duration::from_millis(40),
        );
        assert!(!hung.healthy());
        assert_eq!(hung.outcome, RoundTripOutcome::TimedOut);
        assert!(hung.elapsed >= Duration::from_millis(40));
    }

    #[test]
    fn round_trip_carries_the_statistics_report_it_asked_for() {
        let report: Vec<String> = SAMPLE_STATS.lines().map(str::to_string).collect();
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(move |_| Ok(Box::new(MockChildProcess::with_stdout(1, report.clone()))));
        let round_trip = run_round_trip(
            &spawner,
            &round_trip_cmd(),
            &HashMap::new(),
            Duration::from_secs(1),
        );
        let stats = parse_cache_stats(&round_trip.stdout).expect("the report must parse");
        assert_eq!(stats.compile_requests, 4_812);
        assert_eq!(stats.cache_hits, 4_101);
    }

    const SAMPLE_STATS: &str = "\
Compile requests                   4812
Compile requests executed           502
Cache hits                         4101
Cache misses                        502
Cache hits rate                   89.09 %
Cache timeouts                        0
Cache read errors                     1
Forced recaches                       0
Cache write errors                    2
Cache errors                          0
Compilations                        502
Compilation failures                  0
Non-cacheable compilations            0
Non-cacheable calls                 209
Cache location                  Local disk: \"/Users/u/.cache/sccache-cairn\"
Cache size                       12 GiB
Max cache size                       50 GiB
";

    const FAILING_STATS: &str = "\
Compile requests                   1056
Compile requests executed           230
Cache hits                            0
Cache misses                          0
Cache timeouts                        0
Cache read errors                     0
Forced recaches                       0
Cache write errors                    0
Cache errors                          2
Compilations                          0
Compilation failures                228
Non-cacheable compilations            0
Non-cacheable calls                 823
Cache location                  Local disk: \"/Users/u/.cache/sccache-cairn\"
Cache size                      438 MiB
Max cache size                       50 GiB
";

    const WARM_CACHE_BROKEN_CRATE_STATS: &str = "\
Compile requests                    900
Compile requests executed             8
Cache hits                          850
Cache misses                          0
Cache timeouts                        0
Cache read errors                     0
Forced recaches                       0
Cache write errors                    0
Cache errors                          0
Compilations                          0
Compilation failures                  8
Non-cacheable compilations            0
Non-cacheable calls                  42
Cache location                  Local disk: \"/Users/u/.cache/sccache-cairn\"
Cache size                       12 GiB
Max cache size                       50 GiB
";

    fn answering_with(report: &str) -> MockChildProcess {
        let lines: Vec<String> = report.lines().map(str::to_string).collect();
        let mut child = MockChildProcess::with_stdout(1, lines);
        child.set_exited();
        child
    }

    fn probe_for(addr: String) -> ReadyProbe {
        ReadyProbe {
            tcp: Some(addr),
            command: None,
            round_trip: Some(round_trip_cmd()),
        }
    }

    fn spawner_where_the_probe(succeeds: bool, report: &'static str) -> MockProcessSpawner {
        let mut spawner = MockProcessSpawner::new();
        spawner.expect_spawn().returning(move |config| {
            if config.program == "rustc" {
                return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
            }
            if config.args.iter().any(|arg| arg == "--show-stats") {
                return Ok(Box::new(answering_with(report)));
            }
            Ok(Box::new(if succeeds {
                MockChildProcess::failing(1, "", 0)
            } else {
                MockChildProcess::failing(1, "error: Operation not permitted (os error 1)", 1)
            }))
        });
        spawner
    }

    fn capability_service() -> (
        BuildServiceConfig,
        Templates,
        Vec<String>,
        tempfile::TempDir,
    ) {
        let temp = tempfile::tempdir().unwrap();
        let templates = templates_in(temp.path());
        let roots = root_strings(&managed_build_roots(&templates));
        (default_sccache_service(), templates, roots, temp)
    }

    fn spawner_for_daemon_granted(granted: Vec<PathBuf>) -> MockProcessSpawner {
        let mut spawner = MockProcessSpawner::new();
        spawner.expect_spawn().returning(move |config| {
            if config.program == "rustc" {
                return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
            }
            if config.args.iter().any(|arg| arg == "--show-stats") {
                return Ok(Box::new(answering_with(FAILING_STATS)));
            }
            let out = config
                .args
                .iter()
                .skip_while(|arg| *arg != "--out-dir")
                .nth(1)
                .cloned()
                .unwrap_or_default();
            Ok(Box::new(
                if granted.iter().any(|root| Path::new(&out).starts_with(root)) {
                    MockChildProcess::failing(1, "", 0)
                } else {
                    MockChildProcess::failing(1, "error: Operation not permitted (os error 1)", 1)
                },
            ))
        });
        spawner
    }

    #[test]
    fn a_daemon_granted_only_a_neutral_directory_is_unfit_for_every_managed_root() {
        let (cfg, templates, roots, _site) = capability_service();
        let spawner =
            spawner_for_daemon_granted(vec![canonical_path(&templates.home.join(".cache"))]);

        let report = probe_daemon_fitness(
            &spawner,
            &cfg,
            &templates,
            &HashMap::new(),
            &roots,
            Duration::from_secs(1),
        );

        assert_eq!(report.roots.len(), 2, "{report:?}");
        for root in &roots {
            match &report.roots[root] {
                RootFitness::Unfit { summary, detail } => {
                    assert_eq!(summary, "write refused");
                    assert!(detail.contains("Operation not permitted"), "{detail}");
                    assert!(detail.contains(root.as_str()), "{detail}");
                }
                other => panic!("{root} must be unfit, not {other:?}"),
            }
            assert!(capability_probe_dir(Path::new(root)).starts_with(root));
        }
        assert_eq!(
            report.daemon_unfit, None,
            "a missing root is not a broken daemon"
        );
    }

    #[test]
    fn a_daemon_granted_one_root_is_unfit_only_for_the_other() {
        let (cfg, templates, roots, _site) = capability_service();
        let worktrees = roots[0].clone();
        let cells = roots[1].clone();
        let spawner = spawner_for_daemon_granted(vec![PathBuf::from(&worktrees)]);

        let report = probe_daemon_fitness(
            &spawner,
            &cfg,
            &templates,
            &HashMap::new(),
            &roots,
            Duration::from_secs(1),
        );

        assert_eq!(report.roots[&worktrees], RootFitness::Proven);
        assert!(
            matches!(&report.roots[&cells], RootFitness::Unfit { summary, .. } if summary == "write refused"),
            "{report:?}"
        );
        let mut state = BuildServiceRuntimeDiagnostic {
            own_roots: roots.clone(),
            ..BuildServiceRuntimeDiagnostic::default()
        };
        state.observe_incarnation(Some((7, fake_token(7))), &roots);
        state.apply_fitness(report, 0);
        assert_eq!(state.routable_roots(), vec![worktrees]);
    }

    #[test]
    fn a_daemon_proven_unable_to_compile_is_unfit_for_the_root() {
        let spawner = spawner_where_the_probe(false, FAILING_STATS);
        let (cfg, templates, roots, _site) = capability_service();

        let report = probe_daemon_fitness(
            &spawner,
            &cfg,
            &templates,
            &HashMap::new(),
            &roots[..1],
            Duration::from_secs(1),
        );

        match &report.roots[&roots[0]] {
            RootFitness::Unfit { detail, .. } => assert!(
                detail.contains("trivially valid"),
                "the reason must name the experiment that produced it: {detail}"
            ),
            other => panic!("expected an unfit root, not {other:?}"),
        }
    }

    #[test]
    fn a_working_daemon_survives_a_developer_iterating_on_a_broken_crate() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let probe = probe_for(listener.local_addr().unwrap().to_string());
        let spawner = spawner_where_the_probe(true, WARM_CACHE_BROKEN_CRATE_STATS);
        let control = FakeListenerControl::new(None, 1, PathBuf::from("/unused/sccache"));
        let (cfg, templates, roots, _site) = capability_service();

        let observation = assess_service(
            &spawner,
            &control,
            &probe,
            &HashMap::new(),
            Duration::from_secs(1),
            None,
        );
        assert_eq!(observation.health, ServiceHealth::Healthy);
        let report = probe_daemon_fitness(
            &spawner,
            &cfg,
            &templates,
            &HashMap::new(),
            &roots,
            Duration::from_secs(1),
        );
        assert!(
            report
                .roots
                .values()
                .all(|fitness| *fitness == RootFitness::Proven),
            "the daemon compiled the probe, so the failures are the code's and not its own: {report:?}"
        );
        assert_eq!(report.daemon_unfit, None);
    }

    #[test]
    fn a_daemon_still_compiling_the_probe_at_the_deadline_is_not_condemned() {
        let mut spawner = MockProcessSpawner::new();
        spawner.expect_spawn().returning(|config| {
            Ok(Box::new(if config.program == "rustc" {
                MockChildProcess::failing(1, "", 0)
            } else {
                MockChildProcess::with_stdout(1, vec![])
            }))
        });
        let (cfg, templates, roots, _site) = capability_service();
        let report = probe_daemon_fitness(
            &spawner,
            &cfg,
            &templates,
            &HashMap::new(),
            &roots[..1],
            Duration::from_millis(40),
        );
        assert!(
            matches!(report.roots[&roots[0]], RootFitness::Inconclusive(_)),
            "{report:?}"
        );
        assert_eq!(report.daemon_unfit, None);
    }

    #[test]
    fn counters_alone_never_condemn_a_daemon() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let probe = probe_for(listener.local_addr().unwrap().to_string());
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(answering_with(FAILING_STATS))));
        let control = FakeListenerControl::new(None, 1, PathBuf::from("/unused/sccache"));

        let observation = assess_service(
            &spawner,
            &control,
            &probe,
            &HashMap::new(),
            Duration::from_secs(1),
            None,
        );

        assert_eq!(
            observation.health,
            ServiceHealth::Healthy,
            "counters alone may never condemn a daemon: they cannot tell a denied write \
             from a crate that does not compile"
        );
        assert_eq!(observation.unfit, None);
    }

    #[test]
    fn an_unfit_daemon_costs_a_build_its_cache_hits_and_not_its_lane() {
        let unfit_daemon = Routing {
            daemon_unfit: true,
            ..fit_routing(&templates())
        };
        let unfit = client_env_for(
            &sccache_services(),
            &templates(),
            ClientBuild::Cell,
            &unfit_daemon,
        );
        assert_eq!(
            unfit.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
            Some("1")
        );
        assert_eq!(
            unfit.get("RUSTC_WRAPPER").map(String::as_str),
            Some("/home/u/.cairn/bin/cache-wrapper.sh"),
            "the wrapper must not move, or degrading would rebuild the world"
        );

        let fit = client_env_for(
            &sccache_services(),
            &templates(),
            ClientBuild::Cell,
            &fit_routing(&templates()),
        );
        assert!(!fit.contains_key(BUILD_SERVICE_UNFIT_ENV));

        let unclaimed = client_env_for(
            &sccache_services(),
            &templates(),
            ClientBuild::At(Path::new("/home/u/projects/cairn")),
            &unfit_daemon,
        );
        assert!(unclaimed.is_empty(), "{unclaimed:?}");
    }

    #[test]
    fn cache_statistics_parse_by_exact_label_or_not_at_all() {
        let stats = parse_cache_stats(SAMPLE_STATS).expect("a real report must parse");
        assert_eq!(stats.compile_requests, 4_812);
        assert_eq!(
            stats.cache_hits, 4_101,
            "the rate line must not be read here"
        );
        assert_eq!(stats.cache_misses, 502);
        assert_eq!(stats.non_cacheable, 209);
        assert_eq!(stats.cache_errors, 3);
        assert_eq!(stats.cache_size_bytes, Some(12 * 1024 * 1024 * 1024));
        assert_eq!(stats.max_cache_size_bytes, Some(50 * 1024 * 1024 * 1024));
        assert_eq!(stats.hit_rate(), Some(4_101.0 / 4_603.0));
        assert_eq!(stats.compiles_executed, 502);
        assert_eq!(stats.compilations, 502);
        assert_eq!(stats.compile_failures, 0);

        let failing = parse_cache_stats(FAILING_STATS).expect("a real report must parse");
        assert_eq!(failing.compiles_executed, 230);
        assert_eq!(failing.compilations, 0);
        assert_eq!(failing.compile_failures, 228);

        for unusable in [
            "",
            "sccache: error: Address already in use (os error 48)",
            "Cache hits                         4101",
        ] {
            assert_eq!(
                parse_cache_stats(unusable),
                None,
                "a response with no compile-request count is not a sample: {unusable:?}"
            );
        }
    }

    #[test]
    fn executable_identity_matches_a_bare_name_without_matching_a_stranger() {
        let expected = Path::new("/opt/homebrew/Cellar/sccache/0.15.0/bin/sccache");
        assert!(
            same_executable(Path::new("sccache"), expected),
            "a bare name is the whole of what `ps -o comm=` reports for our own daemon"
        );
        assert!(!same_executable(Path::new("postgres"), expected));
        assert!(!same_executable(Path::new("bin/sccache"), expected));
        assert!(!same_executable(Path::new(""), expected));
        assert!(!same_executable(
            Path::new("/usr/local/bin/sccache"),
            expected
        ));
    }

    #[test]
    fn restart_backoff_grows_to_a_ceiling_and_is_spread() {
        assert_eq!(restart_backoff(1, 0.0), RESTART_BACKOFF_MIN);
        assert_eq!(restart_backoff(2, 0.0), RESTART_BACKOFF_MIN * 2);
        assert_eq!(restart_backoff(3, 0.0), RESTART_BACKOFF_MIN * 4);
        assert_eq!(restart_backoff(20, 0.0), RESTART_BACKOFF_MAX);
        assert_eq!(restart_backoff(u32::MAX, 0.0), RESTART_BACKOFF_MAX);
        assert!(restart_backoff(1, 1.0) > restart_backoff(1, 0.0));
        assert!(restart_backoff(20, 1.0) <= RESTART_BACKOFF_MAX.mul_f64(1.5));
        assert_eq!(restart_backoff(1, f64::NAN), RESTART_BACKOFF_MIN);
    }

    #[test]
    fn byte_sizes_parse_only_when_the_unit_is_understood() {
        assert_eq!(parse_bytes("50 GiB"), Some(50 * 1024 * 1024 * 1024));
        assert_eq!(parse_bytes("349 MiB"), Some(349 * 1024 * 1024));
        assert_eq!(parse_bytes("12"), Some(12));
        assert_eq!(parse_bytes("1.5 KiB"), Some(1_536));
        assert_eq!(parse_bytes("unknown"), None);
        assert_eq!(parse_bytes("12 parsecs"), None);
    }

    #[test]
    fn diagnostics_are_bounded_to_their_tail_on_a_character_boundary() {
        assert_eq!(bounded_tail("  boom  "), "boom");
        let long = format!("{}THE ACTUAL ERROR", "\u{e9}".repeat(DIAGNOSTIC_BYTES));
        let bounded = bounded_tail(&long);
        assert!(bounded.len() <= DIAGNOSTIC_BYTES + 4);
        assert!(bounded.ends_with("THE ACTUAL ERROR"));
        assert!(bounded.starts_with('\u{2026}'));
    }

    #[test]
    fn probe_health_healthy_when_listening_and_round_trip_clean() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let probe = ReadyProbe {
            tcp: Some(addr),
            command: None,
            round_trip: Some(round_trip_cmd()),
        };
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(MockChildProcess::failing(1, "", 0))));
        assert_eq!(
            probe_health(&spawner, &probe, &HashMap::new(), Duration::from_secs(1)),
            ServiceHealth::Healthy
        );
    }

    #[test]
    fn probe_health_wedged_when_listening_but_round_trip_hangs() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let probe = ReadyProbe {
            tcp: Some(addr),
            command: None,
            round_trip: Some(round_trip_cmd()),
        };
        let mut spawner = MockProcessSpawner::new();
        spawner
            .expect_spawn()
            .returning(|_| Ok(Box::new(MockChildProcess::with_stdout(1, vec![]))));
        assert_eq!(
            probe_health(&spawner, &probe, &HashMap::new(), Duration::from_millis(40)),
            ServiceHealth::Wedged
        );
    }

    #[test]
    fn probe_health_down_when_port_closed_skips_round_trip() {
        let probe = ReadyProbe {
            tcp: Some(CLOSED_ADDR.to_string()),
            command: None,
            round_trip: Some(round_trip_cmd()),
        };
        let spawner = MockProcessSpawner::new();
        assert_eq!(
            probe_health(&spawner, &probe, &HashMap::new(), Duration::from_secs(1)),
            ServiceHealth::Down
        );
    }

    #[test]
    fn agent_advisory_speaks_only_for_a_currently_unhealthy_service() {
        let recovered = BuildServiceDiagnosticSnapshot {
            name: "sccache".into(),
            configured: true,
            enabled: true,
            supervised_child: false,
            config_fingerprint: Some("current".into()),
            state_dir: Some("/Users/someone/.cairn/sccache".into()),
            error_log_tail: Some("sccache: error: Address already in use (os error 48)".into()),
            runtime: BuildServiceRuntimeDiagnostic {
                last_health: Some("healthy".into()),
                failure_config: Some("current".into()),
                current_failure: None,
                ..BuildServiceRuntimeDiagnostic::default()
            },
        };
        assert_eq!(recovered.agent_advisory(), None);
        assert!(recovered.error_log_tail.is_some());

        let mut wedged = recovered.clone();
        wedged.runtime.last_health = Some("wedged".into());
        let advisory = wedged.agent_advisory().expect("a wedged daemon advises");
        assert!(advisory.contains("sccache"));
        for operator_only in [
            "supervisedChild",
            "lastHealth",
            "configured=",
            "/Users/",
            "Address already in use",
        ] {
            assert!(
                !advisory.contains(operator_only),
                "advisory must not carry {operator_only}: {advisory}"
            );
        }

        let mut failing = recovered.clone();
        failing.runtime.current_failure = Some("sccache: error: Address already in use".into());
        assert!(failing.agent_advisory().is_some());

        let mut disabled = failing.clone();
        disabled.enabled = false;
        assert_eq!(disabled.agent_advisory(), None);
    }

    #[test]
    fn cache_hit_read_failure_is_unfit() {
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut spawner = MockProcessSpawner::new();
        spawner.expect_spawn().returning(move |config| {
            if config.program == "rustc" {
                return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
            }
            if config.args.iter().any(|arg| arg == "--show-stats") {
                return Ok(Box::new(answering_with(SAMPLE_STATS)));
            }
            Ok(Box::new(if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                MockChildProcess::failing(1, "", 0)
            } else {
                MockChildProcess::failing(1, "memory map must have a non-zero length", 1)
            }))
        });
        let (cfg, templates, roots, _site) = capability_service();
        let report = probe_daemon_fitness(
            &spawner,
            &cfg,
            &templates,
            &HashMap::new(),
            &roots[..1],
            Duration::from_secs(1),
        );
        assert_eq!(report.roots[&roots[0]], RootFitness::Proven);
        let reason = report
            .daemon_unfit
            .expect("a failed hit condemns the daemon");
        assert!(
            reason.contains("serve the cache entry it had just written"),
            "{reason}"
        );
        assert!(
            reason.contains("memory map must have a non-zero length"),
            "{reason}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn unresolved_corruption_survives_a_healthy_generic_probe() {
        let reason = "compile-cache corruption reported: corrupt archive".to_string();
        let mut state = BuildServiceRuntimeDiagnostic {
            last_health: Some("wedged".into()),
            last_probe: Some(reason.clone()),
            current_failure: Some(reason.clone()),
            stats_gap: Some(reason.clone()),
            unfit: Some(reason.clone()),
            unresolved_corruption: true,
            ..BuildServiceRuntimeDiagnostic::default()
        };

        assert!(!state.clear_unfit_after_healthy_probe(99));

        assert_eq!(state.unfit.as_deref(), Some(reason.as_str()));
        assert_eq!(state.current_failure.as_deref(), Some(reason.as_str()));
        assert_eq!(state.lifecycle.as_deref(), Some("degraded"));
    }

    #[test]
    fn corruption_quarantine_removes_only_sharded_empty_entries() {
        let root = tempfile::tempdir().unwrap();
        let shard = root.path().join("cache").join("ab").join("cd");
        std::fs::create_dir_all(&shard).unwrap();
        let corrupt = shard.join("corrupt");
        let healthy = shard.join("healthy");
        let metadata = root.path().join(".cairn-reconcile.lock");
        std::fs::write(&corrupt, []).unwrap();
        std::fs::write(&healthy, b"archive").unwrap();
        std::fs::write(&metadata, []).unwrap();

        assert_eq!(
            quarantine_zero_length_cache_entries(root.path()),
            vec![corrupt.clone()]
        );
        assert!(!corrupt.exists());
        assert!(healthy.exists());
        assert!(metadata.exists());
    }

    async fn test_orchestrator(config_dir: &Path) -> Orchestrator {
        let local = LocalDb::open_migrated_for_test(config_dir.join("build-services.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    // WHY: The state directory is pinned inside config_dir because the machine-wide reconcile lock
    // lives inside it; otherwise it falls back to the real home, shared with a running Cairn.
    fn write_sccache_settings(config_dir: &Path, enabled: bool) {
        let state_dir = config_dir.join("sccache-state").display().to_string();
        std::fs::write(
            crate::config::settings::get_settings_path(config_dir),
            format!(
                "buildServices:\n  sccache:\n    enabled: {enabled}\n    stateDir: {state_dir:?}\n    start:\n      - /opt/sccache\n"
            ),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn compile_cache_health_answers_from_the_published_observation() {
        let config_dir = tempfile::tempdir().unwrap();
        write_sccache_settings(config_dir.path(), true);
        let orch = test_orchestrator(config_dir.path()).await;

        *orch.compile_cache_service.write().unwrap() = Some(ObservedCompileCacheService {
            name: "sccache".to_string(),
            enabled: true,
            installed: false,
        });

        let health = orch
            .compile_cache_health_given(None)
            .expect("a configured compile cache must be reported");
        assert_eq!(health.service, "sccache");
        assert_eq!(health.state, CompileCacheState::NotInstalled);

        std::fs::remove_file(crate::config::settings::get_settings_path(
            config_dir.path(),
        ))
        .unwrap();
        assert_eq!(
            orch.compile_cache_health_given(None)
                .map(|health| health.state),
            Some(CompileCacheState::NotInstalled)
        );
    }

    #[tokio::test]
    async fn reconcile_publishes_what_it_observed_before_it_can_bail_out() {
        let config_dir = tempfile::tempdir().unwrap();
        write_sccache_settings(config_dir.path(), true);
        let orch = test_orchestrator(config_dir.path()).await;

        let reconciling = orch.build_service_reconcile.lock().unwrap();
        orch.ensure_build_services_ready();
        assert_eq!(
            orch.observed_compile_cache_service(),
            Some(ObservedCompileCacheService {
                name: "sccache".to_string(),
                enabled: true,
                installed: true,
            })
        );

        write_sccache_settings(config_dir.path(), false);
        orch.ensure_build_services_ready();
        drop(reconciling);
        assert_eq!(
            orch.observed_compile_cache_service()
                .map(|service| service.enabled),
            Some(false),
            "a settings edit must reach the panel through the next reconcile"
        );
        assert_eq!(
            orch.compile_cache_health().map(|health| health.state),
            Some(CompileCacheState::Disabled)
        );
    }

    #[tokio::test]
    async fn a_read_never_establishes_the_observation_it_is_missing() {
        let config_dir = tempfile::tempdir().unwrap();
        write_sccache_settings(config_dir.path(), true);
        let orch = test_orchestrator(config_dir.path()).await;

        assert_eq!(orch.compile_cache_health(), None);
        assert_eq!(
            orch.observed_compile_cache_service(),
            None,
            "reading must leave the observation unestablished, not fill it in"
        );

        let reconciling = orch.build_service_reconcile.lock().unwrap();
        orch.ensure_build_services_ready();
        drop(reconciling);
        assert_eq!(
            orch.compile_cache_health().map(|health| health.service),
            Some("sccache".to_string())
        );
    }

    #[tokio::test]
    async fn an_unsupported_service_sandbox_reports_disabled_with_its_reason_and_never_launches() {
        const REASON: &str = "this host cannot confine a build service";
        let config_dir = tempfile::tempdir().unwrap();
        write_sccache_settings(config_dir.path(), true);
        let mut spawner = MockProcessSpawner::new();
        spawner.expect_spawn().times(0);
        let orch = test_orchestrator_with(config_dir.path(), spawner).await;

        orch.ensure_build_services_ready_given(Some(REASON));
        orch.ensure_build_services_ready_given(Some(REASON));

        let health = orch
            .compile_cache_health_given(Some(REASON))
            .expect("a configured compile cache must be reported");
        assert_eq!(health.state, CompileCacheState::Disabled);
        assert_eq!(health.condition.as_deref(), Some(REASON));
        assert_eq!(health.consecutive_failures, 0);
        assert_eq!(health.next_attempt_unix_ms, None);
        assert_eq!(health.restart_count, 0);
    }

    #[test]
    fn the_spawn_config_is_always_fenced_with_the_root_grants() {
        let t = templates();
        let roots = managed_build_roots(&t);
        let config =
            build_service_spawn_config(&default_sccache_service(), &t, &roots, vec![]).unwrap();
        let sandbox::Confinement::Fenced(policy) = &config.confinement else {
            panic!("a build service always launches fenced");
        };
        assert!(!policy.writable_regex.is_empty());
        #[cfg(target_os = "linux")]
        {
            let mut command = std::process::Command::new("/bin/true");
            let refused = sandbox::install_pre_exec(&mut command, policy)
                .expect_err("Linux refuses the daemon's real policy");
            assert_eq!(refused.kind(), std::io::ErrorKind::Unsupported);
        }
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn service_sandbox_unsupported_matches_the_platform() {
        assert_eq!(service_sandbox_unsupported(), None);
    }

    #[test]
    fn a_record_for_another_pid_or_start_token_is_not_this_daemons_grant() {
        let dir = tempfile::tempdir().unwrap();
        let t = templates();
        let cfg = default_sccache_service();
        let own = root_strings(&managed_build_roots(&t));
        let control = FakeListenerControl::detached(42, PathBuf::from("/unused/sccache"));

        write_grant_record(
            dir.path(),
            &grant_record(41, own.clone(), &cfg, &t, "/other"),
        )
        .unwrap();
        match running_grant_verdict(&control, "127.0.0.1:1", &cfg, &t, dir.path()) {
            GrantVerdict::Stale(stale) => {
                assert!(
                    stale.reason.contains("not the listening pid 42"),
                    "{stale:?}"
                );
                assert_eq!(
                    stale.record, None,
                    "a record about another process covers nothing"
                );
            }
            covered => panic!("{covered:?}"),
        }

        let mut reused = grant_record(42, own.clone(), &cfg, &t, "/other");
        reused.start_token = "start-earlier".into();
        write_grant_record(dir.path(), &reused).unwrap();
        assert!(matches!(
            running_grant_verdict(&control, "127.0.0.1:1", &cfg, &t, dir.path()),
            GrantVerdict::Stale(GrantStale { record: None, .. })
        ));

        write_grant_record(dir.path(), &grant_record(42, own, &cfg, &t, "/other")).unwrap();
        assert!(matches!(
            running_grant_verdict(&control, "127.0.0.1:1", &cfg, &t, dir.path()),
            GrantVerdict::Covered(_)
        ));
    }

    #[test]
    fn runners_sharing_a_daemon_converge_on_the_union_of_their_roots() {
        let dir = tempfile::tempdir().unwrap();
        let installed = templates();
        let dev = Templates {
            cairn_home: PathBuf::from("/home/u/.cairn-dev-x"),
            build_root: PathBuf::from("/Volumes/Builds/dev-x"),
            ..templates()
        };
        let installed_roots = root_strings(&managed_build_roots(&installed));
        let dev_roots = root_strings(&managed_build_roots(&dev));
        register_runner_roots(dir.path(), &dev, &dev_roots).unwrap();
        let mut gone = std::process::Command::new("true").spawn().unwrap();
        let gone_pid = gone.id();
        gone.wait().unwrap();
        let stale_path = registration_path(dir.path(), Path::new("/home/u/.cairn-gone"));
        write_json_atomically(
            &stale_path,
            &RootRegistration {
                cairn_home: "/home/u/.cairn-gone".into(),
                roots: vec!["/gone/build-slots".into()],
                runner_pid: gone_pid,
                runner_start_token: Some("long-gone".into()),
                updated_at_unix_ms: 1,
            },
        )
        .unwrap();

        let union = live_registered_roots(dir.path(), &installed_roots);
        assert_eq!(&union[..installed_roots.len()], &installed_roots[..]);
        for root in &dev_roots {
            assert!(
                union.contains(root),
                "{union:?} lacks the live runner's {root}"
            );
        }
        assert!(!union.contains(&"/gone/build-slots".to_string()));
        assert!(
            !stale_path.exists(),
            "a gone runner's registration is pruned"
        );

        let mut dev_cfg = default_sccache_service();
        dev_cfg.write.push("/dev/only/**".into());
        let control = FakeListenerControl::detached(42, PathBuf::from("/unused/sccache"));
        write_grant_record(
            dir.path(),
            &grant_record(42, union, &dev_cfg, &dev, "/home/u/.cairn-dev-x"),
        )
        .unwrap();
        assert!(matches!(
            running_grant_verdict(
                &control,
                "127.0.0.1:1",
                &default_sccache_service(),
                &installed,
                dir.path()
            ),
            GrantVerdict::Covered(_)
        ));
        assert!(matches!(
            running_grant_verdict(&control, "127.0.0.1:1", &dev_cfg, &dev, dir.path()),
            GrantVerdict::Covered(_)
        ));
    }

    #[test]
    fn a_fresh_incarnation_routes_nothing_until_each_root_is_proven() {
        let roots = vec!["/r/worktrees".to_string(), "/r/build-slots".to_string()];
        let mut state = BuildServiceRuntimeDiagnostic {
            own_roots: roots.clone(),
            ..BuildServiceRuntimeDiagnostic::default()
        };
        state.observe_incarnation(Some((1, fake_token(1))), &roots);
        state.proven_roots = roots.clone();
        assert_eq!(state.routable_roots(), roots);

        state.observe_incarnation(Some((2, fake_token(2))), &roots);
        assert!(state.routable_roots().is_empty());
        assert_eq!(state.routing().roots, Vec::<String>::new());
        assert_eq!(state.roots_awaiting_probe(0), roots);

        state.apply_fitness(
            FitnessReport {
                roots: BTreeMap::from([(roots[0].clone(), RootFitness::Proven)]),
                daemon_unfit: None,
            },
            0,
        );
        assert_eq!(state.routable_roots(), vec![roots[0].clone()]);

        let inconclusive = || FitnessReport {
            roots: BTreeMap::from([(roots[1].clone(), RootFitness::Inconclusive("queued".into()))]),
            daemon_unfit: None,
        };
        state.apply_fitness(inconclusive(), 1_000);
        assert!(state.roots_awaiting_probe(1_000).is_empty());
        assert_eq!(state.roots_awaiting_probe(61_000), vec![roots[1].clone()]);
        state.apply_fitness(inconclusive(), 61_000);
        assert!(state.roots_awaiting_probe(61_000 + 119_999).is_empty());
        assert_eq!(
            state.roots_awaiting_probe(61_000 + 120_000),
            vec![roots[1].clone()]
        );
        assert_eq!(probe_retry_after(40), PROBE_RETRY_MAX);
    }

    pub(crate) struct DaemonHarness {
        _machine: tempfile::TempDir,
        config_dir: PathBuf,
        templates: Templates,
        cfg: BuildServiceConfig,
        control: Arc<FakeListenerControl>,
        launches: Arc<AtomicUsize>,
        probe_compiles: Arc<AtomicUsize>,
        orch: Orchestrator,
    }

    const LISTENING_PID: u32 = 4242;

    async fn daemon_harness(build_root: impl FnOnce(&Path) -> PathBuf) -> DaemonHarness {
        let machine = tempfile::tempdir().unwrap();
        let home = machine.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let mut templates = templates_in(&home);
        templates.build_root = build_root(machine.path());
        let executable = home.join("sccache");
        std::fs::write(&executable, "fake").unwrap();
        let executable = std::fs::canonicalize(executable).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut cfg = default_sccache_service();
        cfg.start = vec![executable.display().to_string()];
        cfg.ready.as_mut().unwrap().tcp = Some(addr.clone());
        cfg.state_dir = Some("{home}/state".into());
        let control = Arc::new(FakeListenerControl::new(
            Some(listener),
            LISTENING_PID,
            executable,
        ));
        let launches = Arc::new(AtomicUsize::new(0));
        let probe_compiles = Arc::new(AtomicUsize::new(0));
        let mut spawner = MockProcessSpawner::new();
        {
            let control = control.clone();
            let launches = launches.clone();
            let probe_compiles = probe_compiles.clone();
            spawner.expect_spawn().returning(move |config| {
                if config.program == "rustc" {
                    return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
                }
                if config.args.iter().any(|arg| arg == "--show-stats") {
                    return Ok(Box::new(answering_with(SAMPLE_STATS)));
                }
                if config.args.first().is_some_and(|arg| arg == "rustc") {
                    probe_compiles.fetch_add(1, Ordering::SeqCst);
                    return Ok(Box::new(MockChildProcess::failing(1, "", 0)));
                }
                assert!(
                    config.env.contains_key("SCCACHE_START_SERVER"),
                    "unexpected spawn: {} {:?}",
                    config.program,
                    config.args
                );
                let launch = launches.fetch_add(1, Ordering::SeqCst) as u32 + 1;
                if control.is_listening() {
                    return Ok(Box::new(MockChildProcess::failing(
                        1_000 + launch,
                        "Address already in use",
                        1,
                    )));
                }
                control.relisten(&addr, 2_000 + launch);
                Ok(Box::new(MockChildProcess::with_stdout(
                    2_000 + launch,
                    vec![],
                )))
            });
        }
        let config_dir = machine.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        crate::config::settings::upsert_build_service(&config_dir, "sccache", &cfg).unwrap();
        let orch = test_orchestrator_with(&config_dir, spawner).await;
        DaemonHarness {
            _machine: machine,
            config_dir,
            templates,
            cfg,
            control,
            launches,
            probe_compiles,
            orch,
        }
    }

    impl DaemonHarness {
        fn grant_dir(&self) -> PathBuf {
            grant_state_dir(&self.cfg, &self.templates, "sccache")
        }

        fn own_roots(&self) -> Vec<String> {
            root_strings(&managed_build_roots(&self.templates))
        }

        fn record(&self, pid: u32, roots: Vec<String>, launcher: &str) {
            write_grant_record(
                &self.grant_dir(),
                &grant_record(pid, roots, &self.cfg, &self.templates, launcher),
            )
            .unwrap();
        }

        fn own_launcher(&self) -> String {
            self.templates.cairn_home.display().to_string()
        }

        fn reconcile(&self, cfg: &BuildServiceConfig) {
            self.orch.reconcile_registered_service(
                &*self.control,
                "sccache",
                cfg,
                &self.templates,
                &self.own_roots(),
                vec![],
                true,
            );
        }

        fn runtime(&self) -> BuildServiceRuntimeDiagnostic {
            self.orch
                .build_service_runtime
                .lock()
                .unwrap()
                .get("sccache")
                .cloned()
                .unwrap_or_default()
        }

        fn cell_env(&self) -> HashMap<String, String> {
            client_env_for(
                &HashMap::from([("sccache".to_string(), self.cfg.clone())]),
                &self.templates,
                ClientBuild::Cell,
                &self.runtime().routing(),
            )
        }
    }

    async fn test_orchestrator_with(
        config_dir: &Path,
        spawner: MockProcessSpawner,
    ) -> Orchestrator {
        let local = LocalDb::open_migrated_for_test(config_dir.join("build-services.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().with_process(spawner).build()),
            config_dir.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn harness_with_a_moved_build_root() -> DaemonHarness {
        let harness = daemon_harness(|machine| machine.join("volume")).await;
        let old_roots = root_strings(&managed_build_roots(&Templates {
            build_root: harness.templates.cairn_home.clone(),
            ..harness.templates.clone()
        }));
        harness.record(LISTENING_PID, old_roots, "/home/u/.cairn-other");
        harness
    }

    #[tokio::test]
    #[serial_test::serial(build_service_port)]
    async fn a_daemon_recorded_with_an_old_build_root_is_relaunched_without_refusing_a_lane() {
        let harness = harness_with_a_moved_build_root().await;
        let cell_root = cell_build_root(&harness.templates).display().to_string();

        harness.reconcile(&harness.cfg);

        let runtime = harness.runtime();
        assert_eq!(runtime.current_failure, None);
        assert_eq!(runtime.failure_config, None);
        assert_eq!(harness.launches.load(Ordering::SeqCst), 2);
        assert_eq!(
            *harness.control.terminated.lock().unwrap(),
            vec![LISTENING_PID]
        );
        let record =
            read_grant_record(&harness.grant_dir()).expect("the relaunch records its grant");
        assert_eq!(record.pid, 2_002);
        assert_eq!(record.start_token, fake_token(2_002));
        assert!(record.roots.contains(&cell_root), "{record:?}");
        assert!(
            record
                .write_globs
                .contains(&target_grant_glob(Path::new(&cell_root))),
            "{record:?}"
        );
        assert_eq!(runtime.incarnation, Some((2_002, fake_token(2_002))));
        assert_eq!(
            harness
                .cell_env()
                .get(BUILD_SERVICE_UNFIT_ENV)
                .map(String::as_str),
            Some("1")
        );

        harness.reconcile(&harness.cfg);
        let runtime = harness.runtime();
        assert_eq!(runtime.lifecycle.as_deref(), Some("healthy"));
        assert_eq!(runtime.grant_stale, None);
        assert_eq!(runtime.consecutive_failures, 0);
    }

    pub(crate) async fn stale_grant_reconciled_without_destroy(
    ) -> (BuildServiceDiagnosticSnapshot, DaemonHarness) {
        let harness = harness_with_a_moved_build_root().await;
        let exhausted = "the service remained down after 5 consecutive launch attempts";
        write_recovery_failure(
            &harness.cfg,
            &harness.templates,
            RECOVERY_FAILED_AFTER,
            exhausted,
        )
        .unwrap();
        {
            let mut diagnostics = harness.orch.build_service_runtime.lock().unwrap();
            let state = diagnostics.entry("sccache".to_string()).or_default();
            state.round_trip_proven = true;
            state.consecutive_failures = RECOVERY_FAILED_AFTER;
            state.current_failure = Some(exhausted.to_string());
            state.failure_config = Some(service_config_fingerprint(&harness.cfg));
            state.enter("recoveryFailed", 1);
        }
        assert!(
            harness
                .orch
                .build_service_diagnostic_snapshot("sccache")
                .current_failure()
                .is_some(),
            "precondition: the exhausted recovery refuses lanes"
        );
        harness.reconcile(&harness.cfg);
        assert!(
            read_recovery_failure(&harness.cfg, &harness.templates).is_none(),
            "the persisted failure no longer describes an answering daemon"
        );
        let snapshot = harness.orch.build_service_diagnostic_snapshot("sccache");
        (snapshot, harness)
    }

    #[tokio::test]
    #[serial_test::serial(build_service_port)]
    async fn a_daemon_recorded_with_an_old_build_root_is_not_adopted_and_never_refuses_a_lane() {
        let (snapshot, harness) = stale_grant_reconciled_without_destroy().await;
        let cell_root = cell_build_root(&harness.templates).display().to_string();

        assert_eq!(harness.launches.load(Ordering::SeqCst), 0);
        assert!(harness.control.terminated.lock().unwrap().is_empty());
        let runtime = harness.runtime();
        assert_eq!(runtime.current_failure, None);
        assert_eq!(runtime.failure_config, None);
        assert_eq!(snapshot.current_failure(), None);
        assert_eq!(runtime.lifecycle.as_deref(), Some("degraded"));
        assert_eq!(runtime.last_health.as_deref(), Some("healthy"));
        let note = runtime
            .grant_stale
            .clone()
            .expect("the stale grant is named");
        assert!(!note.relaunching);

        let env = harness.cell_env();
        assert_eq!(
            env.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
            Some("1")
        );
        let routed = env
            .get(BUILD_SERVICE_ROOTS_ENV)
            .cloned()
            .unwrap_or_default();
        assert!(!routed.split(':').any(|root| root == cell_root), "{routed}");
    }

    #[test]
    fn the_runner_installs_a_gated_wrapper_and_keeps_a_newer_one() {
        assert!(BUNDLED_CACHE_WRAPPER.contains(WRAPPER_OUT_DIR_GATE));
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("bin").join("cache-wrapper.sh");
        assert!(install_cache_wrapper(&path).unwrap());
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            BUNDLED_CACHE_WRAPPER
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o755
            );
        }
        std::fs::write(&path, "#!/usr/bin/env bash\nexec \"$@\"\n").unwrap();
        assert!(install_cache_wrapper(&path).unwrap());
        assert!(wrapper_has_gate(&path));
        let newer = format!("#!/usr/bin/env bash\n# {WRAPPER_OUT_DIR_GATE}\n# newer\n");
        std::fs::write(&path, &newer).unwrap();
        assert!(!install_cache_wrapper(&path).unwrap());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), newer);
    }

    #[test]
    fn routing_is_withheld_while_the_wrapper_lacks_the_gate() {
        let temp = tempfile::tempdir().unwrap();
        let wrapper = temp.path().join("cache-wrapper.sh");
        std::fs::write(&wrapper, "#!/usr/bin/env bash\nexec sccache \"$@\"\n").unwrap();
        let mut cfg = default_sccache_service();
        for key in WRAPPER_ENV_KEYS {
            cfg.env.insert(key.into(), wrapper.display().to_string());
        }
        let services = HashMap::from([("sccache".to_string(), cfg)]);
        let t = templates();
        let env_for = |routing: Routing| {
            let routing =
                routing_the_wrapper_can_enforce(routing, &merge_client_env(&services, &t));
            client_env_for(&services, &t, ClientBuild::Cell, &routing)
        };

        let old = env_for(fit_routing(&t));
        assert_eq!(
            old.get(BUILD_SERVICE_UNFIT_ENV).map(String::as_str),
            Some("1")
        );
        assert_eq!(
            old.get(BUILD_SERVICE_ROOTS_ENV).map(String::as_str),
            Some("")
        );

        std::fs::write(&wrapper, BUNDLED_CACHE_WRAPPER).unwrap();
        let gated = env_for(fit_routing(&t));
        assert!(!gated.contains_key(BUILD_SERVICE_UNFIT_ENV), "{gated:?}");

        std::fs::remove_file(&wrapper).unwrap();
        assert_eq!(
            env_for(fit_routing(&t))
                .get(BUILD_SERVICE_UNFIT_ENV)
                .map(String::as_str),
            Some("1")
        );
    }

    #[tokio::test]
    #[serial_test::serial(build_service_port)]
    async fn the_capability_probe_runs_once_per_incarnation() {
        let harness = daemon_harness(|machine| machine.join("volume")).await;
        for root in harness.own_roots() {
            std::fs::create_dir_all(root).unwrap();
        }
        harness.record(LISTENING_PID, harness.own_roots(), &harness.own_launcher());

        for _ in 0..3 {
            harness.reconcile(&harness.cfg);
        }
        assert_eq!(harness.probe_compiles.load(Ordering::SeqCst), 3);
        let runtime = harness.runtime();
        assert_eq!(runtime.lifecycle.as_deref(), Some("healthy"));
        assert_eq!(runtime.routing().roots, harness.own_roots());
        assert!(runtime.fitness().is_empty(), "{:?}", runtime.fitness());
        assert!(!harness.cell_env().contains_key(BUILD_SERVICE_UNFIT_ENV));
        assert_eq!(harness.launches.load(Ordering::SeqCst), 0);

        harness.control.set_pid(5_000);
        harness.record(5_000, harness.own_roots(), &harness.own_launcher());
        harness.reconcile(&harness.cfg);
        assert_eq!(harness.probe_compiles.load(Ordering::SeqCst), 6);
        harness.reconcile(&harness.cfg);
        assert_eq!(harness.probe_compiles.load(Ordering::SeqCst), 6);
    }

    #[tokio::test]
    async fn build_draft_refuses_stale_state_and_republishes_without_stopping_the_child() {
        use crate::operator_requests::settings_change::document_snapshot;
        use crate::orchestrator::owned_workspace_settings::apply_build;
        use cairn_uri::SettingsSection;

        let config_dir = tempfile::tempdir().unwrap();
        write_sccache_settings(config_dir.path(), true);
        let mut config = crate::config::settings::load_build_services(config_dir.path())
            .remove("sccache")
            .unwrap();
        config
            .env
            .insert("AWS_SECRET_ACCESS_KEY".into(), "saved-aws-sentinel".into());
        config.launch_env.insert(
            "SCCACHE_WEBDAV_TOKEN".into(),
            "saved-webdav-sentinel".into(),
        );
        config
            .start
            .extend(["--token".into(), "saved-argv-sentinel".into()]);
        config.ready = Some(cairn_config::build_services::ReadyProbe {
            command: Some(vec![
                "cache".into(),
                "redis://:saved-probe-sentinel@host".into(),
            ]),
            round_trip: Some(vec!["cache".into(), "saved-positional-sentinel".into()]),
            ..Default::default()
        });
        crate::config::settings::upsert_build_service(config_dir.path(), "sccache", &config)
            .unwrap();
        let orch = Arc::new(test_orchestrator(config_dir.path()).await);
        orch.build_service_children.lock().unwrap().insert(
            "sccache".into(),
            Box::new(MockChildProcess::with_stdout(7, vec![])),
        );

        let snapshot = || document_snapshot(&orch, SettingsSection::BuildServices);
        let (before, baseline) = snapshot().unwrap();
        assert_eq!(
            before["sccache"]["env"],
            serde_json::json!({"AWS_SECRET_ACCESS_KEY": null})
        );
        assert_eq!(
            before["sccache"]["launchEnv"],
            serde_json::json!({"SCCACHE_WEBDAV_TOKEN": null})
        );
        assert!(!before.to_string().contains("sentinel"));

        config.env.insert(
            "AWS_SECRET_ACCESS_KEY".into(),
            "rotated-aws-sentinel".into(),
        );
        crate::config::settings::upsert_build_service(config_dir.path(), "sccache", &config)
            .unwrap();
        let (after, rotated) = snapshot().unwrap();
        assert_eq!(before, after);
        assert_ne!(baseline, rotated);
        let disable = serde_json::json!({"op":"enable","name":"sccache","enabled":false});
        assert!(apply_build(&orch, &disable, &baseline).await.is_err());
        apply_build(&orch, &disable, &rotated).await.unwrap();
        config.enabled = false;
        assert_eq!(
            crate::config::settings::load_build_services(config_dir.path())["sccache"],
            config
        );
        assert_eq!(
            orch.observed_compile_cache_service()
                .map(|service| service.enabled),
            Some(false)
        );

        let delete = serde_json::json!({"op":"delete","name":"sccache"});
        assert!(apply_build(&orch, &delete, &baseline).await.is_err());
        let (_, current) = snapshot().unwrap();
        apply_build(&orch, &delete, &current).await.unwrap();
        assert!(orch.observed_compile_cache_service().is_none());
        assert!(orch
            .build_service_children
            .lock()
            .unwrap()
            .contains_key("sccache"));
    }

    async fn reconcile_after_settings_change(
        change: impl FnOnce(&mut BuildServiceConfig),
    ) -> (bool, Option<String>) {
        let harness = daemon_harness(|machine| machine.join("volume")).await;
        harness.record(LISTENING_PID, harness.own_roots(), &harness.own_launcher());
        let mut changed = harness.cfg.clone();
        change(&mut changed);
        crate::config::settings::upsert_build_service(&harness.config_dir, "sccache", &changed)
            .unwrap();
        let reloaded = crate::config::settings::load_build_services(&harness.config_dir)
            .remove("sccache")
            .expect("the upserted service");
        assert_eq!(reloaded, changed);
        harness.reconcile(&reloaded);
        let relaunched = harness.launches.load(Ordering::SeqCst) > 0;
        if relaunched {
            let record = read_grant_record(&harness.grant_dir()).unwrap();
            assert_eq!(
                record.launch_fingerprint,
                reloaded.launch_fingerprint(&harness.templates)
            );
            assert_eq!(harness.runtime().current_failure, None);
        }
        (relaunched, harness.runtime().last_restart_reason)
    }

    #[tokio::test]
    #[serial_test::serial(build_service_port)]
    async fn a_settings_upsert_that_changes_write_relaunches_the_service() {
        let (relaunched, reason) =
            reconcile_after_settings_change(|cfg| cfg.write.push("/opt/extra/**".into())).await;
        assert!(relaunched);
        assert_eq!(
            reason.as_deref(),
            Some("launch fingerprint changed (write)")
        );

        let (relaunched, reason) =
            reconcile_after_settings_change(|cfg| cfg.start.push("--foreground".into())).await;
        assert!(relaunched);
        assert_eq!(
            reason.as_deref(),
            Some("launch fingerprint changed (start)")
        );

        let (relaunched, reason) = reconcile_after_settings_change(|cfg| {
            cfg.launch_env.insert("SCCACHE_LOG".into(), "debug".into());
        })
        .await;
        assert!(relaunched);
        assert_eq!(
            reason.as_deref(),
            Some("launch fingerprint changed (launchEnv)")
        );

        let (relaunched, reason) = reconcile_after_settings_change(|cfg| {
            cfg.env.insert("SCCACHE_CACHE_SIZE".into(), "60G".into());
        })
        .await;
        assert!(!relaunched);
        assert_eq!(reason, None);
    }
}
