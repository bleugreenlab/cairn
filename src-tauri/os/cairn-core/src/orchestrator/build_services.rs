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

#[doc(hidden)]
pub const BUILD_SERVICE_UNFIT_ENV: &str = "CAIRN_BUILD_SERVICE_UNFIT";

#[doc(hidden)]
pub const BUILD_SERVICE_CLIENT_ENV: &str = "CAIRN_BUILD_SERVICE_CLIENT";

#[doc(hidden)]
pub const BUNDLED_CACHE_WRAPPER: &str = include_str!("../../../../../scripts/cache-wrapper.sh");

#[doc(hidden)]
pub const WRAPPER_OUT_DIR_GATE: &str = "cairn-cache-wrapper-capability: out-dir-gate";

#[doc(hidden)]
pub const WRAPPER_ENV_KEYS: [&str; 2] = ["RUSTC_WRAPPER", "CARGO_BUILD_RUSTC_WRAPPER"];

fn installed_wrapper_path(templates: &Templates) -> PathBuf {
    templates.cairn_home.join("bin").join("cache-wrapper.sh")
}

#[doc(hidden)]
pub fn wrapper_has_gate(path: &Path) -> bool {
    std::fs::read_to_string(path).is_ok_and(|content| content.contains(WRAPPER_OUT_DIR_GATE))
}

#[doc(hidden)]
pub fn install_cache_wrapper(path: &Path) -> Result<bool, String> {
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

#[doc(hidden)]
pub fn routing_the_wrapper_can_enforce(routing: Routing, env: &HashMap<String, String>) -> Routing {
    if wrapper_enforces_gate(env) {
        routing
    } else {
        Routing {
            daemon_unfit: true,
            roots: Vec::new(),
        }
    }
}

#[doc(hidden)]
pub const BUILD_SERVICE_ROOTS_ENV: &str = "CAIRN_BUILD_SERVICE_ROOTS";

const TCP_PROBE_TIMEOUT: Duration = Duration::from_millis(300);

const HEALTH_ROUND_TRIP_DEADLINE: Duration = Duration::from_secs(5);

const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(25);

const CHILD_REAP_TIMEOUT: Duration = Duration::from_secs(2);

// WHY: macOS launchctl exits as soon as launchd accepts the job, before the daemon necessarily
// binds its socket.
const STARTUP_RECONCILE_TIMEOUT: Duration = Duration::from_secs(15);

// WHY: Each failed sccache launch appends to the daemon's error log; unbounded retries grew one to
// 5.4 MB of a single repeated line.
#[doc(hidden)]
pub const RESTART_BACKOFF_MIN: Duration = Duration::from_secs(5);
#[doc(hidden)]
pub const RESTART_BACKOFF_MAX: Duration = Duration::from_secs(300);

#[doc(hidden)]
pub const RECOVERY_FAILED_AFTER: u32 = 5;

#[doc(hidden)]
pub const DESTRUCTIVE_ATTEMPT_LIMIT: u32 = 3;

#[doc(hidden)]
pub const DIAGNOSTIC_BYTES: usize = 600;
const CACHE_QUARANTINE_FILE_LIMIT: usize = 100_000;

const PROBE_OUTPUT_BYTES: u64 = 16_384;

#[doc(hidden)]
pub fn reset_recovery_for_changed_config(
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
#[doc(hidden)]
pub struct PersistedRecoveryFailure {
    #[doc(hidden)]
    pub config_fingerprint: String,
    #[doc(hidden)]
    pub consecutive_failures: u32,
    #[doc(hidden)]
    pub diagnosis: String,
}

fn recovery_failure_path(cfg: &BuildServiceConfig, templates: &Templates) -> Option<PathBuf> {
    cfg.expanded_state_dir(templates)
        .map(|dir| dir.join(RECOVERY_FAILURE_FILE))
}

#[doc(hidden)]
pub fn read_recovery_failure(
    cfg: &BuildServiceConfig,
    templates: &Templates,
) -> Option<PersistedRecoveryFailure> {
    let path = recovery_failure_path(cfg, templates)?;
    let bytes = std::fs::read(path).ok()?;
    let persisted: PersistedRecoveryFailure = serde_json::from_slice(&bytes).ok()?;
    (persisted.config_fingerprint == service_config_fingerprint(cfg)).then_some(persisted)
}

#[doc(hidden)]
pub fn write_recovery_failure(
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

#[doc(hidden)]
pub fn service_sandbox_unsupported() -> Option<&'static str> {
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

#[doc(hidden)]
pub fn build_service_spawn_config(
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

#[doc(hidden)]
pub fn daemon_temp_dirs(cfg: &BuildServiceConfig, templates: &Templates) -> Vec<PathBuf> {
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
#[doc(hidden)]
pub fn launch_service(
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
#[doc(hidden)]
pub struct DaemonGrantRecord {
    #[doc(hidden)]
    pub pid: u32,
    #[doc(hidden)]
    pub start_token: String,
    #[doc(hidden)]
    pub launch_fingerprint: LaunchFingerprint,
    #[doc(hidden)]
    pub roots: Vec<String>,
    #[doc(hidden)]
    pub write_globs: Vec<String>,
    #[doc(hidden)]
    pub launcher_cairn_home: String,
    #[doc(hidden)]
    pub launched_at_unix_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct RootRegistration {
    #[doc(hidden)]
    pub cairn_home: String,
    #[doc(hidden)]
    pub roots: Vec<String>,
    #[doc(hidden)]
    pub runner_pid: u32,
    #[doc(hidden)]
    pub runner_start_token: Option<String>,
    #[doc(hidden)]
    pub updated_at_unix_ms: u64,
}

#[doc(hidden)]
pub fn grant_state_dir(cfg: &BuildServiceConfig, templates: &Templates, name: &str) -> PathBuf {
    cfg.expanded_state_dir(templates).unwrap_or_else(|| {
        templates
            .home
            .join(".cache")
            .join(format!("cairn-build-service-{name}"))
    })
}

#[doc(hidden)]
pub fn root_strings(roots: &[PathBuf]) -> Vec<String> {
    roots
        .iter()
        .map(|root| root.display().to_string())
        .collect()
}

#[doc(hidden)]
pub fn write_json_atomically<T: serde::Serialize>(path: &Path, value: &T) -> Result<(), String> {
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

#[doc(hidden)]
pub fn read_grant_record(dir: &Path) -> Option<DaemonGrantRecord> {
    read_json(&dir.join(DAEMON_GRANT_FILE))
}

#[doc(hidden)]
pub fn write_grant_record(dir: &Path, record: &DaemonGrantRecord) -> Result<(), String> {
    write_json_atomically(&dir.join(DAEMON_GRANT_FILE), record)
}

#[doc(hidden)]
pub fn registration_path(dir: &Path, cairn_home: &Path) -> PathBuf {
    let digest = Sha256::digest(cairn_home.to_string_lossy().as_bytes());
    let key: String = digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    dir.join(GRANT_ROOTS_DIR).join(format!("{key}.json"))
}

#[doc(hidden)]
pub fn register_runner_roots(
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

#[doc(hidden)]
pub fn live_registered_roots(dir: &Path, own: &[String]) -> Vec<String> {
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
#[doc(hidden)]
pub enum GrantVerdict {
    Covered(DaemonGrantRecord),
    Stale(GrantStale),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct GrantStale {
    #[doc(hidden)]
    pub reason: String,
    #[doc(hidden)]
    pub record: Option<DaemonGrantRecord>,
}

#[doc(hidden)]
pub fn running_grant_verdict(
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

#[doc(hidden)]
pub struct LaunchGrant<'a> {
    #[doc(hidden)]
    pub dir: &'a Path,
    #[doc(hidden)]
    pub roots: &'a [PathBuf],
    #[doc(hidden)]
    pub condemned: Option<&'a (u32, String)>,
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
#[doc(hidden)]
pub enum ServiceHealth {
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

#[doc(hidden)]
pub fn probe_health(
    spawner: &dyn ProcessSpawner,
    probe: &ReadyProbe,
    env: &HashMap<String, String>,
    deadline: Duration,
) -> ServiceHealth {
    probe_service(spawner, probe, env, deadline).health
}

#[derive(Debug)]
#[doc(hidden)]
pub struct ServiceObservation {
    #[doc(hidden)]
    pub health: ServiceHealth,
    pub(crate) round_trip: Option<RoundTrip>,
    #[doc(hidden)]
    pub unfit: Option<String>,
    pub(crate) grant: Option<GrantVerdict>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum RoundTripOutcome {
    Exited { success: bool, code: Option<i32> },
    TimedOut,
    Unrunnable,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct RoundTrip {
    #[doc(hidden)]
    pub outcome: RoundTripOutcome,
    #[doc(hidden)]
    pub elapsed: Duration,
    #[doc(hidden)]
    pub stdout: String,
    #[doc(hidden)]
    pub diagnostic: String,
}

impl RoundTrip {
    #[doc(hidden)]
    pub fn healthy(&self) -> bool {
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
#[doc(hidden)]
pub fn run_round_trip(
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

#[doc(hidden)]
pub fn bounded_tail(text: &str) -> String {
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

#[doc(hidden)]
pub fn any_tcp_endpoint_reachable(addrs: impl IntoIterator<Item = std::net::SocketAddr>) -> bool {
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
#[doc(hidden)]
pub struct ListenerProcess {
    #[doc(hidden)]
    pub pid: u32,
    #[doc(hidden)]
    pub executable: PathBuf,
}

#[doc(hidden)]
pub trait ListenerProcessControl: Send + Sync {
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
            let target = cairn_common::process_identity::signalable_pid(pid)
                .ok_or_else(|| format!("listener pid {pid} names no single process"))?;
            nix::sys::signal::kill(
                nix::unistd::Pid::from_raw(target),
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

#[doc(hidden)]
pub fn listener_pid_from_lsof(output: &str, endpoints: &[String]) -> Result<Option<u32>, String> {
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
#[doc(hidden)]
pub fn listener_temp_dir_live(control: &dyn ListenerProcessControl, addr: &str) -> bool {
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

#[doc(hidden)]
pub fn capability_probe_dir(root: &Path) -> PathBuf {
    root.join(".compile-cache-probe").join("target")
}

const CAPABILITY_PROBE_DEADLINE: Duration = Duration::from_secs(60);

const PROBE_RETRY_MIN: Duration = Duration::from_secs(60);
#[doc(hidden)]
pub const PROBE_RETRY_MAX: Duration = Duration::from_secs(30 * 60);

#[doc(hidden)]
pub fn probe_retry_after(attempts: u32) -> Duration {
    PROBE_RETRY_MIN
        .saturating_mul(1u32 << attempts.saturating_sub(1).min(5))
        .min(PROBE_RETRY_MAX)
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum RootFitness {
    Proven,
    Unfit { summary: String, detail: String },
    Inconclusive(String),
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct FitnessReport {
    #[doc(hidden)]
    pub roots: BTreeMap<String, RootFitness>,
    #[doc(hidden)]
    pub daemon_unfit: Option<String>,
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

#[doc(hidden)]
pub fn probe_daemon_fitness(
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
#[doc(hidden)]
pub struct GrantContext<'a> {
    cfg: &'a BuildServiceConfig,
    templates: &'a Templates,
    dir: &'a Path,
}

#[doc(hidden)]
pub fn assess_service(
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
#[doc(hidden)]
pub fn service_config_fingerprint(cfg: &BuildServiceConfig) -> String {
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
#[doc(hidden)]
pub fn same_executable(actual: &Path, expected: &Path) -> bool {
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

#[doc(hidden)]
pub fn parse_cache_stats(report: &str) -> Option<CompileCacheStats> {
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

#[doc(hidden)]
pub fn parse_bytes(value: &str) -> Option<u64> {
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
#[doc(hidden)]
pub fn restart_backoff(consecutive_failures: u32, jitter: f64) -> Duration {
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

#[doc(hidden)]
pub fn recover_listener_conflict(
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

#[doc(hidden)]
pub fn recovery_exhausted(consecutive_failures: u32) -> bool {
    consecutive_failures >= RECOVERY_FAILED_AFTER
}

#[doc(hidden)]
pub fn reconcile_launched_service(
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
#[doc(hidden)]
pub enum ClientBuild<'a> {
    At(&'a Path),
    Cell,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct Routing {
    #[doc(hidden)]
    pub daemon_unfit: bool,
    #[doc(hidden)]
    pub roots: Vec<String>,
}

// WHY: cargo fingerprints `RUSTC_WRAPPER`, so the service env is always injected for an admitted
// build and routing changes ride only in the roots and unfit variables.
#[doc(hidden)]
pub fn client_env_for(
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

#[doc(hidden)]
pub fn merge_client_env(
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
    #[doc(hidden)]
    pub last_health: Option<String>,
    #[doc(hidden)]
    pub last_checked_at: Option<i64>,
    #[doc(hidden)]
    pub last_restart_at: Option<i64>,
    #[doc(hidden)]
    pub last_restart_reason: Option<String>,
    #[doc(hidden)]
    pub current_failure: Option<String>,
    #[doc(hidden)]
    pub failure_config: Option<String>,
    #[doc(hidden)]
    pub generation: u64,
    #[doc(hidden)]
    pub restart_count: u64,
    #[doc(hidden)]
    pub consecutive_failures: u32,
    #[doc(hidden)]
    pub next_attempt_unix_ms: Option<u64>,
    #[doc(hidden)]
    pub state_changed_at_unix_ms: u64,
    #[doc(hidden)]
    pub lifecycle: Option<String>,
    #[doc(hidden)]
    pub supervised_pid: Option<u32>,
    #[doc(hidden)]
    pub launched_at_unix_ms: Option<u64>,
    #[doc(hidden)]
    pub launcher_cairn_home: Option<String>,
    #[doc(hidden)]
    pub launcher_pid: Option<u32>,
    #[doc(hidden)]
    pub launcher_confined: Option<bool>,
    #[doc(hidden)]
    pub last_probe: Option<String>,
    #[doc(hidden)]
    pub last_exit: Option<String>,
    #[doc(hidden)]
    pub last_exit_at_unix_ms: Option<u64>,
    #[doc(hidden)]
    pub stats: Option<CompileCacheStats>,
    #[doc(hidden)]
    pub stats_at_unix_ms: Option<u64>,
    #[doc(hidden)]
    pub stats_gap: Option<String>,
    #[doc(hidden)]
    pub unfit: Option<String>,
    #[serde(skip)]
    #[doc(hidden)]
    pub unresolved_corruption: bool,
    #[doc(hidden)]
    pub round_trip_proven: bool,
    #[doc(hidden)]
    pub incarnation: Option<(u32, String)>,
    #[doc(hidden)]
    pub own_roots: Vec<String>,
    #[doc(hidden)]
    pub granted_roots: Vec<String>,
    #[doc(hidden)]
    pub proven_roots: Vec<String>,
    #[doc(hidden)]
    pub unfit_roots: BTreeMap<String, String>,
    #[doc(hidden)]
    pub inconclusive_retry_at: BTreeMap<String, u64>,
    #[serde(skip)]
    #[doc(hidden)]
    pub inconclusive_attempts: BTreeMap<String, u32>,
    #[doc(hidden)]
    pub incarnation_unfit: Option<String>,
    #[doc(hidden)]
    pub grant_stale: Option<GrantStaleNote>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct GrantStaleNote {
    pub(crate) reason: String,
    #[doc(hidden)]
    pub relaunching: bool,
}

impl BuildServiceRuntimeDiagnostic {
    #[doc(hidden)]
    pub fn observe_incarnation(&mut self, incarnation: Option<(u32, String)>, granted: &[String]) {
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

    #[doc(hidden)]
    pub fn roots_awaiting_probe(&self, now_ms: u64) -> Vec<String> {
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

    #[doc(hidden)]
    pub fn apply_fitness(&mut self, report: FitnessReport, now_ms: u64) {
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

    #[doc(hidden)]
    pub fn routable_roots(&self) -> Vec<String> {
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

    #[doc(hidden)]
    pub fn routing(&self) -> Routing {
        Routing {
            daemon_unfit: self.unfit.is_some() || self.incarnation_unfit.is_some(),
            roots: self.routable_roots(),
        }
    }

    #[doc(hidden)]
    pub fn fitness(&self) -> Vec<String> {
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

    #[doc(hidden)]
    pub fn may_destroy(&self) -> bool {
        let limit = if self.round_trip_proven {
            DESTRUCTIVE_ATTEMPT_LIMIT
        } else {
            1
        };
        self.consecutive_failures < limit
    }

    #[doc(hidden)]
    pub fn clear_unfit_after_healthy_probe(&mut self, now_ms: u64) -> bool {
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

    #[doc(hidden)]
    pub fn enter(&mut self, lifecycle: &str, now_ms: u64) {
        if self.lifecycle.as_deref() != Some(lifecycle) {
            self.lifecycle = Some(lifecycle.to_string());
            self.state_changed_at_unix_ms = now_ms;
        }
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildServiceDiagnosticSnapshot {
    #[doc(hidden)]
    pub name: String,
    #[doc(hidden)]
    pub configured: bool,
    #[doc(hidden)]
    pub enabled: bool,
    #[doc(hidden)]
    pub supervised_child: bool,
    #[doc(hidden)]
    pub config_fingerprint: Option<String>,
    #[doc(hidden)]
    pub state_dir: Option<String>,
    #[doc(hidden)]
    pub error_log_tail: Option<String>,
    #[doc(hidden)]
    pub runtime: BuildServiceRuntimeDiagnostic,
}

impl BuildServiceDiagnosticSnapshot {
    #[doc(hidden)]
    pub fn report(&self) -> cairn_checks::host::BuildServiceReport {
        cairn_checks::host::BuildServiceReport {
            failure: self.current_failure().map(str::to_string),
            advisory: self.agent_advisory(),
            diagnostic: serde_json::json!(self),
        }
    }

    #[doc(hidden)]
    pub fn current_failure(&self) -> Option<&str> {
        (self.enabled && self.runtime.failure_config == self.config_fingerprint)
            .then_some(self.runtime.current_failure.as_deref())
            .flatten()
    }

    #[doc(hidden)]
    pub fn agent_advisory(&self) -> Option<String> {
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

#[doc(hidden)]
pub struct MachineReconcileLock {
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

#[doc(hidden)]
pub fn machine_lock_path(cfg: &BuildServiceConfig, templates: &Templates, name: &str) -> PathBuf {
    match cfg.expanded_state_dir(templates) {
        Some(dir) => dir.join(".cairn-reconcile.lock"),
        None => templates
            .home
            .join(".cache")
            .join(format!("cairn-build-service-{name}.lock")),
    }
}

#[doc(hidden)]
pub enum ReconcileOwnership {
    Owned(MachineReconcileLock),
    HeldElsewhere,
    Unavailable,
}

#[doc(hidden)]
pub fn lock_service_machine_wide(path: &Path) -> ReconcileOwnership {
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

#[doc(hidden)]
pub fn quarantine_zero_length_cache_entries(state_dir: &Path) -> Vec<PathBuf> {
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
#[doc(hidden)]
pub struct ObservedCompileCacheService {
    #[doc(hidden)]
    pub name: String,
    #[doc(hidden)]
    pub enabled: bool,
    #[doc(hidden)]
    pub installed: bool,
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

    #[doc(hidden)]
    pub fn observed_compile_cache_service(&self) -> Option<ObservedCompileCacheService> {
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

    #[doc(hidden)]
    pub fn ensure_build_services_ready_given(&self, unsupported: Option<&'static str>) {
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
    #[doc(hidden)]
    pub fn reconcile_registered_service(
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

    #[doc(hidden)]
    pub fn build_service_diagnostic_snapshot(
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

    #[doc(hidden)]
    pub fn compile_cache_health_given(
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
