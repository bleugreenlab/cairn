pub mod agy;
pub mod claude;
pub mod codex;
pub mod follow;
pub mod pin;
pub mod spec;

use std::fmt;
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, Instant, SystemTime};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::interface::session::Cli;
pub use pin::{ToolPackage, ToolPin};
pub use spec::{Artifact, ToolLabel, ToolSpec, RELEASE_MARKER};

pub const UPDATE_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

const PROBE_TIMEOUT: Duration = Duration::from_secs(30);

const STALE_STAGING: Duration = Duration::from_secs(60 * 60);

pub const EXPLICIT_INSTALL_RETRIES: usize = 3;

pub const TRANSIENT_BACKOFF: [Duration; 5] = [
    Duration::from_secs(10),
    Duration::from_secs(30),
    Duration::from_secs(60),
    Duration::from_secs(120),
    Duration::from_secs(300),
];

pub trait PinSource: Send + Sync {
    fn fetch(&self, etag: Option<&str>) -> Result<PinFetch, String>;
}

pub enum PinFetch {
    NotModified,
    Body { text: String, etag: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchError {
    pub reason: String,
    pub transient: bool,
}

impl FetchError {
    pub fn transient(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            transient: true,
        }
    }

    pub fn refused(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            transient: false,
        }
    }
}

impl From<String> for FetchError {
    fn from(reason: String) -> Self {
        Self::refused(reason)
    }
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

pub trait Fetch: Send + Sync {
    fn download(
        &self,
        url: &str,
        dest: &Path,
        max_bytes: u64,
        stop: &Arc<AtomicBool>,
    ) -> Result<(), FetchError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PinOrigin {
    Published,
    Cached,
    Embedded,
}

impl fmt::Display for PinOrigin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Published => "published",
            Self::Cached => "cached",
            Self::Embedded => "embedded",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub path: PathBuf,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateOutcome {
    Current(Resolved),
    Installed {
        resolved: Resolved,
        previous: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedToolStatus {
    Installed {
        version: String,
        pin_source: PinOrigin,
    },
    Installing {
        version: String,
        downloaded: u64,
        total: u64,
        last_error: Option<String>,
    },
    Failed(String),
    NotInstalled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallProgress {
    pub tool: ToolLabel,
    pub version: String,
    pub downloaded: u64,
    pub total: u64,
    pub last_error: Option<String>,
}

impl InstallProgress {
    pub fn waiting_message(&self) -> String {
        let megabytes = |bytes: u64| (bytes + 500_000) / 1_000_000;
        let phase = if self.total > 0 && self.downloaded >= self.total {
            "verifying the download".to_string()
        } else if self.downloaded == 0 {
            format!("starting a {} MB download", megabytes(self.total))
        } else {
            format!(
                "downloading, {} of {} MB",
                megabytes(self.downloaded),
                megabytes(self.total)
            )
        };
        let retrying = self
            .last_error
            .as_deref()
            .map(|error| format!(" The download was interrupted ({error}) and retries by itself."))
            .unwrap_or_default();
        format!(
            "Waiting for Cairn's pinned {} {} to finish installing ({phase}).{retrying} The session starts when it lands.",
            self.tool.display_name, self.version
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManualRoute {
    pub version: String,
    pub asset: String,
    pub url: String,
    pub sha256: String,
    pub size: u64,
    pub archive: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolInstallError {
    pub tool: ToolLabel,
    pub failure: InstallFailure,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallFailure {
    UnsupportedPlatform {
        os: &'static str,
        arch: &'static str,
        musl: bool,
    },
    Download {
        route: Box<ManualRoute>,
        reason: String,
        transient: bool,
    },
    Integrity {
        route: Box<ManualRoute>,
        expected: String,
        actual: String,
    },
    Extract {
        route: Box<ManualRoute>,
        reason: String,
    },
    Probe {
        route: Box<ManualRoute>,
        found: Option<String>,
    },
    Cancelled {
        reason: String,
    },
    NotInstalled,
}

const SHUTTING_DOWN: &str = "Cairn is shutting down";

const CANCELLED: &str = "the install was cancelled";

impl ToolInstallError {
    pub fn is_cancelled(&self) -> bool {
        matches!(self.failure, InstallFailure::Cancelled { .. })
    }

    pub fn is_transient(&self) -> bool {
        matches!(
            self.failure,
            InstallFailure::Download {
                transient: true,
                ..
            }
        )
    }

    pub fn route(&self) -> Option<&ManualRoute> {
        match &self.failure {
            InstallFailure::UnsupportedPlatform { .. }
            | InstallFailure::Cancelled { .. }
            | InstallFailure::NotInstalled => None,
            InstallFailure::Download { route, .. }
            | InstallFailure::Integrity { route, .. }
            | InstallFailure::Extract { route, .. }
            | InstallFailure::Probe { route, .. } => Some(route),
        }
    }
}

impl ToolSpec {
    pub fn host_supported(&self) -> Result<&'static str, ToolInstallError> {
        (self.host_target)().ok_or_else(|| self.unsupported())
    }

    fn unsupported(&self) -> ToolInstallError {
        ToolInstallError {
            tool: self.label(),
            failure: InstallFailure::UnsupportedPlatform {
                os: std::env::consts::OS,
                arch: std::env::consts::ARCH,
                musl: cfg!(target_os = "linux") && claude::host_is_musl(),
            },
        }
    }
}

const RETRIES: &str = "Choose Retry in its provider section to try again.";

fn abbreviate(digest: &str) -> String {
    match digest.get(..12) {
        Some(head) if digest.len() > 12 => format!("{head}…"),
        _ => digest.to_string(),
    }
}

impl fmt::Display for ToolInstallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ToolLabel {
            name,
            display_name,
            publisher,
        } = self.tool;
        let no_path = format!("Cairn does not fall back to a `{name}` found on your PATH.");
        let (route, failure) = match &self.failure {
            InstallFailure::UnsupportedPlatform { os, arch, musl } => {
                let libc = if *musl { " with musl libc" } else { "" };
                return write!(
                    f,
                    "Cairn runs its own pinned {display_name} CLI, and {publisher} publishes no {display_name} package for this platform ({os}/{arch}{libc}), so {display_name} sessions cannot run here. {no_path}"
                );
            }
            InstallFailure::Cancelled { reason } => {
                return write!(
                    f,
                    "Stopped waiting for Cairn's pinned {display_name} CLI to install: {reason}."
                );
            }
            InstallFailure::NotInstalled => {
                return write!(
                    f,
                    "{display_name} is not installed. Choose Install in its provider section to install Cairn's pinned copy. {no_path}"
                );
            }
            InstallFailure::Download { route, reason, .. } => (
                route,
                format!("the download of {} failed ({reason})", route.asset),
            ),
            InstallFailure::Integrity {
                route,
                expected,
                actual,
            } => (
                route,
                format!(
                    "the download of {} did not match its pinned checksum (expected sha256 {}, got {})",
                    route.asset,
                    abbreviate(expected),
                    abbreviate(actual)
                ),
            ),
            InstallFailure::Extract { route, reason } => (
                route,
                format!("installing {} failed ({reason})", route.asset),
            ),
            InstallFailure::Probe { route, found } => {
                let found = found.as_deref().unwrap_or("no version it could read");
                return write!(
                    f,
                    "Cairn could not install its pinned {display_name} CLI {}: the installed `{name} --version` reported {found}, not {}. {no_path} {RETRIES}",
                    route.version, route.version
                );
            }
        };
        write!(
            f,
            "Cairn could not install its pinned {display_name} CLI {}: {failure}. {no_path} {RETRIES} To install by hand, download {}, confirm its SHA-256 is {}, and save it as {}.",
            route.version,
            route.url,
            route.sha256,
            route.archive.display()
        )
    }
}

impl std::error::Error for ToolInstallError {}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Current {
    version: String,
    target: String,
    integration: u32,
    pin_source: PinOrigin,
}

#[derive(Debug, Deserialize)]
struct PackageManifest {
    version: String,
    target: String,
    entrypoint: String,
}

#[derive(Debug, Serialize)]
struct ReleaseMarker<'a> {
    version: &'a str,
    target: &'a str,
    entrypoint: &'a str,
    sha256: &'a str,
}

struct Installing {
    version: String,
    total: u64,
    partial: Option<PathBuf>,
    downloaded: u64,
    last_error: Option<String>,
}

struct Refusal {
    version: String,
    error: ToolInstallError,
    drop_seen: Option<SystemTime>,
}

#[derive(Default)]
struct State {
    installing: Option<Installing>,
    refused: Option<Refusal>,
}

pub struct ManagedTool {
    spec: &'static ToolSpec,
    root: PathBuf,
    bin_dir: PathBuf,
    target: Option<&'static str>,
    embedded: ToolPin,
    pins: Arc<dyn PinSource>,
    fetch: Arc<dyn Fetch>,
    prefer_embedded: bool,
    backoff: Vec<Duration>,
    lock: Mutex<()>,
    state: Mutex<State>,
    changed: Condvar,
    shutting_down: Arc<AtomicBool>,
    stop_attempt: Arc<AtomicBool>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinnedPackage {
    pub version: String,
    pub size: u64,
}

struct InstallGuard<'a> {
    tool: &'a ManagedTool,
    _lock: MutexGuard<'a, ()>,
}

impl<'a> InstallGuard<'a> {
    fn new(tool: &'a ManagedTool, lock: MutexGuard<'a, ()>) -> Self {
        let total = tool
            .target
            .and_then(|target| tool.embedded.package(target))
            .map_or(0, |package| package.size);
        if !tool.shutting_down.load(Ordering::SeqCst) {
            tool.stop_attempt.store(false, Ordering::SeqCst);
        }
        tool.state_guard().installing = Some(Installing {
            version: tool.embedded.version.clone(),
            total,
            partial: None,
            downloaded: 0,
            last_error: None,
        });
        tool.changed.notify_all();
        Self { tool, _lock: lock }
    }
}

impl Drop for InstallGuard<'_> {
    fn drop(&mut self) {
        self.tool.state_guard().installing = None;
        self.tool.changed.notify_all();
    }
}

impl ManagedTool {
    pub fn new(
        spec: &'static ToolSpec,
        root: impl Into<PathBuf>,
        bin_dir: impl Into<PathBuf>,
        pins: Arc<dyn PinSource>,
        fetch: Arc<dyn Fetch>,
    ) -> Self {
        Self {
            spec,
            root: root.into(),
            bin_dir: bin_dir.into(),
            target: (spec.host_target)(),
            embedded: spec.embedded(),
            pins,
            fetch,
            prefer_embedded: false,
            backoff: TRANSIENT_BACKOFF.to_vec(),
            lock: Mutex::new(()),
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            shutting_down: Arc::new(AtomicBool::new(false)),
            stop_attempt: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
        self.stop_attempt.store(true, Ordering::SeqCst);
        let _state = self.state_guard();
        self.changed.notify_all();
    }

    pub fn cancel(&self) -> bool {
        let state = self.state_guard();
        if state.installing.is_none() {
            return false;
        }
        self.stop_attempt.store(true, Ordering::SeqCst);
        self.changed.notify_all();
        true
    }

    fn check_attempt(&self) -> Result<(), ToolInstallError> {
        self.check_not_shutting_down()?;
        if self.stop_attempt.load(Ordering::SeqCst) {
            Err(self.cancelled(CANCELLED))
        } else {
            Ok(())
        }
    }

    fn cancelled(&self, reason: &str) -> ToolInstallError {
        self.error(InstallFailure::Cancelled {
            reason: reason.to_string(),
        })
    }

    fn check_not_shutting_down(&self) -> Result<(), ToolInstallError> {
        if self.shutting_down.load(Ordering::SeqCst) {
            Err(self.cancelled(SHUTTING_DOWN))
        } else {
            Ok(())
        }
    }

    fn begin_install(&self) -> InstallGuard<'_> {
        InstallGuard::new(self, self.install_lock())
    }

    fn try_begin_install(&self) -> Option<InstallGuard<'_>> {
        let lock = match self.lock.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return None,
        };
        Some(InstallGuard::new(self, lock))
    }

    pub fn for_host(spec: &'static ToolSpec) -> Self {
        if spec.name == claude::CLAUDE.name && claude::contained_mode() {
            return Self::new(
                spec,
                cairn_common::paths::cairn_home()
                    .join("tools")
                    .join(spec.name),
                cairn_common::toolchain_path::cairn_bin_dir(),
                Arc::new(RefusingSource),
                Arc::new(RefusingSource),
            )
            .prefer_embedded(true);
        }
        #[cfg(any(test, feature = "test-utils"))]
        {
            let scratch = std::env::temp_dir().join(format!(
                "cairn-test-{}-{}",
                spec.name,
                std::process::id()
            ));
            Self::new(
                spec,
                scratch.join("tools").join(spec.name),
                scratch.join("bin"),
                Arc::new(RefusingSource),
                Arc::new(RefusingSource),
            )
        }
        #[cfg(not(any(test, feature = "test-utils")))]
        {
            Self::new(
                spec,
                cairn_common::paths::cairn_home()
                    .join("tools")
                    .join(spec.name),
                cairn_common::toolchain_path::cairn_bin_dir(),
                Arc::new(PublishedPin::new(spec.published_pin_url(), spec.name)),
                Arc::new(HttpFetch::new(spec.name)),
            )
            .prefer_embedded(cairn_common::paths::is_dev())
        }
    }

    pub fn prefer_embedded(mut self, prefer: bool) -> Self {
        self.prefer_embedded = prefer;
        self
    }

    pub fn with_target(mut self, target: Option<&'static str>) -> Self {
        self.target = target;
        self
    }

    pub fn with_embedded_pin(mut self, pin: ToolPin) -> Self {
        self.embedded = pin;
        self
    }

    pub fn with_backoff(mut self, backoff: Vec<Duration>) -> Self {
        self.backoff = backoff;
        self
    }

    pub fn spec(&self) -> &'static ToolSpec {
        self.spec
    }

    pub fn label(&self) -> ToolLabel {
        self.spec.label()
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn target(&self) -> Option<&'static str> {
        self.target
    }

    pub fn supported(&self) -> bool {
        self.target.is_some()
    }

    pub fn check_supported(&self) -> Result<(), ToolInstallError> {
        self.require_target().map(|_| ())
    }

    pub fn installed(&self) -> Option<Resolved> {
        let target = self.target?;
        if self.spec.name == claude::CLAUDE.name && claude::contained_mode() {
            return (target == "linux-x64")
                .then(claude::contained_release)
                .flatten();
        }
        let current = self.read_current()?;
        if current.target != target || current.integration != self.spec.integration {
            return None;
        }
        let release = self.release_dir(&current.version, target)?;
        let path = complete_release(self.spec, &release, &current.version, target)?;
        Some(Resolved {
            path,
            version: current.version,
        })
    }

    pub fn integration_update_reason(&self) -> Option<String> {
        let target = self.target?;
        let current = self.read_current()?;
        if current.target != target || current.integration == self.spec.integration {
            return None;
        }
        let label = self.spec.display_name;
        match self.status() {
            ManagedToolStatus::Installed { .. } => None,
            ManagedToolStatus::NotInstalled => {
                Some(format!("{label} is waiting for an integration update"))
            }
            ManagedToolStatus::Installing { last_error, .. } => Some(match last_error {
                Some(error) => format!("{label} integration update is retrying: {error}"),
                None => format!("{label} integration update is downloading"),
            }),
            ManagedToolStatus::Failed(error) => {
                Some(format!("{label} integration update failed: {error}"))
            }
        }
    }

    pub fn has_release_on_disk(&self) -> bool {
        self.read_current().is_some()
    }

    pub fn pinned_package(&self) -> Option<PinnedPackage> {
        let target = self.target?;
        let cached = (!self.prefer_embedded)
            .then(|| std::fs::read(self.root.join(follow::CACHED_PIN)).ok())
            .flatten()
            .and_then(|bytes| serde_json::from_slice::<follow::CachedPin<ToolPin>>(&bytes).ok())
            .map(|cached| cached.pin)
            .filter(|pin| pin.validate(self.spec).is_ok() && pin.package(target).is_some());
        let pin = cached.unwrap_or_else(|| self.embedded.clone());
        let size = pin.package(target)?.size;
        Some(PinnedPackage {
            version: pin.version,
            size,
        })
    }

    pub fn ensure(&self) -> Result<Resolved, ToolInstallError> {
        self.ensure_installation().map(|outcome| match outcome {
            UpdateOutcome::Installed { resolved, .. } | UpdateOutcome::Current(resolved) => {
                resolved
            }
        })
    }

    pub fn ensure_installation(&self) -> Result<UpdateOutcome, ToolInstallError> {
        let target = self.require_target()?;
        if let Some(resolved) = self.installed() {
            return Ok(UpdateOutcome::Current(resolved));
        }
        if let Some(refusal) = self.standing_refusal(None) {
            return Err(refusal);
        }
        wait_off_runtime(|| {
            self.check_not_shutting_down()?;
            let _install = self.begin_install();
            if let Some(resolved) = self.installed() {
                return Ok(UpdateOutcome::Current(resolved));
            }
            if let Some(refusal) = self.standing_refusal(None) {
                return Err(refusal);
            }
            let (pin, origin) = self.effective_pin();
            self.record_installing(&pin, target);
            let resolved = self.install(&pin, origin, target, Some(EXPLICIT_INSTALL_RETRIES))?;
            Ok(UpdateOutcome::Installed {
                resolved,
                previous: None,
            })
        })
    }

    pub fn resolve_waiting(
        &self,
        on_wait: impl FnOnce(InstallProgress),
        still_wanted: &dyn Fn() -> bool,
    ) -> Result<Resolved, ToolInstallError> {
        self.require_target()?;
        let not_running = || {
            self.standing_refusal(None)
                .unwrap_or_else(|| self.error(InstallFailure::NotInstalled))
        };
        if let Some(resolved) = self.installed() {
            return Ok(resolved);
        }
        if self.progress().is_none() {
            return Err(not_running());
        }
        let mut on_wait = Some(on_wait);
        wait_off_runtime(move || loop {
            self.check_not_shutting_down()?;
            if !still_wanted() {
                return Err(self.cancelled("the launch was stopped"));
            }
            let Some(progress) = self.progress() else {
                return self.installed().ok_or_else(not_running);
            };
            if let Some(tell) = on_wait.take() {
                tell(progress);
            }
            {
                let state = self.state_guard();
                if state.installing.is_some() && !self.shutting_down.load(Ordering::SeqCst) {
                    let _ = self
                        .changed
                        .wait_timeout(state, Duration::from_secs(1))
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                }
            }
            if let Some(resolved) = self.installed() {
                return Ok(resolved);
            }
        })
    }

    fn record_installing(&self, pin: &ToolPin, target: &str) {
        if let Some(installing) = self.state_guard().installing.as_mut() {
            installing.version = pin.version.clone();
            installing.total = pin.package(target).map_or(0, |package| package.size);
        }
        self.changed.notify_all();
    }

    pub fn update(&self) -> Result<UpdateOutcome, ToolInstallError> {
        let target = self.require_target()?;
        self.check_not_shutting_down()?;
        let _install = self.begin_install();
        self.update_locked(target, None)
    }

    fn update_locked(
        &self,
        target: &'static str,
        retries: Option<usize>,
    ) -> Result<UpdateOutcome, ToolInstallError> {
        let (pin, origin) = self.effective_pin();
        self.record_installing(&pin, target);
        let current = self.installed();
        if let Some(resolved) = current.as_ref().filter(|r| r.version == pin.version) {
            return Ok(UpdateOutcome::Current(resolved.clone()));
        }
        if let Some(refusal) = self.standing_refusal(Some(&pin.version)) {
            return Err(refusal);
        }
        let previous = current.map(|resolved| resolved.version);
        let resolved = self.install(&pin, origin, target, retries)?;
        Ok(UpdateOutcome::Installed { resolved, previous })
    }

    pub fn update_if_idle(&self) -> Option<Result<UpdateOutcome, ToolInstallError>> {
        self.update_if_idle_with(None)
    }

    fn update_if_idle_with(
        &self,
        retries: Option<usize>,
    ) -> Option<Result<UpdateOutcome, ToolInstallError>> {
        let target = match self.require_target() {
            Ok(target) => target,
            Err(error) => return Some(Err(error)),
        };
        if let Err(error) = self.check_not_shutting_down() {
            return Some(Err(error));
        }
        let _install = self.try_begin_install()?;
        Some(self.update_locked(target, retries))
    }

    pub fn retry_if_idle(&self) -> Option<Result<UpdateOutcome, ToolInstallError>> {
        self.forget_refusal();
        self.update_if_idle_with(Some(EXPLICIT_INSTALL_RETRIES))
    }

    pub fn forget_refusal(&self) {
        self.state_guard().refused = None;
    }

    pub fn status(&self) -> ManagedToolStatus {
        if let Some(resolved) = self.installed() {
            let pin_source = self
                .read_current()
                .map(|current| current.pin_source)
                .unwrap_or(PinOrigin::Embedded);
            return ManagedToolStatus::Installed {
                version: resolved.version,
                pin_source,
            };
        }
        if let Some(progress) = self.progress() {
            return ManagedToolStatus::Installing {
                version: progress.version,
                downloaded: progress.downloaded,
                total: progress.total,
                last_error: progress.last_error,
            };
        }
        if self.target.is_none() {
            return ManagedToolStatus::Failed(self.spec.unsupported().to_string());
        }
        match &self.state_guard().refused {
            Some(refusal) => ManagedToolStatus::Failed(refusal.error.to_string()),
            None => ManagedToolStatus::NotInstalled,
        }
    }

    pub fn progress(&self) -> Option<InstallProgress> {
        let state = self.state_guard();
        let installing = state.installing.as_ref()?;
        let live = installing
            .partial
            .as_ref()
            .and_then(|partial| std::fs::metadata(partial).ok())
            .map_or(0, |meta| meta.len());
        Some(InstallProgress {
            tool: self.label(),
            version: installing.version.clone(),
            downloaded: installing.downloaded.max(live).min(installing.total),
            total: installing.total,
            last_error: installing.last_error.clone(),
        })
    }

    fn require_target(&self) -> Result<&'static str, ToolInstallError> {
        self.target.ok_or_else(|| self.spec.unsupported())
    }

    fn install_lock(&self) -> MutexGuard<'_, ()> {
        self.lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn state_guard(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn standing_refusal(&self, version: Option<&str>) -> Option<ToolInstallError> {
        let (error, route) = {
            let mut state = self.state_guard();
            let refusal = state.refused.as_mut()?;
            if version.is_some_and(|version| version != refusal.version) {
                return None;
            }
            let Some(route) = refusal.error.route().cloned() else {
                return Some(refusal.error.clone());
            };
            let stamp = drop_stamp(&route);
            if stamp.is_none() || stamp == refusal.drop_seen {
                return Some(refusal.error.clone());
            }
            refusal.drop_seen = stamp;
            (refusal.error.clone(), route)
        };
        if sha256_file(&route.archive).is_ok_and(|digest| digest == route.sha256) {
            log::info!(
                "managed {}: {} was saved by hand and matches the pin; installing it",
                self.spec.name,
                route.archive.display()
            );
            self.state_guard().refused = None;
            return None;
        }
        log::warn!(
            "managed {}: {} does not match the pinned sha256 {}",
            self.spec.name,
            route.archive.display(),
            route.sha256
        );
        Some(error)
    }

    fn release_dir(&self, version: &str, target: &str) -> Option<PathBuf> {
        let name = format!("{version}-{target}");
        let mut components = Path::new(&name).components();
        match (components.next(), components.next()) {
            (Some(Component::Normal(_)), None) => Some(self.root.join(name)),
            _ => None,
        }
    }

    fn read_current(&self) -> Option<Current> {
        serde_json::from_slice(&std::fs::read(self.root.join("current.json")).ok()?).ok()
    }

    fn effective_pin(&self) -> (ToolPin, PinOrigin) {
        let name = format!("managed {}", self.spec.name);
        follow::Follow {
            name: &name,
            source: self.pins.as_ref(),
            cache_dir: &self.root,
            embedded: &self.embedded,
            prefer_embedded: self.prefer_embedded,
        }
        .effective(
            |text| {
                let pin = ToolPin::parse(self.spec, text)?;
                if !self.target.is_some_and(|t| pin.package(t).is_some()) {
                    return Err("it has no package for this host".into());
                }
                Ok(pin)
            },
            |pin| pin.validate(self.spec).is_ok(),
        )
    }

    fn route(&self, pin: &ToolPin, target: &str, package: &ToolPackage) -> Box<ManualRoute> {
        Box::new(ManualRoute {
            version: pin.version.clone(),
            asset: (self.spec.asset_file_name)(target),
            url: (self.spec.package_url)(pin, target),
            sha256: package.sha256.clone(),
            size: package.size,
            archive: self
                .root
                .join("downloads")
                .join((self.spec.download_file_name)(target, &pin.version)),
        })
    }

    fn error(&self, failure: InstallFailure) -> ToolInstallError {
        ToolInstallError {
            tool: self.label(),
            failure,
        }
    }

    fn install(
        &self,
        pin: &ToolPin,
        origin: PinOrigin,
        target: &'static str,
        retries: Option<usize>,
    ) -> Result<Resolved, ToolInstallError> {
        let result = self.install_inner(pin, origin, target, retries);
        let mut state = self.state_guard();
        match &result {
            Ok(_) => state.refused = None,
            Err(error) if error.is_cancelled() => {
                log::info!("managed {}: {error}", self.spec.name);
            }
            Err(error) => {
                log::warn!("managed {}: {error}", self.spec.name);
                state.refused = Some(Refusal {
                    version: pin.version.clone(),
                    drop_seen: error.route().and_then(drop_stamp),
                    error: error.clone(),
                });
            }
        }
        result
    }

    fn install_inner(
        &self,
        pin: &ToolPin,
        origin: PinOrigin,
        target: &'static str,
        retries: Option<usize>,
    ) -> Result<Resolved, ToolInstallError> {
        let Some(package) = pin.package(target) else {
            return Err(self.spec.unsupported());
        };
        let route = self.route(pin, target, package);
        let extract = |reason: String| {
            self.error(InstallFailure::Extract {
                route: route.clone(),
                reason,
            })
        };
        let release = self
            .release_dir(&pin.version, target)
            .ok_or_else(|| extract(format!("the version {:?} is malformed", pin.version)))?;
        let previous = self.read_current();

        if complete_release(self.spec, &release, &pin.version, target).is_none() {
            self.remove_stale_staging();
            let archive = self.obtain_archive_retrying(&route, package, retries)?;
            if let Err(cancelled) = self.check_attempt() {
                let _ = std::fs::remove_file(&archive);
                return Err(cancelled);
            }
            self.place(&archive, &release, &pin.version, target, &package.sha256)
                .map_err(extract)?;
            let _ = std::fs::remove_file(&archive);
        }
        let entrypoint = complete_release(self.spec, &release, &pin.version, target)
            .ok_or_else(|| extract("the installed release is incomplete".to_string()))?;

        let found = probe_version(&entrypoint, &(self.spec.probe_env)());
        if found.as_deref() != Some(pin.version.as_str()) {
            let _ = std::fs::remove_dir_all(&release);
            return Err(self.error(InstallFailure::Probe { route, found }));
        }

        let current = Current {
            version: pin.version.clone(),
            target: target.to_string(),
            integration: self.spec.integration,
            pin_source: origin,
        };
        write_json_atomically(&self.root, "current.json", &current)
            .map_err(|error| extract(format!("could not record the active release: {error}")))?;
        if self.spec.shim {
            cairn_platform::env::ensure_tool_shim(
                &self.bin_dir,
                self.spec.name,
                &entrypoint.to_string_lossy(),
            );
        }
        self.prune(
            target,
            &pin.version,
            previous.map(|current| current.version),
        );
        log::info!(
            "managed {}: {} ({origin} pin) is active at {}",
            self.spec.name,
            pin.version,
            entrypoint.display()
        );
        Ok(Resolved {
            path: entrypoint,
            version: pin.version.clone(),
        })
    }

    fn obtain_archive_retrying(
        &self,
        route: &ManualRoute,
        package: &ToolPackage,
        retries: Option<usize>,
    ) -> Result<PathBuf, ToolInstallError> {
        let mut attempt = 0usize;
        loop {
            self.check_attempt()?;
            match self.obtain_archive(route, package) {
                Err(error) if error.is_transient() => {
                    if retries.is_some_and(|limit| attempt >= limit) {
                        return Err(error);
                    }
                    let wait = self
                        .backoff
                        .get(attempt)
                        .or(self.backoff.last())
                        .copied()
                        .unwrap_or_default();
                    attempt += 1;
                    let reason = match &error.failure {
                        InstallFailure::Download { reason, .. } => reason.clone(),
                        _ => error.to_string(),
                    };
                    log::info!(
                        "managed {}: the download of {} was interrupted ({reason}); retrying in {}s",
                        self.spec.name,
                        route.asset,
                        wait.as_secs()
                    );
                    let mut state = self.state_guard();
                    if let Some(installing) = state.installing.as_mut() {
                        installing.last_error = Some(reason);
                    }
                    let deadline = Instant::now() + wait;
                    while !self.stop_attempt.load(Ordering::SeqCst) {
                        let left = deadline.saturating_duration_since(Instant::now());
                        if left.is_zero() {
                            break;
                        }
                        state = self
                            .changed
                            .wait_timeout(state, left)
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .0;
                    }
                }
                other => return other,
            }
        }
    }

    fn obtain_archive(
        &self,
        route: &ManualRoute,
        package: &ToolPackage,
    ) -> Result<PathBuf, ToolInstallError> {
        let name = self.spec.name;
        let archive = &route.archive;
        if archive.is_file() {
            match sha256_file(archive) {
                Ok(digest) if digest == package.sha256 => return Ok(archive.clone()),
                Ok(digest) => log::warn!(
                    "managed {name}: {} has sha256 {digest}, not the pinned {}; downloading",
                    archive.display(),
                    package.sha256
                ),
                Err(error) => log::warn!("managed {name}: {error}; downloading"),
            }
        }
        let download = |error: FetchError| {
            self.error(InstallFailure::Download {
                route: Box::new(route.clone()),
                reason: error.reason,
                transient: error.transient,
            })
        };
        let downloads = archive.parent().unwrap_or(&self.root);
        std::fs::create_dir_all(downloads).map_err(|error| {
            download(FetchError::refused(format!(
                "cannot create {}: {error}",
                downloads.display()
            )))
        })?;
        let partial = downloads.join(format!(
            ".{}.{}-{}.tmp",
            archive
                .file_name()
                .map(|name| name.to_string_lossy())
                .unwrap_or_default(),
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        if let Some(installing) = self.state_guard().installing.as_mut() {
            installing.partial = Some(partial.clone());
        }
        let result = (|| {
            self.fetch
                .download(&route.url, &partial, package.size, &self.stop_attempt)
                .map_err(download)?;
            let actual = sha256_file(&partial).map_err(|reason| download(reason.into()))?;
            if actual != package.sha256 {
                return Err(self.error(InstallFailure::Integrity {
                    route: Box::new(route.clone()),
                    expected: package.sha256.clone(),
                    actual,
                }));
            }
            std::fs::rename(&partial, archive).map_err(|error| {
                download(FetchError::refused(format!(
                    "cannot move it to {}: {error}",
                    archive.display()
                )))
            })
        })();
        if let Some(installing) = self.state_guard().installing.as_mut() {
            installing.partial = None;
            if result.is_ok() {
                installing.downloaded = installing.total;
            }
        }
        if result.is_err() {
            let _ = std::fs::remove_file(&partial);
        }
        result.map(|()| archive.clone())
    }

    fn place(
        &self,
        archive: &Path,
        release: &Path,
        version: &str,
        target: &str,
        sha256: &str,
    ) -> Result<(), String> {
        let staging = self.root.join(format!(
            ".staging-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        ));
        let result = (|| {
            std::fs::create_dir_all(&staging)
                .map_err(|error| format!("cannot create {}: {error}", staging.display()))?;
            match self.spec.artifact {
                Artifact::TarGzTree { .. } => unpack_archive(archive, &staging)?,
                Artifact::Executable { file } => {
                    place_executable(archive, &staging, file(target), version, target, sha256)?
                }
                Artifact::TarGzExecutable { member, file } => {
                    unpack_archive(archive, &staging)?;
                    let unpacked = staging.join(member);
                    if !std::fs::symlink_metadata(&unpacked).is_ok_and(|meta| meta.is_file()) {
                        return Err(format!("the archive holds no executable named {member}"));
                    }
                    place_executable(&unpacked, &staging, file(target), version, target, sha256)?
                }
            }
            if complete_release(self.spec, &staging, version, target).is_none() {
                return Err(format!(
                    "it is not a complete {} {version} package for {target}",
                    self.spec.display_name
                ));
            }
            if release.exists() {
                if complete_release(self.spec, release, version, target).is_some() {
                    return Ok(());
                }
                std::fs::remove_dir_all(release)
                    .map_err(|error| format!("cannot replace {}: {error}", release.display()))?;
            }
            match std::fs::rename(&staging, release) {
                Ok(()) => Ok(()),
                Err(_) if complete_release(self.spec, release, version, target).is_some() => Ok(()),
                Err(error) => Err(format!("cannot move it to {}: {error}", release.display())),
            }
        })();
        let _ = std::fs::remove_dir_all(&staging);
        result
    }

    fn remove_stale_staging(&self) {
        let Ok(entries) = std::fs::read_dir(&self.root) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if !name.to_string_lossy().starts_with(".staging-") {
                continue;
            }
            let stale = entry
                .metadata()
                .and_then(|meta| meta.modified())
                .ok()
                .and_then(|modified| modified.elapsed().ok())
                .is_some_and(|age| age > STALE_STAGING);
            if stale {
                let _ = std::fs::remove_dir_all(entry.path());
            }
        }
    }

    fn prune(&self, target: &str, active: &str, previous: Option<String>) {
        let keep: Vec<String> = std::iter::once(active.to_string())
            .chain(previous)
            .map(|version| format!("{version}-{target}"))
            .collect();
        let Ok(entries) = std::fs::read_dir(&self.root) else {
            return;
        };
        let suffix = format!("-{target}");
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.ends_with(&suffix) || keep.contains(&name) || !entry.path().is_dir() {
                continue;
            }
            if let Err(error) = std::fs::remove_dir_all(entry.path()) {
                log::debug!(
                    "managed {}: could not prune {name}: {error}",
                    self.spec.name
                );
            }
        }
    }
}

#[derive(Clone)]
pub struct ManagedTools {
    pub codex: Arc<ManagedTool>,
    pub claude: Arc<ManagedTool>,
    pub agy: Arc<ManagedTool>,
}

impl ManagedTools {
    pub fn for_host() -> Self {
        Self {
            codex: Arc::new(ManagedTool::for_host(&codex::CODEX)),
            claude: Arc::new(ManagedTool::for_host(&claude::CLAUDE)),
            agy: Arc::new(ManagedTool::for_host(&agy::AGY)),
        }
    }

    pub fn get(&self, cli: Cli) -> &Arc<ManagedTool> {
        match cli {
            Cli::Codex => &self.codex,
            Cli::Claude => &self.claude,
        }
    }

    pub fn all(&self) -> [(Cli, &Arc<ManagedTool>); 2] {
        [(Cli::Codex, &self.codex), (Cli::Claude, &self.claude)]
    }

    pub fn shutdown(&self) {
        for (_, tool) in self.all() {
            tool.shutdown();
        }
        self.agy.shutdown();
    }
}

fn drop_stamp(route: &ManualRoute) -> Option<SystemTime> {
    let meta = std::fs::metadata(&route.archive).ok()?;
    if !meta.is_file() || meta.len() != route.size {
        return None;
    }
    Some(meta.modified().unwrap_or(SystemTime::UNIX_EPOCH))
}

fn complete_release(spec: &ToolSpec, dir: &Path, version: &str, target: &str) -> Option<PathBuf> {
    let manifest = match spec.artifact {
        Artifact::TarGzTree { manifest } => manifest,
        Artifact::Executable { .. } | Artifact::TarGzExecutable { .. } => RELEASE_MARKER,
    };
    let manifest: PackageManifest =
        serde_json::from_slice(&std::fs::read(dir.join(manifest)).ok()?).ok()?;
    if manifest.version != version || manifest.target != target {
        return None;
    }
    let entrypoint = Path::new(&manifest.entrypoint);
    if !stays_inside(entrypoint) {
        return None;
    }
    let path = dir.join(entrypoint);
    path.is_file().then_some(path)
}

fn place_executable(
    archive: &Path,
    staging: &Path,
    file: &str,
    version: &str,
    target: &str,
    sha256: &str,
) -> Result<(), String> {
    let entrypoint = staging.join(file);
    std::fs::rename(archive, &entrypoint)
        .map_err(|error| format!("cannot move it to {}: {error}", entrypoint.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&entrypoint, std::fs::Permissions::from_mode(0o755))
            .map_err(|error| format!("cannot make {} executable: {error}", entrypoint.display()))?;
    }
    write_json_atomically(
        staging,
        RELEASE_MARKER,
        &ReleaseMarker {
            version,
            target,
            entrypoint: file,
            sha256,
        },
    )
}

fn stays_inside(path: &Path) -> bool {
    let mut depth = 0usize;
    for component in path.components() {
        match component {
            Component::Normal(_) => depth += 1,
            Component::CurDir => {}
            Component::ParentDir if depth > 0 => depth -= 1,
            _ => return false,
        }
    }
    depth > 0
}

fn unpack_archive(archive: &Path, dest: &Path) -> Result<(), String> {
    let file = std::fs::File::open(archive)
        .map_err(|error| format!("cannot open {}: {error}", archive.display()))?;
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(file));
    let entries = tar
        .entries()
        .map_err(|error| format!("cannot read the archive: {error}"))?;
    for entry in entries {
        let mut entry = entry.map_err(|error| format!("cannot read the archive: {error}"))?;
        let path = entry
            .path()
            .map_err(|error| format!("an entry has an unreadable path: {error}"))?
            .into_owned();
        if path.components().all(|c| c == Component::CurDir) {
            continue;
        }
        if !stays_inside(&path) {
            return Err(format!(
                "the entry {} would land outside the package",
                path.display()
            ));
        }
        if let Some(link) = entry
            .link_name()
            .map_err(|error| format!("an entry has an unreadable link: {error}"))?
        {
            // WHY: a hard link names a path from the archive's root; a symlink, one
            // from its own directory.
            let resolved = if entry.header().entry_type().is_hard_link() {
                link.to_path_buf()
            } else {
                path.parent().unwrap_or(Path::new("")).join(&link)
            };
            if !stays_inside(&resolved) {
                return Err(format!(
                    "the link {} -> {} would point outside the package",
                    path.display(),
                    link.display()
                ));
            }
        }
        let placed = entry
            .unpack_in(dest)
            .map_err(|error| format!("cannot unpack {}: {error}", path.display()))?;
        if !placed {
            return Err(format!(
                "the entry {} would land outside the package",
                path.display()
            ));
        }
    }
    Ok(())
}

fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file = std::fs::File::open(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1 << 16];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn write_json_atomically(dir: &Path, name: &str, value: &impl Serialize) -> Result<(), String> {
    std::fs::create_dir_all(dir)
        .map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
    let text = serde_json::to_vec_pretty(value).map_err(|error| error.to_string())?;
    let temp = dir.join(format!(
        ".{name}.{}-{}.tmp",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::write(&temp, text)
        .map_err(|error| format!("cannot write {}: {error}", temp.display()))?;
    std::fs::rename(&temp, dir.join(name)).map_err(|error| {
        let _ = std::fs::remove_file(&temp);
        format!("cannot replace {name}: {error}")
    })
}

pub fn parse_cli_version(output: &str) -> Option<&str> {
    output
        .split_whitespace()
        .find(|token| token.starts_with(|c: char| c.is_ascii_digit()))
}

fn probe_version(entrypoint: &Path, env: &[(&str, &str)]) -> Option<String> {
    let mut child = cairn_common::spawn::command(entrypoint)
        .arg("--version")
        .envs(env.iter().copied())
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + PROBE_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(20));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    let mut output = String::new();
    child.stdout.take()?.read_to_string(&mut output).ok()?;
    parse_cli_version(&output).map(str::to_string)
}

// WHY: block_in_place panics on a current-thread runtime, so that flavor runs
// the wait directly.
fn wait_off_runtime<T>(wait: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            cairn_platform::runtime_regions::hand_off_and_block(wait)
        }
        _ => wait(),
    }
}

// WHY: a reqwest::blocking client must never be built or dropped on a tokio
// worker.
fn off_runtime<T: Send + 'static, E: Send + 'static + From<String>>(
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, E> {
    wait_off_runtime(move || {
        std::thread::spawn(work)
            .join()
            .map_err(|_| E::from("the download thread panicked".to_string()))?
    })
}

fn classify(error: reqwest::Error) -> FetchError {
    match error.status() {
        Some(status) => FetchError {
            transient: status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS,
            reason: error.to_string(),
        },
        None if error.is_builder() => FetchError::refused(error.to_string()),
        None => FetchError::transient(error.to_string()),
    }
}

fn user_agent(tool: &str) -> String {
    format!("cairn-managed-{tool}/{}", env!("CARGO_PKG_VERSION"))
}

pub struct HttpFetch {
    user_agent: String,
}

impl HttpFetch {
    pub fn new(tool: &str) -> Self {
        Self {
            user_agent: user_agent(tool),
        }
    }
}

// WHY: reqwest::blocking applies its timeout per operation, so this cuts a
// stalled transfer without bounding a slow one.
const READ_STALL: Duration = Duration::from_secs(60);

impl Fetch for HttpFetch {
    fn download(
        &self,
        url: &str,
        dest: &Path,
        max_bytes: u64,
        stop: &Arc<AtomicBool>,
    ) -> Result<(), FetchError> {
        use std::io::Write;
        let url = url.to_string();
        let dest = dest.to_path_buf();
        let user_agent = self.user_agent.clone();
        let stop = Arc::clone(stop);
        off_runtime(move || {
            let client = cairn_tls::blocking_client_builder()
                .user_agent(user_agent)
                .connect_timeout(Duration::from_secs(30))
                .timeout(READ_STALL)
                .build()
                .map_err(|error| FetchError::refused(error.to_string()))?;
            let mut response = client
                .get(&url)
                .send()
                .and_then(|response| response.error_for_status())
                .map_err(classify)?;
            let mut file = std::fs::File::create(&dest).map_err(|error| {
                FetchError::refused(format!("cannot create {}: {error}", dest.display()))
            })?;
            let mut buffer = vec![0u8; 1 << 16];
            let mut written = 0u64;
            loop {
                if stop.load(Ordering::SeqCst) {
                    return Err(FetchError::transient("the download was stopped"));
                }
                let read = response
                    .read(&mut buffer)
                    .map_err(|error| FetchError::transient(error.to_string()))?;
                if read == 0 {
                    break;
                }
                written += read as u64;
                if written > max_bytes {
                    return Err(FetchError::refused(format!(
                        "it is larger than the pinned {max_bytes} bytes"
                    )));
                }
                file.write_all(&buffer[..read])
                    .map_err(|error| FetchError::refused(error.to_string()))?;
            }
            file.sync_all()
                .map_err(|error| FetchError::refused(error.to_string()))
        })
    }
}

pub struct PublishedPin {
    url: String,
    user_agent: String,
}

impl PublishedPin {
    pub fn new(url: String, tool: &str) -> Self {
        Self {
            url,
            user_agent: user_agent(tool),
        }
    }
}

impl PinSource for PublishedPin {
    fn fetch(&self, etag: Option<&str>) -> Result<PinFetch, String> {
        let url = self.url.clone();
        let etag = etag.map(str::to_string);
        let user_agent = self.user_agent.clone();
        off_runtime(move || {
            let client = cairn_tls::blocking_client_builder()
                .user_agent(user_agent)
                .connect_timeout(Duration::from_secs(15))
                .timeout(Duration::from_secs(60))
                .build()
                .map_err(|error| error.to_string())?;
            let mut request = client.get(&url);
            if let Some(etag) = &etag {
                request = request.header(reqwest::header::IF_NONE_MATCH, etag);
            }
            let response = request.send().map_err(|error| error.to_string())?;
            if response.status() == reqwest::StatusCode::NOT_MODIFIED {
                return Ok(PinFetch::NotModified);
            }
            let response = response
                .error_for_status()
                .map_err(|error| error.to_string())?;
            let etag = response
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            let text = response.text().map_err(|error| error.to_string())?;
            Ok(PinFetch::Body { text, etag })
        })
    }
}

pub struct RefusingSource;

const REFUSED: &str = "downloads are disabled in this build";

impl PinSource for RefusingSource {
    fn fetch(&self, _etag: Option<&str>) -> Result<PinFetch, String> {
        Err(REFUSED.to_string())
    }
}

impl Fetch for RefusingSource {
    fn download(
        &self,
        _url: &str,
        _dest: &Path,
        _max_bytes: u64,
        _stop: &Arc<AtomicBool>,
    ) -> Result<(), FetchError> {
        Err(FetchError::refused(REFUSED))
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing;

#[cfg(test)]
pub(crate) mod tests;
