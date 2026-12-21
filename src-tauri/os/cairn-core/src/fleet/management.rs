use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, OnceLock};

use async_trait::async_trait;
use cairn_common::executor_protocol::{
    executor_names_match, ExecutorRuntimePolicy, RemotePlatform,
};
pub use cairn_config::drain::RemovalApplication;
use cairn_db::storage::RowExt;
use cairn_uri::normalize_executor_name;
use serde::{Deserialize, Serialize};

use super::{FleetConfig, RemoteExecutorConfig, RemoteExecutorDeclaration};
use crate::orchestrator::Orchestrator;
use cairn_fleet::unix_time_ms;

const RETAINED_TERMINAL_OPERATIONS: usize = 8;

pub const ENROLLMENT_OPERATION_ABANDONED_AFTER: std::time::Duration =
    std::time::Duration::from_secs(3 * 60 * 60);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteExecutorMutationResult {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<RemoteExecutorConfig>,
    pub display_name: String,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub attach_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_on_host: Option<LeftOnHost>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LeftOnHost {
    pub binary_path: String,
    pub cairn_home: String,
    pub service: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retained_registration: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub manual_steps: Vec<String>,
}

impl LeftOnHost {
    pub fn left_enrolled(config: &RemoteExecutorConfig) -> Self {
        let mut details = Self::after_removal(config);
        details.summary = "The executor remains enrolled and was not stopped. It may continue reconnecting; uninstall it on the host.".into();
        details
    }

    pub fn after_removal(config: &RemoteExecutorConfig) -> Self {
        let service = match config.platform {
            RemotePlatform::LinuxX86_64 | RemotePlatform::LinuxArm64 => format!(
                "the systemd user unit {}",
                cairn_common::service::EXECUTOR_UNIT
            ),
            RemotePlatform::DarwinArm64 => format!(
                "the launchd agent {}",
                cairn_common::service::EXECUTOR_LABEL
            ),
            RemotePlatform::WindowsX86_64 => format!(
                "the {} scheduled task",
                cairn_common::service::executor_task_name(&config.ssh_user)
            ),
        };
        let daemon_removal = (config.platform == RemotePlatform::DarwinArm64).then(|| {
            cairn_common::service::launchd_daemon::daemon_removal_command(&config.ssh_user)
        });
        let service = match &daemon_removal {
            Some(_) => format!(
                "{service} or, if root registered one, the LaunchDaemon {}",
                cairn_common::service::launchd_daemon::daemon_label(&config.ssh_user)
            ),
            None => service,
        };
        let registration = match (config.platform, &daemon_removal) {
            (RemotePlatform::WindowsX86_64, _) => " The scheduled task stays registered, running nothing once the binary is gone, until an administrator removes it.".to_string(),
            (_, Some(command)) => format!(" A LaunchDaemon stays registered, running nothing once the executor has withdrawn its marker, until an administrator removes it from a Cairn checkout: {command}."),
            _ => String::new(),
        };
        let summary = format!(
            "{host} still holds the executor binary at {binary}, its home at {home} with its credential, and {service}. The executor removes them itself the next time it dials in and is refused as revoked.{registration} A build from before self-uninstall (cairn/5705) only stops on that refusal and keeps retrying, so on such a machine, or one that never comes back, remove them by hand.",
            host = config.host,
            binary = config.binary_path,
            home = config.cairn_home,
        );
        Self {
            binary_path: config.binary_path.clone(),
            cairn_home: config.cairn_home.clone(),
            service,
            summary,
            retained_registration: daemon_removal.or_else(|| {
                (config.platform == RemotePlatform::WindowsX86_64).then(|| {
                    format!(
                        "In an elevated PowerShell, remove the Scheduled Task: Unregister-ScheduledTask -TaskPath '\\' -TaskName '{}'.",
                        cairn_common::service::executor_task_name(&config.ssh_user)
                    )
                })
            }),
            manual_steps: vec![
                "On the executor host, as the executor account, run cairn-exec service uninstall --config <executor-config> using the installed binary and its configuration.".into(),
                "If an administrator registered the service, remove the retained registration before removing the executor files.".into(),
                "Verify the executor is stopped, then remove its binary and Cairn home, including its stored credential.".into(),
            ],
        }
    }
}

#[async_trait]
pub trait RemoteExecutorLifecycle: Send + Sync {
    async fn add(
        &self,
        declaration: RemoteExecutorDeclaration,
        progress: EnrollmentProgress,
    ) -> Result<RemoteExecutorMutationResult, String>;

    // WHY: the runner's implementation repeats the occupancy refusal under its own mutation
    // gate and must carry `acknowledged` into it; an override honoured at one gate and refused
    // at the other is no override.
    async fn remove(
        &self,
        executor_id: &str,
        acknowledged: bool,
        removal: &cairn_config::drain::RemovalApplication,
    ) -> Result<RemoteExecutorMutationResult, String>;

    async fn rename(
        &self,
        executor_id: &str,
        new_name: &str,
    ) -> Result<RemoteExecutorMutationResult, String>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EnrollmentPhase {
    Queued,
    AwaitingRunnerListener,
    Validating,
    ProbingHost,
    ResolvingArtifact,
    InstallingBinary,
    PersistingConfiguration,
    GrantingEnrollment,
    VerifyingReach,
    RegisteringService,
    AwaitingFirstDial,
    Ready,
    CleaningUp,
    Failed,
    RetryRemoveRequired,
}

impl EnrollmentPhase {
    pub fn label(self) -> &'static str {
        match self {
            Self::Queued => "waiting for another enrollment or removal of this machine to finish",
            Self::AwaitingRunnerListener => "waiting for this runner's executor listener",
            Self::Validating => "validating the request",
            Self::ProbingHost => "probing the host and its platform",
            Self::ResolvingArtifact => "resolving an executor build for it",
            Self::InstallingBinary => "installing the executor binary",
            Self::PersistingConfiguration => "persisting the enrollment configuration",
            Self::GrantingEnrollment => "granting the enrollment",
            Self::VerifyingReach => "verifying the machine can reach this runner",
            Self::RegisteringService => "asking the machine to register its executor service",
            Self::AwaitingFirstDial => "waiting for the machine to dial in",
            Self::Ready => "ready",
            Self::CleaningUp => "rolling back after a failure",
            Self::Failed => "failed",
            Self::RetryRemoveRequired => "failed; rollback incomplete",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Ready | Self::Failed | Self::RetryRemoveRequired)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EnrollmentCleanup {
    NotApplicable,
    Complete,
    Incomplete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnrollmentOperation {
    pub id: String,
    pub name: String,
    pub host: String,
    pub executor_id: String,
    pub uri: String,
    pub phase: EnrollmentPhase,
    pub started_at_unix_ms: u64,
    pub updated_at_unix_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diagnostic: Option<String>,
    pub cleanup: EnrollmentCleanup,
    // WHY: abandonment is judged on the monotonic clock, which does not advance while a laptop
    // sleeps mid-enrollment.
    #[serde(skip, default = "std::time::Instant::now")]
    started: std::time::Instant,
}

impl EnrollmentOperation {
    pub fn elapsed_ms(&self, now_unix_ms: u64) -> u64 {
        let end = if self.phase.is_terminal() {
            self.updated_at_unix_ms
        } else {
            now_unix_ms.max(self.started_at_unix_ms)
        };
        end.saturating_sub(self.started_at_unix_ms)
    }
}

#[derive(Clone)]
pub struct EnrollmentProgress {
    operations: std::sync::Arc<EnrollmentOperations>,
    id: String,
}

impl EnrollmentProgress {
    pub fn phase(&self, phase: EnrollmentPhase) {
        self.operations.record(&self.id, phase, None, None);
    }

    pub fn failed(&self, diagnostic: impl Into<String>, cleanup: EnrollmentCleanup) {
        let phase = match cleanup {
            EnrollmentCleanup::Incomplete => EnrollmentPhase::RetryRemoveRequired,
            _ => EnrollmentPhase::Failed,
        };
        self.operations
            .record(&self.id, phase, Some(diagnostic.into()), Some(cleanup));
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn current_phase(&self) -> Option<EnrollmentPhase> {
        self.operations.phase_of(&self.id)
    }
}

#[derive(Default)]
pub struct EnrollmentOperations {
    entries: Mutex<VecDeque<EnrollmentOperation>>,
}

impl EnrollmentOperations {
    // WHY: the id carries a process-unique counter because two enrollments of one name can
    // start in the same millisecond; the per-machine gate serializes their work, not their
    // arrival, and a shared id would strand the second at `queued`.
    pub fn start(&self, name: &str, host: &str, executor_id: &str) -> EnrollmentOperation {
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let now = unix_time_ms();
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let operation = EnrollmentOperation {
            id: format!("enroll-{now}-{sequence}-{name}"),
            name: name.to_string(),
            host: host.to_string(),
            executor_id: executor_id.to_string(),
            uri: format!("cairn://executors/{name}"),
            phase: EnrollmentPhase::Queued,
            started_at_unix_ms: now,
            updated_at_unix_ms: now,
            diagnostic: None,
            cleanup: EnrollmentCleanup::NotApplicable,
            started: std::time::Instant::now(),
        };
        log::info!(
            "enrollment {} ({name}): started, {}",
            operation.id,
            operation.phase.label()
        );
        let mut entries = self.entries.lock().unwrap();
        Self::reap_abandoned(&mut entries, std::time::Instant::now());
        entries.push_back(operation.clone());
        Self::evict(&mut entries);
        operation
    }

    fn record(
        &self,
        id: &str,
        phase: EnrollmentPhase,
        diagnostic: Option<String>,
        cleanup: Option<EnrollmentCleanup>,
    ) {
        let mut entries = self.entries.lock().unwrap();
        if let Some(entry) = entries.iter_mut().find(|entry| entry.id == id) {
            if entry.phase.is_terminal() {
                log::warn!(
                    "enrollment {id} ({}): already {}; not moving it to {}",
                    entry.name,
                    entry.phase.label(),
                    phase.label()
                );
                return;
            }
            if entry.phase != phase || diagnostic.is_some() {
                match &diagnostic {
                    Some(diagnostic) => log::info!(
                        "enrollment {id} ({}): {} -> {}: {diagnostic}",
                        entry.name,
                        entry.phase.label(),
                        phase.label()
                    ),
                    None => log::info!(
                        "enrollment {id} ({}): {} -> {}",
                        entry.name,
                        entry.phase.label(),
                        phase.label()
                    ),
                }
            }
            entry.phase = phase;
            entry.updated_at_unix_ms = unix_time_ms();
            if let Some(diagnostic) = diagnostic {
                entry.diagnostic = Some(diagnostic);
            }
            if let Some(cleanup) = cleanup {
                entry.cleanup = cleanup;
            }
        }
        Self::evict(&mut entries);
    }

    fn phase_of(&self, id: &str) -> Option<EnrollmentPhase> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| entry.phase)
    }

    fn reap_abandoned(entries: &mut VecDeque<EnrollmentOperation>, now: std::time::Instant) {
        let now_unix_ms = unix_time_ms();
        for entry in entries.iter_mut() {
            if entry.phase.is_terminal()
                || now.saturating_duration_since(entry.started)
                    <= ENROLLMENT_OPERATION_ABANDONED_AFTER
            {
                continue;
            }
            let diagnostic = format!(
                "abandoned: it did not finish within {} minutes and nothing is still running it",
                ENROLLMENT_OPERATION_ABANDONED_AFTER.as_secs() / 60
            );
            log::warn!(
                "enrollment {} ({}): {} -> {}: {diagnostic}",
                entry.id,
                entry.name,
                entry.phase.label(),
                EnrollmentPhase::Failed.label()
            );
            entry.phase = EnrollmentPhase::Failed;
            entry.updated_at_unix_ms = now_unix_ms;
            entry.diagnostic = Some(diagnostic);
            entry.cleanup = EnrollmentCleanup::NotApplicable;
        }
        Self::evict(entries);
    }

    fn current(&self) -> std::sync::MutexGuard<'_, VecDeque<EnrollmentOperation>> {
        let mut entries = self.entries.lock().unwrap();
        Self::reap_abandoned(&mut entries, std::time::Instant::now());
        entries
    }

    #[cfg(test)]
    fn reap_at(&self, now: std::time::Instant) {
        Self::reap_abandoned(&mut self.entries.lock().unwrap(), now);
    }

    fn evict(entries: &mut VecDeque<EnrollmentOperation>) {
        loop {
            let terminal = entries.iter().filter(|e| e.phase.is_terminal()).count();
            if terminal <= RETAINED_TERMINAL_OPERATIONS {
                return;
            }
            let Some(index) = entries.iter().position(|e| e.phase.is_terminal()) else {
                return;
            };
            entries.remove(index);
        }
    }

    pub fn progress(self: &std::sync::Arc<Self>, id: &str) -> EnrollmentProgress {
        EnrollmentProgress {
            operations: self.clone(),
            id: id.to_string(),
        }
    }

    pub fn all(&self) -> Vec<EnrollmentOperation> {
        self.current().iter().cloned().collect()
    }

    pub fn in_flight(&self) -> Vec<EnrollmentOperation> {
        self.current()
            .iter()
            .filter(|entry| !entry.phase.is_terminal())
            .cloned()
            .collect()
    }

    pub fn latest_for(&self, name: &str) -> Option<EnrollmentOperation> {
        self.current()
            .iter()
            .rfind(|entry| executor_names_match(&entry.name, name))
            .cloned()
    }

    fn forget_identity(&self, reference: &str) -> Vec<EnrollmentOperation> {
        let mut entries = self.entries.lock().unwrap();
        let mut removed = Vec::new();
        entries.retain(|entry| {
            let matches =
                executor_names_match(&entry.name, reference) || entry.executor_id == reference;
            if matches {
                removed.push(entry.clone());
            }
            !matches
        });
        removed
    }
}

#[derive(Default)]
pub struct ExecutorManagementState {
    lifecycle: OnceLock<std::sync::Arc<dyn RemoteExecutorLifecycle>>,
    operations: std::sync::Arc<EnrollmentOperations>,
}

impl ExecutorManagementState {
    pub fn install(&self, lifecycle: std::sync::Arc<dyn RemoteExecutorLifecycle>) {
        let _ = self.lifecycle.set(lifecycle);
    }

    fn lifecycle(&self) -> Result<&dyn RemoteExecutorLifecycle, String> {
        self.lifecycle
            .get()
            .map(|lifecycle| lifecycle.as_ref())
            .ok_or_else(|| "remote executors are unavailable on this host".to_string())
    }

    pub fn operations(&self) -> &std::sync::Arc<EnrollmentOperations> {
        &self.operations
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutorOccupancy {
    pub running: usize,
    pub queued: usize,
    pub resident_cells: usize,
    pub resident_processes: usize,
}

impl ExecutorOccupancy {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub fn summary(&self) -> String {
        let mut parts = Vec::new();
        if self.running > 0 {
            parts.push(format!("{} running", self.running));
        }
        if self.queued > 0 {
            parts.push(format!("{} queued", self.queued));
        }
        if self.resident_cells > 0 {
            parts.push(format!(
                "{} resident execution environment(s)",
                self.resident_cells
            ));
        }
        if self.resident_processes > 0 {
            parts.push(format!("{} resident process(es)", self.resident_processes));
        }
        if parts.is_empty() {
            "nothing".to_string()
        } else {
            parts.join(", ")
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OccupancyReading {
    pub occupancy: ExecutorOccupancy,
    pub silence_ms: Option<u64>,
}

impl OccupancyReading {
    pub fn is_empty(&self) -> bool {
        self.occupancy.is_empty()
    }

    pub fn is_current(&self) -> bool {
        self.silence_ms.is_none()
    }

    pub fn summary(&self) -> String {
        self.occupancy.summary()
    }
}

impl super::Fleet {
    fn management_occupancy(&self, executor_id: &str, now: u64) -> OccupancyReading {
        let connections = self.lock_connections();
        let Some(entry) = connections.get(executor_id) else {
            return OccupancyReading::default();
        };
        let snapshot = entry.occupancy();
        OccupancyReading {
            occupancy: ExecutorOccupancy {
                running: snapshot.executing_requests.len(),
                queued: snapshot.queued_requests.len(),
                resident_cells: snapshot
                    .cells
                    .iter()
                    .filter(|cell| cell.residency.is_some())
                    .count(),
                resident_processes: snapshot
                    .cells
                    .iter()
                    .map(|cell| cell.occupancy.processes.len())
                    .sum(),
            },
            silence_ms: cairn_fleet::connection::link_silence_ms(entry, now),
        }
    }

    fn attached_executor_id(&self, reference: &str) -> Option<String> {
        self.lock_connections()
            .values()
            .filter_map(|entry| {
                let name = super::executor_public_name(entry);
                (executor_names_match(&name, reference) || entry.identity.executor_id == reference)
                    .then_some((name, &entry.identity.executor_id))
            })
            .min_by(|(a, _), (b, _)| a.cmp(b))
            .map(|(_, id)| id.clone())
    }

    fn attached_executor_names(&self) -> Vec<String> {
        self.lock_connections()
            .values()
            .map(super::executor_public_name)
            .collect()
    }

    pub(crate) fn has_attached_executor(&self, executor_id: &str) -> bool {
        self.lock_connections().contains_key(executor_id)
    }

    fn attached_executor_device_id(&self, executor_id: &str) -> Option<String> {
        self.lock_connections()
            .get(executor_id)
            .map(|entry| entry.identity.device_id.clone())
    }

    fn attached_executor_platform(&self, name: &str) -> Option<RemotePlatform> {
        let connections = self.lock_connections();
        let entry = connections
            .values()
            .find(|entry| super::executor_public_name(entry) == name)?;
        let capabilities = &entry.advertisement.capabilities;
        RemotePlatform::from_os_arch(&capabilities.os, &capabilities.arch)
    }
}

pub fn occupancy(orch: &Orchestrator, executor_id: &str) -> OccupancyReading {
    orch.fleet.management_occupancy(executor_id, unix_time_ms())
}

pub fn refuse_removal_while_occupied(
    orch: &Orchestrator,
    executor_id: &str,
    name: &str,
    acknowledged: bool,
) -> Result<(), String> {
    removal_refusal(occupancy(orch, executor_id), name, acknowledged)
}

pub fn removal_refusal(
    reading: OccupancyReading,
    name: &str,
    acknowledged: bool,
) -> Result<(), String> {
    if reading.is_empty() || acknowledged {
        return Ok(());
    }
    match reading.silence_ms {
        None => Err(format!(
            "{name} still has {}. Enable draining first so it stops accepting new work, wait for what is on it to finish, then remove it. Removing it now would strand that work; remove it with confirm to do that deliberately.",
            reading.summary()
        )),
        Some(silence_ms) => Err(format!(
            "{name} last reported {} ago and it counted {} at the time. Those counts are history, not occupancy: a machine that is not answering is not finishing anything, so draining cannot empty it. Remove it with confirm to strand what the counts describe — the lanes behind them re-arm on another machine.",
            silence_phrase(silence_ms),
            reading.summary()
        )),
    }
}

fn silence_phrase(ms: u64) -> String {
    let seconds = ms / 1_000;
    if seconds < 60 {
        return format!("{seconds}s");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        format!("{minutes}m")
    } else {
        format!("{}h", minutes / 60)
    }
}

pub fn resolve_executor_reference(orch: &Orchestrator, reference: &str) -> Result<String, String> {
    let configured = crate::config::settings::load_fleet(&orch.config_dir);
    if let Some(config) = configured.remote_executors.values().find(|config| {
        executor_names_match(&config.display_name, reference) || config.executor_id == reference
    }) {
        return Ok(config.executor_id.clone());
    }
    let by_host: Vec<_> = configured
        .remote_executors
        .values()
        .filter(|config| executor_names_match(&config.host, reference))
        .collect();
    match by_host.as_slice() {
        [] => {}
        [config] => return Ok(config.executor_id.clone()),
        several => {
            let names: Vec<_> = several
                .iter()
                .map(|config| config.display_name.as_str())
                .collect();
            return Err(format!(
                "{reference} is the host of {} enrolled executors ({}); name the one you mean",
                several.len(),
                names.join(", ")
            ));
        }
    }
    if let Some(executor_id) = orch.fleet.attached_executor_id(reference) {
        return Ok(executor_id);
    }
    let operations = orch.fleet.management().operations.all();
    if let Some(operation) = operations.iter().rev().find(|operation| {
        executor_names_match(&operation.name, reference) || operation.executor_id == reference
    }) {
        return Ok(operation.executor_id.clone());
    }
    let mut by_host: Vec<_> = operations
        .iter()
        .rev()
        .filter(|operation| executor_names_match(&operation.host, reference))
        .map(|operation| operation.executor_id.as_str())
        .collect();
    by_host.dedup();
    if let [executor_id] = by_host.as_slice() {
        return Ok(executor_id.to_string());
    }
    let mut known: Vec<_> = configured
        .remote_executors
        .values()
        .filter_map(|config| normalize_executor_name(&config.display_name))
        .chain(orch.fleet.attached_executor_names())
        .chain(operations.iter().map(|operation| operation.name.clone()))
        .collect();
    known.sort();
    known.dedup();
    let known = if known.is_empty() {
        "no executor is configured".to_string()
    } else {
        known.join(", ")
    };
    Err(format!(
        "no executor is named {reference}. Known executors: {known}. Read cairn://executors for live state."
    ))
}

pub fn refuse_removal_while_leased(
    orch: &Orchestrator,
    executor_id: &str,
    name: &str,
) -> Result<(), String> {
    match orch.fleet.active_lease(executor_id) {
        None => Ok(()),
        Some(view) => Err(format!(
            "{name} is leased to {} (lease {}); end the lease before removing the machine (cairn://executors/{name}/lease)",
            view.lease.holder_node_uri, view.lease.id
        )),
    }
}

pub fn public_name(orch: &Orchestrator, executor_id: &str) -> String {
    if let Some(live) = orch.fleet.executor_public_name(executor_id) {
        return live;
    }
    let configured = crate::config::settings::load_fleet(&orch.config_dir);
    configured
        .remote_executors
        .get(executor_id)
        .and_then(|config| normalize_executor_name(&config.display_name))
        .unwrap_or_else(|| executor_id.to_string())
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnrollmentRequest {
    pub host: String,
    // WHY: the snake_case aliases are the keys the `cairn://executors` contract advertises,
    // which `deny_unknown_fields` would otherwise refuse.
    #[serde(alias = "ssh_user")]
    pub ssh_user: String,
    #[serde(alias = "binary_path")]
    pub binary_path: Option<String>,
    #[serde(alias = "cairn_home")]
    pub cairn_home: Option<String>,
    #[serde(alias = "executor_id")]
    pub executor_id: Option<String>,
    #[serde(alias = "device_id")]
    pub device_id: Option<String>,
    #[serde(alias = "display_name")]
    pub display_name: Option<String>,
    #[serde(alias = "project_keys")]
    pub project_keys: Option<Vec<String>>,
    #[serde(alias = "extra_ssh_args")]
    pub extra_ssh_args: Option<Vec<String>>,
    pub role: Option<crate::fleet::MachineRole>,
    #[serde(alias = "publish_kinds")]
    pub publish_kinds: Option<Vec<cairn_common::executor_protocol::PublicationKind>>,
    pub inference_host: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EnrollmentStarted {
    pub operation_id: String,
    pub name: String,
    pub uri: String,
}

pub fn declaration_defaults(
    request: &EnrollmentRequest,
    configured: &FleetConfig,
) -> Result<RemoteExecutorDeclaration, String> {
    let mut derived_executor_id = safe_executor_id(&request.host);
    if configured
        .remote_executors
        .get(&derived_executor_id)
        .is_some_and(|existing| !existing.ssh_user.eq_ignore_ascii_case(&request.ssh_user))
    {
        derived_executor_id = safe_executor_id(&format!("{}-{}", request.ssh_user, request.host));
    }
    let executor_id = request
        .executor_id
        .as_deref()
        .unwrap_or(&derived_executor_id)
        .to_string();
    if executor_id.is_empty() {
        return Err("host does not contain a usable executor identity".into());
    }
    if let Some(existing) = configured.remote_executors.get(&executor_id) {
        return Ok(RemoteExecutorDeclaration {
            host: existing.host.clone(),
            ssh_user: existing.ssh_user.clone(),
            binary_path: Some(existing.binary_path.clone()),
            cairn_home: Some(existing.cairn_home.clone()),
            executor_id: existing.executor_id.clone(),
            device_id: existing.device_id.clone(),
            display_name: existing.display_name.clone(),
            project_ids: existing.project_ids.clone(),
            legacy_tunnel_port: None,
            extra_ssh_args: existing.extra_ssh_args.clone(),
            role: configured.machine_role(&existing.executor_id),
            inference_host: configured
                .inference_host_bindings
                .iter()
                .find(|(_, binding)| binding.inference_executor_id == existing.executor_id)
                .map(|(host, _)| host.clone()),
            publish_kinds: configured
                .publish_kinds
                .get(FleetConfig::drain_key(&existing.executor_id))
                .cloned()
                .unwrap_or_default(),
        });
    }
    Ok(RemoteExecutorDeclaration {
        host: request.host.clone(),
        ssh_user: request.ssh_user.clone(),
        binary_path: None,
        cairn_home: None,
        executor_id: executor_id.clone(),
        device_id: format!("{executor_id}-device"),
        display_name: executor_id,
        project_ids: Vec::new(),
        legacy_tunnel_port: None,
        extra_ssh_args: Vec::new(),
        role: crate::fleet::MachineRole::General,
        publish_kinds: Vec::new(),
        inference_host: None,
    })
}

pub fn safe_executor_id(host: &str) -> String {
    let id = host
        .trim_end_matches(dot)
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' {
                character.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>();
    id.trim_matches('-').to_string()
}

fn dot(character: char) -> bool {
    character == '.'
}

pub async fn resolve_project_ids(
    orch: &Orchestrator,
    keys: &[String],
) -> Result<Vec<String>, String> {
    let mut project_ids = Vec::new();
    for key in keys {
        let mut matches = Vec::new();
        for db in orch.db.all_dbs().await {
            for project in cairn_core_base::projects::crud::list_db(&db)
                .await
                .map_err(|error| error.to_string())?
            {
                if project.key.eq_ignore_ascii_case(key) && project.is_workspace == 0 {
                    matches.push(project.id);
                }
            }
        }
        matches.sort();
        matches.dedup();
        if matches.len() != 1 {
            let reason = if matches.is_empty() {
                "unknown"
            } else {
                "ambiguous"
            };
            return Err(format!("project key '{key}' is {reason}"));
        }
        project_ids.push(matches.remove(0));
    }
    Ok(project_ids)
}

pub async fn build_declaration(
    orch: &Orchestrator,
    request: EnrollmentRequest,
) -> Result<RemoteExecutorDeclaration, String> {
    let configured = crate::config::settings::load_fleet(&orch.config_dir);
    let defaults = declaration_defaults(&request, &configured)?;
    let (role, publish_kinds) = resolve_role_and_publish_kinds(&request, &defaults)?;
    let project_ids = match request.project_keys.as_deref() {
        Some(keys) => resolve_project_ids(orch, keys).await?,
        None => defaults.project_ids.clone(),
    };
    Ok(RemoteExecutorDeclaration {
        host: request.host,
        ssh_user: request.ssh_user,
        binary_path: request.binary_path.or(defaults.binary_path),
        cairn_home: request.cairn_home.or(defaults.cairn_home),
        executor_id: request.executor_id.unwrap_or(defaults.executor_id),
        device_id: request.device_id.unwrap_or(defaults.device_id),
        display_name: request.display_name.unwrap_or(defaults.display_name),
        project_ids,
        legacy_tunnel_port: None,
        extra_ssh_args: request.extra_ssh_args.unwrap_or(defaults.extra_ssh_args),
        role,
        publish_kinds,
        inference_host: request.inference_host.or(defaults.inference_host),
    })
}

fn resolve_role_and_publish_kinds(
    request: &EnrollmentRequest,
    defaults: &RemoteExecutorDeclaration,
) -> Result<
    (
        crate::fleet::MachineRole,
        Vec<cairn_common::executor_protocol::PublicationKind>,
    ),
    String,
> {
    let role = request.role.unwrap_or(defaults.role);
    let publish_kinds = match &request.publish_kinds {
        None if role == crate::fleet::MachineRole::PublishOnly => defaults.publish_kinds.clone(),
        None => Vec::new(),
        Some(_) if role != crate::fleet::MachineRole::PublishOnly => {
            return Err(cairn_config::fleet::PUBLISH_KINDS_NEED_PUBLISH_ONLY.into());
        }
        Some(kinds) if kinds.is_empty() => {
            return Err("publishKinds names no kind; a publisher publishes at least one, or omit it for the default (executor, toolPin)".into());
        }
        Some(kinds) => kinds.clone(),
    };
    Ok((role, publish_kinds))
}

pub async fn enroll(
    orch: &Orchestrator,
    request: EnrollmentRequest,
) -> Result<EnrollmentStarted, String> {
    let declaration = build_declaration(orch, request).await?;
    let name = normalize_executor_name(&declaration.display_name)
        .unwrap_or_else(|| declaration.display_name.clone());
    let management = orch.fleet.management();
    management.lifecycle()?;
    let operation = management
        .operations
        .start(&name, &declaration.host, &declaration.executor_id);
    let progress = management.operations.progress(&operation.id);
    let started = EnrollmentStarted {
        operation_id: operation.id.clone(),
        name: operation.name.clone(),
        uri: operation.uri.clone(),
    };
    let lifecycle = management
        .lifecycle
        .get()
        .expect("the lifecycle was present a moment ago")
        .clone();
    let emitter = orch.services.emitter.clone();
    cairn_common::task::spawn(async move {
        let outcome = lifecycle.add(declaration, progress.clone()).await;
        match outcome {
            _ if progress
                .current_phase()
                .is_some_and(EnrollmentPhase::is_terminal) => {}
            Ok(_) => progress.phase(EnrollmentPhase::Ready),
            Err(error) => {
                // WHY: "Retry Remove" is the remote-executor manager's wording for a rollback
                // it could not finish.
                let cleanup = if error.contains("Retry Remove") {
                    EnrollmentCleanup::Incomplete
                } else {
                    EnrollmentCleanup::Complete
                };
                progress.failed(error, cleanup);
            }
        }
        let _ = emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    });
    let _ = orch.services.emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    Ok(started)
}

pub const ENROLLMENT_CHANGED_EVENT: &str = "executor-enrollment-changed";

pub async fn rename(
    orch: &Orchestrator,
    reference: &str,
    new_name: &str,
) -> Result<RemoteExecutorMutationResult, String> {
    let (result, _, _) = rename_enrolled(orch, reference, new_name).await?;
    Ok(result)
}

async fn rename_enrolled(
    orch: &Orchestrator,
    reference: &str,
    new_name: &str,
) -> Result<(RemoteExecutorMutationResult, String, String), String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let old_name = public_name(orch, &executor_id);
    let result = orch
        .fleet
        .management()
        .lifecycle()?
        .rename(&executor_id, new_name)
        .await?;
    let canonical_name = public_name(orch, &executor_id);
    let _ = orch.services.emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    Ok((result, old_name, canonical_name))
}

pub async fn rename_with_check_warnings(
    orch: &Orchestrator,
    reference: &str,
    new_name: &str,
) -> Result<(String, Vec<String>), String> {
    let (_, old_name, canonical_name) = rename_enrolled(orch, reference, new_name).await?;
    let warnings = if executor_names_match(&old_name, &canonical_name) {
        Vec::new()
    } else {
        stale_check_pins(orch, &old_name)
            .await
            .into_iter()
            .map(|(project, suite)| {
                format!("Warning: {project} / {suite} still pins executor.name '{old_name}'; update it to '{canonical_name}'.")
            })
            .collect()
    };
    Ok((canonical_name, warnings))
}

async fn stale_check_pins(orch: &Orchestrator, old_name: &str) -> BTreeSet<(String, String)> {
    let mut pins = BTreeSet::new();
    for db in orch.db.all_dbs().await {
        let projects = db
            .query_all(
                "SELECT id, key FROM projects WHERE repo_path != '' AND default_branch IS NOT NULL",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await;
        let projects = match projects {
            Ok(projects) => projects,
            Err(error) => {
                log::warn!("Cannot scan project check pins after executor rename: {error}");
                continue;
            }
        };
        for (id, key) in projects {
            let declared = match crate::projects::declared_checks(orch, &id).await {
                Ok(declared) => declared,
                Err(error) => {
                    log::debug!("Cannot inspect {key} check pins after executor rename: {error}");
                    continue;
                }
            };
            for (suite, check) in declared.checks {
                if check
                    .executor
                    .and_then(|selector| selector.name)
                    .is_some_and(|pin| executor_names_match(&pin, old_name))
                {
                    pins.insert((key.clone(), suite));
                }
            }
        }
    }
    pins
}

pub async fn remove(
    orch: &Orchestrator,
    reference: &str,
    acknowledged: bool,
    actor: &RemovalActor,
    operation_id: Option<&str>,
) -> Result<RemovalOutcome, String> {
    let operation_id = operation_id.filter(|id| !id.trim().is_empty())
        .ok_or_else(|| "removal requires a caller-retained operationId; reuse it with the stable executor ID after an ambiguous failure".to_string())?
        .to_owned();
    let install_id = orch.anon_device_manager.device_id().to_string();
    let replay = mutate_fleet(orch, |config| {
        if let Some(receipt) = config.drains.removal_receipts().get(&operation_id) {
            if receipt.application.install_id != install_id
                || receipt.application.frozen.acting_principal != actor.principal
                || (!actor.operator && !receipt.application.frozen.removed.is_empty())
            {
                return Err("removal operation identity collision or unproven replay".into());
            }
            if reference != receipt.application.frozen.executor_id {
                return Err(
                    "replay removal with its frozen stable executor ID, not a mutable public name"
                        .into(),
                );
            }
            return Ok(Some(receipt.clone()));
        }
        Ok(None)
    })?;
    if let Some(receipt) = replay {
        return Ok(RemovalOutcome {
            result: RemoteExecutorMutationResult {
                config: None,
                display_name: reference.into(),
                os: None,
                arch: None,
                attach_state:
                    "removed (reconciled from durable removal receipt; no effect repeated)".into(),
                left_on_host: None,
            },
            receipt: Some(receipt),
            replayed: true,
        });
    }
    let executor_id = resolve_executor_reference(orch, reference)?;
    let name = public_name(orch, &executor_id);
    let _no_lease_transitions = cairn_fleet::leases::hold_transitions().await;
    refuse_removal_while_leased(orch, &executor_id, &name)?;
    refuse_removal_while_occupied(orch, &executor_id, &name, acknowledged)?;
    let configured = mutate_fleet(orch, |config| {
        Ok(config.remote_executors.contains_key(&executor_id))
    })?;
    let attached = orch.fleet.has_attached_executor(&executor_id);
    if !configured && !attached {
        let operation = orch
            .fleet
            .management()
            .operations
            .all()
            .into_iter()
            .rev()
            .find(|operation| operation.executor_id == executor_id)
            .ok_or_else(|| format!("no removable enrollment is named {reference}"))?;
        if !operation.phase.is_terminal() {
            return Err(format!(
                "{} is still enrolling; wait for it to finish before removing it",
                operation.name
            ));
        }
        if operation.phase != EnrollmentPhase::Failed
            || !matches!(
                operation.cleanup,
                EnrollmentCleanup::Complete | EnrollmentCleanup::NotApplicable
            )
        {
            return Err(format!(
                "{} has no configured machine to remove, and its enrollment record is not a failed attempt with completed rollback",
                operation.name
            ));
        }
        orch.fleet
            .management()
            .operations
            .forget_identity(&executor_id);
        orch.fleet.forget_enrolled_remote(&executor_id);
        let _ = orch.services.emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
        return Ok(RemovalOutcome { result: RemoteExecutorMutationResult {
            config: None,
            display_name: operation.name,
            os: None,
            arch: None,
            attach_state: if operation.cleanup == EnrollmentCleanup::Complete {
                "removed failed enrollment; no remote cleanup was needed because rollback completed"
            } else {
                "removed abandoned enrollment; its machine was never configured or attached here"
            }
            .into(),
            left_on_host: None,
        }, receipt: None, replayed: false });
    }
    let removal = mutate_fleet(orch, |config| {
        if !actor.operator && !config.drains.records(&executor_id).is_empty() {
            return Err("removal without a credential-proven operator cannot clear drains; clear each thread entry through its owner, release runtime tokens exactly, and use accepted lift_drain, the operator's legacy clear, or credential-proven same-principal removal for operator records".into());
        }
        Ok(RemovalApplication {
            install_id,
            operation_id,
            provenance: actor.provenance.clone(),
            frozen: config.prepare_removal(&executor_id, &actor.principal)?,
        })
    })?;
    let result = orch
        .fleet
        .management()
        .lifecycle()?
        .remove(&executor_id, acknowledged, &removal)
        .await?;
    orch.fleet
        .management()
        .operations
        .forget_identity(&executor_id);
    let _ = orch.services.emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    let receipt = mutate_fleet(orch, |config| {
        config
            .drains
            .removal_receipts()
            .get(&removal.operation_id)
            .cloned()
            .ok_or_else(|| "removal completed without a durable application receipt".to_string())
    })?;
    Ok(RemovalOutcome {
        result,
        receipt: Some(receipt),
        replayed: false,
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemovalOutcome {
    #[serde(flatten)]
    pub result: RemoteExecutorMutationResult,
    pub receipt: Option<cairn_config::drain::RemovalReceipt>,
    pub replayed: bool,
}

pub async fn activate_placement_profile(
    orch: &Orchestrator,
    name: &str,
) -> Result<crate::fleet::FleetConfig, String> {
    let mut next = crate::config::settings::load_fleet(&orch.config_dir);
    next.activate_placement_profile(name)?;
    apply_placement_profile_config(orch, next, name).await
}

pub async fn apply_placement_profile_config(
    orch: &Orchestrator,
    next: crate::fleet::FleetConfig,
    name: &str,
) -> Result<crate::fleet::FleetConfig, String> {
    let previous = crate::config::settings::load_fleet(&orch.config_dir);
    let attached = orch.fleet.inspect_executors(unix_time_ms());
    let mut changes = Vec::new();
    for executor in attached {
        let executor_id = executor.health.identity.executor_id;
        let generation = executor.health.connection_generation;
        let policy_key = if executor_id == super::COLOCATED_EXECUTOR_ID {
            super::LOCAL_EXECUTOR_NAME
        } else {
            executor_id.as_str()
        };
        let baseline = |config: &crate::fleet::FleetConfig| {
            config
                .executor_policies
                .get(policy_key)
                .cloned()
                .unwrap_or_default()
        };
        let old_policy = previous
            .active_placement_profile()
            .executor_policy_overrides
            .get(policy_key)
            .cloned()
            .unwrap_or_else(|| baseline(&previous));
        let new_policy = next
            .active_placement_profile()
            .executor_policy_overrides
            .get(policy_key)
            .cloned()
            .unwrap_or_else(|| baseline(&next));
        if old_policy != new_policy {
            changes.push((executor_id, generation, old_policy, new_policy));
        }
    }

    crate::config::settings::set_fleet(&orch.config_dir, &next)?;
    sync_desired_profile_policies(orch, &next);
    let mut applied: Vec<(String, u64, ExecutorRuntimePolicy)> = Vec::new();
    for (executor_id, generation, old_policy, new_policy) in &changes {
        match apply_profile_runtime_policy(orch, executor_id, *generation, new_policy.clone()).await
        {
            Ok(Some(applied_generation)) => {
                applied.push((executor_id.clone(), applied_generation, old_policy.clone()));
            }
            Ok(None) => continue,
            Err(error) => {
                let mut rollback_errors = Vec::new();
                sync_desired_profile_policies(orch, &previous);
                for (applied_id, applied_generation, applied_policy) in applied.into_iter().rev() {
                    if let Err(rollback) = apply_profile_runtime_policy(
                        orch,
                        &applied_id,
                        applied_generation,
                        applied_policy,
                    )
                    .await
                    {
                        rollback_errors.push(format!("{applied_id}: {rollback}"));
                    }
                }
                if let Err(rollback) =
                    crate::config::settings::set_fleet(&orch.config_dir, &previous)
                {
                    rollback_errors.push(format!("settings: {rollback}"));
                }
                let suffix = if rollback_errors.is_empty() {
                    String::new()
                } else {
                    format!("; rollback also failed for {}", rollback_errors.join(", "))
                };
                return Err(format!(
                    "failed to apply placement profile {name} to executor {executor_id}: {error}{suffix}"
                ));
            }
        }
    }
    Ok(next)
}

fn sync_desired_profile_policies(orch: &Orchestrator, config: &crate::fleet::FleetConfig) {
    for policy_key in std::iter::once(super::LOCAL_EXECUTOR_NAME)
        .chain(config.remote_executors.keys().map(String::as_str))
    {
        let policy = config
            .active_placement_profile()
            .executor_policy_overrides
            .get(policy_key)
            .cloned()
            .unwrap_or_else(|| config.resolve_executor_policy(policy_key));
        let executor_id = if policy_key == super::LOCAL_EXECUTOR_NAME {
            super::COLOCATED_EXECUTOR_ID
        } else {
            policy_key
        };
        orch.fleet
            .set_desired_executor_runtime_policy(executor_id, policy);
    }
}

async fn apply_profile_runtime_policy(
    orch: &Orchestrator,
    executor_id: &str,
    expected_generation: u64,
    policy: ExecutorRuntimePolicy,
) -> Result<Option<u64>, String> {
    let mut generation = expected_generation;
    let mut attempts = 0;
    loop {
        attempts += 1;
        match orch
            .fleet
            .set_executor_runtime_policy(executor_id, generation, policy.clone())
            .await
        {
            Ok(_) => return Ok(Some(generation)),
            Err(error) => {
                let current_generation = orch
                    .fleet
                    .executor_health(unix_time_ms())
                    .into_iter()
                    .find(|executor| executor.identity.executor_id == executor_id)
                    .map(|executor| executor.connection_generation);
                match current_generation {
                    None => return Ok(None),
                    Some(current) if current != generation && attempts < 2 => generation = current,
                    Some(current) if current != generation => return Ok(None),
                    Some(_) => return Err(error),
                }
            }
        }
    }
}

pub async fn set_runtime_policy(
    orch: &Orchestrator,
    reference: &str,
    expected_generation: u64,
    policy: ExecutorRuntimePolicy,
) -> Result<ExecutorRuntimePolicy, String> {
    policy.validate()?;
    let executor_id = resolve_executor_reference(orch, reference)?;
    ensure_current_generation(orch, &executor_id, expected_generation)?;

    let mut config = crate::config::settings::load_fleet(&orch.config_dir);
    let previous = config
        .executor_policies
        .insert(executor_id.clone(), policy.clone());
    crate::config::settings::set_fleet(&orch.config_dir, &config)?;

    match orch
        .fleet
        .set_executor_runtime_policy(&executor_id, expected_generation, policy)
        .await
    {
        Ok(applied) => Ok(applied),
        Err(error) => {
            match previous {
                Some(previous) => {
                    config
                        .executor_policies
                        .insert(executor_id.clone(), previous);
                }
                None => {
                    config.executor_policies.remove(&executor_id);
                }
            }
            let _ = crate::config::settings::set_fleet(&orch.config_dir, &config);
            Err(error)
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProvenOperator {
    principal: cairn_common::identity::PrincipalRef,
    appearance: cairn_common::identity::AppearanceSnapshot,
    provenance: String,
}

impl ProvenOperator {
    pub fn from_appearance(
        appearance: cairn_common::identity::AppearanceSnapshot,
    ) -> Result<Self, String> {
        use cairn_common::identity::{AppearanceTransport, VerificationMethod, VerificationStatus};
        appearance.validate().map_err(|error| error.to_string())?;
        let evidence = appearance.evidence();
        let verification = &evidence.verification;
        let proven = verification.status() == VerificationStatus::Verified
            && match evidence.transport {
                AppearanceTransport::AuthenticatedOperator => {
                    verification.method() == VerificationMethod::JwtOperator
                }
                AppearanceTransport::AuthenticatedDesktop => {
                    verification.method() == VerificationMethod::DesktopCredential
                        && verification.credential_ref().map(|value| value.as_str())
                            == Some("desktop_operator_credential")
                }
                _ => false,
            };
        if !proven {
            return Err("drain management requires a credential-proven operator; an ordinary runner session is not operator authority".into());
        }
        Ok(Self {
            principal: appearance.principal().clone(),
            provenance: serde_json::to_string(&appearance).map_err(|error| error.to_string())?,
            appearance,
        })
    }

    pub fn label(&self) -> String {
        use cairn_common::identity::PrincipalRef;
        match &self.principal {
            PrincipalRef::Human {
                issuer, subject, ..
            } => format!("{subject} ({issuer})"),
            PrincipalRef::Machine { device_id } => format!("the desktop operator ({device_id})"),
            PrincipalRef::Agent { node, .. } => node.clone(),
            PrincipalRef::External { provider, id, .. } => format!("{id} ({provider})"),
        }
    }
}

pub struct RemovalActor {
    principal: cairn_common::identity::PrincipalRef,
    provenance: String,
    operator: bool,
}
impl From<&ProvenOperator> for RemovalActor {
    fn from(actor: &ProvenOperator) -> Self {
        Self {
            principal: actor.principal.clone(),
            provenance: actor.provenance.clone(),
            operator: true,
        }
    }
}
impl RemovalActor {
    pub fn unproven(
        appearance: cairn_common::identity::AppearanceSnapshot,
    ) -> Result<Self, String> {
        appearance.validate().map_err(|error| error.to_string())?;
        Ok(Self {
            principal: appearance.principal().clone(),
            provenance: serde_json::to_string(&appearance).map_err(|error| error.to_string())?,
            operator: false,
        })
    }
}
impl From<&ThreadDrainActor> for RemovalActor {
    fn from(actor: &ThreadDrainActor) -> Self {
        Self {
            principal: actor.principal.clone(),
            provenance: "authenticated thread run; no operator clear authority".into(),
            operator: false,
        }
    }
}

pub struct ThreadDrainActor {
    pub thread_id: String,
    principal: cairn_common::identity::PrincipalRef,
}

pub async fn thread_drain_actor(
    orch: &Orchestrator,
    request: &cairn_common::protocol::CallbackRequest,
) -> Result<ThreadDrainActor, String> {
    if request.origin.is_some()
        || request.run_id.as_deref().is_none_or(str::is_empty)
        || request
            .run_id
            .as_deref()
            .is_some_and(|run| orch.project_services.runs.get(run).is_some())
    {
        return Err("drain writes require an authenticated thread run; page, service and runless calls cannot own a drain".into());
    }
    let (context, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let thread_id = owning_drain_thread(&db, &context.job_id).await?;
    let (principal, _) = agent.appearance(drain_timestamp_ms(orch.services.clock.now())?)?;
    Ok(ThreadDrainActor {
        thread_id,
        principal,
    })
}

async fn owning_drain_thread(
    db: &cairn_db::storage::LocalDb,
    job_id: &str,
) -> Result<String, String> {
    let mut seen = std::collections::BTreeSet::new();
    let mut cursor = Some(job_id.to_owned());
    let mut nearest_issue = None;
    while let Some(id) = cursor {
        if !seen.insert(id.clone()) {
            return Err("cyclic job ancestry cannot establish a drain owner".into());
        }
        let row = db
            .query_opt(
                "SELECT thread_id,parent_job_id,issue_id,agent_config_id FROM jobs WHERE id=?1",
                (id,),
                |row| {
                    Ok((
                        row.opt_text(0)?,
                        row.opt_text(1)?,
                        row.opt_text(2)?,
                        row.opt_text(3)?,
                    ))
                },
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| {
                "job ancestry is missing; no drain owner can be established".to_string()
            })?;
        if matches!(row.3.as_deref(), Some("service" | "action")) {
            return Err("a service or its delegated jobs cannot own a thread drain".into());
        }
        if let Some(thread) = row.0 {
            return Ok(thread);
        }
        if nearest_issue.is_none() {
            nearest_issue = row.2;
        }
        cursor = row.1;
    }
    let mut seen_issues = std::collections::BTreeSet::new();
    let mut issue = nearest_issue;
    while let Some(id) = issue {
        if !seen_issues.insert(id.clone()) {
            return Err("cyclic issue ancestry cannot establish a drain owner".into());
        }
        let (thread, parent) = db
            .query_opt(
                "SELECT parent_thread_id,parent_issue_id FROM issues WHERE id=?1",
                (id,),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| {
                "issue ancestry is missing; no drain owner can be established".to_string()
            })?;
        if let Some(thread) = thread {
            return Ok(thread);
        }
        issue = parent;
    }
    Err("this authenticated run has no owning thread; no drain changed".into())
}

fn drain_timestamp_ms(seconds: i64) -> Result<i64, String> {
    seconds
        .checked_mul(1_000)
        .filter(|value| *value >= 0)
        .ok_or_else(|| "drain timestamp is outside the supported Unix millisecond range".into())
}

fn drain_reason(reason: Option<&str>) -> Result<&str, String> {
    match reason {
        None => Ok("no reason supplied"),
        Some(reason) if reason.trim().is_empty() => {
            Err("a supplied drain reason must not be empty".into())
        }
        Some(reason) => Ok(reason),
    }
}

pub async fn set_thread_drain(
    orch: &Orchestrator,
    reference: &str,
    enabled: bool,
    reason: Option<&str>,
    refs: &[String],
    request: &cairn_common::protocol::CallbackRequest,
) -> Result<DrainOutcome, String> {
    cairn_config::drain::validate_drain_refs(refs)?;
    let actor = thread_drain_actor(orch, request).await?;
    let executor_id = resolve_executor_reference(orch, reference)?;
    let reason = drain_reason(reason)?;
    let (before, remaining) = mutate_fleet(orch, |config| {
        let before = config.drains.records(&executor_id);
        if enabled {
            config.drains.impose_thread(
                &executor_id,
                &actor.thread_id,
                &actor.principal,
                reason,
                refs,
                drain_timestamp_ms(orch.services.clock.now())?,
            )?;
        } else {
            config.drains.clear_thread(&executor_id, &actor.thread_id)?;
        }
        Ok((before, config.drains.records(&executor_id)))
    })?;
    Ok(drain_outcome(orch, &executor_id, before, remaining))
}

pub async fn set_operator_drain(
    orch: &Orchestrator,
    reference: &str,
    enabled: bool,
    reason: Option<&str>,
    expected_generation: Option<u64>,
    actor: &ProvenOperator,
) -> Result<DrainOutcome, String> {
    use cairn_config::drain::DrainOwner;
    if enabled && expected_generation.is_some() {
        return Err("expectedGeneration applies only to lifting".into());
    }
    let executor_id = resolve_executor_reference(orch, reference)?;
    let reason = drain_reason(reason)?;
    let (before, remaining) = mutate_fleet(orch, |config| {
        let before = config.drains.records(&executor_id);
        if enabled {
            config.drains.impose_operator(
                &executor_id,
                &actor.principal,
                reason,
                &[],
                drain_timestamp_ms(orch.services.clock.now())?,
            )?;
        } else {
            if before
                .iter()
                .any(|record| record.owner == DrainOwner::Operator)
            {
                let generation = expected_generation.ok_or(
                    "lifting the operator drain needs expectedGeneration, the generation you are lifting",
                )?;
                config
                    .drains
                    .clear_own_operator(&executor_id, &actor.principal, generation)?;
            }
            config.drains.clear_legacy_operator(&executor_id)?;
        }
        Ok((before, config.drains.records(&executor_id)))
    })?;
    let lifted = before
        .iter()
        .find(|record| record.owner == DrainOwner::Operator)
        .filter(|_| {
            !remaining
                .iter()
                .any(|record| record.owner == DrainOwner::Operator)
        })
        .map(|record| record.generation);
    if let Some(generation) = lifted {
        settle_moot_lift_requests(orch, &executor_id, generation, actor).await;
    }
    Ok(drain_outcome(orch, &executor_id, before, remaining))
}

pub(crate) async fn settle_moot_lift_requests(
    orch: &Orchestrator,
    executor_id: &str,
    generation: u64,
    actor: &ProvenOperator,
) {
    use cairn_common::requests::{RequestFilter, RequestKind, RequestState};
    let filter = RequestFilter {
        status: Some(RequestState::Open),
        kind: Some(RequestKind::LiftDrain),
        ..Default::default()
    };
    let open = match cairn_db::storage::requests::list_requests(
        &orch.db.local,
        crate::authorization::WORKSPACE_ID,
        &filter,
        None,
    )
    .await
    {
        Ok(open) => open,
        Err(error) => {
            log::warn!(
                "listing lift_drain requests after a direct lift of {executor_id} failed: {error}"
            );
            return;
        }
    };
    let reason = format!(
        "The operator lifted this drain directly (generation {generation}); no lift is needed"
    );
    for (request, facts_version) in open.iter().filter_map(|request| {
        let facts = request.facts.as_ref()?;
        let drain = facts.document.get("drain")?;
        (request.target_identity == executor_id
            && drain.get("executor_id").and_then(|v| v.as_str()) == Some(executor_id)
            && drain.get("generation").and_then(|v| v.as_u64()) == Some(generation))
        .then_some((request, facts.version))
    }) {
        if let Err(error) = crate::operator_requests::decline_at_facts(
            orch,
            &request.id,
            request.revision,
            facts_version,
            &reason,
            &actor.principal,
            &actor.appearance,
        )
        .await
        {
            log::warn!(
                "declining moot lift_drain request {} for {executor_id} failed: {error}",
                request.id
            );
        }
    }
}

pub fn clear_operator_legacy_drain(
    orch: &Orchestrator,
    reference: &str,
    _actor: &ProvenOperator,
) -> Result<DrainOutcome, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let (before, remaining) = mutate_fleet(orch, |config| {
        let before = config.drains.records(&executor_id);
        config.drains.clear_legacy_operator(&executor_id)?;
        Ok((before, config.drains.records(&executor_id)))
    })?;
    Ok(drain_outcome(orch, &executor_id, before, remaining))
}

pub fn impose_runtime_drain(
    orch: &Orchestrator,
    reference: &str,
    context: cairn_config::drain::RuntimeDrainContext,
    reason: Option<&str>,
) -> Result<cairn_config::drain::RuntimeDrainToken, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let reason = drain_reason(reason)?;
    let principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: orch.anon_device_manager.device_id().to_string(),
    };
    mutate_fleet(orch, |config| {
        config.drains.impose_runtime(
            &executor_id,
            context,
            &principal,
            reason,
            &[],
            drain_timestamp_ms(orch.services.clock.now())?,
        )
    })
}

pub fn release_runtime_drain(
    orch: &Orchestrator,
    token: &cairn_config::drain::RuntimeDrainToken,
) -> Result<bool, String> {
    mutate_fleet(orch, |config| config.drains.release_runtime(token))
}

fn drain_outcome(
    orch: &Orchestrator,
    executor_id: &str,
    before: Vec<cairn_config::drain::DrainRecord>,
    remaining: Vec<cairn_config::drain::DrainRecord>,
) -> DrainOutcome {
    let blockers = orch.fleet.drain_blockers(executor_id);
    let enabled = !blockers.is_empty();
    let changed_records = before
        .iter()
        .filter(|record| !remaining.contains(record))
        .chain(remaining.iter().filter(|record| !before.contains(record)))
        .cloned()
        .collect();
    DrainOutcome {
        name: public_name(orch, executor_id),
        enabled,
        effective_effect: cairn_fleet::admission_policy::effective_effect(&blockers),
        changed_records,
        remaining_records: remaining,
        application: crate::fleet::DrainApplication::Published,
        residents: enabled
            .then(|| orch.fleet.drain_residents(executor_id))
            .flatten(),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DrainOutcome {
    pub name: String,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_effect: Option<cairn_common::executor_protocol::ExecutorDrainAdmissionEffect>,
    pub changed_records: Vec<cairn_config::drain::DrainRecord>,
    pub remaining_records: Vec<cairn_config::drain::DrainRecord>,
    #[serde(flatten)]
    pub application: crate::fleet::DrainApplication,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub residents: Option<cairn_fleet::residency_store::DrainResidents>,
}

impl DrainOutcome {
    pub fn summary(&self) -> String {
        use cairn_common::executor_protocol::ExecutorDrainAdmissionEffect;
        let environments_only =
            self.effective_effect == Some(ExecutorDrainAdmissionEffect::RefuseNewEnvironments);
        let held = if !self.enabled {
            format!(
                "{} is no longer draining; new work is admitted again",
                self.name
            )
        } else if environments_only {
            format!(
                "{} still refuses new environments: only a runtime hold stands, such as a self-update, so work that needs a new environment there is refused while the next batch of a job whose environment is already there is admitted, and live resident work is left alone. It lifts when its runtime owner releases it",
                self.name
            )
        } else {
            format!(
                "{} is draining: new work is refused, including the next batch of a job whose environment is already there, and live resident work is left alone. It stays drained across reconnects and runner restarts until it is cleared",
                self.name
            )
        };
        let mut text = match &self.application {
            crate::fleet::DrainApplication::Published => format!(
                "{held}. Committed state published; machine acknowledgment was not awaited."
            ),
            crate::fleet::DrainApplication::Applied => format!("{held}."),
            crate::fleet::DrainApplication::HeldWithoutMachine { reason } => format!(
                "{held}. The machine was not told because {reason}; the runner is holding this itself and will tell it when it attaches."
            ),
        };
        if let Some(residents) = self
            .residents
            .as_ref()
            .filter(|_| self.enabled && !environments_only)
        {
            text.push(' ');
            text.push_str(&residents.account());
        }
        text
    }
}

pub fn set_machine_role(
    orch: &Orchestrator,
    reference: &str,
    role: crate::fleet::MachineRole,
) -> Result<RoleOutcome, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    mutate_fleet(orch, |config| {
        config.change_machine_role(&executor_id, role)?;
        Ok(())
    })?;
    Ok(RoleOutcome {
        name: public_name(orch, &executor_id),
        role,
    })
}

pub fn set_object_mirror(
    orch: &Orchestrator,
    reference: &str,
    settings: Option<cairn_config::fleet::ObjectMirrorSettings>,
) -> Result<String, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    mutate_fleet(orch, |config| {
        if let Some(settings) = settings {
            config.object_mirrors.insert(executor_id.clone(), settings);
        } else {
            config.object_mirrors.remove(&executor_id);
        }
        config.validate()
    })?;
    orch.refresh_object_mirror_assignments(None);
    let name = public_name(orch, &executor_id);
    Ok(match settings {
        Some(settings) => format!(
            "objectMirror: {name} serves the runner's Git objects to other executors \
             (store cap {} bytes, pack cache cap {} bytes)",
            settings.store_cap_bytes, settings.pack_cache_cap_bytes
        ),
        None => format!("objectMirror: {name} is no longer a mirror; its store is deleted"),
    })
}

pub fn rotate_object_grant_key(orch: &Orchestrator) -> Result<(), String> {
    orch.object_grant_signer
        .rotate(&orch.object_grant_issuer())?;
    orch.refresh_object_mirror_assignments(None);
    Ok(())
}

pub fn set_weight_roots(
    orch: &Orchestrator,
    reference: &str,
    roots: Vec<String>,
) -> Result<String, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let kept = mutate_fleet(orch, |config| {
        config.set_weight_roots(&executor_id, roots)?;
        Ok(config.weight_roots_of(&executor_id))
    })?;
    let name = public_name(orch, &executor_id);
    Ok(if kept.is_empty() {
        format!("{name} has no extra weight roots now; it looks only in its own caches")
    } else {
        format!(
            "{name} also looks for model files to reuse in {}; a root its executor's account cannot read is named on cairn://executors/{name} once it reports",
            kept.join(", ")
        )
    })
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorizeOverlapRequest {
    pub purpose: String,
    pub request_id: String,
    pub attempt_id: String,
    #[serde(default)]
    pub executor: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OverlapAuthorized {
    pub question: String,
    pub request_id: String,
    pub attempt_id: String,
    pub placement: String,
}

pub fn enrollment_revoked(orch: &Orchestrator, executor_id: &str, device_id: &str) {
    if let Some(generation) = orch.fleet.managed_generation(executor_id, device_id) {
        orch.fleet.revoke_object_link(executor_id, generation);
        orch.object_plane.note_executor_refusal(
            executor_id,
            generation,
            "its holder was removed; its commit was discarded",
        );
        orch.object_plane.revoke(executor_id, generation);
        orch.fleet.shutdown_advertised_executor(
            executor_id,
            device_id,
            generation,
            "this machine's enrollment was revoked",
        );
    }
    orch.fleet.abandon_held_executions(
        executor_id,
        "this machine's enrollment was revoked, so nothing it might still be running can report",
    );
}

pub fn purpose_debts(orch: &Orchestrator) -> Vec<crate::fleet::BlockedQuestion> {
    orch.fleet.blocked_questions(None, unix_time_ms())
}

pub fn authorize_purpose_overlap(
    orch: &Orchestrator,
    request: AuthorizeOverlapRequest,
    operator: &str,
) -> Result<OverlapAuthorized, String> {
    let executor_id = request.executor.as_deref().map(|reference| {
        resolve_executor_reference(orch, reference).unwrap_or_else(|_| reference.to_string())
    });
    let key = cairn_fleet::purpose::PurposeKey::from_persisted(request.purpose);
    let settled = orch.fleet.authorize_purpose_overlap(
        &key,
        &(request.request_id, request.attempt_id),
        executor_id.as_deref(),
        operator,
    )?;
    Ok(OverlapAuthorized {
        question: settled.key.to_string(),
        request_id: settled.request.0.clone(),
        attempt_id: settled.request.1.clone(),
        placement: orch.fleet.purpose_debt_machine(&settled),
    })
}

pub fn set_colocated_build_root(
    orch: &Orchestrator,
    reference: &str,
    path: Option<&str>,
) -> Result<BuildRootOutcome, String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let name = public_name(orch, &executor_id);
    if executor_id != crate::fleet::COLOCATED_EXECUTOR_ID {
        return Err(format!(
            "{name} is a remote machine. A build root moves the runner's own executor's cells (`local`); a remote keeps all of its state under the home its declaration names, so move its cairnHome instead"
        ));
    }
    let declaration = path
        .map(|path| prepare_build_root(std::path::Path::new(path), &orch.config_dir))
        .transpose()?;
    mutate_fleet(orch, |config| {
        config.colocated_build_root = declaration.clone();
        Ok(())
    })?;
    Ok(BuildRootOutcome {
        name,
        build_root: declaration.map(|declaration| declaration.path),
    })
}

pub(crate) fn prepare_build_root(
    path: &std::path::Path,
    home: &std::path::Path,
) -> Result<cairn_common::executor_paths::BuildRootDeclaration, String> {
    use cairn_common::executor_paths::{
        read_build_root_marker, write_build_root_marker, BuildRootDeclaration, BUILD_ROOT_MARKER,
    };
    if !path.is_absolute() {
        return Err(format!(
            "buildRoot must be an absolute path; {} is not",
            path.display()
        ));
    }
    let metadata = std::fs::metadata(path).map_err(|error| {
        format!(
            "buildRoot {} cannot be used: {error}. Mount the volume and create the directory first; Cairn never creates a build root in place of a volume that is not there",
            path.display()
        )
    })?;
    if !metadata.is_dir() {
        return Err(format!("buildRoot {} is not a directory", path.display()));
    }
    let root = std::fs::canonicalize(path)
        .map_err(|error| format!("buildRoot {} cannot be resolved: {error}", path.display()))?;
    let home = std::fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf());
    if root.starts_with(&home) {
        return Err(format!(
            "buildRoot {} is inside the Cairn home {}; it must be a directory apart from it, normally on another volume. To keep cells in the home, set buildRoot to null",
            root.display(),
            home.display()
        ));
    }
    if home.starts_with(&root) {
        return Err(format!(
            "buildRoot {} contains the Cairn home {}; choose a directory beside it, not above it",
            root.display(),
            home.display()
        ));
    }
    let id = match read_build_root_marker(&root) {
        Ok(id) if !id.is_empty() => id,
        _ => {
            let id = uuid::Uuid::new_v4().to_string();
            write_build_root_marker(&root, &id).map_err(|error| {
                format!(
                    "buildRoot {} is not writable: could not write {BUILD_ROOT_MARKER}: {error}",
                    root.display()
                )
            })?;
            id
        }
    };
    Ok(BuildRootDeclaration { path: root, id })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildRootOutcome {
    pub name: String,
    pub build_root: Option<std::path::PathBuf>,
}

impl BuildRootOutcome {
    pub fn summary(&self) -> String {
        match &self.build_root {
            Some(root) => format!(
                "{} will keep its cells, managed objects, dependency catalog and build caches under {} from the next runner start; until then it uses the build root it started with. While that volume is unplugged the machine stays attached and takes no work that needs a cell, and its cells are adopted again when it returns",
                self.name,
                root.display()
            ),
            None => format!(
                "{} will keep its cells under its home again from the next runner start",
                self.name
            ),
        }
    }
}

pub fn set_host_memory_groups(
    orch: &Orchestrator,
    groups: std::collections::BTreeMap<String, cairn_config::fleet::HostMemoryGroup>,
) -> Result<(), String> {
    crate::config::settings::set_host_memory_groups(&orch.config_dir, groups, |config| {
        orch.fleet
            .hydrate_host_memory_groups(config.host_memory_groups.clone());
    })
}

pub fn mutate_fleet<T>(
    orch: &Orchestrator,
    mutate: impl FnOnce(&mut FleetConfig) -> Result<T, String>,
) -> Result<T, String> {
    crate::config::settings::mutate_fleet(&orch.config_dir, mutate, |config| {
        orch.fleet.hydrate_machine_roles(config.role_executor_ids());
        orch.fleet
            .hydrate_publish_kinds(config.publish_kind_executor_ids());
        orch.fleet
            .hydrate_weight_roots(config.weight_root_executor_ids());
        orch.fleet.hydrate_publisher_hosts(config);
        orch.fleet
            .hydrate_host_memory_groups(config.host_memory_groups.clone());
        orch.fleet.hydrate_inference_routes(config);
        orch.fleet.hydrate_object_mirrors(config);
        orch.fleet.publish_drain_projection(config);
    })
}

pub type MachineServiceChanges =
    std::collections::BTreeMap<String, Option<cairn_config::fleet::MachineSelection>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MachineServiceChange {
    SelectArtifact { program: String },
    SelectOverride { command: String },
    ClearOverride { command: String },
    Unselect,
    Unchanged,
}

impl MachineServiceChange {
    pub fn widens(&self) -> bool {
        matches!(
            self,
            Self::SelectArtifact { .. } | Self::SelectOverride { .. }
        )
    }

    fn action(&self) -> &'static str {
        match self {
            Self::SelectArtifact { .. } => "select",
            Self::SelectOverride { .. } => "override",
            Self::ClearOverride { .. } => "clear",
            Self::Unselect => "unselect",
            Self::Unchanged => "unchanged",
        }
    }

    fn program(&self) -> &str {
        match self {
            Self::SelectArtifact { program } => program,
            Self::SelectOverride { command } | Self::ClearOverride { command } => command,
            Self::Unselect | Self::Unchanged => "",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineServicePlan {
    pub executor_id: String,
    pub device_id: String,
    pub machine: String,
    pub target: Option<&'static str>,
    pub changes: Vec<(cairn_config::fleet::MachineServiceKey, MachineServiceChange)>,
    pub fleet_keys: std::collections::BTreeSet<cairn_config::fleet::MachineServiceKey>,
}

impl MachineServicePlan {
    pub fn widens(&self) -> bool {
        self.changes.iter().any(|(_, change)| change.widens())
    }

    pub fn sentences(&self) -> Vec<String> {
        let machine = &self.machine;
        self.changes
            .iter()
            .map(|(key, change)| match change {
                MachineServiceChange::SelectArtifact { program } => {
                    format!("select {key} on {machine}, running the pack's pinned artifact {program}")
                }
                MachineServiceChange::SelectOverride { command } => {
                    format!("select {key} on {machine}, running {command}")
                }
                MachineServiceChange::ClearOverride { command } => format!(
                    "clear the override {command} for {key} on {machine}, running the pack's pinned artifact instead"
                ),
                MachineServiceChange::Unselect => format!("unselect {key} on {machine}"),
                MachineServiceChange::Unchanged => format!("leave {key} on {machine} as it is"),
            })
            .collect()
    }

    pub fn card_summary(&self) -> String {
        let mut summary = format!("{}.", self.sentences().join("; "));
        for (key, change) in &self.changes {
            let risk = match change {
                MachineServiceChange::SelectArtifact { .. } => format!(
                    "{key} runs as a standing resident on {machine}, outside any fence and restarted until it is unselected, outliving the run that asked. The pack's artifact is pinned by sha256 and does not run under the credential floor: it can read the operator's authority secret on {machine}.",
                    machine = self.machine
                ),
                MachineServiceChange::SelectOverride { command } => {
                    let (place, floor) = if self.fleet_keys.contains(key) {
                        (
                            format!(
                                "{key} runs {command} on this runner's host as a child of the runner, with its environment, whenever a session uses it."
                            ),
                            floor_sentence(host_target(), "this runner's host"),
                        )
                    } else {
                        (
                            format!(
                                "{key} runs {command} as a standing resident on {machine}, outside any fence and restarted until it is unselected, outliving the run that asked.",
                                machine = self.machine
                            ),
                            floor_sentence(self.target, &self.machine),
                        )
                    };
                    format!(
                        "{place} {floor} Cairn approves this path, not the file's bytes: whatever is at {command} when it starts is what runs."
                    )
                }
                _ => continue,
            };
            summary.push(' ');
            summary.push_str(&risk);
        }
        summary
    }
}

fn floor_sentence(target: Option<&str>, machine: &str) -> String {
    match target_os(target) {
        Some("macos") => format!(
            "It runs under the operator credential floor: it cannot read the operator's authority secret on {machine}."
        ),
        Some("linux") => format!(
            "Linux cannot enforce the credential floor (cairn/5492): this binary can read the operator's authority secret on {machine}."
        ),
        Some("windows") => format!(
            "Windows cannot enforce the credential floor: this binary can read the operator's authority secret on {machine}."
        ),
        _ => format!(
            "{machine}'s platform is not known yet, so assume this binary can read the operator's authority secret there."
        ),
    }
}

fn target_os(target: Option<&str>) -> Option<&'static str> {
    let target = target?;
    if target.contains("apple-darwin") {
        Some("macos")
    } else if target.contains("linux") {
        Some("linux")
    } else if target.contains("windows") {
        Some("windows")
    } else {
        None
    }
}

fn host_target() -> Option<&'static str> {
    cairn_common::executor_protocol::RemotePlatform::from_os_arch(
        std::env::consts::OS,
        std::env::consts::ARCH,
    )
    .map(|platform| platform.target())
}

pub enum MachineServiceAuthority {
    Operator(Box<ProvenOperator>),
    Approved { node_uri: String, approval: String },
    Reduction(ReductionActor),
}

pub enum ReductionActor {
    Agent { node_uri: String },
    Unproven { label: String },
}

impl MachineServiceAuthority {
    fn may_widen(&self) -> bool {
        !matches!(self, Self::Reduction(_))
    }

    fn set_by(&self, at_unix_ms: u64) -> cairn_config::fleet::SetBy {
        use cairn_config::fleet::{SetBy, SetByKind};
        match self {
            Self::Operator(operator) => SetBy {
                kind: SetByKind::Operator,
                principal: operator.label(),
                node_uri: None,
                approval: None,
                at_unix_ms,
            },
            Self::Approved { node_uri, approval } => SetBy {
                kind: SetByKind::Agent,
                principal: node_uri.clone(),
                node_uri: Some(node_uri.clone()),
                approval: Some(approval.clone()),
                at_unix_ms,
            },
            Self::Reduction(ReductionActor::Agent { node_uri }) => SetBy {
                kind: SetByKind::Agent,
                principal: node_uri.clone(),
                node_uri: Some(node_uri.clone()),
                approval: None,
                at_unix_ms,
            },
            Self::Reduction(ReductionActor::Unproven { label }) => SetBy {
                kind: SetByKind::Unproven,
                principal: label.clone(),
                node_uri: None,
                approval: None,
                at_unix_ms,
            },
        }
    }
}

pub fn describe_setter(set_by: Option<&cairn_config::fleet::SetBy>) -> String {
    use cairn_config::fleet::SetByKind;
    let Some(set_by) = set_by else {
        return "set before attribution was recorded".to_string();
    };
    let at = chrono::DateTime::from_timestamp_millis(set_by.at_unix_ms as i64)
        .map(|at| {
            at.with_timezone(&chrono::Local)
                .format("%m-%d %H:%M")
                .to_string()
        })
        .unwrap_or_default();
    match (set_by.kind, set_by.approval.as_deref()) {
        (SetByKind::Operator, _) => format!("set by the operator, {}, {at}", set_by.principal),
        (SetByKind::Agent, Some(approval)) => format!(
            "set by agent {}, approved by the operator ({approval}), {at}",
            set_by.principal
        ),
        (SetByKind::Agent, None) => format!("set by agent {}, {at}", set_by.principal),
        (SetByKind::Unproven, _) => format!("set by {}, {at}", set_by.principal),
    }
}

pub fn plan_machine_services(
    orch: &Orchestrator,
    reference: &str,
    changes: &MachineServiceChanges,
) -> Result<MachineServicePlan, String> {
    use cairn_config::fleet::MachineServiceKey;
    let executor_id = resolve_executor_reference(orch, reference)?;
    let machine = public_name(orch, &executor_id);
    let target = machine_target(orch, &executor_id, &machine);
    let current = crate::config::settings::load_fleet(&orch.config_dir).machine_services;
    let mut planned = Vec::new();
    let mut fleet_keys = std::collections::BTreeSet::new();
    for (key, wanted) in changes {
        let key = key.parse::<MachineServiceKey>()?;
        if wanted
            .as_ref()
            .is_some_and(|selection| selection.set_by.is_some())
        {
            return Err(format!(
                "{key}: setBy is recorded by the runner from who made the change; send the selection without it"
            ));
        }
        let fleet = is_fleet_service(orch, &key);
        if fleet {
            fleet_keys.insert(key.clone());
        }
        if let Some(selection) = wanted {
            check_selectable(orch, &key, &machine, target, selection)?;
        }
        let artifact = artifact_program(orch, &key, &machine, target);
        let change = classify_change(
            wanted.as_ref(),
            current.selection(&key, &machine),
            fleet,
            &artifact,
        );
        planned.push((key, change));
    }
    Ok(MachineServicePlan {
        device_id: executor_device_id(orch, &executor_id),
        executor_id,
        machine,
        target,
        changes: planned,
        fleet_keys,
    })
}

fn classify_change(
    wanted: Option<&cairn_config::fleet::MachineSelection>,
    held: Option<&cairn_config::fleet::MachineSelection>,
    fleet: bool,
    artifact: &str,
) -> MachineServiceChange {
    match (wanted, held) {
        (None, None) => MachineServiceChange::Unchanged,
        (None, Some(held)) => match held.override_command() {
            Some(command) if fleet => MachineServiceChange::ClearOverride {
                command: command.to_string(),
            },
            _ => MachineServiceChange::Unselect,
        },
        (Some(wanted), Some(held)) if wanted.same_choice(held) => MachineServiceChange::Unchanged,
        (Some(wanted), held) => match (
            wanted.override_command(),
            held.and_then(|held| held.override_command()),
        ) {
            (Some(command), _) => MachineServiceChange::SelectOverride {
                command: command.to_string(),
            },
            (None, Some(previous)) => MachineServiceChange::ClearOverride {
                command: previous.to_string(),
            },
            (None, None) => MachineServiceChange::SelectArtifact {
                program: artifact.to_string(),
            },
        },
    }
}

fn artifact_program(
    orch: &Orchestrator,
    key: &cairn_config::fleet::MachineServiceKey,
    machine: &str,
    target: Option<&str>,
) -> String {
    let native =
        cairn_fleet::project_services::pack_source::declared_machine_service(&orch.config_dir, key)
            .and_then(|declared| declared.package.ok())
            .and_then(|package| package.declaration.native().cloned());
    let Some(native) = native else {
        return format!("{key}");
    };
    match target.and_then(|target| {
        native
            .targets
            .get(target)
            .map(|artifact| (target, artifact))
    }) {
        Some((target, artifact)) => format!(
            "{key} {} for {target} ({}, sha256 {})",
            native.version,
            artifact.executable,
            artifact.sha256.get(..12).unwrap_or(&artifact.sha256)
        ),
        None => format!(
            "{key} {} for {machine}'s platform, which is not known yet",
            native.version
        ),
    }
}

pub(crate) fn executor_device_id(orch: &Orchestrator, executor_id: &str) -> String {
    if let Some(config) = crate::config::settings::load_fleet(&orch.config_dir)
        .remote_executors
        .get(executor_id)
    {
        return config.device_id.clone();
    }
    orch.fleet
        .attached_executor_device_id(executor_id)
        .unwrap_or_default()
}

pub fn machine_service_request(
    orch: &Orchestrator,
    plan: &MachineServicePlan,
) -> cairn_common::authorization::AuthorityRequest {
    use cairn_common::authorization::{
        ActDigest, AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityRequest,
        AuthorityScope,
    };
    let runner = orch.anon_device_manager.device_id();
    let act = ActDigest::of("executor.machine_services", |encoder| {
        encoder.field("runner", &runner);
        encoder.field("executor", &plan.executor_id);
        encoder.field("device", &plan.device_id);
        encoder.field("machine", &plan.machine);
        encoder.field("changes", &plan.changes.len().to_string());
        for (index, (key, change)) in plan.changes.iter().enumerate() {
            encoder.field(&format!("changes[{index}].key"), &key.to_string());
            encoder.field(&format!("changes[{index}].action"), change.action());
            encoder.field(&format!("changes[{index}].program"), change.program());
        }
    });
    AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::Executor {
                runner_device_id: runner,
                executor_id: plan.executor_id.clone(),
                device_id: plan.device_id.clone(),
            },
            AuthorityAction::Write,
        ),
        AuthorityMutation::Update,
        plan.card_summary(),
    )
    .with_act(act)
}

pub async fn set_machine_services(
    orch: &Orchestrator,
    reference: &str,
    changes: &MachineServiceChanges,
    authority: &MachineServiceAuthority,
    judged: &MachineServicePlan,
) -> Result<Vec<String>, String> {
    let plan = plan_machine_services(orch, reference, changes)?;
    if plan.executor_id != judged.executor_id || plan.machine != judged.machine {
        return Err(format!(
            "{reference} resolves to {} now, not the {} this change was judged for; nothing changed",
            plan.machine, judged.machine
        ));
    }
    if plan.changes != judged.changes {
        return Err(format!(
            "{} changed since this change was judged; nothing changed. Read cairn://executors/{} and ask again",
            plan.machine, plan.machine
        ));
    }
    if plan.widens() && !authority.may_widen() {
        return Err(format!(
            "Refused: {}. Selecting a machine service runs it outside any fence, so it is the operator's to approve; nothing changed",
            plan.sentences().join("; ")
        ));
    }
    if let Some(refusal) = agent_writable_override_refusal(orch, &plan).await {
        return Err(refusal);
    }
    let set_by = authority.set_by(unix_time_ms());
    let setter = describe_setter(Some(&set_by));
    let machine = plan.machine.clone();
    let parsed = changes
        .iter()
        .map(|(key, selection)| {
            key.parse::<cairn_config::fleet::MachineServiceKey>()
                .map(|key| (key, selection.clone()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let summaries = mutate_fleet(orch, |config| {
        for (key, selection) in &parsed {
            let judged_change = judged
                .changes
                .iter()
                .find(|(judged_key, _)| judged_key == key)
                .map(|(_, change)| change);
            let artifact = match judged_change {
                Some(MachineServiceChange::SelectArtifact { program }) => program.as_str(),
                _ => "",
            };
            let now = classify_change(
                selection.as_ref(),
                config.machine_services.selection(key, &machine),
                judged.fleet_keys.contains(key),
                artifact,
            );
            if judged_change != Some(&now) {
                return Err(format!(
                    "{key} on {machine} changed since this change was judged; nothing changed. Read cairn://executors/{machine} and ask again"
                ));
            }
        }
        let mut summaries = Vec::new();
        for (key, selection) in parsed {
            let selection = selection.map(|mut selection| {
                selection.set_by = Some(set_by.clone());
                selection
            });
            if judged.fleet_keys.contains(&key) {
                let command = selection
                    .as_ref()
                    .and_then(|selection| selection.override_command().map(str::to_string));
                summaries.push(match (command, selection) {
                    (Some(command), Some(selection)) => {
                        if config
                            .machine_services
                            .select(key.clone(), &machine, selection)?
                        {
                            format!("{key} on {machine} runs override {command} ({setter})")
                        } else {
                            format!("{key} on {machine} already ran override {command}")
                        }
                    }
                    _ if config.machine_services.unselect(&key, &machine) => {
                        format!(
                            "cleared {key}'s override on {machine}; it runs the pack's artifact"
                        )
                    }
                    _ => format!("{key} had no override on {machine}"),
                });
                continue;
            }
            match selection {
                Some(selection) => {
                    let provenance = match selection.override_command() {
                        Some(command) => format!("override {command}"),
                        None => "the pack's artifact".to_string(),
                    };
                    if config
                        .machine_services
                        .select(key.clone(), &machine, selection)?
                    {
                        summaries.push(format!(
                            "selected {key} on {machine}, running {provenance} ({setter})"
                        ));
                    } else {
                        summaries.push(format!("{key} was already selected on {machine} that way"));
                    }
                }
                None => {
                    if config.machine_services.unselect(&key, &machine) {
                        summaries.push(format!("unselected {key} on {machine}"));
                    } else {
                        summaries.push(format!("{key} was not selected on {machine}"));
                    }
                }
            }
        }
        Ok(summaries)
    })?;
    crate::project_services::supervisor::machine::spawn_apply(orch, "machine-service selection");
    orch.emit_machine_service_change();
    Ok(summaries)
}

pub async fn agent_writable_override_refusal(
    orch: &Orchestrator,
    plan: &MachineServicePlan,
) -> Option<String> {
    let projects = project_checkouts(orch).await;
    plan.changes.iter().find_map(|(key, change)| {
        let MachineServiceChange::SelectOverride { command } = change else {
            return None;
        };
        let place = agent_writable_place(orch, plan, command, &projects)?;
        Some(format!(
            "Refused: {command} is inside {place}, which agents can write. An approval binds a path, not the bytes found there, so Cairn will not run {key} from it on {}. Put the binary somewhere only the operator writes (such as /Applications or /usr/local/bin) and name that path; nothing changed",
            plan.machine
        ))
    })
}

async fn project_checkouts(orch: &Orchestrator) -> Vec<std::path::PathBuf> {
    let mut roots = Vec::new();
    for db in orch.db.all_dbs().await {
        let paths = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn.query("SELECT repo_path FROM projects", ()).await?;
                    let mut paths = Vec::new();
                    while let Some(row) = rows.next().await? {
                        paths.push(row.text(0)?);
                    }
                    Ok(paths)
                })
            })
            .await
            .unwrap_or_default();
        roots.extend(
            paths
                .into_iter()
                .filter(|path| !path.trim().is_empty())
                .map(std::path::PathBuf::from),
        );
    }
    roots
}

const TEMP_ROOTS: &[&str] = &[
    "/tmp",
    "/private/tmp",
    "/var/tmp",
    "/private/var/tmp",
    "/var/folders",
    "/private/var/folders",
    "/dev/shm",
];

fn agent_writable_place(
    orch: &Orchestrator,
    plan: &MachineServicePlan,
    command: &str,
    projects: &[std::path::PathBuf],
) -> Option<String> {
    let local = plan.executor_id == super::COLOCATED_EXECUTOR_ID;
    let windows = target_os(plan.target) == Some("windows")
        || cairn_config::fleet::is_absolute_command_path(command) && !command.starts_with('/');
    let mut spellings = vec![command.to_string()];
    if local {
        let resolved = resolve_existing(std::path::Path::new(command));
        spellings.push(resolved.to_string_lossy().into_owned());
    }
    let mut roots: Vec<(String, String)> = TEMP_ROOTS
        .iter()
        .map(|root| (root.to_string(), "a temp directory ($TMPDIR)".to_string()))
        .collect();
    if local {
        let temp = std::env::temp_dir();
        roots.push((
            temp.to_string_lossy().into_owned(),
            "a temp directory ($TMPDIR)".to_string(),
        ));
        match cairn_sandbox::OperatorCredentialFloor::for_this_machine().known_homes() {
            Ok(homes) => roots.extend(
                homes
                    .into_iter()
                    .map(|home| (home.to_string_lossy().into_owned(), String::new())),
            ),
            Err(error) => {
                return Some(format!(
                    "no Cairn home Cairn can rule out: it could not list this machine's Cairn homes ({error})"
                ));
            }
        }
        roots.push((
            cairn_common::paths::cairn_home()
                .to_string_lossy()
                .into_owned(),
            String::new(),
        ));
        if let Some(build_root) =
            crate::config::settings::load_fleet(&orch.config_dir).colocated_build_root
        {
            roots.push((
                build_root.path.to_string_lossy().into_owned(),
                "this machine's build root".to_string(),
            ));
        }
        for project in projects {
            roots.push((
                project.to_string_lossy().into_owned(),
                "a project checkout".to_string(),
            ));
        }
        if let Some(home) = cairn_common::paths::os_home_dir() {
            for cache in cairn_sandbox::toolchain_writable_dirs_in(&home)
                .into_iter()
                .chain(cairn_common::executor_paths::shared_cache_dirs(&home))
            {
                roots.push((
                    cache.to_string_lossy().into_owned(),
                    "a fence-writable cache".to_string(),
                ));
            }
        }
    } else if let Some(config) = crate::config::settings::load_fleet(&orch.config_dir)
        .remote_executors
        .get(&plan.executor_id)
    {
        roots.push((config.cairn_home.clone(), String::new()));
    }
    place_holding(&spellings, roots, local, windows)
}

fn place_holding(
    spellings: &[String],
    mut roots: Vec<(String, String)>,
    local: bool,
    windows: bool,
) -> Option<String> {
    let mut found: Option<(usize, String)> = None;
    if local {
        let resolved: Vec<(String, String)> = roots
            .iter()
            .map(|(root, place)| {
                (
                    resolve_existing(std::path::Path::new(root))
                        .to_string_lossy()
                        .into_owned(),
                    place.clone(),
                )
            })
            .filter(|resolved| !roots.contains(resolved))
            .collect();
        roots.extend(resolved);
    }
    for spelling in spellings {
        let path = components(spelling, windows);
        let mut candidates: Vec<(usize, String)> = roots
            .iter()
            .filter_map(|(root, place)| {
                let root = components(root, windows);
                (!root.is_empty() && path.len() > root.len() && path.starts_with(&root)).then(
                    || {
                        let named = if place.is_empty() {
                            cairn_home_place(&path[root.len()..])
                        } else {
                            place.clone()
                        };
                        (root.len(), named)
                    },
                )
            })
            .collect();
        if let Some(at) = cairn_home_by_shape(&path) {
            candidates.push((at + 1, cairn_home_place(&path[at + 1..])));
        }
        for candidate in candidates {
            if found.as_ref().is_none_or(|(depth, _)| candidate.0 > *depth) {
                found = Some(candidate);
            }
        }
    }
    found.map(|(_, place)| place)
}

fn resolve_existing(path: &std::path::Path) -> std::path::PathBuf {
    let mut rest = Vec::new();
    let mut current = path;
    loop {
        if let Ok(resolved) = current.canonicalize() {
            return rest
                .iter()
                .rev()
                .fold(resolved, |acc: std::path::PathBuf, part| acc.join(part));
        }
        match (current.parent(), current.file_name()) {
            (Some(parent), Some(name)) => {
                rest.push(name.to_os_string());
                current = parent;
            }
            _ => return path.to_path_buf(),
        }
    }
}

fn components(path: &str, windows: bool) -> Vec<String> {
    path.split(['/', '\\'])
        .filter(|part| !part.is_empty() && *part != ".")
        .map(|part| {
            if windows {
                part.to_lowercase()
            } else {
                part.to_string()
            }
        })
        .collect()
}

fn cairn_home_by_shape(path: &[String]) -> Option<usize> {
    path.iter().enumerate().find_map(|(at, part)| {
        let is_home = part == ".cairn" || part.starts_with(".cairn-");
        let in_user_home = match &path[..at] {
            [base, name] => {
                base.eq_ignore_ascii_case("users")
                    || base == "home"
                    || (base == "var" && name == "root")
            }
            [drive, base, _] => drive.ends_with(':') && base.eq_ignore_ascii_case("users"),
            [root] => root == "root",
            _ => false,
        };
        (is_home && in_user_home).then_some(at)
    })
}

fn cairn_home_place(rest: &[String]) -> String {
    match rest {
        [first, ..] if first == cairn_common::runtime::BUILD_SLOTS_DIR => "a build cell",
        [first, second, ..]
            if first == cairn_common::executor_paths::SCRATCH_TREES_DIR
                && second.starts_with('c') =>
        {
            "a build cell's scratch"
        }
        [first, ..] if first == cairn_common::executor_paths::SCRATCH_TREES_DIR => {
            "a node scratch or residence"
        }
        [first, ..] if first == "scratch" => "a node scratch",
        [first, ..] if first == "worktrees" => "a worktree",
        _ => "the Cairn home",
    }
    .to_string()
}

fn machine_target(orch: &Orchestrator, executor_id: &str, machine: &str) -> Option<&'static str> {
    orch.fleet
        .attached_executor_platform(machine)
        .or_else(|| {
            crate::config::settings::load_fleet(&orch.config_dir)
                .remote_executors
                .get(executor_id)
                .map(|config| config.platform)
        })
        .map(|platform| platform.target())
}

fn is_fleet_service(orch: &Orchestrator, key: &cairn_config::fleet::MachineServiceKey) -> bool {
    cairn_fleet::project_services::pack_source::declared_machine_service(&orch.config_dir, key)
        .and_then(|declared| declared.package.ok())
        .is_some_and(|package| {
            package.declaration.placement
                == cairn_fleet::project_services::declaration::Placement::Fleet
        })
}

fn check_selectable(
    orch: &Orchestrator,
    key: &cairn_config::fleet::MachineServiceKey,
    machine: &str,
    target: Option<&str>,
    selection: &cairn_config::fleet::MachineSelection,
) -> Result<(), String> {
    let Some(declared) =
        cairn_fleet::project_services::pack_source::declared_machine_service(&orch.config_dir, key)
    else {
        let known: Vec<String> =
            cairn_fleet::project_services::pack_source::declared_machine_services(&orch.config_dir)
                .into_iter()
                .map(|declared| declared.key.to_string())
                .collect();
        return Err(format!(
            "{} (machine services installed: {})",
            cairn_fleet::project_services::pack_source::undeclared_reason(&orch.config_dir, key),
            if known.is_empty() {
                "none".to_string()
            } else {
                known.join(", ")
            }
        ));
    };
    let package = declared
        .package
        .map_err(|error| format!("{key}'s declaration does not parse: {error}"))?;
    if selection.override_command().is_some() {
        return Ok(());
    }
    if package.declaration.placement == cairn_fleet::project_services::declaration::Placement::Fleet
    {
        return Err(format!(
            "{key} is delivered to every machine it ships for; there is nothing to install. A binary of the operator's own choosing can run in its place with the operator's approval (`override: {{command}}`), outside any agent-writable directory."
        ));
    }
    if let Some(refusal) = declared.refusal {
        return Err(format!("{key} cannot run its artifact: {refusal}"));
    }
    let (Some(native), Some(target)) = (package.declaration.native(), target) else {
        return Ok(());
    };
    if native.targets.contains_key(target) {
        return Ok(());
    }
    let declared: Vec<&str> = native.targets.keys().map(String::as_str).collect();
    Err(format!(
        "{key} ships no artifact for {machine}'s target {target} (it declares {}); a binary of the operator's own choosing can run there with the operator's approval (`override: {{command}}`), outside any agent-writable directory",
        declared.join(", ")
    ))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoleOutcome {
    pub name: String,
    pub role: crate::fleet::MachineRole,
}

impl RoleOutcome {
    pub fn summary(&self) -> String {
        let refused = self.role.refused_classes();
        if refused.is_empty() || self.role == crate::fleet::MachineRole::ExplicitOnly {
            format!(
                "{} is now {}: it {}.",
                self.name,
                self.role.label(),
                self.role.describe_accepted()
            )
        } else {
            let names: Vec<&str> = refused.iter().map(|class| class.as_str()).collect();
            let list = match names.split_last() {
                Some((last, [])) => (*last).to_string(),
                Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
                None => String::new(),
            };
            format!(
                "{} is now {}: it will not be offered {list}; work already holding a residency there may finish.",
                self.name,
                self.role.label()
            )
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemoryDiagnosticSelection {
    pub run_id: String,
    pub duration_ms: u64,
}

pub fn resolve_memory_diagnostic(
    orch: &Orchestrator,
    name: &str,
    expected_generation: u64,
    selection: Option<&MemoryDiagnosticSelection>,
) -> Result<Option<cairn_common::executor_protocol::MemoryDiagnosticAttach>, String> {
    if !cfg!(debug_assertions) {
        return Err("memory diagnostics are development-only".into());
    }
    let executor_id = resolve_executor_reference(orch, name)?;
    if executor_id != super::COLOCATED_EXECUTOR_ID {
        return Err("memory diagnostics are available only on cairn://executors/local".into());
    }
    ensure_current_generation(orch, &executor_id, expected_generation)?;
    selection.map(|selection| {
        let (anchor, _) = orch.process_state.memory_diagnostic(&selection.run_id)
            .ok_or_else(|| "memory diagnostic runId is not a currently registered runner process with a captured leader".to_string())?;
        let attach = cairn_common::executor_protocol::MemoryDiagnosticAttach {
            run_id: selection.run_id.clone(), anchor, duration_ms: selection.duration_ms,
        };
        attach.validate()?;
        Ok(attach)
    }).transpose()
}

pub async fn set_memory_diagnostic(
    orch: &Orchestrator,
    name: &str,
    expected_generation: u64,
    selection: Option<&MemoryDiagnosticSelection>,
) -> Result<(), String> {
    let attach = resolve_memory_diagnostic(orch, name, expected_generation, selection)?;
    orch.fleet
        .set_memory_diagnostic(expected_generation, attach)
        .await
}

pub fn ensure_current_generation(
    orch: &Orchestrator,
    executor_id: &str,
    expected_generation: u64,
) -> Result<(), String> {
    let current = orch
        .fleet
        .executor_health(unix_time_ms())
        .into_iter()
        .find(|executor| executor.identity.executor_id == executor_id)
        .map(|executor| executor.connection_generation);
    if current != Some(expected_generation) {
        return Err("executor connection generation is stale".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};

    #[test]
    fn a_removed_macs_report_names_the_launch_daemon_root_must_remove() {
        let mac = RemoteExecutorConfig {
            host: "bgsrv-mac".into(),
            ssh_user: "cairnrelease".into(),
            platform: RemotePlatform::DarwinArm64,
            binary_path: "/Users/cairnrelease/.local/bin/cairn-exec".into(),
            cairn_home: "/Users/cairnrelease/.cairn-exec".into(),
            executor_id: "cairn-release-mac".into(),
            device_id: "cairn-release-mac-device".into(),
            display_name: "cairn-release-mac".into(),
            project_ids: Vec::new(),
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: Vec::new(),
        };
        let left = LeftOnHost::after_removal(&mac);
        let command = "sudo scripts/setup-self-hosted-runner-macos.sh --remove-executor-daemon-user cairnrelease";
        assert_eq!(left.retained_registration.as_deref(), Some(command));
        assert!(left.summary.contains(command), "{}", left.summary);
        assert!(
            left.service
                .contains("LaunchDaemon computer.cairn.exec.cairnrelease"),
            "{}",
            left.service
        );

        let windows = LeftOnHost::left_enrolled(&RemoteExecutorConfig {
            platform: RemotePlatform::WindowsX86_64,
            ..mac.clone()
        });
        assert!(windows
            .retained_registration
            .as_deref()
            .unwrap()
            .contains("Scheduled Task"));
        assert!(windows.summary.contains("remains enrolled"));
        assert!(!windows.summary.contains("revoked"));
        assert!(!windows.manual_steps.is_empty());
        let linux = LeftOnHost::after_removal(&RemoteExecutorConfig {
            platform: RemotePlatform::LinuxX86_64,
            ..mac
        });
        assert_eq!(linux.retained_registration, None);
        assert!(!linux.summary.contains("LaunchDaemon"));
    }

    async fn test_orchestrator(config_dir: &std::path::Path) -> Orchestrator {
        let local = LocalDb::open_migrated_for_test(config_dir.join("management.db"))
            .await
            .unwrap();
        let search =
            std::sync::Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        Orchestrator::builder(
            std::sync::Arc::new(DbState::new(std::sync::Arc::new(local), search)),
            std::sync::Arc::new(TestServicesBuilder::new().build()),
            config_dir.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    #[tokio::test]
    async fn a_renamed_machine_answers_only_to_its_enrolled_name() {
        use cairn_common::executor_protocol::{
            ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity,
        };
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let mut remote = drain_remote_config();
        remote.host = "fedora".into();
        remote.executor_id = "fedora".into();
        remote.device_id = "fedora-device".into();
        remote.display_name = "bginf-halo".into();
        mutate_fleet(&orch, |config| {
            config
                .remote_executors
                .insert("fedora".into(), remote.clone());
            Ok(())
        })
        .unwrap();
        orch.fleet
            .declare_enrolled_remote("fedora", "bginf-halo", "linux", "x86_64");
        let advertisement = ExecutorAdvertisement {
            identity: ExecutorIdentity {
                device_id: "fedora-device".into(),
                executor_id: "fedora".into(),
                display_name: "fedora".into(),
            },
            capabilities: ExecutorCapabilities {
                os: "linux".into(),
                arch: "x86_64".into(),
                logical_cores: 32,
                concurrency_capacity: None,
                toolchains: Vec::new(),
                projects_served: Vec::new(),
                disk_budget_bytes: None,
                memory_budget_bytes: None,
                sandbox: None,
                toolchain_detection: None,
                build_prerequisites: None,
                containment: None,
                page_call_programs: None,
                github_credential: None,
                publish_isolation: None,
                windows_isolation: None,
                machine_services: Vec::new(),
                credential_floor_service_residents: false,
                resident_output_end: false,
                terminal_command_hold: false,
                service_recovery: false,
                service_bounds: None,
                fence_unavailable: None,
            },
            current_load: 0,
            observed_at_unix_ms: 0,
            liveness_observed_at_unix_ms: None,
            facts_stale_refresh_blocked: None,
            last_refresh: None,
            node_scratches: Vec::new(),
        };
        let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet
            .attach_advertised_executor(
                crate::fleet::ExecutorHello::current(advertisement),
                sender,
                false,
            )
            .unwrap();

        assert_eq!(
            orch.fleet.executor_public_name("fedora"),
            Some("bginf-halo".to_string())
        );
        assert_eq!(orch.fleet.executor_ids_named("bginf-halo"), ["fedora"]);
        assert!(
            orch.fleet.executor_ids_named("fedora").is_empty(),
            "the machine's own label is not a second address"
        );

        orch.fleet
            .declare_enrolled_remote("fedora", "fedora", "linux", "x86_64");
        assert_eq!(orch.fleet.executor_ids_named("fedora"), ["fedora"]);
        assert!(orch.fleet.executor_ids_named("bginf-halo").is_empty());
    }

    #[test]
    fn drain_timestamps_are_checked_unix_milliseconds() {
        assert_eq!(
            drain_timestamp_ms(1_700_000_001).unwrap(),
            1_700_000_001_000
        );
        assert_eq!(drain_timestamp_ms(0).unwrap(), 0);
        assert!(drain_timestamp_ms(-1).is_err());
        assert!(drain_timestamp_ms(i64::MAX).is_err());
    }

    fn drain_test_operator(device_id: &str, credential: &str) -> Result<ProvenOperator, String> {
        use cairn_common::identity::*;
        let principal = PrincipalRef::Machine {
            device_id: device_id.into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new(credential).unwrap()),
            VerificationStrength::new("local_shared_secret").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: device_id.into(),
            },
            verification,
            1,
            None,
        )
        .unwrap();
        ProvenOperator::from_appearance(
            AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap(),
        )
    }

    async fn seed_drain_threads(orch: &Orchestrator) {
        orch.db.local.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('dw','Drain tests',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('dp','dw','Drain tests','drains','/tmp/drains',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('ta','dp','alpha','active','none',1,1),('tb','dp','beta','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,node_name,agent_config_id,status,created_at,updated_at,uri_segment) VALUES('ja','ta','dp','thread','thread','running',1,1,'thread'),('jb','tb','dp','thread','thread','running',1,1,'thread');
             INSERT INTO jobs(id,parent_job_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('child','ja','dp','task','running',1,1,'child'),('grandchild','child','dp','task','running',1,1,'grandchild');
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES('ra','dp','ja','live',1,1),('rb','dp','jb','live',1,1);"
        ).await.unwrap();
    }

    fn drain_request(run: &str) -> cairn_common::protocol::CallbackRequest {
        cairn_common::protocol::CallbackRequest {
            run_id: Some(run.into()),
            tool: "write".into(),
            payload: serde_json::json!({"owner":"operator","threadId":"tb"}),
            ..Default::default()
        }
    }

    #[test]
    fn trusted_drains_ordinary_runner_credential_is_not_operator_authority() {
        assert!(drain_test_operator("desktop", "desktop_operator_credential").is_ok());
        assert!(drain_test_operator("desktop", "runner_session_token").is_err());
        assert!(drain_reason(Some("  ")).is_err());
    }

    #[tokio::test]
    async fn trusted_drains_thread_clear_preserves_operator_and_other_thread() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        seed_drain_threads(&orch).await;
        let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        set_operator_drain(&orch, "local", true, None, None, &operator)
            .await
            .unwrap();
        set_thread_drain(
            &orch,
            "local",
            true,
            Some("alpha hold"),
            &[],
            &drain_request("ra"),
        )
        .await
        .unwrap();
        set_thread_drain(
            &orch,
            "local",
            true,
            Some("beta hold"),
            &[],
            &drain_request("rb"),
        )
        .await
        .unwrap();
        let cleared = set_thread_drain(&orch, "local", false, None, &[], &drain_request("ra"))
            .await
            .unwrap();
        assert!(cleared.enabled);
        assert_eq!(cleared.remaining_records.len(), 2);
        assert_eq!(cleared.changed_records.len(), 1);
        assert!(cleared
            .remaining_records
            .iter()
            .any(|record| record.owner == cairn_config::drain::DrainOwner::Operator));
        assert!(cleared.remaining_records.iter().any(|record| record.owner
            == cairn_config::drain::DrainOwner::Thread {
                thread_id: "tb".into()
            }));
        set_operator_drain(&orch, "local", false, None, None, &operator)
            .await
            .unwrap_err();
        let stranger =
            drain_test_operator("different-operator", "desktop_operator_credential").unwrap();
        assert!(
            set_operator_drain(&orch, "local", true, Some("takeover"), None, &stranger)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn trusted_drains_ancestry_is_nearest_and_unattributed_calls_refuse() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        seed_drain_threads(&orch).await;
        assert_eq!(
            owning_drain_thread(&orch.db.local, "grandchild")
                .await
                .unwrap(),
            "ta"
        );
        orch.db
            .local
            .execute(
                "UPDATE jobs SET parent_job_id='grandchild',thread_id=NULL WHERE id='ja'",
                (),
            )
            .await
            .unwrap();
        assert!(owning_drain_thread(&orch.db.local, "grandchild")
            .await
            .unwrap_err()
            .contains("cyclic"));
        assert!(thread_drain_actor(&orch, &Default::default())
            .await
            .is_err());
        let mut instrument = drain_request("rb");
        instrument.origin = Some(cairn_common::protocol::DispatchOrigin::UnverifiedLocal);
        assert!(thread_drain_actor(&orch, &instrument).await.is_err());
        assert!(thread_drain_actor(&orch, &drain_request("not-a-run"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn trusted_drains_issue_ancestry_resolves_delegated_jobs_and_refuses_parentless_or_cycles(
    ) {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        seed_drain_threads(&orch).await;
        orch.db.local.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('parent-issue','dp',1,'Parent','active','ta',1,1);
             INSERT INTO issues(id,project_id,number,title,status,parent_issue_id,created_at,updated_at) VALUES('nested-issue','dp',2,'Nested','active','parent-issue',1,1);
             INSERT INTO jobs(id,project_id,issue_id,node_name,status,created_at,updated_at) VALUES('issue-job','dp','nested-issue','builder','running',1,1);
             INSERT INTO jobs(id,project_id,parent_job_id,node_name,status,created_at,updated_at) VALUES('issue-task','dp','issue-job','task','running',1,1),('ownerless','dp',NULL,'builder','running',1,1);"
        ).await.unwrap();
        assert_eq!(
            owning_drain_thread(&orch.db.local, "issue-task")
                .await
                .unwrap(),
            "ta"
        );
        assert!(owning_drain_thread(&orch.db.local, "ownerless")
            .await
            .is_err());
        orch.db.local.execute("UPDATE issues SET parent_thread_id=NULL,parent_issue_id='nested-issue' WHERE id='parent-issue'", ()).await.unwrap();
        assert!(owning_drain_thread(&orch.db.local, "issue-task")
            .await
            .unwrap_err()
            .contains("cyclic issue"));
    }

    #[tokio::test]
    async fn trusted_drains_runtime_release_is_exact_and_does_not_clear_others() {
        use cairn_config::drain::{AdmissionEffect, RuntimeDrainContext, RuntimeDrainKind};
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        set_operator_drain(&orch, "local", true, Some("operator hold"), None, &operator)
            .await
            .unwrap();
        let context = RuntimeDrainContext {
            kind: RuntimeDrainKind::SelfUpdate,
            operation_id: "update".into(),
            turn_id: "turn".into(),
            runner_boot_id: "boot".into(),
            admission_effect: AdmissionEffect::RefuseNewEnvironments,
        };
        let old = impose_runtime_drain(&orch, "local", context.clone(), Some("old runtime reason"))
            .unwrap();
        let current =
            impose_runtime_drain(&orch, "local", context, Some("replacement runtime reason"))
                .unwrap();
        assert!(!release_runtime_drain(&orch, &old).unwrap());
        mutate_fleet(&orch, |config| {
            config.drains.impose_thread(
                super::super::COLOCATED_EXECUTOR_ID,
                "thread",
                &operator.principal,
                "other hold",
                &[],
                2,
            )
        })
        .unwrap();
        assert!(release_runtime_drain(&orch, &current).unwrap());
        assert!(orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
        assert_eq!(
            crate::config::settings::load_fleet(temp.path())
                .drains
                .records(super::super::COLOCATED_EXECUTOR_ID)
                .len(),
            2
        );
    }

    fn drain_remote_config() -> RemoteExecutorConfig {
        RemoteExecutorConfig {
            host: "remote-test.invalid".into(),
            ssh_user: "test".into(),
            platform: super::super::RemotePlatform::LinuxX86_64,
            binary_path: "/tmp/cairn-exec".into(),
            cairn_home: "/tmp/cairn-exec-home".into(),
            executor_id: "remote-stable".into(),
            device_id: "old-device".into(),
            display_name: "remote-test".into(),
            project_ids: Vec::new(),
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: Vec::new(),
        }
    }

    #[tokio::test]
    async fn trusted_drains_removal_ingress_replays_receipt_without_touching_reenrollment() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        let actor = RemovalActor::from(&operator);
        let remote = drain_remote_config();
        let id = remote.executor_id.clone();
        let receipt = mutate_fleet(&orch, |config| {
            config.remote_executors.insert(id.clone(), remote.clone());
            config
                .drains
                .impose_operator(&id, &operator.principal, "old hold", &[], 1)?;
            let frozen = config.prepare_removal(&id, &operator.principal)?;
            config.apply_removal(RemovalApplication {
                install_id: orch.anon_device_manager.device_id().to_string(),
                operation_id: "exact-removal".into(),
                provenance: operator.provenance.clone(),
                frozen,
            })
        })
        .unwrap();
        mutate_fleet(&orch, |config| {
            let mut replacement = remote.clone();
            replacement.device_id = "replacement-device".into();
            config.remote_executors.insert(id.clone(), replacement);
            config
                .drains
                .impose_operator(&id, &operator.principal, "replacement hold", &[], 2)?;
            Ok(())
        })
        .unwrap();
        let before = crate::config::settings::load_fleet(temp.path());
        let replay = remove(&orch, &id, true, &actor, Some("exact-removal"))
            .await
            .unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.receipt, Some(receipt));
        let after = crate::config::settings::load_fleet(temp.path());
        assert_eq!(before.remote_executors, after.remote_executors);
        assert_eq!(before.drains, after.drains);
        assert!(
            remove(&orch, "remote-test", true, &actor, Some("exact-removal"))
                .await
                .is_err(),
            "a mutable public name cannot replay against a replacement"
        );
        assert!(remove(&orch, &id, true, &actor, None)
            .await
            .unwrap_err()
            .contains("operationId"));
        let unproven = RemovalActor {
            principal: operator.principal.clone(),
            provenance: "thread".into(),
            operator: false,
        };
        assert!(
            remove(&orch, &id, true, &unproven, Some("unproven-removal"))
                .await
                .unwrap_err()
                .contains("cannot clear drains")
        );
    }

    fn unproven_local_actor(device_id: &str) -> RemovalActor {
        use cairn_common::identity::*;
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::None,
            None,
            None,
            None,
            None,
            VerificationStrength::new("none").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::LocalInvoke,
            Address::None,
            verification,
            1,
            None,
        )
        .unwrap();
        RemovalActor::unproven(
            AppearanceSnapshot::new(
                PrincipalRef::Machine {
                    device_id: device_id.into(),
                },
                evidence,
                vec![],
                None,
            )
            .unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn trusted_drains_unproven_removal_never_clears_or_replays_a_clear() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        let unproven = unproven_local_actor("operator");
        assert!(!unproven.operator);
        assert_eq!(unproven.principal, operator.principal);
        let remote = drain_remote_config();
        let id = remote.executor_id.clone();
        let install_id = orch.anon_device_manager.device_id().to_string();
        let apply = |config: &mut FleetConfig, operation: &str| {
            let frozen = config.prepare_removal(&id, &operator.principal)?;
            config.apply_removal(RemovalApplication {
                install_id: install_id.clone(),
                operation_id: operation.into(),
                provenance: operator.provenance.clone(),
                frozen,
            })
        };
        mutate_fleet(&orch, |config| {
            config.remote_executors.insert(id.clone(), remote.clone());
            config
                .drains
                .impose_operator(&id, &operator.principal, "old hold", &[], 1)?;
            apply(config, "cleared")?;
            config.remote_executors.insert(id.clone(), remote.clone());
            apply(config, "plain")?;
            config.remote_executors.insert(id.clone(), remote.clone());
            config
                .drains
                .impose_operator(&id, &operator.principal, "standing hold", &[], 2)?;
            Ok(())
        })
        .unwrap();

        assert!(remove(&orch, &id, true, &unproven, Some("cleared"))
            .await
            .unwrap_err()
            .contains("unproven replay"));
        let plain = remove(&orch, &id, true, &unproven, Some("plain"))
            .await
            .unwrap();
        assert!(plain.replayed);
        assert!(plain.receipt.unwrap().application.frozen.removed.is_empty());
        assert!(remove(&orch, &id, true, &unproven, Some("fresh"))
            .await
            .unwrap_err()
            .contains("cannot clear drains"));
        let fleet = crate::config::settings::load_fleet(temp.path());
        assert_eq!(fleet.drains.records(&id).len(), 1);
        assert!(!fleet.drains.removal_receipts().contains_key("fresh"));

        let mut other = remote.clone();
        other.executor_id = "remote-other".into();
        other.display_name = "remote-other".into();
        other.device_id = "other-device".into();
        mutate_fleet(&orch, |config| {
            config.remote_executors.insert("remote-other".into(), other);
            Ok(())
        })
        .unwrap();
        assert!(
            remove(&orch, "remote-other", true, &unproven, Some("undrained"))
                .await
                .unwrap_err()
                .contains("remote executors are unavailable on this host")
        );
    }

    #[tokio::test]
    async fn trusted_drains_legacy_clear_preserves_overlapping_operator_record() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(
            temp.path().join("settings.yaml"),
            "buildSlots:\n  drainedMachines: [local]\n",
        )
        .unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        set_operator_drain(&orch, "local", true, Some("operator hold"), None, &operator)
            .await
            .unwrap();
        let outcome = clear_operator_legacy_drain(&orch, "local", &operator).unwrap();
        assert!(outcome.enabled);
        assert_eq!(outcome.remaining_records.len(), 1);
        assert_eq!(
            outcome.remaining_records[0].owner,
            cairn_config::drain::DrainOwner::Operator
        );
        assert_eq!(
            outcome.changed_records[0].owner,
            cairn_config::drain::DrainOwner::Legacy
        );
    }

    #[tokio::test]
    async fn trusted_drains_operator_lifts_only_their_own_drain_at_the_exact_generation() {
        use cairn_config::drain::DrainOwner;
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        seed_drain_threads(&orch).await;
        let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        let imposed = set_operator_drain(&orch, "local", true, Some("repair"), None, &operator)
            .await
            .unwrap();
        let generation = imposed.changed_records[0].generation;
        assert!(
            set_operator_drain(&orch, "local", true, None, Some(generation), &operator)
                .await
                .unwrap_err()
                .contains("only to lifting")
        );
        set_thread_drain(
            &orch,
            "local",
            true,
            Some("alpha hold"),
            &[],
            &drain_request("ra"),
        )
        .await
        .unwrap();
        let operator_stands = || {
            cairn_config::settings::read_fleet_strict(&orch.config_dir)
                .unwrap()
                .drains
                .records(super::super::COLOCATED_EXECUTOR_ID)
                .iter()
                .any(|record| record.owner == DrainOwner::Operator)
        };
        assert!(
            set_operator_drain(&orch, "local", false, None, None, &operator)
                .await
                .unwrap_err()
                .contains("expectedGeneration")
        );
        assert!(
            set_operator_drain(&orch, "local", false, None, Some(generation + 7), &operator)
                .await
                .unwrap_err()
                .contains("refresh")
        );
        let stranger =
            drain_test_operator("different-operator", "desktop_operator_credential").unwrap();
        assert!(
            set_operator_drain(&orch, "local", false, None, Some(generation), &stranger)
                .await
                .unwrap_err()
                .contains("another principal")
        );
        assert!(operator_stands());
        let lifted = set_operator_drain(&orch, "local", false, None, Some(generation), &operator)
            .await
            .unwrap();
        assert!(!operator_stands());
        assert!(lifted.enabled, "the thread's hold still refuses admission");
        assert_eq!(lifted.changed_records.len(), 1);
        assert_eq!(lifted.changed_records[0].owner, DrainOwner::Operator);
        assert_eq!(
            lifted
                .remaining_records
                .iter()
                .map(|record| record.owner.clone())
                .collect::<Vec<_>>(),
            vec![DrainOwner::Thread {
                thread_id: "ta".into()
            }]
        );
        set_thread_drain(&orch, "local", false, None, &[], &drain_request("ra"))
            .await
            .unwrap();
        assert!(!orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
    }

    #[tokio::test]
    async fn trusted_drains_service_run_cannot_borrow_its_callers_thread() {
        use cairn_fleet::project_services::runs::{DelegatedScope, ServiceRun, ServiceRunRole};
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        seed_drain_threads(&orch).await;
        orch.project_services.runs.insert(
            "ra",
            ServiceRun {
                project_id: "dp".into(),
                project_key: "drains".into(),
                owner: cairn_fleet::project_services::ServiceOwner::Thread {
                    id: "ta".into(),
                    home: cairn_uri::ThreadHome::top("alpha"),
                },
                service: "test".into(),
                generation: 1,
                lease_service_id: None,
                default_branch: "main".into(),
                role: ServiceRunRole::Delegated {
                    caller_kind: cairn_fleet::project_services::protocol::CallerKind::Agent,
                    acting_for: "cairn://p/drains/alpha".into(),
                    scope: DelegatedScope::Owner {
                        thread: cairn_uri::ThreadHome::top("alpha"),
                    },
                },
            },
        );
        assert!(thread_drain_actor(&orch, &drain_request("ra"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn trusted_drains_failed_parse_does_not_publish_a_new_hold() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _link) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        mutate_fleet(&orch, |_| Ok(())).unwrap();
        assert!(!orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
        std::fs::write(temp.path().join("settings.yaml"), "fleet: [invalid").unwrap();
        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        assert!(
            set_operator_drain(&orch, "local", true, None, None, &operator)
                .await
                .is_err()
        );
        assert!(!orch.fleet.is_drained(super::super::COLOCATED_EXECUTOR_ID));
    }

    #[tokio::test]
    async fn memory_diagnostic_resolves_only_registered_run_and_local_generation() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        let generation = orch.fleet.attach_executor(sender);
        let selection = MemoryDiagnosticSelection {
            run_id: "not-registered".into(),
            duration_ms: 60_000,
        };
        assert!(resolve_memory_diagnostic(&orch, "local", generation, Some(&selection)).is_err());
        assert!(resolve_memory_diagnostic(&orch, "local", generation + 1, None).is_err());
        if cfg!(debug_assertions) {
            assert!(resolve_memory_diagnostic(&orch, "local", generation, None)
                .unwrap()
                .is_none());
        } else {
            assert!(resolve_memory_diagnostic(&orch, "local", generation, None).is_err());
        }
        orch.fleet.seed_host_for_test("remote", Default::default());
        assert!(resolve_memory_diagnostic(&orch, "remote", 1, None).is_err());
    }

    #[tokio::test]
    async fn profile_activation_tolerates_generation_change_before_live_application() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (first_sender, _first_executor) = tokio::sync::mpsc::unbounded_channel();
        let snapshotted_generation = orch.fleet.attach_executor(first_sender);
        let expected_policy = ExecutorRuntimePolicy {
            cpu_admission: cairn_common::executor_protocol::StallInstrumentPolicy {
                entry: 0.75,
                clear: 0.60,
                ..cairn_common::executor_protocol::StallInstrumentPolicy::CPU_DEFAULT
            },
            ..Default::default()
        };
        orch.fleet.set_desired_executor_runtime_policy(
            crate::fleet::COLOCATED_EXECUTOR_ID,
            expected_policy.clone(),
        );
        let (replacement_sender, mut replacement_executor) = tokio::sync::mpsc::unbounded_channel();
        let replacement_generation = orch.fleet.attach_executor(replacement_sender);
        let ExecutorMessage::RuntimePolicyRequest {
            policy: attached_policy,
            ..
        } = replacement_executor
            .recv()
            .await
            .expect("replacement receives desired policy while attaching")
        else {
            panic!("replacement received an unexpected attach message");
        };
        assert_eq!(attached_policy, expected_policy);
        assert!(matches!(
            replacement_executor.recv().await,
            Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
        ));

        let application = apply_profile_runtime_policy(
            &orch,
            crate::fleet::COLOCATED_EXECUTOR_ID,
            snapshotted_generation,
            expected_policy.clone(),
        );
        let response = async {
            let ExecutorMessage::RuntimePolicyRequest {
                correlation_id,
                policy,
            } = replacement_executor
                .recv()
                .await
                .expect("replacement receives policy")
            else {
                panic!("replacement received an unexpected message");
            };
            assert_eq!(policy, expected_policy);
            orch.fleet.handle_executor_message(
                crate::fleet::COLOCATED_EXECUTOR_ID,
                replacement_generation,
                ExecutorMessage::RuntimePolicyResponse {
                    correlation_id,
                    result: Ok(policy),
                },
            );
        };
        let (applied, ()) = tokio::join!(application, response);
        let applied = applied.expect("connection churn does not fail durable profile activation");

        assert_eq!(applied, Some(replacement_generation));
        assert!(replacement_generation > snapshotted_generation);
    }

    #[tokio::test]
    async fn a_drain_is_persisted_before_the_machine_is_told() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        seed_drain_threads(&orch).await;
        mutate_fleet(&orch, |_| Ok(())).unwrap();
        let (sender, mut executor) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        assert!(matches!(
            executor.recv().await,
            Some(ExecutorMessage::DrainModeRequest { enabled: false, .. })
        ));

        let outcome = set_thread_drain(
            &orch,
            crate::fleet::LOCAL_EXECUTOR_NAME,
            true,
            Some("thread maintenance"),
            &["cairn://p/cairn/6226".into()],
            &drain_request("ra"),
        )
        .await
        .expect("a drain resolves and records");

        assert!(outcome.enabled);
        assert!(
            crate::config::settings::load_fleet(&orch.config_dir)
                .is_machine_drained(crate::fleet::COLOCATED_EXECUTOR_ID),
            "the drain has to be on disk, or the next runner does not know about it"
        );
        let records = crate::config::settings::load_fleet(&orch.config_dir)
            .drains
            .records(crate::fleet::COLOCATED_EXECUTOR_ID);
        assert_eq!(records[0].reason, "thread maintenance");
        assert_eq!(records[0].refs, ["cairn://p/cairn/6226"]);
        assert_eq!(
            orch.fleet
                .drain_blockers(crate::fleet::COLOCATED_EXECUTOR_ID)[0]
                .refs,
            records[0].refs
        );
        assert!(orch.fleet.is_drained(crate::fleet::COLOCATED_EXECUTOR_ID));
        assert!(matches!(
            executor.recv().await,
            Some(ExecutorMessage::DrainModeRequest { enabled: true, .. })
        ));

        set_thread_drain(
            &orch,
            crate::fleet::LOCAL_EXECUTOR_NAME,
            false,
            None,
            &[],
            &drain_request("ra"),
        )
        .await
        .expect("clearing a drain resolves");
        assert!(
            !crate::config::settings::load_fleet(&orch.config_dir)
                .is_machine_drained(crate::fleet::COLOCATED_EXECUTOR_ID),
            "clearing has to reach disk too, or a cleared machine comes back drained"
        );
    }

    const FLEET_PROBE: &str = "name: Probe\nruntime: native\nplacement: fleet\ntransport: mcp-stdio\nargs: [serve]\nartifacts:\n  version: 1.0.0\n  prove: [--version]\n  targets:\n    x86_64-unknown-linux-gnu:\n      url: https://example.invalid/probe\n      sha256: eb5765e715747caccda94ba30266d6d8616861bc9893ca152700546db938df54\n      size: 10\n      executable: probe\n";

    fn install_fleet_pack(config_dir: &std::path::Path) -> tempfile::TempDir {
        let resources = tempfile::tempdir().unwrap();
        let root = resources.path().join("packs/kit");
        std::fs::create_dir_all(root.join("services/probe")).unwrap();
        std::fs::write(
            root.join("cairn-pack.yaml"),
            "id: kit\nname: Kit\nversion: 1.0.0\n",
        )
        .unwrap();
        std::fs::write(root.join("services/probe/service.yaml"), FLEET_PROBE).unwrap();
        cairn_packs::sync_one_pack(
            &cairn_core_base::services::RealGitClient,
            &cairn_core_base::services::RealFileSystem,
            resources.path(),
            config_dir,
            "kit",
        )
        .unwrap();
        resources
    }

    #[tokio::test]
    async fn a_fleet_service_takes_an_override_or_null_and_refuses_an_install() {
        use cairn_config::fleet::{MachineSelection, SetByKind};
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let _resources = install_fleet_pack(&orch.config_dir);
        let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
        let operator = || MachineServiceAuthority::Operator(Box::new(test_operator()));
        let row = || crate::config::settings::load_fleet(&orch.config_dir).machine_services;

        plan_machine_services(
            &orch,
            "local",
            &probe_change(Some(MachineSelection::default())),
        )
        .unwrap_err();
        assert!(row().is_empty());

        let summaries = write(&orch, &probe_change(overriding("/opt/probe")), &operator())
            .await
            .unwrap();
        assert_eq!(summaries.len(), 1);
        let held = row().selection(&key, "local").cloned().unwrap();
        assert_eq!(held.override_command(), Some("/opt/probe"));
        assert_eq!(held.set_by.unwrap().kind, SetByKind::Operator);

        let reduction = MachineServiceAuthority::Reduction(ReductionActor::Agent {
            node_uri: "cairn://p/cairn/1/1/builder".to_string(),
        });
        assert_eq!(
            write(&orch, &probe_change(None), &reduction).await.unwrap(),
            ["cleared kit/probe's override on local; it runs the pack's artifact"]
        );
        assert!(row().is_empty());

        write(&orch, &probe_change(overriding("/opt/probe")), &operator())
            .await
            .unwrap();
        crate::config::machine_services::delete_pack_service(&orch, "kit", "probe").unwrap();
        assert!(row().is_empty(), "removing the item clears its overrides");
    }

    fn test_operator() -> ProvenOperator {
        drain_test_operator("device-1", "desktop_operator_credential").unwrap()
    }

    fn probe_change(
        selection: Option<cairn_config::fleet::MachineSelection>,
    ) -> MachineServiceChanges {
        MachineServiceChanges::from([("kit/probe".to_string(), selection)])
    }

    fn overriding(command: &str) -> Option<cairn_config::fleet::MachineSelection> {
        Some(cairn_config::fleet::MachineSelection::overriding(command))
    }

    async fn write(
        orch: &Orchestrator,
        changes: &MachineServiceChanges,
        authority: &MachineServiceAuthority,
    ) -> Result<Vec<String>, String> {
        let plan = plan_machine_services(orch, "local", changes)?;
        set_machine_services(orch, "local", changes, authority, &plan).await
    }

    #[test]
    fn a_change_is_classified_against_the_row_whoever_set_it() {
        use cairn_config::fleet::{MachineSelection, SetBy, SetByKind};
        let artifact = MachineSelection::default();
        let mut attributed = MachineSelection::overriding("/opt/a");
        attributed.set_by = Some(SetBy {
            kind: SetByKind::Operator,
            principal: "op".to_string(),
            node_uri: None,
            approval: None,
            at_unix_ms: 1,
        });
        let a = MachineSelection::overriding("/opt/a");
        let b = MachineSelection::overriding("/opt/b");
        let classify = |wanted, held, fleet| classify_change(wanted, held, fleet, "kit/probe 1.0");
        assert_eq!(
            classify(Some(&artifact), None, false),
            MachineServiceChange::SelectArtifact {
                program: "kit/probe 1.0".to_string()
            }
        );
        assert_eq!(
            classify(Some(&a), None, false),
            MachineServiceChange::SelectOverride {
                command: "/opt/a".to_string()
            }
        );
        assert_eq!(
            classify(Some(&b), Some(&attributed), false),
            MachineServiceChange::SelectOverride {
                command: "/opt/b".to_string()
            },
            "changing one override to another is a new selection"
        );
        assert_eq!(
            classify(Some(&a), Some(&attributed), false),
            MachineServiceChange::Unchanged,
            "re-sending what runs is unchanged whoever chose it"
        );
        assert_eq!(
            classify(Some(&artifact), Some(&attributed), false),
            MachineServiceChange::ClearOverride {
                command: "/opt/a".to_string()
            }
        );
        assert_eq!(
            classify(None, Some(&attributed), false),
            MachineServiceChange::Unselect
        );
        assert_eq!(
            classify(None, Some(&attributed), true),
            MachineServiceChange::ClearOverride {
                command: "/opt/a".to_string()
            }
        );
        assert_eq!(classify(None, None, false), MachineServiceChange::Unchanged);
        for (change, widens) in [
            (classify(Some(&artifact), None, false), true),
            (classify(Some(&a), None, false), true),
            (classify(Some(&artifact), Some(&attributed), false), false),
            (classify(None, Some(&attributed), false), false),
            (classify(Some(&a), Some(&attributed), false), false),
        ] {
            assert_eq!(change.widens(), widens, "{change:?}");
        }
    }

    #[tokio::test]
    async fn only_an_authority_that_may_widen_selects_and_the_row_names_who_did() {
        use cairn_config::fleet::{SetBy, SetByKind};
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let _resources = install_fleet_pack(&orch.config_dir);
        let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
        let row = || crate::config::settings::load_fleet(&orch.config_dir).machine_services;
        let node = "cairn://p/cairn/6097/1/builder".to_string();
        let reduction = MachineServiceAuthority::Reduction(ReductionActor::Agent {
            node_uri: node.clone(),
        });

        write(&orch, &probe_change(overriding("/opt/probe")), &reduction)
            .await
            .unwrap_err();
        assert!(row().is_empty(), "a refusal writes nothing");

        let approved = MachineServiceAuthority::Approved {
            node_uri: node.clone(),
            approval: "grant-7".to_string(),
        };
        write(&orch, &probe_change(overriding("/opt/probe")), &approved)
            .await
            .unwrap();
        let set_by = row()
            .selection(&key, "local")
            .unwrap()
            .set_by
            .clone()
            .unwrap();
        assert_eq!(set_by.kind, SetByKind::Agent);
        assert_eq!(set_by.node_uri.as_deref(), Some(node.as_str()));
        assert_eq!(set_by.approval.as_deref(), Some("grant-7"));

        write(
            &orch,
            &probe_change(overriding("/opt/probe")),
            &MachineServiceAuthority::Operator(Box::new(test_operator())),
        )
        .await
        .unwrap();
        assert_eq!(
            row().selection(&key, "local").unwrap().set_by.as_ref(),
            Some(&set_by)
        );

        let mut forged = cairn_config::fleet::MachineSelection::overriding("/opt/other");
        forged.set_by = Some(SetBy {
            kind: SetByKind::Operator,
            principal: "me".to_string(),
            node_uri: None,
            approval: None,
            at_unix_ms: 1,
        });
        plan_machine_services(&orch, "local", &probe_change(Some(forged))).unwrap_err();
    }

    #[tokio::test]
    async fn a_plan_that_no_longer_matches_the_row_is_refused() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let _resources = install_fleet_pack(&orch.config_dir);
        let operator = MachineServiceAuthority::Operator(Box::new(test_operator()));
        write(&orch, &probe_change(overriding("/opt/probe")), &operator)
            .await
            .unwrap();
        let clearing = probe_change(None);
        let judged = plan_machine_services(&orch, "local", &clearing).unwrap();
        assert!(!judged.widens());
        write(&orch, &probe_change(overriding("/opt/other")), &operator)
            .await
            .unwrap();
        set_machine_services(
            &orch,
            "local",
            &clearing,
            &MachineServiceAuthority::Reduction(ReductionActor::Agent {
                node_uri: "cairn://p/cairn/1/1/builder".to_string(),
            }),
            &judged,
        )
        .await
        .unwrap_err();
        let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
        assert_eq!(
            crate::config::settings::load_fleet(&orch.config_dir)
                .machine_services
                .selection(&key, "local")
                .and_then(|selection| selection.override_command().map(str::to_string)),
            Some("/opt/other".to_string())
        );
    }

    #[tokio::test]
    async fn an_override_an_agent_could_rewrite_is_refused_by_name_whoever_asks() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        let _resources = install_fleet_pack(&orch.config_dir);
        let home = cairn_common::paths::cairn_home();
        let at = |rest: &str| home.join(rest).to_string_lossy().into_owned();
        let temp_dir = std::env::temp_dir().join("probe");
        let cases = [
            (at("worktrees/cairn-1/bin/probe"), "a worktree"),
            (at("build-slots/cairn/slot-1/probe"), "a build cell"),
            (
                at("tmp/n922831e5cd6/tree/probe"),
                "a node scratch or residence",
            ),
            (at("tmp/c94c5a8dd531/probe"), "a build cell's scratch"),
            (at("scratch/cairn.1.1.builder/probe"), "a node scratch"),
            (
                temp_dir.to_string_lossy().into_owned(),
                "a temp directory ($TMPDIR)",
            ),
            (
                "/var/folders/k1/xyz/T/probe".to_string(),
                "a temp directory ($TMPDIR)",
            ),
            ("/tmp/probe".to_string(), "a temp directory ($TMPDIR)"),
            (
                "/home/dev/.cairn-exec/build-slots/cairn/slot-2/probe".to_string(),
                "a build cell",
            ),
        ];
        for authority in [
            MachineServiceAuthority::Operator(Box::new(test_operator())),
            MachineServiceAuthority::Approved {
                node_uri: "cairn://p/cairn/1/1/builder".to_string(),
                approval: "grant-1".to_string(),
            },
        ] {
            for (path, place) in &cases {
                let error = write(&orch, &probe_change(overriding(path)), &authority)
                    .await
                    .unwrap_err();
                assert!(
                    error.starts_with(&format!(
                        "Refused: {path} is inside {place}, which agents can write"
                    )),
                    "{path}: {error}"
                );
            }
        }
        assert!(crate::config::settings::load_fleet(&orch.config_dir)
            .machine_services
            .is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_roots_real_target_is_held_by_that_root() {
        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real-app");
        std::fs::create_dir_all(real.join("bin")).unwrap();
        let alias = temp.path().join("alias-app");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let target = real
            .canonicalize()
            .unwrap()
            .join("bin/service")
            .to_string_lossy()
            .into_owned();
        let spellings = [target.clone(), target];
        let roots = vec![(
            alias.to_string_lossy().into_owned(),
            "a project checkout".to_string(),
        )];
        assert_eq!(
            place_holding(&spellings, roots, true, false).as_deref(),
            Some("a project checkout")
        );
        assert_ne!(
            place_holding(&spellings, Vec::new(), true, false).as_deref(),
            Some("a project checkout")
        );
    }

    fn plan_on(
        target: Option<&'static str>,
        fleet: bool,
        change: MachineServiceChange,
    ) -> MachineServicePlan {
        let key: cairn_config::fleet::MachineServiceKey = "kit/probe".parse().unwrap();
        MachineServicePlan {
            executor_id: "exec".to_string(),
            device_id: "device".to_string(),
            machine: "lab".to_string(),
            target,
            fleet_keys: if fleet {
                std::collections::BTreeSet::from([key.clone()])
            } else {
                Default::default()
            },
            changes: vec![(key, change)],
        }
    }

    #[test]
    fn the_card_says_what_runs_where_and_what_it_can_read() {
        let command = MachineServiceChange::SelectOverride {
            command: "/opt/probe".to_string(),
        };
        let mac = plan_on(Some("aarch64-apple-darwin"), false, command.clone()).card_summary();
        assert!(
            mac.starts_with("select kit/probe on lab, running /opt/probe."),
            "{mac}"
        );
    }

    #[tokio::test]
    async fn a_machine_service_request_is_bound_to_its_exact_act() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let override_of = |command: &str| {
            plan_on(
                Some("aarch64-apple-darwin"),
                false,
                MachineServiceChange::SelectOverride {
                    command: command.to_string(),
                },
            )
        };
        let shown = machine_service_request(&orch, &override_of("/opt/probe"));
        assert!(shown.requires_act_binding());
        assert_eq!(shown.summary, override_of("/opt/probe").card_summary());
        let approval = cairn_common::authorization::AuthorityConstraintSet::for_approval(
            &shown,
            shown.bind_act().as_ref(),
            cairn_common::authorization::AuthorityLifetimeKind::Session,
        )
        .unwrap();
        assert!(approval.covers(&machine_service_request(&orch, &override_of("/opt/probe"))));
        assert!(!approval.covers(&machine_service_request(&orch, &override_of("/opt/other"))));
        let mut renamed = override_of("/opt/probe");
        renamed.machine = "lab-2".to_string();
        assert!(!approval.covers(&machine_service_request(&orch, &renamed)));
    }

    #[tokio::test]
    async fn publish_only_is_never_patched_in_or_out() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
        set_machine_role(
            &orch,
            crate::fleet::LOCAL_EXECUTOR_NAME,
            crate::fleet::MachineRole::PublishOnly,
        )
        .unwrap_err();
        mutate_fleet(&orch, |config| {
            config.set_machine_role(
                crate::fleet::COLOCATED_EXECUTOR_ID,
                crate::fleet::MachineRole::PublishOnly,
            );
            Ok(())
        })
        .unwrap();
        set_machine_role(
            &orch,
            crate::fleet::LOCAL_EXECUTOR_NAME,
            crate::fleet::MachineRole::General,
        )
        .unwrap_err();
        assert_eq!(
            crate::config::settings::load_fleet(&orch.config_dir)
                .machine_role(crate::fleet::COLOCATED_EXECUTOR_ID),
            crate::fleet::MachineRole::PublishOnly
        );
    }

    #[tokio::test]
    async fn a_role_is_persisted_and_adopted_from_what_was_persisted() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (sender, _executor) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);

        for role in [
            crate::fleet::MachineRole::ExplicitOnly,
            crate::fleet::MachineRole::BuildsOnly,
            crate::fleet::MachineRole::ExplicitOnly,
            crate::fleet::MachineRole::BuildsOnly,
        ] {
            set_machine_role(&orch, crate::fleet::LOCAL_EXECUTOR_NAME, role).unwrap();
            assert_eq!(
                crate::config::settings::load_fleet(&orch.config_dir)
                    .machine_role(crate::fleet::COLOCATED_EXECUTOR_ID),
                role
            );
            assert_eq!(
                orch.fleet
                    .live_machine_role_for_test(crate::fleet::COLOCATED_EXECUTOR_ID),
                Some(role)
            );
        }
        let reloaded = crate::config::settings::load_fleet(&orch.config_dir);
        assert_eq!(
            reloaded.machine_role(crate::fleet::COLOCATED_EXECUTOR_ID),
            crate::fleet::MachineRole::BuildsOnly,
            "the role has to be on disk, or the next runner does not know about it"
        );
        assert_eq!(
            orch.fleet.machine_role(crate::fleet::COLOCATED_EXECUTOR_ID),
            crate::fleet::MachineRole::BuildsOnly
        );
        assert!(
            orch.fleet
                .live_machine_role_for_test(crate::fleet::COLOCATED_EXECUTOR_ID)
                == Some(crate::fleet::MachineRole::BuildsOnly),
            "the attached entry placement reads is restamped"
        );

        set_machine_role(
            &orch,
            crate::fleet::LOCAL_EXECUTOR_NAME,
            crate::fleet::MachineRole::General,
        )
        .unwrap();
        assert!(crate::config::settings::load_fleet(&orch.config_dir)
            .machine_roles
            .is_empty());
        assert_eq!(
            orch.fleet
                .live_machine_role_for_test(crate::fleet::COLOCATED_EXECUTOR_ID),
            Some(crate::fleet::MachineRole::General)
        );
    }

    #[test]
    fn an_enrollment_request_refuses_unknown_keys_and_names_bad_roles() {
        let good = serde_json::from_value::<EnrollmentRequest>(serde_json::json!({
            "host": "sp1.local", "sshUser": "dev", "role": "explicitOnly"
        }))
        .unwrap();
        assert_eq!(good.role, Some(crate::fleet::MachineRole::ExplicitOnly));
        let aliased = serde_json::from_value::<EnrollmentRequest>(serde_json::json!({
            "host": "sp1.local", "ssh_user": "dev", "project_keys": ["CAIRN"]
        }))
        .expect("the snake_case aliases the contract advertises decode");
        assert_eq!(aliased.project_keys, Some(vec!["CAIRN".to_string()]));
        let unknown_kind = serde_json::from_value::<EnrollmentRequest>(serde_json::json!({
            "host": "fedora", "sshUser": "cairn-publish", "role": "publishOnly",
            "publishKinds": ["desktopRelease", "docs"]
        }))
        .expect_err("an unknown publication kind is refused")
        .to_string();
        for kind in cairn_common::executor_protocol::PublicationKind::ALL {
            assert!(unknown_kind.contains(kind.as_str()), "{unknown_kind}");
        }
    }

    #[test]
    fn publish_kinds_resolve_only_for_a_publisher() {
        use crate::fleet::MachineRole;
        use cairn_common::executor_protocol::PublicationKind::DesktopRelease;
        let defaults = declaration_defaults(&request("fedora"), &FleetConfig::default()).unwrap();
        let with = |role: Option<MachineRole>, kinds: Option<Vec<_>>| {
            resolve_role_and_publish_kinds(
                &EnrollmentRequest {
                    role,
                    publish_kinds: kinds,
                    ..request("fedora")
                },
                &defaults,
            )
        };
        assert_eq!(
            with(Some(MachineRole::PublishOnly), Some(vec![DesktopRelease])),
            Ok((MachineRole::PublishOnly, vec![DesktopRelease]))
        );
        assert_eq!(
            with(Some(MachineRole::PublishOnly), None),
            Ok((MachineRole::PublishOnly, Vec::new())),
            "omitted is the default set"
        );
        assert_eq!(
            with(None, Some(vec![DesktopRelease])),
            Err(cairn_config::fleet::PUBLISH_KINDS_NEED_PUBLISH_ONLY.to_string())
        );
        assert!(with(Some(MachineRole::PublishOnly), Some(Vec::new())).is_err());

        let held = RemoteExecutorDeclaration {
            role: MachineRole::PublishOnly,
            publish_kinds: vec![DesktopRelease],
            ..defaults.clone()
        };
        assert_eq!(
            resolve_role_and_publish_kinds(&request("fedora"), &held),
            Ok((MachineRole::PublishOnly, vec![DesktopRelease])),
            "a re-enrolment that names nothing keeps the kinds held"
        );
    }

    #[test]
    fn a_repeated_enrollment_keeps_the_stored_role() {
        let first = declaration_defaults(&request("sp1.local"), &FleetConfig::default()).unwrap();
        assert_eq!(first.role, crate::fleet::MachineRole::General);
        let mut configured = FleetConfig::default();
        configured.remote_executors.insert(
            first.executor_id.clone(),
            RemoteExecutorConfig {
                host: first.host.clone(),
                ssh_user: first.ssh_user.clone(),
                platform: super::super::RemotePlatform::LinuxArm64,
                binary_path: "/home/dev/.local/bin/cairn-exec".into(),
                cairn_home: "/home/dev/.cairn-exec".into(),
                executor_id: first.executor_id.clone(),
                device_id: first.device_id.clone(),
                display_name: first.display_name.clone(),
                project_ids: Vec::new(),
                bootstrapped_at_unix_ms: None,
                legacy_retired_at_unix_ms: None,
                legacy_tunnel_port: None,
                extra_ssh_args: Vec::new(),
            },
        );
        configured.set_machine_role(&first.executor_id, crate::fleet::MachineRole::InferenceOnly);
        let repeated = declaration_defaults(&request("sp1.local"), &configured).unwrap();
        assert_eq!(repeated.role, crate::fleet::MachineRole::InferenceOnly);
    }

    fn request(host: &str) -> EnrollmentRequest {
        EnrollmentRequest {
            host: host.into(),
            ssh_user: "dev".into(),
            ..EnrollmentRequest::default()
        }
    }

    #[test]
    fn a_second_account_on_an_enrolled_host_derives_its_own_identity() {
        let ordinary = declaration_defaults(&request("fedora"), &FleetConfig::default()).unwrap();
        let mut configured = FleetConfig::default();
        configured.remote_executors.insert(
            ordinary.executor_id.clone(),
            RemoteExecutorConfig {
                host: ordinary.host.clone(),
                ssh_user: ordinary.ssh_user.clone(),
                platform: super::super::RemotePlatform::LinuxX86_64,
                binary_path: "/home/dev/.local/bin/cairn-exec".into(),
                cairn_home: "/home/dev/.cairn-exec".into(),
                executor_id: ordinary.executor_id.clone(),
                device_id: ordinary.device_id.clone(),
                display_name: ordinary.display_name.clone(),
                project_ids: Vec::new(),
                bootstrapped_at_unix_ms: None,
                legacy_retired_at_unix_ms: None,
                legacy_tunnel_port: None,
                extra_ssh_args: Vec::new(),
            },
        );
        let publisher = declaration_defaults(
            &EnrollmentRequest {
                ssh_user: "cairn-publish".into(),
                ..request("fedora")
            },
            &configured,
        )
        .unwrap();
        assert_eq!(publisher.executor_id, "cairn-publish-fedora");
        assert_eq!(publisher.ssh_user, "cairn-publish");
        assert_eq!(publisher.cairn_home, None, "derived from its own account");
        assert_eq!(publisher.binary_path, None, "derived from its own account");

        let readd = declaration_defaults(&request("fedora"), &configured).unwrap();
        assert_eq!(readd.executor_id, "fedora", "the same account is a re-add");
    }

    #[test]
    fn repeated_minimal_enrollment_reuses_the_persisted_declaration() {
        let first = declaration_defaults(&request("builder.local"), &FleetConfig::default())
            .expect("initial defaults resolve");
        let mut configured = FleetConfig::default();
        configured.remote_executors.insert(
            first.executor_id.clone(),
            RemoteExecutorConfig {
                host: first.host.clone(),
                ssh_user: first.ssh_user.clone(),
                platform: super::super::RemotePlatform::LinuxX86_64,
                binary_path: "/home/dev/.local/bin/cairn-exec".into(),
                cairn_home: "/home/dev/.cairn-exec".into(),
                executor_id: first.executor_id.clone(),
                device_id: first.device_id.clone(),
                display_name: first.display_name.clone(),
                project_ids: first.project_ids.clone(),
                bootstrapped_at_unix_ms: None,
                legacy_retired_at_unix_ms: None,
                legacy_tunnel_port: None,
                extra_ssh_args: first.extra_ssh_args.clone(),
            },
        );

        let repeated = declaration_defaults(&request("builder.local"), &configured)
            .expect("repeated defaults resolve");

        assert_eq!(first.binary_path, None);
        assert_eq!(
            repeated.binary_path.as_deref(),
            Some("/home/dev/.local/bin/cairn-exec")
        );
    }

    #[test]
    fn finished_operations_are_bounded_and_in_flight_ones_are_never_evicted() {
        let operations = EnrollmentOperations::default();
        let live = operations.start("still-going", "still-going.example", "still-going-id");
        for index in 0..(RETAINED_TERMINAL_OPERATIONS + 4) {
            let name = format!("done-{index}");
            let operation =
                operations.start(&name, &format!("{name}.example"), &format!("{name}-id"));
            operations.record(&operation.id, EnrollmentPhase::Ready, None, None);
        }

        let all = operations.all();
        assert_eq!(
            all.iter().filter(|entry| entry.phase.is_terminal()).count(),
            RETAINED_TERMINAL_OPERATIONS
        );
        assert!(
            all.iter().any(|entry| entry.id == live.id),
            "an unfinished enrollment is never evicted"
        );
        assert_eq!(operations.in_flight().len(), 1);
    }

    #[test]
    fn same_name_enrollments_started_together_stay_distinguishable() {
        let operations = std::sync::Arc::new(EnrollmentOperations::default());
        let first = operations.start("bglab-ub", "bglab-ub.local", "bglab-ub-id");
        let second = operations.start("bglab-ub", "bglab-ub.local", "bglab-ub-id");
        assert_ne!(first.id, second.id);

        operations
            .progress(&second.id)
            .phase(EnrollmentPhase::ProbingHost);

        let recorded = operations.all();
        let first = recorded.iter().find(|e| e.id == first.id).expect("kept");
        let second = recorded.iter().find(|e| e.id == second.id).expect("kept");
        assert_eq!(first.phase, EnrollmentPhase::Queued);
        assert_eq!(
            second.phase,
            EnrollmentPhase::ProbingHost,
            "a progress handle moves its own operation, not the first one sharing a name"
        );
    }

    #[test]
    fn a_failure_that_could_not_roll_back_is_a_different_state_than_one_that_did() {
        let operations = std::sync::Arc::new(EnrollmentOperations::default());
        let clean = operations.start("clean", "clean.invalid", "clean-id");
        let dirty = operations.start("dirty", "dirty.invalid", "dirty-id");
        let handle = |id: &str| operations.progress(id);

        handle(&clean.id).failed("host refused the key", EnrollmentCleanup::Complete);
        handle(&dirty.id).failed(
            "initial enrollment failed; rollback incomplete. Retry Remove.",
            EnrollmentCleanup::Incomplete,
        );

        let recorded = operations.all();
        let clean = recorded.iter().find(|e| e.id == clean.id).expect("kept");
        let dirty = recorded.iter().find(|e| e.id == dirty.id).expect("kept");
        assert_eq!(clean.phase, EnrollmentPhase::Failed);
        assert_eq!(clean.cleanup, EnrollmentCleanup::Complete);
        assert_eq!(dirty.phase, EnrollmentPhase::RetryRemoveRequired);
        assert_eq!(dirty.cleanup, EnrollmentCleanup::Incomplete);
    }

    #[tokio::test]
    async fn removing_a_displayed_bare_failure_clears_every_fleet_projection() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let operations = &orch.fleet.management().operations;
        let operation = operations.start("Build host", "178.156.196.213", "build-host-id");
        operations.record(
            &operation.id,
            EnrollmentPhase::Failed,
            Some("attach failed".into()),
            Some(EnrollmentCleanup::Complete),
        );
        orch.fleet
            .declare_enrolled_remote("build-host-id", "Build host", "linux", "x86_64");

        for reference in ["Build host", "178.156.196.213", "build-host-id"] {
            assert_eq!(
                resolve_executor_reference(&orch, reference).unwrap(),
                "build-host-id"
            );
        }

        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        let result = remove(
            &orch,
            "Build host",
            false,
            &RemovalActor::from(&operator),
            Some("clear-failed-enrollment"),
        )
        .await
        .unwrap();

        assert_eq!(result.result.display_name, "Build host");
        assert!(result.result.config.is_none());
        assert!(operations.all().is_empty());
        assert!(orch.fleet.unattached_enrolled_remotes().is_empty());
        assert!(resolve_executor_reference(&orch, "Build host").is_err());
    }

    fn after_the_window(operations: &EnrollmentOperations) {
        operations.reap_at(
            std::time::Instant::now()
                + ENROLLMENT_OPERATION_ABANDONED_AFTER
                + std::time::Duration::from_secs(1),
        );
    }

    #[test]
    fn an_operation_older_than_the_abandonment_window_is_reaped() {
        let operations = std::sync::Arc::new(EnrollmentOperations::default());
        let stranded = operations.start("sp1", "sp1.local", "sp1-id");
        operations
            .progress(&stranded.id)
            .phase(EnrollmentPhase::AwaitingFirstDial);
        std::thread::sleep(std::time::Duration::from_millis(50));
        let live = operations.start("sp2", "sp2.local", "sp2-id");
        assert_eq!(
            operations.in_flight().len(),
            2,
            "inside the window both are live"
        );

        let stranded_started = operations.entries.lock().unwrap()[0].started;
        operations.reap_at(
            stranded_started
                + ENROLLMENT_OPERATION_ABANDONED_AFTER
                + std::time::Duration::from_millis(25),
        );
        assert_eq!(
            operations
                .in_flight()
                .iter()
                .map(|op| op.id.as_str())
                .collect::<Vec<_>>(),
            [live.id.as_str()],
            "only the young operation is still in flight"
        );
        let reaped = operations.latest_for("sp1").unwrap();
        assert_eq!(reaped.phase, EnrollmentPhase::Failed);
        assert_eq!(reaped.cleanup, EnrollmentCleanup::NotApplicable);
    }

    #[test]
    fn a_terminal_operation_is_never_moved_again() {
        let operations = std::sync::Arc::new(EnrollmentOperations::default());
        let finished = operations.start("sp1", "sp1.local", "sp1-id");
        let progress = operations.progress(&finished.id);
        progress.failed("refused", EnrollmentCleanup::Complete);

        progress.phase(EnrollmentPhase::AwaitingFirstDial);
        progress.phase(EnrollmentPhase::Ready);

        let recorded = operations.latest_for("sp1").unwrap();
        assert_eq!(recorded.phase, EnrollmentPhase::Failed);
        assert_eq!(recorded.diagnostic.as_deref(), Some("refused"));
    }

    #[tokio::test]
    async fn an_abandoned_enrollment_of_an_unconfigured_machine_is_removable() {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let operations = orch.fleet.management().operations.clone();
        let operation = operations.start("sp2", "sp2.local", "sp2-id");
        orch.fleet
            .declare_enrolled_remote("sp2-id", "sp2", "linux", "x86_64");

        let operator = drain_test_operator("operator", "desktop_operator_credential").unwrap();
        let actor = RemovalActor::from(&operator);
        remove(
            &orch,
            "sp2",
            false,
            &actor,
            Some("clear-abandoned-enrollment"),
        )
        .await
        .expect_err("a live enrollment is not dismissed");
        assert!(!operations.all()[0].phase.is_terminal());
        assert_eq!(operations.all()[0].id, operation.id);

        after_the_window(&operations);
        remove(
            &orch,
            "sp2",
            false,
            &actor,
            Some("clear-abandoned-enrollment"),
        )
        .await
        .expect("an abandoned enrollment is dismissed");
        assert!(operations.all().is_empty());
        assert!(orch.fleet.unattached_enrolled_remotes().is_empty());
    }

    #[test]
    fn every_kind_of_occupancy_refuses_removal_on_its_own() {
        for occupancy in [
            ExecutorOccupancy {
                running: 1,
                ..ExecutorOccupancy::default()
            },
            ExecutorOccupancy {
                queued: 1,
                ..ExecutorOccupancy::default()
            },
            ExecutorOccupancy {
                resident_cells: 1,
                ..ExecutorOccupancy::default()
            },
            ExecutorOccupancy {
                resident_processes: 1,
                ..ExecutorOccupancy::default()
            },
        ] {
            let reading = OccupancyReading {
                occupancy,
                silence_ms: None,
            };
            removal_refusal(reading, "bglab-ub", false)
                .err()
                .unwrap_or_else(|| panic!("{occupancy:?} must refuse removal"));
        }
    }

    #[test]
    fn an_empty_machine_may_be_removed() {
        assert!(removal_refusal(OccupancyReading::default(), "bglab-ub", false).is_ok());
    }

    #[test]
    fn a_fossil_occupancy_is_refused_as_history_and_never_by_pointing_at_drain() {
        removal_refusal(
            OccupancyReading {
                occupancy: ExecutorOccupancy {
                    resident_cells: 4,
                    resident_processes: 1,
                    ..ExecutorOccupancy::default()
                },
                silence_ms: Some(15 * 60 * 1_000),
            },
            "bglab-sp1",
            false,
        )
        .expect_err("a non-empty reading still refuses by default");
    }

    #[test]
    #[allow(clippy::single_element_loop)]
    fn an_acknowledged_removal_crosses_any_occupancy() {
        let occupancy = ExecutorOccupancy {
            running: 2,
            queued: 1,
            resident_cells: 5,
            resident_processes: 1,
        };
        for silence_ms in [None] {
            assert!(removal_refusal(
                OccupancyReading {
                    occupancy,
                    silence_ms
                },
                "bglab-sp1",
                true
            )
            .is_ok());
        }
    }

    #[test]
    fn a_build_root_is_validated_and_marked() {
        use cairn_common::executor_paths::{read_build_root_marker, write_build_root_marker};
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("home").join(".cairn");
        std::fs::create_dir_all(&home).unwrap();
        let volume = temp.path().join("Volumes").join("Builds");

        super::prepare_build_root(&volume, &home).unwrap_err();
        assert!(!volume.exists(), "nothing is created in a volume's place");
        super::prepare_build_root(std::path::Path::new("Builds"), &home).unwrap_err();
        let inside = home.join("elsewhere");
        std::fs::create_dir_all(&inside).unwrap();
        super::prepare_build_root(&inside, &home).unwrap_err();
        super::prepare_build_root(temp.path(), &home).unwrap_err();

        std::fs::create_dir_all(&volume).unwrap();
        let fresh = super::prepare_build_root(&volume, &home).unwrap();
        assert_eq!(read_build_root_marker(&volume).unwrap(), fresh.id);
        assert!(!fresh.id.is_empty());

        write_build_root_marker(&volume, "this-drive").unwrap();
        let adopted = super::prepare_build_root(&volume, &home).unwrap();
        assert_eq!(adopted.id, "this-drive");
        assert_eq!(adopted.path, std::fs::canonicalize(&volume).unwrap());
    }
}
