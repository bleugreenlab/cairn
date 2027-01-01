use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Mutex, OnceLock};

use async_trait::async_trait;
use cairn_common::executor_protocol::{executor_names_match, RemotePlatform};
use cairn_common::identity::PrincipalRef;
use cairn_config::fleet::{
    EnrollmentStanding, RemoteExecutorConfig, RemoteExecutorDeclaration, SshMachine,
};
use serde::{Deserialize, Serialize};

use crate::node_provision::{NodeCheck, NodeOptions};
use crate::unix_time_ms;

pub mod box_admission;
mod drains;
mod enrollment;
mod executors;
mod host;
mod lease;
pub mod node;
mod placement;
mod roles;
mod service_paths;
mod service_selection;

pub use drains::*;
pub use enrollment::*;
pub use executors::*;
pub use host::ManagementHost;
pub use lease::*;
pub use placement::*;
pub use roles::*;
pub use service_paths::*;
pub use service_selection::*;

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cairn_home: Option<String>,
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
        match config.ssh_machine() {
            Ok(machine) => Self::after_ssh_removal(&machine),
            Err(no_route) => Self::after_routeless_removal(config, &no_route),
        }
    }

    fn after_routeless_removal(config: &RemoteExecutorConfig, no_route: &str) -> Self {
        Self {
            binary_path: None,
            cairn_home: None,
            service: format!(
                "the systemd user unit {}",
                cairn_common::service::EXECUTOR_UNIT
            ),
            summary: format!(
                "{} still holds its executor and credential, and {no_route}. The executor removes them itself the next time it dials in and is refused as revoked. If the machine never comes back, erase it.",
                config.display_name
            ),
            retained_registration: None,
            manual_steps: vec![
                "At the machine's own console, as the executor account, run cairn-exec service uninstall --config <executor-config>.".into(),
                "Verify the executor is stopped, then remove its Cairn home, including its stored credential.".into(),
            ],
        }
    }

    fn after_ssh_removal(config: &SshMachine) -> Self {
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
            binary_path: Some(config.binary_path.clone()),
            cairn_home: Some(config.cairn_home.clone()),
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
    // WHY: an add can wait on the machine's lock while another enrollment or a removal finishes,
    // so the implementation compares `judged` with the saved fleet under that lock, before it
    // connects. The operator's own enrollments pass None.
    async fn add(
        &self,
        declaration: RemoteExecutorDeclaration,
        judged: Option<EnrollmentStanding>,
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

    // WHY: refuses an executor ID held by any entry other than this same setup's own.
    async fn register_box(&self, _config: RemoteExecutorConfig) -> Result<(), String> {
        Err("this host cannot register a box".into())
    }

    async fn rename(
        &self,
        executor_id: &str,
        new_name: &str,
    ) -> Result<RemoteExecutorMutationResult, String>;

    async fn check_node(
        &self,
        executor_id: &str,
        options: &NodeOptions,
        as_root: bool,
    ) -> Result<NodeCheck, String>;

    async fn provision_node(
        &self,
        executor_id: &str,
        options: &NodeOptions,
        principal: &PrincipalRef,
        progress: &EnrollmentProgress,
    ) -> Result<String, String>;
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
    CheckingNodeProfile,
    AwaitingIdle,
    ApplyingNodeProfile,
    RestartingExecutor,
    VerifyingNodeProfile,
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
            Self::CheckingNodeProfile => "checking the host and the route to root on it",
            Self::AwaitingIdle => "draining, waiting for running work to finish",
            Self::ApplyingNodeProfile => "applying the dedicated-node profile as root",
            Self::RestartingExecutor => "restarting the executor",
            Self::VerifyingNodeProfile => "waiting for new measurements from the machine",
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OperationKind {
    #[default]
    Enrollment,
    NodeProfile,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnrollmentOperation {
    pub id: String,
    #[serde(default)]
    pub kind: OperationKind,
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

    pub fn finished(&self, account: impl Into<String>) {
        self.operations
            .record(&self.id, EnrollmentPhase::Ready, Some(account.into()), None);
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
        self.start_kind(OperationKind::Enrollment, name, host, executor_id)
    }

    pub fn start_kind(
        &self,
        kind: OperationKind,
        name: &str,
        host: &str,
        executor_id: &str,
    ) -> EnrollmentOperation {
        static SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let now = unix_time_ms();
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let operation = EnrollmentOperation {
            id: format!("enroll-{now}-{sequence}-{name}"),
            kind,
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

    #[cfg(any(test, feature = "test-utils"))]
    pub fn reap_at(&self, now: std::time::Instant) {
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
            .filter(|entry| entry.kind == OperationKind::Enrollment && !entry.phase.is_terminal())
            .cloned()
            .collect()
    }

    pub fn latest_for(&self, name: &str) -> Option<EnrollmentOperation> {
        self.latest_of(OperationKind::Enrollment, name)
    }

    pub fn latest_of(&self, kind: OperationKind, name: &str) -> Option<EnrollmentOperation> {
        self.current()
            .iter()
            .rfind(|entry| entry.kind == kind && executor_names_match(&entry.name, name))
            .cloned()
    }

    pub fn forget_identity(&self, reference: &str) -> Vec<EnrollmentOperation> {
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

    pub fn lifecycle(&self) -> Result<&std::sync::Arc<dyn RemoteExecutorLifecycle>, String> {
        self.lifecycle
            .get()
            .ok_or_else(|| "remote executors are unavailable on this host".to_string())
    }

    pub fn operations(&self) -> &std::sync::Arc<EnrollmentOperations> {
        &self.operations
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
