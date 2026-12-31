use crate::fleet::*;
use std::collections::BTreeSet;

use cairn_common::executor_protocol::{
    executor_names_match, ExecutorRuntimePolicy, RemotePlatform,
};
pub use cairn_config::drain::RemovalApplication;
pub use cairn_config::fleet::EnrollmentStanding;
use cairn_db::storage::RowExt;
use cairn_uri::normalize_executor_name;
use serde::{Deserialize, Serialize};

use super::{FleetConfig, RemoteExecutorDeclaration};
use crate::orchestrator::Orchestrator;
use cairn_fleet::unix_time_ms;

pub mod node;

pub use cairn_fleet::management::{
    EnrollmentCleanup, EnrollmentOperation, EnrollmentOperations, EnrollmentPhase,
    EnrollmentProgress, ExecutorManagementState, LeftOnHost, OperationKind,
    RemoteExecutorLifecycle, RemoteExecutorMutationResult, ENROLLMENT_OPERATION_ABANDONED_AFTER,
};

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

pub(crate) trait ManagementFleetInternal {
    fn management_occupancy(&self, executor_id: &str, now: u64) -> OccupancyReading;
    fn attached_executor_id(&self, reference: &str) -> Option<String>;
    fn attached_executor_names(&self) -> Vec<String>;
    fn has_attached_executor(&self, executor_id: &str) -> bool;
    fn attached_executor_device_id(&self, executor_id: &str) -> Option<String>;
    fn attached_executor_platform(&self, name: &str) -> Option<RemotePlatform>;
}

impl ManagementFleetInternal for Fleet {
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

    fn has_attached_executor(&self, executor_id: &str) -> bool {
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
    let operations = orch.fleet.management().operations().all();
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

fn derive_executor_id(request: &EnrollmentRequest, configured: &FleetConfig) -> String {
    let mut derived_executor_id = safe_executor_id(&request.host);
    if configured
        .remote_executors
        .get(&derived_executor_id)
        .is_some_and(|existing| !existing.ssh_user.eq_ignore_ascii_case(&request.ssh_user))
    {
        derived_executor_id = safe_executor_id(&format!("{}-{}", request.ssh_user, request.host));
    }
    derived_executor_id
}

fn derive_device_id(executor_id: &str) -> String {
    format!("{executor_id}-device")
}

pub fn declaration_defaults(
    request: &EnrollmentRequest,
    configured: &FleetConfig,
) -> Result<RemoteExecutorDeclaration, String> {
    let derived_executor_id = derive_executor_id(request, configured);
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
        device_id: derive_device_id(&executor_id),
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

async fn declare_against(
    orch: &Orchestrator,
    request: EnrollmentRequest,
    configured: &FleetConfig,
) -> Result<RemoteExecutorDeclaration, String> {
    let defaults = declaration_defaults(&request, configured)?;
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

#[doc(hidden)]
pub fn resolve_role_and_publish_kinds(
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
    let configured = crate::config::settings::load_fleet(&orch.config_dir);
    let declaration = declare_against(orch, request, &configured).await?;
    start_enrollment(orch, declaration, None)
}

#[derive(Debug, Clone)]
pub struct JudgedEnrollment {
    pub declaration: RemoteExecutorDeclaration,
    pub standing: EnrollmentStanding,
    pub derived_executor_id: String,
}

impl JudgedEnrollment {
    pub fn name(&self) -> String {
        declared_name(&self.declaration)
    }
}

fn declared_name(declaration: &RemoteExecutorDeclaration) -> String {
    normalize_executor_name(&declaration.display_name)
        .unwrap_or_else(|| declaration.display_name.clone())
}

pub async fn judge_enrollment(
    orch: &Orchestrator,
    request: EnrollmentRequest,
) -> Result<JudgedEnrollment, String> {
    let saved = crate::config::settings::read_fleet_strict(&orch.config_dir)?;
    let derived_executor_id = derive_executor_id(&request, &saved);
    let declaration = declare_against(orch, request, &saved).await?;
    let standing = saved.judge_enrollment(&declaration)?;
    Ok(JudgedEnrollment {
        declaration,
        standing,
        derived_executor_id,
    })
}

pub fn enroll_judged(
    orch: &Orchestrator,
    judged: JudgedEnrollment,
) -> Result<EnrollmentStarted, String> {
    start_enrollment(orch, judged.declaration, Some(judged.standing))
}

pub fn enrollment_scope(
    orch: &Orchestrator,
    declaration: &RemoteExecutorDeclaration,
) -> cairn_common::authorization::AuthorityScope {
    use cairn_common::authorization::{AuthorityAction, AuthorityPlace, AuthorityScope};
    AuthorityScope::new(
        AuthorityPlace::SshHost {
            runner_device_id: orch.anon_device_manager.device_id(),
            host: declaration.host.clone(),
            ssh_user: declaration.ssh_user.clone(),
        },
        AuthorityAction::Enroll,
    )
}

pub async fn enrollment_authority_request(
    orch: &Orchestrator,
    judged: &JudgedEnrollment,
) -> Result<cairn_common::authorization::AuthorityRequest, String> {
    use cairn_common::authorization::{ActDigest, AuthorityMutation, AuthorityRequest};
    let declaration = &judged.declaration;
    let projects = project_keys(orch, &declaration.project_ids).await?;
    let runner = orch.anon_device_manager.device_id();
    let declared = serde_json::to_string(declaration).map_err(|error| error.to_string())?;
    let act = ActDigest::of("executor.enrollment", |encoder| {
        encoder.field("runner", &runner);
        encoder.field("declaration", &declared);
        encoder.field("beside", &judged.standing.beside.len().to_string());
        for (index, held) in judged.standing.beside.iter().enumerate() {
            encoder.field(&format!("beside[{index}]"), held);
        }
    });
    Ok(AuthorityRequest::new(
        enrollment_scope(orch, declaration),
        AuthorityMutation::Create,
        enrollment_summary(judged, &projects),
    )
    .with_act(act))
}

async fn project_keys(orch: &Orchestrator, ids: &[String]) -> Result<Vec<String>, String> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut keys = std::collections::HashMap::new();
    for db in orch.db.all_dbs().await {
        for project in cairn_core_base::projects::crud::list_db(&db)
            .await
            .map_err(|error| error.to_string())?
        {
            keys.insert(project.id, project.key);
        }
    }
    ids.iter()
        .map(|id| {
            keys.get(id)
                .cloned()
                .ok_or_else(|| format!("project {id} is not on this runner"))
        })
        .collect()
}

fn enrollment_summary(judged: &JudgedEnrollment, projects: &[String]) -> String {
    let declaration = &judged.declaration;
    let serves = if projects.is_empty() {
        "every project, including ones added later".to_string()
    } else {
        format!(
            "{} {}",
            if projects.len() == 1 {
                "only the project"
            } else {
                "only the projects"
            },
            projects.join(", ")
        )
    };
    let mut summary = format!(
        "enroll the account \"{}\" at {} as the new executor {}, serving {serves}. Cairn signs in with its own account's SSH keys and installs its executor there, and the machine then receives those projects' code and commands.",
        declaration.ssh_user,
        declaration.host,
        declared_name(declaration),
    );
    if declaration.role != crate::fleet::MachineRole::General {
        summary.push_str(&format!(
            " Its role is {}: it {}.",
            declaration.role.label(),
            declaration.role.describe_accepted()
        ));
    }
    if !declaration.publish_kinds.is_empty() {
        let kinds = declaration
            .publish_kinds
            .iter()
            .map(|kind| kind.as_str())
            .collect::<Vec<_>>();
        summary.push_str(&format!(" It publishes {}.", kinds.join(", ")));
    }
    for (what, path) in [
        ("binary", &declaration.binary_path),
        ("home", &declaration.cairn_home),
    ] {
        if let Some(path) = path {
            summary.push_str(&format!(" Its {what} goes at {path:?}."));
        }
    }
    if declaration.executor_id != judged.derived_executor_id {
        summary.push_str(&format!(" Its executor ID is {}.", declaration.executor_id));
    }
    if declaration.device_id != derive_device_id(&declaration.executor_id) {
        summary.push_str(&format!(" Its device ID is {:?}.", declaration.device_id));
    }
    if !declaration.extra_ssh_args.is_empty() {
        summary.push_str(&format!(
            " Cairn passes {} to ssh.",
            declaration.extra_ssh_args.join(" ")
        ));
    }
    summary.push_str(
        " The address is as the agent gave it; which machine answers there is not verified.",
    );
    summary
}

fn start_enrollment(
    orch: &Orchestrator,
    declaration: RemoteExecutorDeclaration,
    judged: Option<EnrollmentStanding>,
) -> Result<EnrollmentStarted, String> {
    let name = declared_name(&declaration);
    let management = orch.fleet.management();
    let lifecycle = management.lifecycle()?.clone();
    let operation =
        management
            .operations()
            .start(&name, &declaration.host, &declaration.executor_id);
    let progress = management.operations().progress(&operation.id);
    let started = EnrollmentStarted {
        operation_id: operation.id.clone(),
        name: operation.name.clone(),
        uri: operation.uri.clone(),
    };
    let emitter = orch.services.emitter.clone();
    cairn_common::task::spawn(async move {
        let outcome = lifecycle.add(declaration, judged, progress.clone()).await;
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
            .operations()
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
            .operations()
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
        .operations()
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
    let mut changes = Vec::new();
    for machine in orch.fleet.attached_machines(unix_time_ms()) {
        let executor_id = machine.identity.executor_id;
        let generation = machine.generation;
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

#[doc(hidden)]
pub async fn apply_profile_runtime_policy(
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
impl From<&ThreadDrainActor> for RemovalActor {
    fn from(actor: &ThreadDrainActor) -> Self {
        Self {
            principal: actor.principal.clone(),
            provenance: "authenticated thread run; no operator clear authority".into(),
            operator: false,
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
impl ProvenOperator {
    pub fn principal_for_test(&self) -> &cairn_common::identity::PrincipalRef {
        &self.principal
    }

    pub fn provenance_for_test(&self) -> &str {
        &self.provenance
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
impl RemovalActor {
    pub fn without_clear_authority_for_test(
        principal: cairn_common::identity::PrincipalRef,
        provenance: &str,
    ) -> Self {
        Self {
            principal,
            provenance: provenance.into(),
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
    if !matches!(
        request.origin,
        None | Some(cairn_common::protocol::DispatchOrigin::RunCredential)
    ) || request.run_id.as_deref().is_none_or(str::is_empty)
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

#[doc(hidden)]
pub async fn owning_drain_thread(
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

#[doc(hidden)]
pub fn drain_timestamp_ms(seconds: i64) -> Result<i64, String> {
    seconds
        .checked_mul(1_000)
        .filter(|value| *value >= 0)
        .ok_or_else(|| "drain timestamp is outside the supported Unix millisecond range".into())
}

#[doc(hidden)]
pub fn drain_reason(reason: Option<&str>) -> Result<&str, String> {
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

#[doc(hidden)]
pub async fn settle_moot_lift_requests(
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
    crate::fleet::unfenced::forget(orch, executor_id);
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

#[doc(hidden)]
pub fn prepare_build_root(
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
    Reduction { node_uri: String },
}

impl MachineServiceAuthority {
    fn may_widen(&self) -> bool {
        !matches!(self, Self::Reduction { .. })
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
            Self::Reduction { node_uri } => SetBy {
                kind: SetByKind::Agent,
                principal: node_uri.clone(),
                node_uri: Some(node_uri.clone()),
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

#[doc(hidden)]
pub fn classify_change(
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

#[doc(hidden)]
pub fn place_holding(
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
