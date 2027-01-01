use super::*;
use cairn_config::drain::RemovalApplication;
use cairn_config::fleet::FleetConfig;
use cairn_db::storage::RowExt;
use cairn_uri::normalize_executor_name;
use std::collections::BTreeSet;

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
    pub role: Option<cairn_config::fleet::MachineRole>,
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

pub(super) fn derive_executor_id(request: &EnrollmentRequest, configured: &FleetConfig) -> String {
    let mut derived_executor_id = safe_executor_id(&request.host);
    if configured
        .remote_executors
        .get(&derived_executor_id)
        .is_some_and(|existing| {
            existing
                .ssh_user
                .as_deref()
                .is_none_or(|user| !user.eq_ignore_ascii_case(&request.ssh_user))
        })
    {
        derived_executor_id = safe_executor_id(&format!("{}-{}", request.ssh_user, request.host));
    }
    derived_executor_id
}

pub(super) fn derive_device_id(executor_id: &str) -> String {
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
        let existing = existing.ssh_machine()?;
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
        role: cairn_config::fleet::MachineRole::General,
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

pub(super) fn dot(character: char) -> bool {
    character == '.'
}

pub async fn resolve_project_ids(
    orch: &dyn ManagementHost,
    keys: &[String],
) -> Result<Vec<String>, String> {
    let mut project_ids = Vec::new();
    for key in keys {
        let mut matches = Vec::new();
        for db in orch.databases().all_dbs().await {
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

pub(super) async fn declare_against(
    orch: &dyn ManagementHost,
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
        cairn_config::fleet::MachineRole,
        Vec<cairn_common::executor_protocol::PublicationKind>,
    ),
    String,
> {
    let role = request.role.unwrap_or(defaults.role);
    let publish_kinds = match &request.publish_kinds {
        None if role == cairn_config::fleet::MachineRole::PublishOnly => {
            defaults.publish_kinds.clone()
        }
        None => Vec::new(),
        Some(_) if role != cairn_config::fleet::MachineRole::PublishOnly => {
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
    orch: &dyn ManagementHost,
    request: EnrollmentRequest,
) -> Result<EnrollmentStarted, String> {
    let configured = cairn_config::settings::load_fleet(orch.config_dir());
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

pub(super) fn declared_name(declaration: &RemoteExecutorDeclaration) -> String {
    normalize_executor_name(&declaration.display_name)
        .unwrap_or_else(|| declaration.display_name.clone())
}

pub async fn judge_enrollment(
    orch: &dyn ManagementHost,
    request: EnrollmentRequest,
) -> Result<JudgedEnrollment, String> {
    let saved = cairn_config::settings::read_fleet_strict(orch.config_dir())?;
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
    orch: &dyn ManagementHost,
    judged: JudgedEnrollment,
) -> Result<EnrollmentStarted, String> {
    start_enrollment(orch, judged.declaration, Some(judged.standing))
}

pub fn enrollment_scope(
    orch: &dyn ManagementHost,
    declaration: &RemoteExecutorDeclaration,
) -> cairn_common::authorization::AuthorityScope {
    use cairn_common::authorization::{AuthorityAction, AuthorityPlace, AuthorityScope};
    AuthorityScope::new(
        AuthorityPlace::SshHost {
            runner_device_id: orch.runner_device_id(),
            host: declaration.host.clone(),
            ssh_user: declaration.ssh_user.clone(),
        },
        AuthorityAction::Enroll,
    )
}

pub async fn enrollment_authority_request(
    orch: &dyn ManagementHost,
    judged: &JudgedEnrollment,
) -> Result<cairn_common::authorization::AuthorityRequest, String> {
    use cairn_common::authorization::{ActDigest, AuthorityMutation, AuthorityRequest};
    let declaration = &judged.declaration;
    let projects = project_keys(orch, &declaration.project_ids).await?;
    let runner = orch.runner_device_id();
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

pub(super) async fn project_keys(
    orch: &dyn ManagementHost,
    ids: &[String],
) -> Result<Vec<String>, String> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut keys = std::collections::HashMap::new();
    for db in orch.databases().all_dbs().await {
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

pub(super) fn enrollment_summary(judged: &JudgedEnrollment, projects: &[String]) -> String {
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
    if declaration.role != cairn_config::fleet::MachineRole::General {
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

pub(super) fn start_enrollment(
    orch: &dyn ManagementHost,
    declaration: RemoteExecutorDeclaration,
    judged: Option<EnrollmentStanding>,
) -> Result<EnrollmentStarted, String> {
    let name = declared_name(&declaration);
    let management = orch.fleet().management();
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
    let emitter = orch.services().emitter.clone();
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
    let _ = orch.services().emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    Ok(started)
}

pub const ENROLLMENT_CHANGED_EVENT: &str = "executor-enrollment-changed";

pub async fn rename(
    orch: &dyn ManagementHost,
    reference: &str,
    new_name: &str,
) -> Result<RemoteExecutorMutationResult, String> {
    let (result, _, _) = rename_enrolled(orch, reference, new_name).await?;
    Ok(result)
}

pub(super) async fn rename_enrolled(
    orch: &dyn ManagementHost,
    reference: &str,
    new_name: &str,
) -> Result<(RemoteExecutorMutationResult, String, String), String> {
    let executor_id = resolve_executor_reference(orch, reference)?;
    let old_name = public_name(orch, &executor_id);
    let result = orch
        .fleet()
        .management()
        .lifecycle()?
        .rename(&executor_id, new_name)
        .await?;
    let canonical_name = public_name(orch, &executor_id);
    let _ = orch.services().emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    Ok((result, old_name, canonical_name))
}

pub async fn rename_with_check_warnings(
    orch: &dyn ManagementHost,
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

pub(super) async fn stale_check_pins(
    orch: &dyn ManagementHost,
    old_name: &str,
) -> BTreeSet<(String, String)> {
    let mut pins = BTreeSet::new();
    for db in orch.databases().all_dbs().await {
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
            let pinned = match orch.pinned_check_executors(&id).await {
                Ok(pinned) => pinned,
                Err(error) => {
                    log::debug!("Cannot inspect {key} check pins after executor rename: {error}");
                    continue;
                }
            };
            for (suite, pin) in pinned {
                if executor_names_match(&pin, old_name) {
                    pins.insert((key.clone(), suite));
                }
            }
        }
    }
    pins
}

pub async fn remove(
    orch: &dyn ManagementHost,
    reference: &str,
    acknowledged: bool,
    actor: &RemovalActor,
    operation_id: Option<&str>,
) -> Result<RemovalOutcome, String> {
    let operation_id = operation_id.filter(|id| !id.trim().is_empty())
        .ok_or_else(|| "removal requires a caller-retained operationId; reuse it with the stable executor ID after an ambiguous failure".to_string())?
        .to_owned();
    let install_id = orch.runner_device_id().to_string();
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
    let _no_lease_transitions = crate::leases::hold_transitions().await;
    refuse_removal_while_leased(orch, &executor_id, &name)?;
    refuse_removal_while_occupied(orch, &executor_id, &name, acknowledged)?;
    let configured = mutate_fleet(orch, |config| {
        Ok(config.remote_executors.contains_key(&executor_id))
    })?;
    let attached = orch.fleet().has_attached_executor(&executor_id);
    if !configured && !attached {
        let operation = orch
            .fleet()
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
        orch.fleet()
            .management()
            .operations()
            .forget_identity(&executor_id);
        orch.fleet().forget_enrolled_remote(&executor_id);
        let _ = orch.services().emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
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
        .fleet()
        .management()
        .lifecycle()?
        .remove(&executor_id, acknowledged, &removal)
        .await?;
    orch.fleet()
        .management()
        .operations()
        .forget_identity(&executor_id);
    let _ = orch.services().emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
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
