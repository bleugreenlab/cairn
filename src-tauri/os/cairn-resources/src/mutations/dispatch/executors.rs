use super::super::build_failure;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_fleet::handle::AssignmentsFleetInternal as _;
#[cfg(test)]
use cairn_fleet::handle::ListenerFleetExt as _;
use cairn_fleet::management;
use cairn_fleet::management::node::{self, NodeAuthority};
use cairn_fleet::node_provision::NodeOptions;
use cairn_uri::CairnResource;

// WHY: host, identity, paths, tunnel and project membership have no safe reconnect
// lifecycle, so they are deliberately not writable here.
#[derive(serde::Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ConfigureRequest {
    #[serde(alias = "new_name")]
    new_name: Option<String>,
    #[serde(alias = "runtime_policy")]
    runtime_policy: Option<cairn_common::executor_protocol::ExecutorRuntimePolicy>,
    draining: Option<bool>,
    reason: Option<String>,
    refs: Option<Vec<String>>,
    role: Option<cairn_common::executor_protocol::MachineRole>,
    #[serde(alias = "machine_services")]
    machine_services: Option<management::MachineServiceChanges>,
    repaired: Option<bool>,
    #[serde(alias = "reprobe_github")]
    reprobe_github: Option<bool>,
    #[serde(alias = "expected_generation")]
    expected_generation: Option<u64>,
    #[serde(alias = "build_root", default, deserialize_with = "present_or_null")]
    build_root: Option<Option<String>>,
    #[serde(default, deserialize_with = "present_diagnostic")]
    memory_diagnostic: Option<Option<management::MemoryDiagnosticSelection>>,
    #[serde(alias = "weight_roots")]
    weight_roots: Option<Vec<String>>,
    #[serde(alias = "object_mirror", default, deserialize_with = "present_or_null")]
    object_mirror: Option<Option<cairn_config::fleet::ObjectMirrorSettings>>,
}

impl ConfigureRequest {
    fn changes_more_than_machine_services(&self) -> bool {
        self.new_name.is_some()
            || self.runtime_policy.is_some()
            || self.draining.is_some()
            || self.reason.is_some()
            || self.refs.is_some()
            || self.role.is_some()
            || self.repaired.is_some()
            || self.reprobe_github.is_some()
            || self.build_root.is_some()
            || self.memory_diagnostic.is_some()
            || self.weight_roots.is_some()
            || self.object_mirror.is_some()
    }

    fn diagnostic_generation(&self) -> Result<u64, &'static str> {
        if self.new_name.is_some()
            || self.runtime_policy.is_some()
            || self.draining.is_some()
            || self.reason.is_some()
            || self.refs.is_some()
            || self.role.is_some()
            || self.machine_services.is_some()
            || self.repaired.is_some()
            || self.reprobe_github.is_some()
            || self.build_root.is_some()
            || self.weight_roots.is_some()
            || self.object_mirror.is_some()
        {
            return Err("memoryDiagnostic cannot be combined with configuration changes");
        }
        self.expected_generation
            .ok_or("memoryDiagnostic requires expectedGeneration from cairn://executors/local")
    }
}

fn present_or_null<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    <Option<T> as serde::Deserialize>::deserialize(deserializer).map(Some)
}

fn present_diagnostic<'de, D>(
    deserializer: D,
) -> Result<Option<Option<management::MemoryDiagnosticSelection>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <Option<management::MemoryDiagnosticSelection> as serde::Deserialize>::deserialize(deserializer)
        .map(Some)
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ForgetLearnedRequirement {
    project: String,
    repository: Option<String>,
}

async fn forget_learned_requirement(
    orch: &Orchestrator,
    request: &ForgetLearnedRequirement,
    dry_run: bool,
) -> Result<String, String> {
    use cairn_common::git_credential::normalise_repository;
    let project_id = orch
        .db
        .local
        .query_opt(
            "SELECT id FROM projects WHERE id = ?1 OR LOWER(key) = LOWER(?1)",
            (request.project.clone(),),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .map_err(|error| format!("look up project {}: {error}", request.project))?
        .unwrap_or_else(|| request.project.clone());
    let repository = request
        .repository
        .as_deref()
        .map(|url| {
            normalise_repository(url).ok_or_else(|| format!("{url} is not a repository URL"))
        })
        .transpose()?;
    let rows = if dry_run {
        orch.fleet
            .learned_project_requirements()
            .into_iter()
            .filter(|row| {
                row.project_id == project_id
                    && (repository.is_none() || row.evidence_repository == repository)
            })
            .collect()
    } else {
        let rows = orch
            .fleet
            .forget_learned_requirement(&project_id, repository.as_deref())
            .await?;
        orch.fleet.machine_facts_posted_all();
        rows
    };
    if rows.is_empty() {
        return Err(format!(
            "project {} has no such learned requirement; cairn://executors lists them under Project requirements",
            request.project
        ));
    }
    let named: Vec<String> = rows
        .iter()
        .map(|row| {
            format!(
                "{} for {}",
                row.capability,
                row.evidence_repository
                    .as_deref()
                    .unwrap_or("an unnamed repository")
            )
        })
        .collect();
    Ok(format!(
        "{} that project {} requires {}. Work already waiting is placed without it. A dependency that really is private is learned again when a fetch of it next fails",
        if dry_run { "Would forget" } else { "Forgot" },
        request.project,
        named.join(", ")
    ))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListenerRotationRequest {
    #[serde(default)]
    regenerate_executor_listener_certificate: bool,
    #[serde(default)]
    force_listener_rotation_cutover: bool,
    #[serde(default)]
    confirm: bool,
}

const SELECT_ALONE: &str = "Refused: a machineServices change that selects a service needs the operator's approval of exactly that act, so send machineServices on its own patch and the other fields in another. Nothing changed.";

pub(crate) async fn machine_services_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<cairn_core::authorization::prepare::Prepared> {
    use cairn_core::authorization::prepare::Prepared;
    if item.mode != ChangeMode::Patch {
        return None;
    }
    let CairnResource::Executor { name } =
        super::super::target_resource_for_request(orch, request, item)
            .await
            .ok()?
    else {
        return None;
    };
    let configure: ConfigureRequest = serde_json::from_value(item.payload.clone()?).ok()?;
    let changes = configure.machine_services.as_ref()?;
    let plan = management::plan_machine_services(orch, &name, changes).ok()?;
    if !plan.widens() {
        return None;
    }
    if configure.changes_more_than_machine_services() {
        return Some(Prepared::Refused(SELECT_ALONE.to_string()));
    }
    if let Some(refusal) = management::agent_writable_override_refusal(orch, &plan).await {
        return Some(Prepared::Refused(refusal));
    }
    Some(Prepared::Authority(management::machine_service_request(
        orch, &plan,
    )))
}

fn node_options(item: &ChangeItem) -> Option<Result<NodeOptions, String>> {
    let payload = item.payload.as_ref()?.as_object()?;
    let options = payload
        .get("nodeProfile")
        .or_else(|| payload.get("node_profile"))?;
    if payload.len() != 1 {
        return Some(Err(
            "nodeProfile must be supplied alone; nothing changed".into()
        ));
    }
    Some(
        serde_json::from_value::<NodeOptions>(options.clone())
            .map_err(|error| format!("invalid nodeProfile: {error}"))
            .and_then(|options| options.validate().map(|()| options)),
    )
}

pub(crate) async fn node_profile_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<cairn_core::authorization::prepare::Prepared> {
    use cairn_core::authorization::prepare::Prepared;
    if item.mode != ChangeMode::Patch {
        return None;
    }
    let options = node_options(item)?;
    let CairnResource::Executor { name } =
        super::super::target_resource_for_request(orch, request, item)
            .await
            .ok()?
    else {
        return None;
    };
    Some(
        match options.and_then(|options| {
            node::node_target(orch, &name)
                .map(|target| node::node_authority_request(orch, &target, &options))
        }) {
            Ok(authority) => Prepared::Authority(authority),
            Err(refusal) => Prepared::Refused(refusal),
        },
    )
}

const ENROLLMENT_NEEDS_A_RUN: &str = "Denied: connecting a new machine is the operator's to approve, and this request comes from no run that could ask. The operator runs `cairn executor add <user@host>` in their own terminal, or an agent sends this same create, which raises their card. No connection was made.";

fn unsupported_enrollment(request: &management::EnrollmentRequest) -> Option<&'static str> {
    if request.inference_host.is_some()
        || request.role == Some(cairn_common::executor_protocol::MachineRole::InferenceOnly)
    {
        return Some("Dedicated inference enrollment requires an operator-authorized executor add");
    }
    (request.host.trim().is_empty() || request.ssh_user.trim().is_empty())
        .then_some("enrollment needs a host and an sshUser; everything else is derived")
}

pub(crate) async fn enrollment_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<cairn_core::authorization::prepare::Prepared> {
    use cairn_core::authorization::prepare::Prepared;
    if item.mode != ChangeMode::Create {
        return None;
    }
    let CairnResource::Executors = super::super::target_resource_for_request(orch, request, item)
        .await
        .ok()?
    else {
        return None;
    };
    let enrollment: management::EnrollmentRequest =
        serde_json::from_value(item.payload.clone()?).ok()?;
    if unsupported_enrollment(&enrollment).is_some() {
        return None;
    }
    let judged = match management::judge_enrollment(orch, enrollment).await {
        Ok(judged) if judged.standing.enrolled => return None,
        Ok(judged) => judged,
        Err(refusal) => return Some(Prepared::Refused(format!("Refused: {refusal}."))),
    };
    if cairn_core::authorization::resolve_actor(orch, request)
        .await
        .is_none()
    {
        return Some(Prepared::Refused(ENROLLMENT_NEEDS_A_RUN.to_string()));
    }
    Some(
        match management::enrollment_authority_request(orch, &judged).await {
            Ok(authority) => Prepared::Authority(authority),
            Err(refusal) => Prepared::Refused(format!("Refused: {refusal}.")),
        },
    )
}

fn created_earlier_in_this_write(
    callback: &McpCallbackRequest,
    index: usize,
    ssh_user: &str,
    host: &str,
) -> bool {
    let Some(changes) = callback.payload.get("changes").and_then(|c| c.as_array()) else {
        return false;
    };
    changes
        .iter()
        .take(index)
        .filter_map(|change| serde_json::from_value::<ChangeItem>(change.clone()).ok())
        .filter(|item| {
            item.mode == ChangeMode::Create
                && matches!(
                    cairn_uri::parse_uri(&item.target),
                    Some(CairnResource::Executors)
                )
        })
        .filter_map(|item| {
            serde_json::from_value::<management::EnrollmentRequest>(item.payload?).ok()
        })
        .any(|earlier| earlier.ssh_user == ssh_user && earlier.host == host)
}

async fn enroll_with_authority(
    orch: &Orchestrator,
    callback: &McpCallbackRequest,
    index: usize,
    enrollment: management::EnrollmentRequest,
) -> Result<management::EnrollmentStarted, String> {
    use cairn_common::authorization::AuthorityDecision;
    let judged = management::judge_enrollment(orch, enrollment).await?;
    let actor = cairn_core::authorization::resolve_actor(orch, callback).await;
    if judged.standing.enrolled {
        // WHY: a repair needs no approval, so an unused one for this account and address was given
        // for a new machine. It is found by place, because the act it was bound to cannot be rebuilt
        // from fleet settings that changed while its card waited.
        if let Some(actor) = &actor {
            let scope = management::enrollment_scope(orch, &judged.declaration);
            if cairn_core::authorization::spend_one_unused_approval(actor, &scope).await? {
                return Err(format!(
                    "{} was enrolled while this approval waited, so no connection was made. Read cairn://executors/{} for its state",
                    judged.name(),
                    judged.name()
                ));
            }
        }
        // WHY: identical creates share one approval, and a write rerun after its first card raises
        // no second one, so a later create can be left with none to find.
        let declaration = &judged.declaration;
        if created_earlier_in_this_write(callback, index, &declaration.ssh_user, &declaration.host)
        {
            return Err(format!(
                "this write already names {:?} at {}, so no connection was made for the second create. Send it on its own to repair the machine",
                declaration.ssh_user, declaration.host
            ));
        }
        return management::enroll_judged(orch, judged);
    }
    let actor = actor.ok_or(ENROLLMENT_NEEDS_A_RUN)?;
    let request = management::enrollment_authority_request(orch, &judged).await?;
    let (decision, _event) =
        cairn_core::authorization::authorize_recorded(&actor, &request).await?;
    match decision {
        AuthorityDecision::AllowedByGrant { .. } => management::enroll_judged(orch, judged),
        AuthorityDecision::Direct => Err(
            "Refused: enrolling a new machine was classified as direct work, which it never is; no connection was made"
                .into(),
        ),
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => {
            Err(cairn_core::authorization::refusal_message(&request, reason))
        }
    }
}

async fn set_node_profile(
    orch: &Orchestrator,
    callback: &McpCallbackRequest,
    name: &str,
    options: NodeOptions,
    dry_run: bool,
) -> Result<String, String> {
    use cairn_common::authorization::AuthorityDecision;
    if dry_run {
        return node::preview_node(orch, name, &options).await;
    }
    let target = node::node_target(orch, name)?;
    let request = node::node_authority_request(orch, &target, &options);
    let actor = cairn_core::authorization::resolve_actor(orch, callback)
        .await
        .ok_or_else(|| {
            format!(
                "Denied: making a machine a dedicated node acts as root on it, so it is the operator's to approve, and this request comes from no run that could ask. The operator runs `cairn node add {name}` in their own terminal, or an agent asks with this same patch, which raises their card. Asked: {}",
                request.summary
            )
        })?;
    let (decision, _event) =
        cairn_core::authorization::authorize_recorded(&actor, &request).await?;
    let grant_id = match decision {
        AuthorityDecision::AllowedByGrant { grant_id, .. } => grant_id,
        AuthorityDecision::Direct => {
            return Err(
                "Refused: applying a node profile was classified as direct work, which it never is; nothing changed"
                    .into(),
            )
        }
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => {
            return Err(format!(
                "{}. Send this same patch from an agent's `write` to raise the operator's card, or ask the operator to run `cairn node add {name}`.",
                cairn_core::authorization::refusal_message(&request, reason)
            ))
        }
    };
    let started = node::provision_node(
        orch,
        &target.executor_id,
        options,
        &NodeAuthority::Approved { grant_id },
    )?;
    Ok(format!(
        "Making {} a dedicated node: operation {} started. Read {} for its progress and result.",
        started.name, started.operation_id, started.uri
    ))
}

async fn machine_service_authority(
    orch: &Orchestrator,
    callback: &McpCallbackRequest,
    plan: &management::MachineServicePlan,
) -> Result<management::MachineServiceAuthority, String> {
    use cairn_common::authorization::AuthorityDecision;
    let asker = cairn_core::authorization::resolve_actor(orch, callback)
        .await
        .and_then(|actor| {
            let principal = &actor.principal;
            let node_uri = principal
                .node_uri
                .clone()
                .or_else(|| principal.run_id.clone())?;
            Some((actor, node_uri))
        });
    let Some((actor, node_uri)) = asker else {
        return Err(format!(
            "Denied: a machine's services are changed by the operator or by an agent's run, and this request comes from neither. The operator changes them from Settings, or an agent sends this same patch, which raises their card when it selects a service. Asked: {}",
            plan.sentences().join(", ")
        ));
    };
    if !plan.widens() {
        return Ok(management::MachineServiceAuthority::Reduction { node_uri });
    }
    let request = management::machine_service_request(orch, plan);
    let (decision, _event) =
        cairn_core::authorization::authorize_recorded(&actor, &request).await?;
    match decision {
        AuthorityDecision::AllowedByGrant { grant_id, .. } => {
            Ok(management::MachineServiceAuthority::Approved {
                node_uri,
                approval: grant_id,
            })
        }
        AuthorityDecision::Direct => Err(
            "Refused: a machine-service selection was classified as direct work, which it never is; nothing changed"
                .to_string(),
        ),
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => {
            Err(cairn_core::authorization::refusal_message(&request, reason))
        }
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    callback: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    if !matches!(
        resource,
        CairnResource::Executors | CairnResource::Executor { .. }
    ) {
        return Ok(None);
    }

    let summary = match (resource, item.mode) {
        (CairnResource::Executors, ChangeMode::Create) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=create requires payload"))?;
            let request: management::EnrollmentRequest = serde_json::from_value(payload.clone())
                .map_err(|error| {
                    build_failure(index, item, format!("invalid enrollment request: {error}"))
                })?;
            if let Some(refusal) = unsupported_enrollment(&request) {
                return Err(build_failure(index, item, refusal));
            }
            if dry_run {
                let judged = management::judge_enrollment(orch, request)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                format!(
                    "Would {} {}@{} as cairn://executors/{}, which then dials this runner on its own",
                    if judged.standing.enrolled {
                        "repair"
                    } else {
                        "ask the operator to approve enrolling"
                    },
                    judged.declaration.ssh_user,
                    judged.declaration.host,
                    judged.declaration.display_name,
                )
            } else {
                let started = enroll_with_authority(orch, callback, index, request)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                format!(
                    "Enrolling {}: operation {} started. Read {} for its phase; it is not targetable until it reports ready.",
                    started.name, started.operation_id, started.uri
                )
            }
        }
        (CairnResource::Executors, ChangeMode::Patch) => {
            if let Some(forget) = item
                .payload
                .as_ref()
                .and_then(|payload| payload.get("forgetLearnedRequirement"))
            {
                if item
                    .payload
                    .as_ref()
                    .and_then(|payload| payload.as_object())
                    .is_none_or(|payload| payload.len() != 1)
                {
                    return Err(build_failure(
                        index,
                        item,
                        "forgetLearnedRequirement must be supplied alone",
                    ));
                }
                let request = serde_json::from_value(forget.clone()).map_err(|error| {
                    build_failure(
                        index,
                        item,
                        format!("invalid forgetLearnedRequirement: {error}; it takes {{project, repository?}}"),
                    )
                })?;
                return forget_learned_requirement(orch, &request, dry_run)
                    .await
                    .map(Some)
                    .map_err(|error| build_failure(index, item, error));
            }
            if let Some(groups) = item
                .payload
                .as_ref()
                .and_then(|p| p.get("hostMemoryGroups"))
            {
                if item
                    .payload
                    .as_ref()
                    .and_then(|p| p.as_object())
                    .is_none_or(|p| p.len() != 1)
                {
                    return Err(build_failure(
                        index,
                        item,
                        "hostMemoryGroups must be supplied alone",
                    ));
                }
                let groups = serde_json::from_value::<
                    std::collections::BTreeMap<String, cairn_config::fleet::HostMemoryGroup>,
                >(groups.clone())
                .map_err(|error| {
                    build_failure(index, item, format!("invalid hostMemoryGroups: {error}"))
                })?;
                if dry_run {
                    let mut config =
                        cairn_core::config::settings::read_fleet_strict(&orch.config_dir)
                            .map_err(|error| build_failure(index, item, error))?;
                    config.host_memory_groups = groups;
                    config
                        .validate()
                        .map_err(|error| build_failure(index, item, error))?;
                    return Ok(Some("Would replace explicit host-memory groups; changed membership requires reconciliation warm-up".into()));
                }
                management::set_host_memory_groups(orch, groups)
                    .map_err(|error| build_failure(index, item, error))?;
                return Ok(Some("Replaced explicit host-memory groups; changed membership requires reconciliation warm-up".into()));
            }
            let request: ListenerRotationRequest = serde_json::from_value(
                item.payload
                    .clone()
                    .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?,
            )
            .map_err(|error| {
                build_failure(
                    index,
                    item,
                    format!("invalid listener rotation request: {error}"),
                )
            })?;
            if request.regenerate_executor_listener_certificate
                == request.force_listener_rotation_cutover
            {
                return Err(build_failure(index, item, "set exactly one of regenerateExecutorListenerCertificate or forceListenerRotationCutover"));
            }
            if request.regenerate_executor_listener_certificate {
                if dry_run {
                    "Would stage a new executor listener certificate and wait for every enrolled machine to acknowledge it".to_string()
                } else {
                    let status = orch
                        .fleet
                        .regenerate_listener_certificate()
                        .map_err(|error| build_failure(index, item, error))?;
                    format!(
                        "Staged executor listener certificate {}; waiting for {}",
                        status.staged_fingerprint,
                        if status.pending_executor_ids.is_empty() {
                            "no machines".to_string()
                        } else {
                            status.pending_executor_ids.join(", ")
                        }
                    )
                }
            } else {
                let pending = orch
                    .fleet
                    .listener_rotation_status()
                    .map_err(|error| build_failure(index, item, error))?
                    .ok_or_else(|| {
                        build_failure(index, item, "no executor listener rotation is pending")
                    })?
                    .pending_executor_ids;
                if !pending.is_empty() && !request.confirm {
                    return Err(build_failure(index, item, format!("force cutover would strand these machines until they are re-bootstrapped: {}. Retry with confirm:true", pending.join(", "))));
                }
                if dry_run {
                    format!("Would force listener rotation cutover; machines requiring re-bootstrap: {}", pending.join(", "))
                } else {
                    let casualties = orch
                        .fleet
                        .force_listener_rotation_cutover()
                        .map_err(|error| build_failure(index, item, error))?;
                    format!(
                        "Forced listener rotation cutover; machines requiring re-bootstrap: {}",
                        if casualties.is_empty() {
                            "none".to_string()
                        } else {
                            casualties.join(", ")
                        }
                    )
                }
            }
        }
        (CairnResource::Executor { name }, ChangeMode::Patch) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            if let Some(notice) = payload.get("notice") {
                if payload.as_object().is_none_or(|object| object.len() != 1) {
                    return Err(build_failure(index, item, "notice must be supplied alone"));
                }
                return super::notices::set_executor_notice(orch, callback, name, notice, dry_run)
                    .await
                    .map(Some)
                    .map_err(|error| build_failure(index, item, error));
            }
            if let Some(options) = node_options(item) {
                let options = options.map_err(|error| build_failure(index, item, error))?;
                return set_node_profile(orch, callback, name, options, dry_run)
                    .await
                    .map(Some)
                    .map_err(|error| build_failure(index, item, error));
            }
            let request: ConfigureRequest =
                serde_json::from_value(payload.clone()).map_err(|error| {
                    build_failure(
                        index,
                        item,
                        format!(
                            "invalid executor configuration: {error}. A patch accepts newName, runtimePolicy, draining, reason, refs, or notice or nodeProfile alone; role ({}), machineServices ({{\"<pack>/<service>\": {{}} | {{override:{{command}}}} | null}}), repaired, reprobeGithub, buildRoot, weightRoots ([absolute paths]), memoryDiagnostic ({{runId,durationMs}} or null), and expectedGeneration.",
                            cairn_common::executor_protocol::MachineRole::ALL
                                .map(cairn_common::executor_protocol::MachineRole::as_str)
                                .join(", ")
                        ),
                    )
                })?;
            if request.reason.is_some() && request.draining.is_none() {
                return Err(build_failure(
                    index,
                    item,
                    "reason requires a draining change",
                ));
            }
            if let Some(refs) = &request.refs {
                if request.draining != Some(true) {
                    return Err(build_failure(index, item, "refs requires draining:true"));
                }
                cairn_config::drain::validate_drain_refs(refs)
                    .map_err(|error| build_failure(index, item, error))?;
            }
            if request.draining.is_some() {
                management::thread_drain_actor(orch, callback)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            }
            if let Some(selection) = &request.memory_diagnostic {
                let generation = request
                    .diagnostic_generation()
                    .map_err(|error| build_failure(index, item, error))?;
                management::resolve_memory_diagnostic(orch, name, generation, selection.as_ref())
                    .map_err(|error| build_failure(index, item, error))?;
                if !dry_run {
                    management::set_memory_diagnostic(orch, name, generation, selection.as_ref())
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                }
                return Ok(Some(format!(
                    "{} memory diagnostic {}",
                    if dry_run { "Would change" } else { "Changed" },
                    if selection.is_some() {
                        "(attached for at most 60 seconds; cached evidence only)"
                    } else {
                        "(detached)"
                    },
                )));
            }
            if request.new_name.is_none()
                && request.runtime_policy.is_none()
                && request.draining.is_none()
                && request.role.is_none()
                && request.machine_services.is_none()
                && request.repaired.is_none()
                && request.reprobe_github != Some(true)
                && request.build_root.is_none()
                && request.weight_roots.is_none()
            {
                return Err(build_failure(
                    index,
                    item,
                    "a patch changes newName, runtimePolicy, draining, role, machineServices, repaired, reprobeGithub, buildRoot, or weightRoots; none was supplied",
                ));
            }
            let executor_id = management::resolve_executor_reference(orch, name)
                .map_err(|error| build_failure(index, item, error))?;
            // WHY: draining is deliberately unfenced: it must work once the machine stops answering.
            if request.runtime_policy.is_some() && request.expected_generation.is_none() {
                return Err(build_failure(
                    index,
                    item,
                    "runtimePolicy is a live control: send the expectedGeneration you read from cairn://executors/<name>, so an edit cannot land on a connection that has since been replaced",
                ));
            }
            let machine_plan = match &request.machine_services {
                Some(changes) => {
                    let plan = management::plan_machine_services(orch, name, changes)
                        .map_err(|error| build_failure(index, item, error))?;
                    if plan.widens() && request.changes_more_than_machine_services() {
                        return Err(build_failure(index, item, SELECT_ALONE));
                    }
                    Some(plan)
                }
                None => None,
            };
            if dry_run {
                let mut planned = Vec::new();
                if let Some(new_name) = &request.new_name {
                    planned.push(format!("rename {name} to {new_name}"));
                }
                if let Some(plan) = &machine_plan {
                    planned.extend(plan.sentences());
                }
                if request.runtime_policy.is_some() {
                    planned.push("apply a runtime policy".to_string());
                }
                if let Some(draining) = request.draining {
                    planned.push(if draining {
                        "enable draining".to_string()
                    } else {
                        "clear only this thread's drain and imported legacy; other owners remain"
                            .to_string()
                    });
                }
                if let Some(role) = request.role {
                    planned.push(format!(
                        "make {name} {}, which {}",
                        role.label(),
                        role.describe_accepted()
                    ));
                }
                if request.repaired == Some(true) {
                    planned.push(format!(
                        "declare {name} repaired, re-arming every check suppressed on its environment or a fleet scope that includes it and forgetting the out-of-memory kills held against it"
                    ));
                }
                if request.reprobe_github == Some(true) {
                    planned.push(format!("have {name} measure its GitHub access again"));
                }
                if let Some(build_root) = &request.build_root {
                    planned.push(match build_root {
                        Some(root) => {
                            format!("move {name}'s build root to {root} from the next runner start")
                        }
                        None => format!(
                            "move {name}'s build root back to its home from the next runner start"
                        ),
                    });
                }
                if let Some(roots) = &request.weight_roots {
                    planned.push(if roots.is_empty() {
                        format!("remove {name}'s extra weight roots")
                    } else {
                        format!(
                            "make {name} also look for model files in {}",
                            roots.join(", ")
                        )
                    });
                }
                format!("Would {}", planned.join(", "))
            } else {
                let mut applied = Vec::new();
                if let (Some(changes), Some(plan)) = (&request.machine_services, &machine_plan) {
                    let authority = machine_service_authority(orch, callback, plan)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    let summaries =
                        management::set_machine_services(orch, name, changes, &authority, plan)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                    applied.extend(summaries);
                }
                if let Some(policy) = request.runtime_policy {
                    management::set_runtime_policy(
                        orch,
                        name,
                        request.expected_generation.unwrap_or_default(),
                        policy,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    applied.push("runtime policy applied".to_string());
                }
                if let Some(draining) = request.draining {
                    let outcome = management::set_thread_drain(
                        orch,
                        name,
                        draining,
                        request.reason.as_deref(),
                        request.refs.as_deref().unwrap_or_default(),
                        callback,
                    )
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                    applied.push(outcome.summary());
                }
                if let Some(role) = request.role {
                    let outcome = management::set_machine_role(orch, name, role)
                        .map_err(|error| build_failure(index, item, error))?;
                    applied.push(outcome.summary());
                }
                if let Some(build_root) = &request.build_root {
                    let outcome =
                        management::set_colocated_build_root(orch, name, build_root.as_deref())
                            .map_err(|error| build_failure(index, item, error))?;
                    applied.push(outcome.summary());
                }
                if let Some(roots) = &request.weight_roots {
                    applied.push(
                        management::set_weight_roots(orch, name, roots.clone())
                            .map_err(|error| build_failure(index, item, error))?,
                    );
                }
                if let Some(settings) = request.object_mirror {
                    applied.push(
                        management::set_object_mirror(orch, name, settings)
                            .map_err(|error| build_failure(index, item, error))?,
                    );
                }
                if request.repaired == Some(true) {
                    let epoch = cairn_fleet::repair::mark_repaired(&orch.db.local, &executor_id)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    orch.fleet
                        .clear_preparation_refusals(&executor_id)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    let suites = cairn_fleet::repair::forget_kills_on(&orch.db.local, &executor_id)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    applied.push(format!(
                        "declared repaired (repair {epoch}) — every check infrastructure-suppressed on this machine's environment or a fleet scope that includes it runs again, it is eligible again for projects it had failed to prepare, and the out-of-memory kills it held against {suites} suite(s) and their commands are forgotten; a MISSING build-prerequisite verdict still stands until the machine re-attaches"
                    ));
                }
                if request.reprobe_github == Some(true) {
                    orch.fleet
                        .request_github_probe(&executor_id)
                        .map_err(|error| {
                            build_failure(
                                index,
                                item,
                                format!("{name} was not asked to probe GitHub: {error}"),
                            )
                        })?;
                    applied.push(
                        "asked to measure its GitHub access again; its page shows the result when it arrives"
                            .to_string(),
                    );
                }
                let mut warnings = Vec::new();
                if let Some(new_name) = &request.new_name {
                    let (canonical_name, check_warnings) =
                        management::rename_with_check_warnings(orch, name, new_name)
                            .await
                            .map_err(|error| build_failure(index, item, error))?;
                    applied.push(format!(
                        "renamed to {canonical_name} — placement requests must use the enrolled name; cairn://executors/{canonical_name} is the address now"
                    ));
                    warnings = check_warnings;
                }
                let mut summary = format!("{name}: {}", applied.join("; "));
                for warning in warnings {
                    summary.push('\n');
                    summary.push_str(&warning);
                }
                summary
            }
        }
        (CairnResource::Executor { name }, ChangeMode::Delete) => {
            let thread_actor = management::thread_drain_actor(orch, callback)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let actor = management::RemovalActor::from(&thread_actor);
            let acknowledged = item
                .payload
                .as_ref()
                .and_then(|payload| payload.get("confirm"))
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            if dry_run {
                let executor_id = management::resolve_executor_reference(orch, name)
                    .map_err(|error| build_failure(index, item, error))?;
                preview_removal_drains(&orch.config_dir, &executor_id)
                    .map_err(|error| build_failure(index, item, error))?;
                management::refuse_removal_while_leased(orch, &executor_id, name)
                    .map_err(|error| build_failure(index, item, error))?;
                let reading = management::occupancy(orch, &executor_id);
                if reading.is_empty() || acknowledged {
                    format!("Would remove {name} and revoke its enrollment")
                } else {
                    format!(
                        "Would refuse to remove {name}: it still has {}{}",
                        reading.summary(),
                        if reading.is_current() {
                            ""
                        } else {
                            " as of the last time it reported"
                        }
                    )
                }
            } else {
                let result = management::remove(
                    orch,
                    name,
                    acknowledged,
                    &actor,
                    item.payload
                        .as_ref()
                        .and_then(|value| value.get("operationId"))
                        .and_then(serde_json::Value::as_str),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                if result.replayed {
                    format!(
                        "Removal reconciled from durable receipt; no effect repeated for {name}"
                    )
                } else if result.result.config.is_none() {
                    format!(
                        "Removed {name}: cleared the failed enrollment record. Its rollback had already completed, so there was no configuration, supervision, credential, or remote process left to remove."
                    )
                } else {
                    match result.result.left_on_host {
                        None => {
                            format!("Removed {name}: enrollment revoked, configuration removed")
                        }
                        Some(left) => format!(
                            "Removed {name}: enrollment revoked, configuration removed. {}",
                            left.summary
                        ),
                    }
                }
            }
        }
        (CairnResource::Executors, _) | (CairnResource::Executor { .. }, _) => return Ok(None),
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

// WHY: a preview must not persist a legacy import or publish a live projection; the real
// removal rechecks the records under the serialized mutation lock.
fn preview_removal_drains(config_dir: &std::path::Path, executor_id: &str) -> Result<(), String> {
    let config = cairn_core::config::settings::read_fleet_strict(config_dir)?;
    if !config.drains.records(executor_id).is_empty() {
        return Err(
            "thread removal cannot clear any standing drain; confirm acknowledges occupancy only"
                .into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod rename_tests {
    use super::super::issue_mutation_tests::{apply, change_item};
    use super::*;
    use cairn_common::executor_protocol::RemotePlatform;
    use cairn_config::fleet::{RemoteExecutorConfig, RemoteExecutorDeclaration};
    use cairn_vcs::jj::testing::{git, init_project, resolve_jj};
    use management::{EnrollmentProgress, RemoteExecutorLifecycle, RemoteExecutorMutationResult};
    use serde_json::json;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    struct RenameLifecycle(PathBuf);

    #[async_trait::async_trait]
    impl RemoteExecutorLifecycle for RenameLifecycle {
        async fn add(
            &self,
            _: RemoteExecutorDeclaration,
            _: Option<cairn_config::fleet::EnrollmentStanding>,
            _: EnrollmentProgress,
        ) -> Result<RemoteExecutorMutationResult, String> {
            unreachable!("rename must not enroll a machine")
        }

        async fn remove(
            &self,
            _: &str,
            _: bool,
            _: &cairn_config::drain::RemovalApplication,
        ) -> Result<RemoteExecutorMutationResult, String> {
            unreachable!("rename must not remove a machine")
        }

        async fn rename(
            &self,
            executor_id: &str,
            new_name: &str,
        ) -> Result<RemoteExecutorMutationResult, String> {
            assert_eq!(executor_id, "stable-id");
            if new_name == "rejected" {
                return Err("rename rejected by lifecycle".into());
            }
            let config = cairn_core::config::settings::mutate_fleet(
                &self.0,
                |fleet| {
                    let config = fleet.remote_executors.get_mut(executor_id).unwrap();
                    config.display_name = new_name.into();
                    Ok(config.clone())
                },
                |_| {},
            )?;
            Ok(RemoteExecutorMutationResult {
                display_name: config.display_name.clone(),
                config: Some(config),
                os: None,
                arch: None,
                attach_state: "offline".into(),
                left_on_host: None,
            })
        }

        async fn check_node(
            &self,
            _: &str,
            _: &NodeOptions,
            _: bool,
        ) -> Result<cairn_fleet::node_provision::NodeCheck, String> {
            unreachable!("rename must not check a node")
        }

        async fn provision_node(
            &self,
            _: &str,
            _: &NodeOptions,
            _: &cairn_common::identity::PrincipalRef,
            _: &EnrollmentProgress,
        ) -> Result<String, String> {
            unreachable!("rename must not provision a node")
        }
    }

    async fn register_project(orch: &Orchestrator, key: &str, repo: &Path) {
        orch.db
            .local
            .execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES (?1, 'default', ?1, ?1, ?2, 'main', 1, 1)",
                (key.to_string(), repo.to_string_lossy().into_owned()),
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn explicit_only_is_available_at_the_executor_create_boundary() {
        let orch = crate::test_support::bare_orchestrator().await;
        let callback = super::super::issue_mutation_tests::request();
        let create = |extra| {
            let mut payload = json!({
                "host": "burst.example.invalid",
                "sshUser": "runner",
                "displayName": "h100-burst",
                "role": "explicitOnly"
            });
            if extra {
                payload["publishKinds"] = json!(["executor"]);
            }
            change_item("cairn://executors", ChangeMode::Create, Some(payload))
        };
        let ready = dispatch(
            &orch,
            &callback,
            0,
            &create(false),
            true,
            &CairnResource::Executors,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(ready.contains("cairn://executors/h100-burst"));
        let refused = dispatch(
            &orch,
            &callback,
            0,
            &create(true),
            true,
            &CairnResource::Executors,
        )
        .await
        .unwrap_err();
        assert!(refused.error.contains("publishOnly"), "{refused:?}");
    }

    #[tokio::test]
    async fn rename_patch_warns_only_for_checks_pinning_the_old_name() {
        let orch = crate::test_support::bare_orchestrator().await;
        let remote = RemoteExecutorConfig {
            setup_id: None,
            host: Some("executor.example.invalid".into()),
            ssh_user: Some("runner".into()),
            platform: RemotePlatform::LinuxX86_64,
            binary_path: Some("/home/runner/.local/bin/cairn-exec".into()),
            cairn_home: Some("/home/runner/.cairn-exec".into()),
            executor_id: "stable-id".into(),
            device_id: "stable-device".into(),
            display_name: "fedora".into(),
            project_ids: Vec::new(),
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: Vec::new(),
        };
        management::mutate_fleet(&orch, |fleet| {
            fleet
                .remote_executors
                .insert(remote.executor_id.clone(), remote);
            Ok(())
        })
        .unwrap();
        orch.fleet
            .management()
            .install(Arc::new(RenameLifecycle(orch.config_dir.clone())));

        let root = tempfile::tempdir().unwrap();
        let jj_bin = resolve_jj().expect("provisioned real jj required");
        let jj = cairn_core_base::jj::environment(&jj_bin, &orch.config_dir);
        let mut configs = Vec::new();
        for (key, checks) in [
            (
                "zeta",
                "  build:\n    command: echo build\n    executor: {name: fedora}\n",
            ),
            (
                "alpha",
                concat!(
                    "  rust:\n    command: echo rust\n    executor: {name: fedora}\n",
                    "  lint:\n    command: echo lint\n    executor: {name: Fedora}\n",
                    "  windows:\n    command: echo windows\n    executor: {os: windows}\n",
                    "  other:\n    command: echo other\n    executor: {name: another}\n",
                ),
            ),
        ] {
            let repo = root.path().join(key);
            std::fs::create_dir(&repo).unwrap();
            init_project(&repo);
            let path = repo.join(".cairn/config.yaml");
            std::fs::create_dir(path.parent().unwrap()).unwrap();
            let yaml = format!("checks:\n{checks}");
            std::fs::write(&path, &yaml).unwrap();
            git(&repo, &["add", ".cairn/config.yaml"]);
            git(&repo, &["commit", "-qm", "declare checks"]);
            let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
            cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();
            register_project(&orch, key, &repo).await;
            cairn_core::projects::library_trust::trust_for_test(&orch.db.local, key).await;
            configs.push((path, yaml));
        }
        register_project(&orch, "unreadable", &root.path().join("missing")).await;

        let role_patch = change_item(
            "cairn://executors/stable-id",
            ChangeMode::Patch,
            Some(json!({"role": "explicitOnly"})),
        );
        let role_summary = apply(&orch, &role_patch).await.unwrap();
        assert!(role_summary.contains("accepts only work that names this machine"));
        assert_eq!(
            cairn_core::config::settings::load_fleet(&orch.config_dir).machine_role("stable-id"),
            cairn_common::executor_protocol::MachineRole::ExplicitOnly
        );

        let patch = |new_name| {
            change_item(
                "cairn://executors/stable-id",
                ChangeMode::Patch,
                Some(json!({"newName": new_name})),
            )
        };
        let no_op = apply(&orch, &patch("Fedora")).await.unwrap();
        assert!(!no_op.contains("Warning:"), "{no_op}");
        let rejected = apply(&orch, &patch("rejected")).await.unwrap_err();
        assert_eq!(rejected.error, "rename rejected by lifecycle");

        let summary = apply(&orch, &patch("Bginf-Halo")).await.unwrap();
        let mut lines = summary.lines();
        assert!(lines
            .next()
            .unwrap()
            .contains("cairn://executors/bginf-halo"));
        assert_eq!(
            lines.collect::<Vec<_>>(),
            [
                "Warning: alpha / lint still pins executor.name 'fedora'; update it to 'bginf-halo'.",
                "Warning: alpha / rust still pins executor.name 'fedora'; update it to 'bginf-halo'.",
                "Warning: zeta / build still pins executor.name 'fedora'; update it to 'bginf-halo'.",
            ]
        );
        for (path, original) in configs {
            assert_eq!(std::fs::read_to_string(path).unwrap(), original);
        }
    }
}

#[cfg(test)]
mod removal_preview_tests {
    use super::preview_removal_drains;

    #[test]
    fn removal_preview_never_creates_or_rewrites_settings() {
        let dir = tempfile::tempdir().unwrap();
        let path = cairn_core::config::settings::get_settings_path(dir.path());
        preview_removal_drains(dir.path(), "remote").unwrap();
        assert!(!path.exists(), "preview must not initialize settings");

        let legacy =
            "# preserve formatting and migration state\nbuildSlots:\n  drainedMachines: [remote]\n";
        std::fs::write(&path, legacy).unwrap();
        assert!(preview_removal_drains(dir.path(), "remote")
            .unwrap_err()
            .contains("cannot clear any standing drain"));
        preview_removal_drains(dir.path(), "other").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), legacy);
    }

    #[test]
    fn removal_preview_fails_closed_without_rewriting_an_undecodable_fleet() {
        let dir = tempfile::tempdir().unwrap();
        let path = cairn_core::config::settings::get_settings_path(dir.path());
        let yaml = "buildSlots:\n  drains:\n    version: 99\n";
        std::fs::write(&path, yaml).unwrap();
        assert!(preview_removal_drains(dir.path(), "remote").is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), yaml);
    }
}

#[cfg(test)]
mod memory_diagnostic_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn memory_diagnostic_patch_requires_generation_and_cannot_mix_configuration() {
        let valid: ConfigureRequest = serde_json::from_value(json!({
            "memoryDiagnostic":null, "expectedGeneration":7
        }))
        .unwrap();
        assert_eq!(valid.diagnostic_generation().unwrap(), 7);
        let missing: ConfigureRequest =
            serde_json::from_value(json!({"memoryDiagnostic":null})).unwrap();
        assert!(missing
            .diagnostic_generation()
            .unwrap_err()
            .contains("expectedGeneration"));
        for change in [
            json!({"draining":false}),
            json!({"newName":"replacement"}),
            json!({"runtimePolicy": cairn_common::executor_protocol::ExecutorRuntimePolicy::default()}),
            json!({"role":"general"}),
            json!({"machineServices":{}}),
            json!({"repaired":true}),
            json!({"buildRoot":null}),
        ] {
            let mut payload = json!({"memoryDiagnostic":null,"expectedGeneration":7});
            payload
                .as_object_mut()
                .unwrap()
                .extend(change.as_object().unwrap().clone());
            let request: ConfigureRequest = serde_json::from_value(payload).unwrap();
            assert!(request
                .diagnostic_generation()
                .unwrap_err()
                .contains("cannot be combined"));
        }
    }

    #[test]
    fn memory_diagnostic_patch_distinguishes_absence_detach_and_attach() {
        let absent: ConfigureRequest = serde_json::from_value(json!({})).unwrap();
        assert!(absent.memory_diagnostic.is_none());
        let detach: ConfigureRequest = serde_json::from_value(json!({
            "memoryDiagnostic": null, "expectedGeneration": 7
        }))
        .unwrap();
        assert!(matches!(detach.memory_diagnostic, Some(None)));
        let attach: ConfigureRequest = serde_json::from_value(json!({
            "memoryDiagnostic": {"runId":"registered", "durationMs":60000},
            "expectedGeneration": 7
        }))
        .unwrap();
        let selection = attach.memory_diagnostic.unwrap().unwrap();
        assert_eq!(selection.run_id, "registered");
        assert_eq!(selection.duration_ms, 60_000);
        assert!(
            serde_json::from_value::<ConfigureRequest>(json!({
                "memoryDiagnostic": {"runId":"registered", "durationMs":60000,
                    "anchor":{"pid":42,"startToken":"1"}}
            }))
            .is_err(),
            "resource callers cannot supply a PID or start identity"
        );
        assert!(serde_json::from_value::<ConfigureRequest>(json!({
            "memoryDiagnostic": {"pid":42,"durationMs":60000}
        }))
        .is_err());
    }
}

#[cfg(test)]
mod machine_service_door_tests {
    use super::super::issue_mutation_tests::{change_item, seed_running_node};
    use super::*;
    use cairn_common::authorization::{
        AuthorityConstraintSet, AuthorityLifetimeKind, AuthorityProvenance, AuthorityRequest,
    };
    use cairn_core::authorization::prepare::Prepared;
    use cairn_core::authorization::{issue_grant, resolve_actor, GrantIssue};
    use serde_json::json;

    const FLEET_PROBE: &str = "name: Probe\nruntime: native\nplacement: fleet\ntransport: mcp-stdio\nargs: [serve]\nartifacts:\n  version: 1.0.0\n  prove: [--version]\n  targets:\n    x86_64-unknown-linux-gnu:\n      url: https://example.invalid/probe\n      sha256: eb5765e715747caccda94ba30266d6d8616861bc9893ca152700546db938df54\n      size: 10\n      executable: probe\n";

    fn as_run(run_id: &str) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".to_string(),
            run_id: Some(run_id.to_string()),
            tool: "change".to_string(),
            payload: json!({}),
            tool_use_id: None,
            origin: None,
        }
    }

    async fn fixture() -> (
        Orchestrator,
        String,
        tempfile::TempDir,
        tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>,
    ) {
        let orch = crate::test_support::seeded_orchestrator().await;
        let (_number, _job, run_id) = seed_running_node(&orch).await;
        let (sender, link) = tokio::sync::mpsc::unbounded_channel();
        orch.fleet.attach_executor(sender);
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
            &orch.config_dir,
            "kit",
        )
        .unwrap();
        (orch, run_id, resources, link)
    }

    fn patch(command: Option<&str>) -> ChangeItem {
        let selection = match command {
            Some(command) => json!({"override": {"command": command}}),
            None => serde_json::Value::Null,
        };
        change_item(
            "cairn://executors/local",
            ChangeMode::Patch,
            Some(json!({"machineServices": {"kit/probe": selection}})),
        )
    }

    async fn write(orch: &Orchestrator, run_id: &str, item: &ChangeItem) -> Result<String, String> {
        dispatch(
            orch,
            &as_run(run_id),
            0,
            item,
            false,
            &CairnResource::Executor {
                name: "local".to_string(),
            },
        )
        .await
        .map(|summary| summary.unwrap_or_default())
        .map_err(|failure| failure.error)
    }

    async fn card(orch: &Orchestrator, run_id: &str, item: &ChangeItem) -> AuthorityRequest {
        match machine_services_authority(orch, &as_run(run_id), item).await {
            Some(Prepared::Authority(request)) => request,
            other => panic!("a widening patch raises a card: {other:?}"),
        }
    }

    fn held(orch: &Orchestrator) -> Option<cairn_config::fleet::MachineSelection> {
        cairn_core::config::settings::load_fleet(&orch.config_dir)
            .machine_services
            .selection(&"kit/probe".parse().unwrap(), "local")
            .cloned()
    }

    async fn approve_once(orch: &Orchestrator, run_id: &str, request: &AuthorityRequest) -> String {
        let actor = resolve_actor(orch, &as_run(run_id)).await.unwrap();
        issue_grant(
            &orch.db.local,
            GrantIssue {
                request: request.clone(),
                principal: actor.principal.clone(),
                audience: actor.audience.clone(),
                lifetime: AuthorityLifetimeKind::Once,
                request_id: Some("perm-1".to_string()),
                turn_id: actor.context.turn_id.clone(),
                session_id: actor.context.session_id.clone(),
                expires_at: None,
                provenance: AuthorityProvenance {
                    issuer: "operator_prompt".to_string(),
                    ..Default::default()
                },
                constraints: AuthorityConstraintSet::for_approval(
                    request,
                    request.bind_act().as_ref(),
                    AuthorityLifetimeKind::Once,
                )
                .unwrap(),
            },
        )
        .await
        .unwrap()
        .id
    }

    #[tokio::test]
    async fn an_agents_override_is_carded_written_only_on_approval_and_attributed() {
        let (orch, run_id, _resources, _link) = fixture().await;
        let item = patch(Some("/opt/probe"));
        let request = card(&orch, &run_id, &item).await;
        assert!(request.requires_act_binding());
        #[allow(clippy::single_element_loop)]
        for says in ["select kit/probe on local, running /opt/probe"] {
            assert!(
                request.summary.contains(says),
                "{says}: {}",
                request.summary
            );
        }

        write(&orch, &run_id, &item).await.unwrap_err();
        assert!(held(&orch).is_none(), "nothing is written before approval");

        let grant = approve_once(&orch, &run_id, &request).await;
        let other = patch(Some("/opt/other"));
        assert!(
            write(&orch, &run_id, &other).await.is_err(),
            "another command is not covered"
        );
        assert!(held(&orch).is_none());

        write(&orch, &run_id, &item).await.unwrap();
        let set_by = held(&orch).unwrap().set_by.unwrap();
        assert_eq!(set_by.kind, cairn_config::fleet::SetByKind::Agent);
        assert_eq!(set_by.approval.as_deref(), Some(grant.as_str()));
        assert!(set_by.node_uri.is_some());

        assert!(
            machine_services_authority(&orch, &as_run(&run_id), &patch(None))
                .await
                .is_none()
        );
        let run_less = McpCallbackRequest {
            run_id: None,
            ..as_run(&run_id)
        };
        let local = CairnResource::Executor {
            name: "local".to_string(),
        };
        let refused = dispatch(&orch, &run_less, 0, &patch(None), false, &local)
            .await
            .unwrap_err();
        assert!(refused.error.contains("comes from neither"), "{refused:?}");
        assert!(
            held(&orch).is_some(),
            "a caller with no run reduces nothing"
        );

        write(&orch, &run_id, &patch(None)).await.unwrap();
        assert!(held(&orch).is_none());
    }

    #[tokio::test]
    async fn an_agent_writable_override_is_refused_before_any_card() {
        let (orch, run_id, _resources, _link) = fixture().await;
        let item = patch(Some("/tmp/probe"));
        match machine_services_authority(&orch, &as_run(&run_id), &item).await {
            Some(Prepared::Refused(_)) => {}
            other => panic!("refused before any card: {other:?}"),
        }
        assert!(held(&orch).is_none());
    }

    #[tokio::test]
    async fn a_widening_selection_beside_other_fields_is_refused() {
        let (orch, run_id, _resources, _link) = fixture().await;
        let item = change_item(
            "cairn://executors/local",
            ChangeMode::Patch,
            Some(json!({
                "machineServices": {"kit/probe": {"override": {"command": "/opt/probe"}}},
                "role": "general"
            })),
        );
        match machine_services_authority(&orch, &as_run(&run_id), &item).await {
            Some(Prepared::Refused(_)) => {}
            other => panic!("refused before any card: {other:?}"),
        }
        write(&orch, &run_id, &item).await.unwrap_err();
        assert!(held(&orch).is_none());
    }
}

#[cfg(test)]
mod node_profile_door_tests {
    use super::super::issue_mutation_tests::{change_item, seed_running_node};
    use super::*;
    use cairn_common::authorization::{
        AuthorityConstraintSet, AuthorityLifetimeKind, AuthorityProvenance,
    };
    use cairn_common::executor_protocol::RemotePlatform;
    use cairn_common::identity::PrincipalRef;
    use cairn_config::fleet::{RemoteExecutorConfig, RemoteExecutorDeclaration};
    use cairn_core::authorization::prepare::Prepared;
    use cairn_core::authorization::{issue_grant, resolve_actor, GrantIssue};
    use management::{
        EnrollmentPhase, EnrollmentProgress, OperationKind, RemoteExecutorLifecycle,
        RemoteExecutorMutationResult,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct NodeLifecycle(Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl RemoteExecutorLifecycle for NodeLifecycle {
        async fn add(
            &self,
            _: RemoteExecutorDeclaration,
            _: Option<cairn_config::fleet::EnrollmentStanding>,
            _: EnrollmentProgress,
        ) -> Result<RemoteExecutorMutationResult, String> {
            unreachable!("a node patch must not enroll")
        }
        async fn remove(
            &self,
            _: &str,
            _: bool,
            _: &cairn_config::drain::RemovalApplication,
        ) -> Result<RemoteExecutorMutationResult, String> {
            unreachable!("a node patch must not remove")
        }
        async fn rename(&self, _: &str, _: &str) -> Result<RemoteExecutorMutationResult, String> {
            unreachable!("a node patch must not rename")
        }
        async fn check_node(
            &self,
            _: &str,
            options: &NodeOptions,
            as_root: bool,
        ) -> Result<cairn_fleet::node_provision::NodeCheck, String> {
            self.0
                .lock()
                .unwrap()
                .push(format!("check root={as_root} admin={:?}", options.admin));
            Ok(cairn_fleet::node_provision::NodeCheck {
                settled: false,
                changes: vec!["create the command account".into()],
                route_refusal: None,
                isolation_summary: None,
            })
        }
        async fn provision_node(
            &self,
            executor_id: &str,
            _: &NodeOptions,
            _: &PrincipalRef,
            _: &EnrollmentProgress,
        ) -> Result<String, String> {
            self.0
                .lock()
                .unwrap()
                .push(format!("provision {executor_id}"));
            Ok("done".into())
        }
    }

    #[tokio::test]
    async fn an_agent_reaches_root_only_through_a_card_for_exactly_this_act() {
        let orch = crate::test_support::seeded_orchestrator().await;
        let (_number, _job, run_id) = seed_running_node(&orch).await;
        management::mutate_fleet(&orch, |fleet| {
            fleet.remote_executors.insert(
                "halo-id".into(),
                RemoteExecutorConfig {
                    setup_id: None,
                    host: Some("halo.example".into()),
                    ssh_user: Some("dev".into()),
                    platform: RemotePlatform::LinuxX86_64,
                    binary_path: Some("/home/dev/.local/bin/cairn-exec".into()),
                    cairn_home: Some("/home/dev/.cairn-exec".into()),
                    executor_id: "halo-id".into(),
                    device_id: "halo-device".into(),
                    display_name: "halo".into(),
                    project_ids: Vec::new(),
                    bootstrapped_at_unix_ms: None,
                    legacy_retired_at_unix_ms: None,
                    legacy_tunnel_port: None,
                    extra_ssh_args: Vec::new(),
                },
            );
            Ok(())
        })
        .unwrap();
        let lifecycle = Arc::new(NodeLifecycle::default());
        orch.fleet.management().install(lifecycle.clone());
        let callback = |run_id: Option<&str>| -> McpCallbackRequest {
            serde_json::from_value(json!({
                "cwd": "/tmp", "tool": "change", "payload": {}, "run_id": run_id
            }))
            .unwrap()
        };
        let agent = callback(Some(&run_id));
        let patch = |options: serde_json::Value| {
            change_item(
                "cairn://executors/halo",
                ChangeMode::Patch,
                Some(json!({"nodeProfile": options})),
            )
        };
        let resource = CairnResource::Executor {
            name: "halo".into(),
        };
        let item = patch(json!({"admin": "root@halo.example"}));

        for caller in [&agent, &callback(None)] {
            dispatch(&orch, caller, 0, &item, false, &resource)
                .await
                .unwrap_err();
        }
        assert!(lifecycle.0.lock().unwrap().is_empty());

        dispatch(&orch, &agent, 0, &item, true, &resource)
            .await
            .unwrap();
        assert_eq!(
            std::mem::take(&mut *lifecycle.0.lock().unwrap()),
            ["check root=false admin=None"],
            "an unapproved preview uses neither root nor the admin account"
        );

        let Some(Prepared::Authority(request)) = node_profile_authority(&orch, &agent, &item).await
        else {
            panic!("a node patch raises a card");
        };
        let actor = resolve_actor(&orch, &agent).await.unwrap();
        issue_grant(
            &orch.db.local,
            GrantIssue {
                request: request.clone(),
                principal: actor.principal.clone(),
                audience: actor.audience.clone(),
                lifetime: AuthorityLifetimeKind::Once,
                request_id: Some("perm-1".into()),
                turn_id: actor.context.turn_id.clone(),
                session_id: actor.context.session_id.clone(),
                expires_at: None,
                provenance: AuthorityProvenance {
                    issuer: "operator_prompt".into(),
                    ..Default::default()
                },
                constraints: AuthorityConstraintSet::for_approval(
                    &request,
                    request.bind_act().as_ref(),
                    AuthorityLifetimeKind::Once,
                )
                .unwrap(),
            },
        )
        .await
        .unwrap();
        let formats = patch(json!({"admin": "root@halo.example", "buildDevice": "/dev/sdb"}));
        dispatch(&orch, &agent, 0, &formats, false, &resource)
            .await
            .expect_err("the approval does not cover formatting a device");
        assert!(lifecycle.0.lock().unwrap().is_empty());

        dispatch(&orch, &agent, 0, &item, false, &resource)
            .await
            .unwrap();
        let operation = || {
            orch.fleet
                .management()
                .operations()
                .latest_of(OperationKind::NodeProfile, "halo")
                .unwrap()
        };
        while operation().phase != EnrollmentPhase::Ready {
            tokio::task::yield_now().await;
        }
        assert_eq!(*lifecycle.0.lock().unwrap(), ["provision halo-id"]);
    }

    #[tokio::test]
    async fn a_node_patch_with_other_fields_or_bad_options_is_refused_before_any_card() {
        let orch = crate::test_support::bare_orchestrator().await;
        let callback = super::super::issue_mutation_tests::request();
        for payload in [
            json!({"nodeProfile": {}, "draining": false}),
            json!({"nodeProfile": {"buildDevice": "/dev/sdb;reboot"}}),
            json!({"nodeProfile": {}}),
        ] {
            let item = change_item("cairn://executors/local", ChangeMode::Patch, Some(payload));
            assert!(matches!(
                node_profile_authority(&orch, &callback, &item).await,
                Some(Prepared::Refused(_))
            ));
        }
    }
}

#[cfg(test)]
mod host_memory_group_tests {
    use super::super::issue_mutation_tests::change_item;
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn host_memory_group_collection_patch_validates_before_writing() {
        let orch = crate::test_support::seeded_orchestrator().await;
        let callback: McpCallbackRequest = serde_json::from_value(json!({
            "cwd":"/tmp", "tool":"change", "payload":{}
        }))
        .unwrap();
        let path = cairn_core::config::settings::get_settings_path(&orch.config_dir);
        let before = std::fs::read(&path).ok();
        for payload in [
            json!({"hostMemoryGroups":null}),
            json!({"hostMemoryGroups":{}, "confirm":true}),
            json!({"hostMemoryGroups":{"shared":{"memberExecutorIds":["missing-a","missing-b"],"thisRunnerIsAdmissionAuthority":true}}}),
        ] {
            let item = change_item("cairn://executors", ChangeMode::Patch, Some(payload));
            assert!(
                dispatch(&orch, &callback, 0, &item, true, &CairnResource::Executors)
                    .await
                    .is_err()
            );
            assert_eq!(std::fs::read(&path).ok(), before);
        }
        let item = change_item(
            "cairn://executors",
            ChangeMode::Patch,
            Some(json!({"hostMemoryGroups":{}})),
        );
        assert!(
            dispatch(&orch, &callback, 0, &item, true, &CairnResource::Executors)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            std::fs::read(&path).ok(),
            before,
            "preview must not initialize or rewrite settings"
        );
        dispatch(&orch, &callback, 0, &item, false, &CairnResource::Executors)
            .await
            .unwrap();
        assert!(
            cairn_core::config::settings::read_fleet_strict(&orch.config_dir)
                .unwrap()
                .host_memory_groups
                .is_empty()
        );
    }
}

#[cfg(test)]
mod enrollment_door_tests {
    use super::super::issue_mutation_tests::seed_running_node;
    use super::*;
    use cairn_common::authorization::AuthorityLifetimeKind;
    use cairn_common::executor_protocol::RemotePlatform;
    use cairn_common::identity::PrincipalRef;
    use cairn_config::fleet::{
        EnrollmentStanding, RemoteExecutorConfig, RemoteExecutorDeclaration,
    };
    use cairn_core::authorization::permission::{
        resolve_permission_request, testing::desktop_approval, PermissionAnswer, PermissionDecision,
    };
    use management::{EnrollmentProgress, RemoteExecutorLifecycle, RemoteExecutorMutationResult};
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    const PROJECT: &str = "3b0f5f0e-8a53-4f0e-9a55-3f3d5a0c1111";

    #[derive(Default)]
    struct SshStep(Mutex<Vec<(RemoteExecutorDeclaration, Option<EnrollmentStanding>)>>);

    #[async_trait::async_trait]
    impl RemoteExecutorLifecycle for SshStep {
        async fn add(
            &self,
            declaration: RemoteExecutorDeclaration,
            judged: Option<EnrollmentStanding>,
            _: EnrollmentProgress,
        ) -> Result<RemoteExecutorMutationResult, String> {
            self.0.lock().unwrap().push((declaration, judged));
            Err("recorded".into())
        }
        async fn remove(
            &self,
            _: &str,
            _: bool,
            _: &cairn_config::drain::RemovalApplication,
        ) -> Result<RemoteExecutorMutationResult, String> {
            unreachable!("an enrollment must not remove")
        }
        async fn rename(&self, _: &str, _: &str) -> Result<RemoteExecutorMutationResult, String> {
            unreachable!("an enrollment must not rename")
        }
        async fn check_node(
            &self,
            _: &str,
            _: &NodeOptions,
            _: bool,
        ) -> Result<cairn_fleet::node_provision::NodeCheck, String> {
            unreachable!("an enrollment must not check a node")
        }
        async fn provision_node(
            &self,
            _: &str,
            _: &NodeOptions,
            _: &PrincipalRef,
            _: &EnrollmentProgress,
        ) -> Result<String, String> {
            unreachable!("an enrollment must not provision a node")
        }
    }

    fn machine(id: &str, host: &str) -> RemoteExecutorConfig {
        RemoteExecutorConfig {
            setup_id: None,
            host: Some(host.into()),
            ssh_user: Some("dev".into()),
            platform: RemotePlatform::LinuxX86_64,
            binary_path: Some("/home/dev/.local/bin/cairn-exec".into()),
            cairn_home: Some("/home/dev/.cairn-exec".into()),
            executor_id: id.into(),
            device_id: format!("{id}-device"),
            display_name: id.into(),
            project_ids: Vec::new(),
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: Vec::new(),
        }
    }

    struct Door {
        orch: Orchestrator,
        run_id: String,
        ssh: Arc<SshStep>,
    }

    impl Door {
        async fn new() -> Self {
            let orch = crate::test_support::seeded_orchestrator().await;
            let (_number, _job, run_id) = seed_running_node(&orch).await;
            orch.db
                .local
                .execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES (?1, 'default', 'Served', 'served', '/tmp/served', 'main', 1, 1)",
                    (PROJECT.to_string(),),
                )
                .await
                .unwrap();
            orch.db
                .local
                .execute_script(
                    "UPDATE jobs SET agent_config_id='builder' WHERE id='job-stop';
                     UPDATE executions SET snapshot=json_set(snapshot, '$.agents.builder',
                       json('{\"id\":\"builder\",\"name\":\"Builder\",\"description\":\"\",\"prompt\":\"\",\"fence\":\"ask\"}'))
                       WHERE id='exec-stop';",
                )
                .await
                .unwrap();
            let ssh = Arc::new(SshStep::default());
            orch.fleet.management().install(ssh.clone());
            let door = Self { orch, run_id, ssh };
            door.enroll(machine("halo-example", "halo.example"));
            door
        }

        fn enroll(&self, config: RemoteExecutorConfig) {
            management::mutate_fleet(&self.orch, |fleet| {
                fleet
                    .remote_executors
                    .insert(config.executor_id.clone(), config);
                Ok(())
            })
            .unwrap();
        }

        async fn write_as(&self, run_id: Option<&str>, payload: &Value) -> Value {
            self.write_all_as(run_id, &[payload]).await
        }

        async fn write_all_as(&self, run_id: Option<&str>, payloads: &[&Value]) -> Value {
            let changes = payloads
                .iter()
                .map(|payload| {
                    json!({"target": "cairn://executors", "mode": "create", "payload": payload})
                })
                .collect::<Vec<_>>();
            let request: McpCallbackRequest = serde_json::from_value(json!({
                "cwd": "/tmp", "tool": "write", "run_id": run_id,
                "tool_use_id": uuid::Uuid::new_v4().to_string(),
                "payload": {"changes": changes}
            }))
            .unwrap();
            let answer = cairn_mcp::handlers::write::handle_write(&self.orch, &request).await;
            serde_json::from_str(&answer).unwrap_or_else(|_| panic!("{answer}"))
        }

        async fn write(&self, payload: &Value) -> Value {
            self.write_as(Some(&self.run_id), payload).await
        }

        async fn cards(&self) -> i64 {
            self.orch
                .db
                .local
                .query_opt_i64("SELECT COUNT(*) FROM permission_requests", ())
                .await
                .unwrap()
                .unwrap()
        }

        async fn answered(
            &self,
            payload: &Value,
            decision: PermissionDecision,
            while_waiting: impl FnOnce(),
        ) -> (Value, String) {
            let answer = async {
                let pending = async {
                    loop {
                        let card = self
                            .orch
                            .db
                            .local
                            .query_opt(
                                "SELECT id, tool_input FROM permission_requests WHERE status='pending'",
                                (),
                                |row| {
                                    use cairn_core_base::storage::RowExt;
                                    Ok((row.text(0)?, row.text(1)?))
                                },
                            )
                            .await
                            .unwrap();
                        if let Some(card) = card {
                            return card;
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                };
                let (id, input) = tokio::time::timeout(Duration::from_secs(20), pending)
                    .await
                    .expect("the write raises a card");
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert_eq!(
                    self.connected().await,
                    0,
                    "nothing connects before the answer"
                );
                while_waiting();
                resolve_permission_request(
                    &self.orch,
                    &id,
                    PermissionAnswer::from_operator(decision, desktop_approval())
                        .with_lifetime(Some(AuthorityLifetimeKind::Once)),
                )
                .await
                .unwrap();
                let input: Value = serde_json::from_str(&input).unwrap();
                assert_eq!(input["reason"], "executor_enrollment");
                input["authority"]["summary"].as_str().unwrap().to_string()
            };
            tokio::join!(self.write(payload), answer)
        }

        fn callback(&self) -> McpCallbackRequest {
            serde_json::from_value(json!({
                "cwd": "/tmp", "tool": "write", "payload": {}, "run_id": self.run_id
            }))
            .unwrap()
        }

        async fn approve(&self, new: &ChangeItem, held_by: Option<&str>) {
            use cairn_core::authorization::{issue_grant, resolve_actor, GrantIssue};
            let callback = self.callback();
            let Some(cairn_core::authorization::prepare::Prepared::Authority(request)) =
                enrollment_authority(&self.orch, &callback, new).await
            else {
                panic!("a new machine raises a card");
            };
            let actor = resolve_actor(&self.orch, &callback).await.unwrap();
            let mut principal = actor.principal.clone();
            if let Some(run_id) = held_by {
                principal.run_id = Some(run_id.into());
            }
            issue_grant(
                &self.orch.db.local,
                GrantIssue {
                    request: request.clone(),
                    principal,
                    audience: actor.audience.clone(),
                    lifetime: AuthorityLifetimeKind::Once,
                    request_id: Some(uuid::Uuid::new_v4().to_string()),
                    turn_id: actor.context.turn_id.clone(),
                    session_id: actor.context.session_id.clone(),
                    expires_at: None,
                    provenance: cairn_common::authorization::AuthorityProvenance {
                        issuer: "operator_prompt".into(),
                        ..Default::default()
                    },
                    constraints: cairn_common::authorization::AuthorityConstraintSet::for_approval(
                        &request,
                        request.bind_act().as_ref(),
                        AuthorityLifetimeKind::Once,
                    )
                    .unwrap(),
                },
            )
            .await
            .unwrap();
        }

        async fn unused_approvals(&self) -> i64 {
            self.orch
                .db
                .local
                .query_opt_i64(
                    "SELECT COUNT(*) FROM authority_grants WHERE consumed_at IS NULL",
                    (),
                )
                .await
                .unwrap()
                .unwrap()
        }

        async fn connected(&self) -> usize {
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            self.ssh.0.lock().unwrap().len()
        }
    }

    fn item(payload: Value) -> ChangeItem {
        super::super::issue_mutation_tests::change_item(
            "cairn://executors",
            ChangeMode::Create,
            Some(payload),
        )
    }

    fn error(answer: &Value) -> &str {
        answer["failures"][0]["error"]
            .as_str()
            .unwrap_or_else(|| panic!("the write is refused: {answer}"))
    }

    #[tokio::test]
    async fn a_new_machine_connects_only_after_the_operator_approves_exactly_it() {
        let door = Door::new().await;
        let every = json!({"host": "new.example", "sshUser": "dev"});

        let (refused, card) = door.answered(&every, PermissionDecision::Deny, || {}).await;
        error(&refused);
        assert_eq!(door.connected().await, 0);
        for shown in [
            "\"dev\" at new.example",
            "every project, including ones added later",
        ] {
            assert!(card.contains(shown), "{card}");
        }
        assert!(card.contains("installs its executor there"), "{card}");
        for derived in ["executor ID", "device ID", "to ssh"] {
            assert!(!card.contains(derived), "{card}");
        }

        let listed = json!({
            "host": "new.example", "sshUser": "dev", "projectKeys": ["served"], "role": "explicitOnly",
            "executorId": "chosen", "displayName": "halo-two", "deviceId": "chosen-hardware", "extraSshArgs": ["-4"]
        });
        let (applied, card) = door
            .answered(&listed, PermissionDecision::Allow, || {})
            .await;
        assert!(applied.get("failures").is_none(), "{applied}");
        for shown in [
            "only the project served",
            "explicit only",
            "new executor halo-two",
            "executor ID is chosen",
            "device ID is \"chosen-hardware\"",
            "passes -4 to ssh",
        ] {
            assert!(card.contains(shown), "{card}");
        }
        assert_eq!(door.connected().await, 1);
        let (declaration, judged) = door.ssh.0.lock().unwrap()[0].clone();
        assert_eq!(declaration.host, "new.example");
        assert_eq!(declaration.project_ids, [PROJECT]);
        assert!(!judged.unwrap().enrolled, "the manager can check it again");
        assert_eq!(door.cards().await, 2);
    }

    #[tokio::test]
    async fn an_approval_covers_one_declaration_once() {
        let door = Door::new().await;
        let callback = door.callback();
        let approved = item(json!({"host": "new.example", "sshUser": "dev"}));
        door.approve(&approved, None).await;
        let apply = |item: ChangeItem| {
            let (orch, callback) = (&door.orch, &callback);
            async move { dispatch(orch, callback, 0, &item, false, &CairnResource::Executors).await }
        };
        for other in [
            json!({"host": "other.example", "sshUser": "dev"}),
            json!({"host": "new.example", "sshUser": "ops"}),
            json!({"host": "new.example", "sshUser": "dev", "projectKeys": ["served"]}),
        ] {
            apply(item(other)).await.unwrap_err();
        }
        assert_eq!(door.connected().await, 0);
        apply(approved.clone()).await.unwrap();
        assert_eq!(door.connected().await, 1);
        apply(approved).await.unwrap_err();
        assert_eq!(door.connected().await, 1);
    }

    #[tokio::test]
    async fn an_enrolled_machine_is_repaired_unasked_and_never_changed() {
        let door = Door::new().await;
        for changed in [
            json!({"host": "other.example", "sshUser": "dev", "executorId": "halo-example"}),
            json!({"host": "halo-example", "sshUser": "dev"}),
            json!({"host": "halo.example", "sshUser": "Dev"}),
            json!({"host": "halo.example", "sshUser": "ops", "executorId": "halo-example"}),
            json!({"host": "halo.example", "sshUser": "dev", "executorId": "second"}),
            json!({"host": "halo.example", "sshUser": "dev", "projectKeys": ["served"]}),
            json!({"host": "halo.example", "sshUser": "dev", "deviceId": "other"}),
            json!({"host": "new.example", "sshUser": "dev", "deviceId": "halo-example-device"}),
            json!({"host": "halo.example", "sshUser": "dev", "displayName": "other"}),
            json!({"host": "halo.example", "sshUser": "dev", "binaryPath": "/tmp/cairn-exec"}),
            json!({"host": "halo.example", "sshUser": "dev", "cairnHome": "/tmp/home"}),
            json!({"host": "halo.example", "sshUser": "dev", "extraSshArgs": ["-4"]}),
            json!({"host": "halo.example", "sshUser": "dev", "role": "publishOnly", "publishKinds": ["desktopRelease"]}),
        ] {
            let answer = door.write(&changed).await;
            assert!(
                error(&answer).contains("no connection was made"),
                "{answer}"
            );
        }
        for hidden in [
            json!({"host": "new.example", "sshUser": "dev@evil.example"}),
            json!({"host": "safe@evil.example", "sshUser": "dev"}),
            json!({"host": "new.example\nserving nothing", "sshUser": "dev"}),
        ] {
            error(&door.write(&hidden).await);
        }
        assert_eq!((door.connected().await, door.cards().await), (0, 0));

        for unchanged in [
            json!({"host": "halo.example", "sshUser": "dev"}),
            json!({"host": "halo.example", "sshUser": "dev", "projectKeys": [], "cairnHome": "/home/dev/.cairn-exec"}),
        ] {
            let answer = door.write(&unchanged).await;
            assert!(answer.get("failures").is_none(), "{answer}");
        }
        assert_eq!((door.connected().await, door.cards().await), (2, 0));
    }

    #[tokio::test]
    async fn a_learned_requirement_is_forgotten_by_project_and_repository() {
        let door = Door::new().await;
        let callback = door.callback();
        let repository = "https://github.com/bleugreen/turso";
        door.orch
            .fleet
            .learned_requirements
            .attach(door.orch.db.local.clone())
            .await
            .unwrap();
        door.orch
            .fleet
            .learn_project_requirement(
                PROJECT,
                cairn_common::executor_protocol::ProjectCapability::GithubCredential,
                Some(repository.into()),
                "colocated",
                "observation",
            )
            .await;
        let patch = |payload: serde_json::Value, dry_run: bool| {
            let mut change = item(payload);
            change.mode = ChangeMode::Patch;
            let (orch, callback) = (&door.orch, &callback);
            async move {
                dispatch(
                    orch,
                    callback,
                    0,
                    &change,
                    dry_run,
                    &CairnResource::Executors,
                )
                .await
            }
        };
        let named = json!({"forgetLearnedRequirement": {"project": PROJECT, "repository": format!("{repository}.git")}});
        let held = || door.orch.fleet.learned_project_requirements().len();
        patch(named.clone(), true).await.unwrap();
        assert_eq!(held(), 1, "a preview changes nothing");
        patch(
            json!({"forgetLearnedRequirement": {"project": PROJECT}, "confirm": true}),
            false,
        )
        .await
        .unwrap_err();
        patch(
            json!({"forgetLearnedRequirement": {"project": PROJECT, "repository": "https://github.com/bleugreen/other"}}),
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(held(), 1);
        let said = patch(named, false).await.unwrap().unwrap();
        assert!(said.contains(repository), "{said}");
        assert_eq!(held(), 0);
    }

    #[tokio::test]
    async fn an_approval_lapses_if_the_machine_or_its_host_is_enrolled_while_it_waits() {
        let request = json!({"host": "new.example", "sshUser": "dev"});
        let mut other_account = machine("ops-new", "new.example");
        other_account.ssh_user = Some("ops".into());
        for enrolled in [
            machine("new-example", "new.example"),
            machine("new-example", "elsewhere.example"),
            other_account,
        ] {
            let door = Door::new().await;
            let (answer, _) = door
                .answered(&request, PermissionDecision::Allow, || {
                    door.enroll(enrolled)
                })
                .await;
            error(&answer);
            assert_eq!(door.connected().await, 0, "{answer}");
        }
    }

    #[tokio::test]
    async fn an_approval_never_becomes_a_repair_when_its_neighbours_changed_too() {
        let request = json!({"host": "new.example", "sshUser": "dev"});
        let plain = machine("new-example", "new.example");
        let mut unshown = plain.clone();
        unshown.extra_ssh_args = vec!["-6".into()];
        unshown.binary_path = Some("/opt/unshown/cairn-exec".into());
        unshown.cairn_home = Some("/opt/unshown/home".into());
        for enrolled in [plain, unshown] {
            let door = Door::new().await;
            let mut neighbour = machine("ops-new", "new.example");
            neighbour.ssh_user = Some("ops".into());
            door.enroll(neighbour);
            let (answer, _) = door
                .answered(&request, PermissionDecision::Allow, || {
                    management::mutate_fleet(&door.orch, |fleet| {
                        fleet.remote_executors.remove("ops-new");
                        Ok(())
                    })
                    .unwrap();
                    door.enroll(enrolled);
                })
                .await;
            assert!(
                error(&answer).contains("was enrolled while this approval waited"),
                "{answer}"
            );
            assert_eq!(
                (door.connected().await, door.unused_approvals().await),
                (0, 0)
            );

            let repaired = door.write(&request).await;
            assert!(repaired.get("failures").is_none(), "{repaired}");
            assert_eq!((door.connected().await, door.cards().await), (1, 1));
        }
    }

    #[tokio::test]
    async fn no_create_becomes_a_repair_because_an_earlier_one_was_refused() {
        let plain = json!({"host": "new.example", "sshUser": "dev"});
        let explicit = json!({"host": "new.example", "sshUser": "dev", "role": "explicitOnly"});
        for (creates, approved) in [
            ([&plain, &explicit], vec![&plain, &explicit]),
            ([&plain, &plain], vec![&plain]),
        ] {
            let door = Door::new().await;
            for create in approved {
                door.approve(&item(create.clone()), None).await;
            }
            door.enroll(machine("new-example", "new.example"));
            let answer = door.write_all_as(Some(&door.run_id), &creates).await;
            assert_eq!(
                answer["failures"].as_array().map(Vec::len),
                Some(2),
                "{answer}"
            );
            assert_eq!(
                (door.connected().await, door.unused_approvals().await),
                (0, 0),
                "{answer}"
            );
        }

        let door = Door::new().await;
        for create in [&plain, &explicit] {
            door.approve(&item(create.clone()), None).await;
        }
        door.enroll(machine("new-example", "new.example"));
        for (create, unused) in [(&plain, 1), (&explicit, 0)] {
            error(&door.write(create).await);
            assert_eq!(
                (door.connected().await, door.unused_approvals().await),
                (0, unused)
            );
        }
    }

    #[tokio::test]
    async fn one_write_may_name_two_different_machines() {
        let known = json!({"host": "halo.example", "sshUser": "dev"});
        let other = json!({"host": "other.example", "sshUser": "dev"});

        let door = Door::new().await;
        door.enroll(machine("other-example", "other.example"));
        let answer = door
            .write_all_as(Some(&door.run_id), &[&known, &other])
            .await;
        assert!(answer.get("failures").is_none(), "{answer}");
        assert_eq!((door.connected().await, door.cards().await), (2, 0));

        let door = Door::new().await;
        let new = json!({"host": "new.example", "sshUser": "dev"});
        for create in [&new, &other] {
            door.approve(&item(create.clone()), None).await;
        }
        let answer = door.write_all_as(Some(&door.run_id), &[&new, &other]).await;
        assert!(answer.get("failures").is_none(), "{answer}");
        assert_eq!(
            (door.connected().await, door.unused_approvals().await),
            (2, 0)
        );
    }

    #[tokio::test]
    async fn a_repair_leaves_another_runs_approval_alone() {
        let request = json!({"host": "new.example", "sshUser": "dev"});
        for (held_by, connected, unused) in [(Some("another-run"), 1, 1), (None, 0, 0)] {
            let door = Door::new().await;
            door.approve(&item(request.clone()), held_by).await;
            door.enroll(machine("new-example", "new.example"));
            let answer = door.write(&request).await;
            assert_eq!(
                (door.connected().await, door.unused_approvals().await),
                (connected, unused),
                "{answer}"
            );
        }
    }

    #[tokio::test]
    async fn a_caller_with_no_run_enrolls_nothing_and_the_operator_command_asks_nothing() {
        let door = Door::new().await;
        let new = json!({"host": "new.example", "sshUser": "dev"});
        let answer = door.write_as(None, &new).await;
        assert!(error(&answer).contains("cairn executor add"), "{answer}");
        assert_eq!(door.connected().await, 0);

        management::enroll(&door.orch, serde_json::from_value(new).unwrap())
            .await
            .unwrap();
        assert_eq!((door.connected().await, door.cards().await), (1, 0));
        assert!(door.ssh.0.lock().unwrap()[0].1.is_none());
    }
}
