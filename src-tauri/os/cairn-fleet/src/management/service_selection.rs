use super::*;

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

pub(super) fn floor_sentence(target: Option<&str>, machine: &str) -> String {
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

pub(super) fn target_os(target: Option<&str>) -> Option<&'static str> {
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

pub(super) fn host_target() -> Option<&'static str> {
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
    orch: &dyn ManagementHost,
    reference: &str,
    changes: &MachineServiceChanges,
) -> Result<MachineServicePlan, String> {
    use cairn_config::fleet::MachineServiceKey;
    let executor_id = resolve_executor_reference(orch, reference)?;
    let machine = public_name(orch, &executor_id);
    let target = machine_target(orch, &executor_id, &machine);
    let current = cairn_config::settings::load_fleet(orch.config_dir()).machine_services;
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

pub(super) fn artifact_program(
    orch: &dyn ManagementHost,
    key: &cairn_config::fleet::MachineServiceKey,
    machine: &str,
    target: Option<&str>,
) -> String {
    let native =
        crate::project_services::pack_source::declared_machine_service(orch.config_dir(), key)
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

pub fn executor_device_id(orch: &dyn ManagementHost, executor_id: &str) -> String {
    if let Some(config) = cairn_config::settings::load_fleet(orch.config_dir())
        .remote_executors
        .get(executor_id)
    {
        return config.device_id.clone();
    }
    orch.fleet()
        .attached_executor_device_id(executor_id)
        .unwrap_or_default()
}

pub fn machine_service_request(
    orch: &dyn ManagementHost,
    plan: &MachineServicePlan,
) -> cairn_common::authorization::AuthorityRequest {
    use cairn_common::authorization::{
        ActDigest, AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityRequest,
        AuthorityScope,
    };
    let runner = orch.runner_device_id();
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
    orch: &dyn ManagementHost,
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
    orch.apply_machine_services("machine-service selection");
    orch.announce_machine_services();
    Ok(summaries)
}

pub(super) fn machine_target(
    orch: &dyn ManagementHost,
    executor_id: &str,
    machine: &str,
) -> Option<&'static str> {
    orch.fleet()
        .attached_executor_platform(machine)
        .or_else(|| {
            cairn_config::settings::load_fleet(orch.config_dir())
                .remote_executors
                .get(executor_id)
                .map(|config| config.platform)
        })
        .map(|platform| platform.target())
}

pub(super) fn is_fleet_service(
    orch: &dyn ManagementHost,
    key: &cairn_config::fleet::MachineServiceKey,
) -> bool {
    crate::project_services::pack_source::declared_machine_service(orch.config_dir(), key)
        .and_then(|declared| declared.package.ok())
        .is_some_and(|package| {
            package.declaration.placement == crate::project_services::declaration::Placement::Fleet
        })
}

pub(super) fn check_selectable(
    orch: &dyn ManagementHost,
    key: &cairn_config::fleet::MachineServiceKey,
    machine: &str,
    target: Option<&str>,
    selection: &cairn_config::fleet::MachineSelection,
) -> Result<(), String> {
    let Some(declared) =
        crate::project_services::pack_source::declared_machine_service(orch.config_dir(), key)
    else {
        let known: Vec<String> =
            crate::project_services::pack_source::declared_machine_services(orch.config_dir())
                .into_iter()
                .map(|declared| declared.key.to_string())
                .collect();
        return Err(format!(
            "{} (machine services installed: {})",
            crate::project_services::pack_source::undeclared_reason(orch.config_dir(), key),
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
    if package.declaration.placement == crate::project_services::declaration::Placement::Fleet {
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
