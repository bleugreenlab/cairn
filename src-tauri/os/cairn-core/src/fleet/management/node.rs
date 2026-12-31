use cairn_common::identity::PrincipalRef;
use cairn_config::drain::{DrainOwner, DrainRecord};
pub use cairn_fleet::node_provision::{split_ssh_target, NodeCheck, NodeOptions, NodePlan};

use super::*;
use crate::fleet::{MachineRole, COLOCATED_EXECUTOR_ID};

pub const NODE_DRAIN_REASON: &str = "cairn node add is applying the dedicated-node profile; if it is not running, run it again or lift this drain";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeTarget {
    pub executor_id: String,
    pub device_id: String,
    pub name: String,
    pub host: String,
    pub ssh_user: String,
}

fn enrolled_node(orch: &Orchestrator, reference: &str) -> Result<Option<String>, String> {
    if !reference.contains('@') {
        return resolve_executor_reference(orch, reference).map(Some);
    }
    let (user, host) = split_ssh_target(reference)?;
    let configured = crate::config::settings::load_fleet(&orch.config_dir);
    let matching = configured
        .remote_executors
        .values()
        .filter(|config| config.ssh_user == user && executor_names_match(&config.host, host))
        .collect::<Vec<_>>();
    match matching.as_slice() {
        [] => Ok(None),
        [config] => Ok(Some(config.executor_id.clone())),
        several => Err(format!(
            "{reference} is the SSH target of {} enrolled executors ({}); name the one you mean",
            several.len(),
            several
                .iter()
                .map(|config| config.display_name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

pub fn node_target(orch: &Orchestrator, reference: &str) -> Result<NodeTarget, String> {
    let executor_id = enrolled_node(orch, reference)?.ok_or_else(|| {
        format!(
            "{reference} is not enrolled; enroll it with `cairn executor add {reference}` first"
        )
    })?;
    if executor_id == COLOCATED_EXECUTOR_ID {
        return Err("this runner's own executor cannot become a dedicated node: the profile is for a remote Linux machine enrolled over SSH".into());
    }
    let configured = crate::config::settings::load_fleet(&orch.config_dir);
    let config = configured
        .remote_executors
        .get(&executor_id)
        .ok_or_else(|| {
            format!("{reference} is not an executor this runner enrolled over SSH, so there is no route to provision it")
        })?;
    let name = public_name(orch, &executor_id);
    if config.platform.os() != "linux" {
        return Err(format!(
            "{name} runs {}; the dedicated-node profile is Linux only",
            config.platform.os()
        ));
    }
    let role = configured.machine_role(&executor_id);
    if role != MachineRole::General {
        return Err(format!(
            "{name} is {}; only a general executor can become a dedicated node, because the profile prepares an account for agent commands",
            role.as_str()
        ));
    }
    Ok(NodeTarget {
        executor_id,
        device_id: config.device_id.clone(),
        name,
        host: config.host.clone(),
        ssh_user: config.ssh_user.clone(),
    })
}

pub fn node_warnings(name: &str, options: &NodeOptions) -> Vec<String> {
    options
        .build_device
        .iter()
        .map(|device| {
            format!(
                "{device} on {name} will be formatted and everything on it lost. {name}'s cells then start cold, because the warm ones stay on the old build root."
            )
        })
        .collect()
}

pub async fn check_node(
    orch: &Orchestrator,
    reference: &str,
    options: &NodeOptions,
) -> Result<NodePlan, String> {
    options.validate()?;
    if enrolled_node(orch, reference)?.is_none() {
        return Ok(NodePlan {
            name: reference.to_string(),
            enrolled: false,
            settled: false,
            changes: Vec::new(),
            warnings: node_warnings(reference, options),
            isolation_summary: None,
        });
    }
    let target = node_target(orch, reference)?;
    let check = orch
        .fleet
        .management()
        .lifecycle()?
        .check_node(&target.executor_id, options, true)
        .await?;
    let mut warnings = node_warnings(&target.name, options);
    warnings.extend(check.route_refusal);
    Ok(NodePlan {
        warnings,
        name: target.name,
        enrolled: true,
        settled: check.settled,
        changes: check.changes,
        isolation_summary: check.isolation_summary,
    })
}

// WHY: an unapproved caller sees what is pending without the runner using `admin` or sudo for it.
pub async fn preview_node(
    orch: &Orchestrator,
    reference: &str,
    options: &NodeOptions,
) -> Result<String, String> {
    options.validate()?;
    let target = node_target(orch, reference)?;
    let unprivileged = NodeOptions {
        admin: None,
        build_device: None,
        ..options.clone()
    };
    let check = orch
        .fleet
        .management()
        .lifecycle()?
        .check_node(&target.executor_id, &unprivileged, false)
        .await?;
    let mut lines = vec![format!(
        "Would {}",
        node_authority_request(orch, &target, options).summary
    )];
    lines.push(if check.changes.is_empty() {
        "Nothing is pending as far as the executor's own account can read.".into()
    } else {
        "Pending, as far as the executor's own account can read:".into()
    });
    lines.extend(check.changes.iter().map(|change| format!("- {change}")));
    Ok(lines.join("\n"))
}

pub enum NodeAuthority {
    Operator(Box<ProvenOperator>),
    Approved { grant_id: String },
}

impl NodeAuthority {
    // WHY: an approved agent acts on the operator's answer to a card, so its drain belongs to this
    // installation, the principal the desktop operator also lifts drains as.
    fn principal(&self, orch: &Orchestrator) -> PrincipalRef {
        match self {
            Self::Operator(operator) => operator.principal.clone(),
            Self::Approved { .. } => PrincipalRef::Machine {
                device_id: orch.anon_device_manager.device_id().to_string(),
            },
        }
    }

    fn label(&self) -> String {
        match self {
            Self::Operator(operator) => operator.label(),
            Self::Approved { grant_id } => format!("operator approval {grant_id}"),
        }
    }
}

pub fn node_authority_request(
    orch: &Orchestrator,
    target: &NodeTarget,
    options: &NodeOptions,
) -> cairn_common::authorization::AuthorityRequest {
    use cairn_common::authorization::{
        ActDigest, AuthorityAction, AuthorityMutation, AuthorityPlace, AuthorityRequest,
        AuthorityScope,
    };
    let runner = orch.anon_device_manager.device_id();
    let arguments = options.script_arguments(&target.ssh_user);
    let act = ActDigest::of("executor.node_profile", |encoder| {
        encoder.field("runner", &runner);
        encoder.field("executor", &target.executor_id);
        encoder.field("device", &target.device_id);
        encoder.field("machine", &target.name);
        encoder.field("host", &target.host);
        encoder.field("admin", options.admin.as_deref().unwrap_or_default());
        encoder.field("arguments", &arguments.len().to_string());
        for (index, argument) in arguments.iter().enumerate() {
            encoder.field(&format!("arguments[{index}]"), argument);
        }
    });
    AuthorityRequest::new(
        AuthorityScope::new(
            AuthorityPlace::Executor {
                runner_device_id: runner,
                executor_id: target.executor_id.clone(),
                device_id: target.device_id.clone(),
            },
            AuthorityAction::Enroll,
        ),
        AuthorityMutation::Update,
        node_approval_summary(target, options),
    )
    .with_act(act)
}

fn node_approval_summary(target: &NodeTarget, options: &NodeOptions) -> String {
    let route = match &options.admin {
        Some(admin) => format!("root through {admin}"),
        None => format!(
            "root through {}@{}'s passwordless sudo",
            target.ssh_user, target.host
        ),
    };
    let mut summary = format!(
        "make {name} a dedicated Cairn node, as {route}. This drains {name}, waits for its running work to finish, creates accounts, changes host-wide settings and firewall rules, and restarts its executor.",
        name = target.name
    );
    if options.orch_account {
        summary.push_str(" It also creates an account for an orchestrator.");
    }
    if let Some(port) = options.orch_port {
        summary.push_str(&format!(" Commands are refused port {port}."));
    }
    if !options.package_cache.is_empty() {
        let caches = options
            .package_cache
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        summary.push_str(&format!(" Commands may reach {}.", caches.join(", ")));
    }
    if options.tool_store {
        summary.push_str(
            " This enables the quota-bound package store on the Build volume and its catalog-only service for command cells.",
        );
    }
    match options.gpu_memory_reserve_gib {
        Some(0) => summary.push_str(" This clears the GPU memory reserve (0 GiB)."),
        Some(reserve) => summary.push_str(&format!(
            " This keeps {reserve} GiB of system RAM outside the co-host's resource partition for GPU use."
        )),
        None => {}
    }
    for warning in node_warnings(&target.name, options) {
        summary.push(' ');
        summary.push_str(&warning);
    }
    summary
}

pub fn provision_node(
    orch: &Orchestrator,
    reference: &str,
    options: NodeOptions,
    authority: &NodeAuthority,
) -> Result<EnrollmentStarted, String> {
    options.validate()?;
    let target = node_target(orch, reference)?;
    let management = orch.fleet.management();
    let lifecycle = management.lifecycle()?.clone();
    let operation = management.operations().start_kind(
        OperationKind::NodeProfile,
        &target.name,
        &target.host,
        &target.executor_id,
    );
    log::info!(
        "node profile {} for {}: started by {}",
        operation.id,
        target.name,
        authority.label()
    );
    let progress = management.operations().progress(&operation.id);
    let principal = authority.principal(orch);
    let emitter = orch.services.emitter.clone();
    cairn_common::task::spawn(async move {
        match lifecycle
            .provision_node(&target.executor_id, &options, &principal, &progress)
            .await
        {
            Ok(account) => progress.finished(account),
            Err(error) => progress.failed(error, EnrollmentCleanup::NotApplicable),
        }
        let _ = emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    });
    let _ = orch.services.emitter.emit_empty(ENROLLMENT_CHANGED_EVENT);
    Ok(EnrollmentStarted {
        operation_id: operation.id,
        name: operation.name,
        uri: operation.uri,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeHold {
    executor_id: String,
    own: Option<(PrincipalRef, u64)>,
}

impl NodeHold {
    pub fn is_ours(&self) -> bool {
        self.own.is_some()
    }
}

fn operator_drain(config: &FleetConfig, executor_id: &str) -> Option<DrainRecord> {
    config
        .drains
        .records(executor_id)
        .into_iter()
        .find(|record| record.owner == DrainOwner::Operator)
}

pub fn node_drain_left_standing(orch: &Orchestrator, executor_id: &str) -> bool {
    operator_drain(
        &crate::config::settings::load_fleet(&orch.config_dir),
        executor_id,
    )
    .is_some_and(|record| record.reason == NODE_DRAIN_REASON)
}

pub fn hold_node(
    orch: &Orchestrator,
    executor_id: &str,
    principal: &PrincipalRef,
) -> Result<NodeHold, String> {
    let at = drain_timestamp_ms(orch.services.clock.now())?;
    let own = mutate_fleet(orch, |config| {
        if operator_drain(config, executor_id).is_none() {
            config
                .drains
                .impose_operator(executor_id, principal, NODE_DRAIN_REASON, &[], at)?;
        }
        Ok(operator_drain(config, executor_id)
            .filter(|record| record.reason == NODE_DRAIN_REASON)
            .and_then(|record| Some((record.imposed_by()?.clone(), record.generation))))
    })?;
    Ok(NodeHold {
        executor_id: executor_id.to_string(),
        own,
    })
}

pub fn node_hold_stands(orch: &Orchestrator, hold: &NodeHold) -> bool {
    let config = crate::config::settings::load_fleet(&orch.config_dir);
    operator_drain(&config, &hold.executor_id).is_some_and(|record| match &hold.own {
        Some((_, generation)) => record.generation == *generation,
        None => true,
    })
}

pub fn release_node(orch: &Orchestrator, hold: &NodeHold) -> Result<(), String> {
    let Some((principal, generation)) = &hold.own else {
        return Ok(());
    };
    mutate_fleet(orch, |config| {
        config
            .drains
            .clear_own_operator(&hold.executor_id, principal, *generation)
    })
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_approval_summary_discloses_tool_store_activation() {
        let target = NodeTarget {
            executor_id: "executor-id".into(),
            device_id: "device-id".into(),
            name: "node".into(),
            host: "node.example".into(),
            ssh_user: "dev".into(),
        };
        let options = NodeOptions {
            tool_store: true,
            ..Default::default()
        };
        assert!(node_approval_summary(&target, &options).contains("quota-bound package store"));
        assert!(!node_approval_summary(&target, &NodeOptions::default()).contains("package store"));
    }

    #[test]
    fn node_approval_summary_describes_explicit_gpu_memory_reserve() {
        let target = NodeTarget {
            executor_id: "executor-id".into(),
            device_id: "device-id".into(),
            name: "cohost".into(),
            host: "cohost.example".into(),
            ssh_user: "dev".into(),
        };
        let summary = |gpu_memory_reserve_gib| {
            node_approval_summary(
                &target,
                &NodeOptions {
                    gpu_memory_reserve_gib,
                    ..Default::default()
                },
            )
        };
        assert!(!summary(None).contains("GPU"));
        assert!(summary(Some(96)).contains(
            "This keeps 96 GiB of system RAM outside the co-host's resource partition for GPU use."
        ));
        assert!(summary(Some(0)).contains("This clears the GPU memory reserve (0 GiB)."));
    }
}
