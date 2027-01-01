use super::*;
use crate::handle::*;
use cairn_common::executor_protocol::ExecutorRuntimePolicy;

pub async fn activate_placement_profile(
    orch: &dyn ManagementHost,
    name: &str,
) -> Result<cairn_config::fleet::FleetConfig, String> {
    let mut next = cairn_config::settings::load_fleet(orch.config_dir());
    next.activate_placement_profile(name)?;
    apply_placement_profile_config(orch, next, name).await
}

pub async fn apply_placement_profile_config(
    orch: &dyn ManagementHost,
    next: cairn_config::fleet::FleetConfig,
    name: &str,
) -> Result<cairn_config::fleet::FleetConfig, String> {
    let previous = cairn_config::settings::load_fleet(orch.config_dir());
    let mut changes = Vec::new();
    for machine in orch.fleet().attached_machines(unix_time_ms()) {
        let executor_id = machine.identity.executor_id;
        let generation = machine.generation;
        let policy_key = if executor_id == cairn_config::fleet::COLOCATED_EXECUTOR_ID {
            cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME
        } else {
            executor_id.as_str()
        };
        let baseline = |config: &cairn_config::fleet::FleetConfig| {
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

    cairn_config::settings::set_fleet(orch.config_dir(), &next)?;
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
                    cairn_config::settings::set_fleet(orch.config_dir(), &previous)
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

pub(super) fn sync_desired_profile_policies(
    orch: &dyn ManagementHost,
    config: &cairn_config::fleet::FleetConfig,
) {
    for policy_key in std::iter::once(cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME)
        .chain(config.remote_executors.keys().map(String::as_str))
    {
        let policy = config
            .active_placement_profile()
            .executor_policy_overrides
            .get(policy_key)
            .cloned()
            .unwrap_or_else(|| config.resolve_executor_policy(policy_key));
        let executor_id = if policy_key == cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME {
            cairn_config::fleet::COLOCATED_EXECUTOR_ID
        } else {
            policy_key
        };
        orch.fleet()
            .set_desired_executor_runtime_policy(executor_id, policy);
    }
}

#[doc(hidden)]
pub async fn apply_profile_runtime_policy(
    orch: &dyn ManagementHost,
    executor_id: &str,
    expected_generation: u64,
    policy: ExecutorRuntimePolicy,
) -> Result<Option<u64>, String> {
    let mut generation = expected_generation;
    let mut attempts = 0;
    loop {
        attempts += 1;
        match orch
            .fleet()
            .set_executor_runtime_policy(executor_id, generation, policy.clone())
            .await
        {
            Ok(_) => return Ok(Some(generation)),
            Err(error) => {
                let current_generation = orch
                    .fleet()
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
    orch: &dyn ManagementHost,
    reference: &str,
    expected_generation: u64,
    policy: ExecutorRuntimePolicy,
) -> Result<ExecutorRuntimePolicy, String> {
    policy.validate()?;
    let executor_id = resolve_executor_reference(orch, reference)?;
    ensure_current_generation(orch, &executor_id, expected_generation)?;

    let mut config = cairn_config::settings::load_fleet(orch.config_dir());
    let previous = config
        .executor_policies
        .insert(executor_id.clone(), policy.clone());
    cairn_config::settings::set_fleet(orch.config_dir(), &config)?;

    match orch
        .fleet()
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
            let _ = cairn_config::settings::set_fleet(orch.config_dir(), &config);
            Err(error)
        }
    }
}
