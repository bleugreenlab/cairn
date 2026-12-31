use super::*;

pub struct CheckPlacementQuestion {
    pub explicit_executor_name: Option<String>,
    pub selector: Option<ExecutorSelector>,
    pub verdict_platforms: Vec<String>,
    pub cross_verdict_targets: Vec<cairn_common::executor_protocol::CrossVerdictTarget>,
    pub compiles_rust: bool,
}

impl CheckPlacementQuestion {
    pub fn command_compiles_rust(command: &str) -> bool {
        cairn_common::executor_protocol::CellCommandClass::classify(command).compiles_rust()
    }
}

pub struct InfraScopeInputs<'a> {
    pub project_id: &'a str,
    pub job_id: &'a str,
    pub commit_sha: &'a str,
    pub repository: &'a str,
    pub mutation_policy: MutationPolicy,
    pub workspace_policy: Option<&'a cairn_config::project_settings::ExecutionProjectPolicy>,
    pub work_class: cairn_common::executor_protocol::PlacementWorkClass,
}

pub async fn plan_infra_scopes(
    host: Option<&dyn ChecksHost>,
    inputs: InfraScopeInputs<'_>,
    placements: &[CheckPlacementQuestion],
) -> Vec<InfraScopes> {
    let head = infra_suppression_scope(inputs.job_id, inputs.commit_sha);
    let mobility = batch_placement_mobility(&inputs.mutation_policy);
    let without_fleet_facts = || {
        placements
            .iter()
            .map(|placement| InfraScopes {
                head: head.clone(),
                fleet: None,
                environments: Vec::new(),
                platform_heads: InfraScopes::platform_heads_for(
                    inputs.job_id,
                    inputs.commit_sha,
                    &placement.verdict_platforms,
                ),
                fleet_blind: Vec::new(),
                lane_breaker: false,
            })
            .collect()
    };
    let Some(host) = host else {
        return without_fleet_facts();
    };
    let repair_epochs = cairn_fleet::repair::repair_epochs(&host.dbs().local).await;
    let repository = RepositoryLocator::ColocatedPath {
        project_id: inputs.project_id.to_string(),
        repository_id: inputs.project_id.to_string(),
        absolute_path: inputs.repository.to_string(),
    };
    let project_requirements = if let Some(policy) = inputs.workspace_policy {
        host.project_requirements_under(
            inputs.project_id,
            policy,
            std::path::Path::new(inputs.repository),
        )
    } else {
        match host.project_requirements(inputs.project_id, std::path::Path::new(inputs.repository))
        {
            Ok(requirements) => requirements,
            Err(error) => {
                log::warn!(
                    "No fleet suppression facts for project {}: {error}",
                    inputs.project_id
                );
                return without_fleet_facts();
            }
        }
    };
    placements
        .iter()
        .map(|placement| {
            let scope = cairn_fleet::eligibility::PlacementScope {
                project_id: inputs.project_id,
                repository: &repository,
                selector: placement
                    .selector
                    .as_ref()
                    .filter(|selector| !selector.is_empty()),
                pinned_executor_id: None,
                explicit_executor_name: placement.explicit_executor_name.as_deref(),
                resident_executor_id: None,
                mobility,
                cross_verdict_targets: &placement.cross_verdict_targets,
                verdict_platforms: &placement.verdict_platforms,
                avoided_executor_ids: &[],
                project_requirements: &project_requirements,
                work_class: inputs.work_class,
                compiles_rust: placement.compiles_rust,
                pipe_floor: cairn_common::pipe_health::PipeFloorWork::Process,
                publication: None,
                required_peer_features: &[],
                uses_project_caches: false,
                fenced_spawn: false,
                caller_jobs: [None, None],
            };
            let environments: Vec<(String, String)> = host
                .fleet()
                .eligible_environments(scope, &repair_epochs)
                .into_iter()
                .map(|(executor_id, identity)| {
                    (executor_id, crate::cache::infra_env_scope(&identity))
                })
                .collect();
            let eligible: Vec<String> = environments
                .iter()
                .map(|(executor_id, _)| executor_id.clone())
                .collect();
            InfraScopes {
                head: head.clone(),
                platform_heads: InfraScopes::platform_heads_for(
                    inputs.job_id,
                    inputs.commit_sha,
                    &placement.verdict_platforms,
                ),
                fleet: Some(crate::cache::infra_fleet_scope(
                    &host.fleet().capability_identity(scope, &repair_epochs),
                )),
                fleet_blind: host
                    .fleet()
                    .measurement_blindness(&eligible)
                    .into_iter()
                    .map(|machine| machine.name)
                    .collect(),
                environments,
                lane_breaker: false,
            }
        })
        .collect()
}

pub fn review_placement_occupancy(
    host: &dyn ChecksHost,
    project_id: &str,
    repository: &str,
    workspace_policy: Option<&cairn_config::project_settings::ExecutionProjectPolicy>,
    placement: &CheckPlacementQuestion,
) -> Result<cairn_fleet::occupancy::MachineOccupancy, String> {
    let locator = RepositoryLocator::ColocatedPath {
        project_id: project_id.to_string(),
        repository_id: project_id.to_string(),
        absolute_path: repository.to_string(),
    };
    let project_requirements = if let Some(policy) = workspace_policy {
        host.project_requirements_under(project_id, policy, Path::new(repository))
    } else {
        host.project_requirements(project_id, Path::new(repository))?
    };
    Ok(
        host.occupancy_for(cairn_fleet::eligibility::PlacementScope {
            project_id,
            repository: &locator,
            selector: placement
                .selector
                .as_ref()
                .filter(|selector| !selector.is_empty()),
            pinned_executor_id: None,
            explicit_executor_name: None,
            resident_executor_id: None,
            mobility: batch_placement_mobility(&MutationPolicy::PureVerdict),
            cross_verdict_targets: &placement.cross_verdict_targets,
            verdict_platforms: &placement.verdict_platforms,
            avoided_executor_ids: &[],
            project_requirements: &project_requirements,
            work_class: cairn_common::executor_protocol::PlacementWorkClass::ReviewChecks,
            compiles_rust: placement.compiles_rust,
            pipe_floor: cairn_common::pipe_health::PipeFloorWork::Process,
            publication: None,
            required_peer_features: &[],
            uses_project_caches: false,
            fenced_spawn: false,
            caller_jobs: [None, None],
        }),
    )
}

#[doc(hidden)]
pub fn head_infra_scopes(count: usize, job_id: &str, commit_sha: &str) -> Vec<InfraScopes> {
    (0..count)
        .map(|_| InfraScopes::head_only(job_id, commit_sha))
        .collect()
}

#[doc(hidden)]
pub fn reserve_batch_items(
    db: Arc<LocalDb>,
    project_id: &str,
    items: Vec<PlannedCheckBatchItem>,
) -> (
    Vec<PlannedCheckBatchItem>,
    HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>,
) {
    let mut admitted = Vec::with_capacity(items.len());
    let mut refused: HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>> =
        HashMap::new();
    for mut item in items {
        match claim_check_execution(
            db.clone(),
            project_id,
            &item.name,
            &item.input_hash,
            &item.infra_scopes,
        ) {
            Ok(CheckExecutionClaim::Suppressed(suppressed)) => {
                refused.insert(
                    item.index,
                    Err(CheckExecutionFailure::Suppressed(suppressed)),
                );
            }
            Ok(CheckExecutionClaim::Clear {
                avoid,
                avoid_platforms,
            }) => {
                item.avoid_executor_ids.extend(avoid);
                item.avoid_executor_ids.sort();
                item.avoid_executor_ids.dedup();
                if !avoid_platforms.is_empty() {
                    item.verdict_platforms.retain(|platform| {
                        !avoid_platforms
                            .iter()
                            .any(|avoided| avoided.eq_ignore_ascii_case(platform))
                    });
                }
                admitted.push(item);
            }
            Err(_) => admitted.push(item),
        }
    }
    (admitted, refused)
}

#[doc(hidden)]
pub fn refuse_unplaceable_items(
    fleet: &cairn_fleet::Fleet<()>,
    items: &mut Vec<PlannedCheckBatchItem>,
    allows_cross: bool,
) -> HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>> {
    let mut refused = HashMap::new();
    items.retain(|item| {
        let Some(failure) = unplaceable_failure(fleet, item, allows_cross) else {
            return true;
        };
        refused.insert(item.index, Err(failure));
        false
    });
    refused
}

fn unplaceable_failure(
    fleet: &cairn_fleet::Fleet<()>,
    item: &PlannedCheckBatchItem,
    allows_cross: bool,
) -> Option<CheckExecutionFailure> {
    use cairn_fleet::candidate_survey::UnplaceableReason;
    let cross_targets = if allows_cross {
        crate::run::wire::item_cross_verdict_targets(item)
    } else {
        Vec::new()
    };
    let reason = fleet.unplaceable_reason(
        item.executor.as_ref(),
        &item.verdict_platforms,
        &cross_targets,
    )?;
    Some(match reason {
        UnplaceableReason::NoCapableMachine(reason) => CheckExecutionFailure::NotPlaceable(reason),
        reason @ UnplaceableReason::UnknownExecutorName { .. } => {
            CheckExecutionFailure::UnknownExecutorName(configuration_error(reason))
        }
    })
}

pub(crate) fn found_no_machine<T>(result: &Result<T, CheckExecutionFailure>) -> bool {
    matches!(
        result,
        Err(CheckExecutionFailure::Substrate(failure))
            if matches!(
                failure.shape(),
                SubstrateFailureShape::NoMachine | SubstrateFailureShape::Capacity
            )
    )
}

// WHY: checks submitted before the enrolled list was loaded passed `refuse_unplaceable_items`
// unjudged; placement waits for the list, but its refusal does not say the configuration is wrong.
pub(crate) struct LatePlacementQuestion {
    items: Vec<PlannedCheckBatchItem>,
    allows_cross: bool,
}

impl LatePlacementQuestion {
    pub(crate) fn before_enrollment(
        fleet: &cairn_fleet::Fleet<()>,
        items: &[PlannedCheckBatchItem],
        allows_cross: bool,
    ) -> Option<Self> {
        (!fleet.enrolled_remotes_loaded()).then(|| Self {
            items: items.to_vec(),
            allows_cross,
        })
    }

    pub(crate) fn answer(
        &self,
        fleet: &cairn_fleet::Fleet<()>,
        outcome: &mut PlannedCheckBatchOutcome,
    ) {
        for item in &self.items {
            let Some(result) = outcome.results.get_mut(&item.index) else {
                continue;
            };
            if !found_no_machine(result) {
                continue;
            }
            if let Some(failure) = unplaceable_failure(fleet, item, self.allows_cross) {
                *result = Err(failure);
            }
        }
    }
}

pub async fn refuse_items_under_unreadable_config(
    host: &dyn ChecksHost,
    project_id: &str,
    items: &mut Vec<PlannedCheckBatchItem>,
) -> HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>> {
    if items.is_empty()
        || items
            .iter()
            .all(|item| item.sealed_workspace_check.is_some())
    {
        return HashMap::new();
    }
    let Err(refusal) = host.unsealed_config_readable(project_id).await else {
        return HashMap::new();
    };
    let mut refused = HashMap::new();
    items.retain(|item| {
        if item.sealed_workspace_check.is_some() {
            return true;
        }
        refused.insert(
            item.index,
            Err(CheckExecutionFailure::ConfigUnreadable(refusal.clone())),
        );
        false
    });
    refused
}

pub const CAPACITY_RETRY_BACKOFF_MS: u64 = 2_000;

pub struct CheckPatience {
    pub waiting_since_unix_ms: u64,
    pub mobility: PlacementMobility,
    pub work_class: cairn_common::executor_protocol::PlacementWorkClass,
}

impl CheckPatience {
    pub fn declare(batch: &PlannedCheckBatchRequest) -> Self {
        Self {
            waiting_since_unix_ms: unix_time_ms_for_checks(),
            mobility: batch_placement_mobility(&batch.mutation_policy),
            work_class: cairn_fleet::check_declaration::check_placement_work_class(batch.priority),
        }
    }

    pub fn for_group(
        &self,
        host: &dyn ChecksHost,
        batch: &PlannedCheckBatchRequest,
        selector: Option<&ExecutorSelector>,
        verdict_platforms: &[String],
        cross_verdict_targets: &[cairn_common::executor_protocol::CrossVerdictTarget],
        avoided_executor_ids: &[String],
    ) -> GroupWait {
        let repository = RepositoryLocator::ColocatedPath {
            project_id: batch.project_id.clone(),
            repository_id: batch.project_id.clone(),
            absolute_path: batch.repository.clone(),
        };
        let sealed = batch
            .items
            .first()
            .and_then(|item| item.sealed_workspace_check.as_ref());
        let project_requirements = if let Some(sealed) = sealed {
            let policy = cairn_config::project_settings::ExecutionProjectPolicy {
                setup_commands: sealed.setup_commands.clone(),
                populate: sealed.populate.clone(),
                requires: sealed.requires.clone(),
            };
            host.project_requirements_under(
                &batch.project_id,
                &policy,
                Path::new(&batch.repository),
            )
        } else {
            match host.project_requirements(&batch.project_id, Path::new(&batch.repository)) {
                Ok(requirements) => requirements,
                Err(description) => {
                    return GroupWait {
                        description,
                        relief_ms: None,
                        unforecastable: true,
                    }
                }
            }
        };
        GroupWait::from_occupancy(
            host.occupancy_for(cairn_fleet::eligibility::PlacementScope {
                project_id: &batch.project_id,
                repository: &repository,
                selector,
                pinned_executor_id: None,
                explicit_executor_name: batch.explicit_executor_name(),
                resident_executor_id: None,
                mobility: self.mobility,
                verdict_platforms,
                cross_verdict_targets,
                avoided_executor_ids,
                project_requirements: &project_requirements,
                work_class: self.work_class,
                compiles_rust: crate::run::wire::batch_command_class(&batch.items).compiles_rust(),
                pipe_floor: cairn_common::pipe_health::PipeFloorWork::Process,
                publication: None,
                required_peer_features: &[],
                uses_project_caches: batch.project_caches.is_some(),
                fenced_spawn: false,
                caller_jobs: [None, None],
            }),
        )
    }
}
