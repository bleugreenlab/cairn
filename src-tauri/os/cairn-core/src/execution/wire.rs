use crate::config::project_settings::{CheckCommand, CheckResourceClass};
use crate::execution::checks::{PlannedCheckBatchItem, PlannedCheckBatchRequest};
use crate::fleet::{
    CellPriority, CellRequest, CommandResourceIdentity, MutationPolicy, PureVerdictBatchItem,
};
use cairn_fleet::check_declaration::MemoryClass;
use cairn_fleet::check_declaration::{
    check_placement_work_class, configured_check_resource_key, heaviest_command_class,
};
use sha2::{Digest, Sha256};

// WHY: a short-lived input read by reference to derive a key; boxing the larger
// variant would buy an allocation and nothing else.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub enum CheckResourceIdentityInput {
    Configured {
        name: String,
        check: CheckCommand,
        #[serde(default)]
        memory_class: MemoryClass,
    },
    Checkpoint {
        name: String,
        command: String,
    },
}

pub(crate) fn declared_cross_verdict_targets(check: &CheckCommand) -> Vec<CrossVerdictTarget> {
    check
        .cross_targets
        .iter()
        .map(|target| CrossVerdictTarget {
            host_os: target.host_os.clone(),
            triple: target.triple.clone(),
            sysroot_digest: target.sysroot_digest.clone(),
        })
        .collect()
}

pub(super) fn item_cross_verdict_targets(
    item: &crate::execution::checks::PlannedCheckBatchItem,
) -> Vec<CrossVerdictTarget> {
    match &item.resource_identity {
        CheckResourceIdentityInput::Configured { check, .. } => {
            declared_cross_verdict_targets(check)
        }
        CheckResourceIdentityInput::Checkpoint { .. } => Vec::new(),
    }
}

pub(super) fn batch_cross_verdict_targets(
    batch: &PlannedCheckBatchRequest,
) -> Vec<CrossVerdictTarget> {
    if batch.producer.consumer == crate::execution::checks::CheckConsumer::MainCadence
        || batch.mutation_policy != MutationPolicy::PureVerdict
    {
        return Vec::new();
    }
    let mut items = batch.items.iter();
    let mut common = items
        .next()
        .map(item_cross_verdict_targets)
        .unwrap_or_default();
    for item in items {
        let other = item_cross_verdict_targets(item);
        common.retain(|target| other.contains(target));
    }
    common
}

pub(crate) const CHECK_MEMORY_CLASS_ENV: &str = "CAIRN_CHECK_MEMORY_CLASS";

fn memory_class_hint(input: &CheckResourceIdentityInput) -> Option<(String, String)> {
    match input {
        CheckResourceIdentityInput::Configured {
            check,
            memory_class,
            ..
        } if check.narrow_memory_class.is_some() => Some((
            CHECK_MEMORY_CLASS_ENV.to_string(),
            memory_class.as_str().to_string(),
        )),
        _ => None,
    }
}

fn resource_identity(input: &CheckResourceIdentityInput) -> CommandResourceIdentity {
    let (key, name) = match input {
        CheckResourceIdentityInput::Configured {
            name,
            check,
            memory_class,
        } => {
            let identity = CommandResourceIdentity {
                version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
                key: configured_check_resource_key(name, check),
                suite: Some(name.clone()).filter(|name| !name.is_empty()),
            };
            return match memory_class {
                MemoryClass::Heavy => identity,
                MemoryClass::Narrow => cairn_fleet::resource_profiles::narrow_identity(&identity),
            };
        }
        CheckResourceIdentityInput::Checkpoint { name, command } => {
            let mut hasher = Sha256::new();
            hasher.update(name.as_bytes());
            hasher.update([0]);
            hasher.update(command.as_bytes());
            (format!("{:x}", hasher.finalize()), name)
        }
    };
    CommandResourceIdentity {
        version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
        key,
        suite: Some(name.clone()).filter(|name| !name.is_empty()),
    }
}

#[cfg(test)]
pub(crate) fn check_resource_identity(name: &str, check: &CheckCommand) -> CommandResourceIdentity {
    resource_identity(&CheckResourceIdentityInput::Configured {
        name: name.to_string(),
        check: check.clone(),
        memory_class: MemoryClass::Heavy,
    })
}

use cairn_common::executor_protocol::{
    CellCommandClass, CellOwnerRef, CrossVerdictTarget, ExecutorSelector, PlacementMobility,
    PlacementWorkClass, ProcessBatchExecution, ProcessBatchItem, RepositoryLocator,
    ResourceReservation, ResourceReservationSource,
};

const PARKED_CHECK_WAIT_HORIZON_UNIX_MS: u64 = u64::MAX;

pub(crate) fn durable_check_request(build: impl FnOnce(u64) -> CellRequest) -> CellRequest {
    build(PARKED_CHECK_WAIT_HORIZON_UNIX_MS)
}

pub(crate) fn batch_placement_mobility(policy: &MutationPolicy) -> PlacementMobility {
    match policy {
        MutationPolicy::PureVerdict => PlacementMobility::SpillEligible,
        MutationPolicy::AllowDelta => PlacementMobility::PinnedOrColocated,
    }
}

pub(crate) fn batch_placement_work_class(
    priority: CellPriority,
    seat: &cairn_fleet::seat::CheckSeat,
) -> crate::fleet::PlacementWorkClass {
    match seat.merge_queue_cell() {
        Some(_) => crate::fleet::PlacementWorkClass::MergeQueue,
        None => check_placement_work_class(priority),
    }
}

pub(crate) struct CheckBatchWire {
    pub(crate) request: CellRequest,
    pub(crate) items: Vec<PureVerdictBatchItem>,
}

pub(crate) fn build_check_batch_wire(
    batch: &PlannedCheckBatchRequest,
    request_id: String,
    attempt_id: String,
    executor: Option<ExecutorSelector>,
    verdict_platforms: Vec<String>,
    avoided_executor_ids: Vec<String>,
) -> CheckBatchWire {
    let sealed = batch
        .items
        .first()
        .and_then(|item| item.sealed_workspace_check.as_ref());
    assert!(
        batch
            .items
            .iter()
            .all(|item| item.sealed_workspace_check.as_ref() == sealed),
        "one batch cannot mix sealed configurations"
    );
    let timeout_ms = batch
        .items
        .iter()
        .fold(0_u64, |sum, item| sum.saturating_add(item.timeout_ms));
    let command = batch
        .items
        .iter()
        .map(|item| item.name.as_str())
        .collect::<Vec<_>>()
        .join(" · ");
    let explicit_executor_name = batch.explicit_executor_name().map(str::to_string);
    let merge_queue = batch.seat.merge_queue_cell();
    let stated_admission = merge_queue
        .and_then(|cell| cell.companion_group)
        .map(|group| cairn_common::executor_protocol::StatedAdmission {
            exclusive: true,
            companion_group: Some(group),
            ..Default::default()
        });
    let request =
        durable_check_request(|wait_horizon_unix_ms| CellRequest {
            request_id,
            attempt_id,
            project_id: batch.project_id.clone(),
            repository: RepositoryLocator::ColocatedPath {
                project_id: batch.project_id.clone(),
                repository_id: batch.project_id.clone(),
                absolute_path: batch.repository.clone(),
            },
            base_commit: batch.sealed_commit.clone(),
            command_class: batch_command_class(&batch.items),
            placement_work_class: batch_placement_work_class(batch.priority, &batch.seat),
            command,
            owner: Some(batch.owner.clone()),
            cwd: String::new(),
            env: batch.env.clone(),
            priority: batch.priority,
            wait_horizon_unix_ms,
            waiting_since_unix_ms: unix_time_ms(),
            timeout_ms,
            mutation_policy: batch.mutation_policy.clone(),
            requesting_job_id: Some(batch.requesting_job_id.clone()),
            affinity_key: merge_queue.map(|cell| cell.affinity_key.clone()),
            executor,
            pinned_executor_id: None,
            placement_mobility: batch_placement_mobility(&batch.mutation_policy),
            verdict_platforms,
            cross_verdict_targets: batch_cross_verdict_targets(batch),
            avoided_executor_ids: avoided_executor_ids.clone(),
            sealed_workspace_check: batch
                .items
                .first()
                .and_then(|item| item.sealed_workspace_check.clone()),
            project_requirements: Default::default(),
            command_resource_identity: None,
            resource_reservation: declared_batch_reservation(&batch.items),
            learned_estimate: None,
            scratch_sync: None,
            pin_basis: None,
            explicit_executor_name,
            resident_executor_id: None,
            home_affinity: merge_queue.and_then(|cell| cell.warm_executor.clone()).map(
                |executor_id| cairn_common::executor_protocol::HomeAffinity {
                    runner_os: std::env::consts::OS.to_string(),
                    previous_executor_id: Some(executor_id),
                },
            ),
            publication: batch.publication,
            project_caches: batch.project_caches.clone(),
            required_peer_features: Vec::new(),
            fenced_spawn: false,
        });
    let items = batch
        .items
        .iter()
        .map(|item| PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: cairn_domain::CheckResultIdentity::new(
                &batch.project_id,
                &item.name,
                &item.input_hash,
            ),
            process: ProcessBatchItem {
                verdict_target: None,
                files: Vec::new(),
                stop_grace_ms: None,
                stated_admission,
                header: item.name.clone(),
                stream_id: item.stream_id.clone(),
                execution: ProcessBatchExecution::Direct,
                program: "bash".into(),
                args: vec!["-c".into(), item.command.clone()],
                env: {
                    let mut env = item.env.clone();
                    bind_runner_inputs(
                        &mut env,
                        item.sealed_workspace_check
                            .as_ref()
                            .map(|sealed| sealed.runner_inputs.as_str()),
                    );
                    env.extend(memory_class_hint(&item.resource_identity));
                    env
                },
                stdin: None,
                timeout_ms: item.timeout_ms,
                silence_bound_ms: 0,
                command_resource_identity: Some(resource_identity(&item.resource_identity)),
                verdict_environment_names: item.verdict_environment_names.clone(),
                sandbox_mode: None,
                environment: Default::default(),
            },
        })
        .collect();
    CheckBatchWire { request, items }
}

fn bind_runner_inputs(env: &mut Vec<(String, String)>, runner_inputs: Option<&str>) {
    if let Some(inputs) = runner_inputs {
        let key = cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV;
        env.retain(|(name, _)| name != key);
        env.push((key.into(), inputs.into()));
    }
}

#[test]
fn sealed_review_runner_inputs_replace_only_the_runner_input_key() {
    let key = cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV;
    let configured = vec![
        ("CAIRN_CHECK_MEMORY_CLASS".into(), "heavy".into()),
        ("CUSTOM".into(), "value".into()),
    ];
    let mut env = configured.clone();
    env.push((key.into(), "stale".into()));
    bind_runner_inputs(&mut env, Some("sealed"));
    assert_eq!(
        env,
        [configured, vec![(key.into(), "sealed".into())]].concat()
    );
}

pub(super) fn review_verdict_item(
    request: &CellRequest,
    result_identity: cairn_domain::CheckResultIdentity,
    recording: &crate::execution::checks::CheckAdoptionRecordingPlan,
) -> PureVerdictBatchItem {
    PureVerdictBatchItem {
        manual_request_id: None,
        process: ProcessBatchItem {
            verdict_target: None,
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission: None,
            header: result_identity.check_name.clone(),
            stream_id: recording.tool_use_id.clone(),
            execution: ProcessBatchExecution::Direct,
            program: "bash".into(),
            args: vec!["-c".into(), request.command.clone()],
            env: {
                let mut env = request.env.clone();
                bind_runner_inputs(
                    &mut env,
                    request
                        .sealed_workspace_check
                        .as_ref()
                        .map(|sealed| sealed.runner_inputs.as_str()),
                );
                env
            },
            stdin: None,
            timeout_ms: request.timeout_ms,
            silence_bound_ms: 0,
            command_resource_identity: request.command_resource_identity.clone(),
            verdict_environment_names: recording.plan.verdict_environment_names.clone(),
            sandbox_mode: None,
            environment: Default::default(),
        },
        result_identity,
    }
}

pub(crate) struct ReviewCheckWireInput {
    pub(crate) request_id: String,
    pub(crate) attempt_id: String,
    pub(crate) project_id: String,
    pub(crate) repository: String,
    pub(crate) base_commit: String,
    pub(crate) command: String,
    pub(crate) owner: Option<CellOwnerRef>,
    pub(crate) env: Vec<(String, String)>,
    pub(crate) priority: CellPriority,
    pub(crate) timeout_ms: u64,
    pub(crate) requesting_job_id: String,
    pub(crate) executor: Option<ExecutorSelector>,
    pub(crate) verdict_platforms: Vec<String>,
    pub(crate) resource_identity: CheckResourceIdentityInput,
    pub(crate) resource_class: CheckResourceClass,
}

pub(crate) fn build_review_check_request(input: ReviewCheckWireInput) -> CellRequest {
    durable_check_request(|wait_horizon_unix_ms| CellRequest {
        cross_verdict_targets: match &input.resource_identity {
            CheckResourceIdentityInput::Configured { check, .. } => {
                declared_cross_verdict_targets(check)
            }
            CheckResourceIdentityInput::Checkpoint { .. } => Vec::new(),
        },
        request_id: input.request_id,
        attempt_id: input.attempt_id,
        project_id: input.project_id.clone(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: input.project_id.clone(),
            repository_id: input.project_id.clone(),
            absolute_path: input.repository,
        },
        base_commit: input.base_commit,
        command_class: CellCommandClass::classify(&input.command),
        placement_work_class: PlacementWorkClass::ReviewChecks,
        command: input.command,
        owner: input.owner,
        cwd: String::new(),
        env: input
            .env
            .into_iter()
            .chain(memory_class_hint(&input.resource_identity))
            .collect(),
        priority: input.priority,
        wait_horizon_unix_ms,
        waiting_since_unix_ms: unix_time_ms(),
        timeout_ms: input.timeout_ms,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: Some(input.requesting_job_id),
        affinity_key: None,
        executor: input.executor,
        pinned_executor_id: None,
        placement_mobility: batch_placement_mobility(&MutationPolicy::PureVerdict),
        verdict_platforms: input.verdict_platforms,
        avoided_executor_ids: Vec::new(),
        sealed_workspace_check: None,
        project_requirements: Default::default(),
        command_resource_identity: Some(resource_identity(&input.resource_identity)),
        resource_reservation: declared_check_reservation(input.resource_class),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    })
}

pub(crate) fn declared_check_reservation(
    _resource_class: CheckResourceClass,
) -> ResourceReservation {
    ResourceReservation {
        stated: None,
        memory_bytes: 0,
        disk_growth_bytes: 0,
        concurrency_units: 0,
        source: ResourceReservationSource::Declared,
        measured_peak_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

pub(crate) fn declared_batch_reservation(items: &[PlannedCheckBatchItem]) -> ResourceReservation {
    let compatibility_class = if items
        .iter()
        .any(|item| item.resource_class == CheckResourceClass::Exclusive)
    {
        CheckResourceClass::Exclusive
    } else {
        CheckResourceClass::Shared
    };
    declared_check_reservation(compatibility_class)
}

pub(crate) fn batch_command_class(items: &[PlannedCheckBatchItem]) -> CellCommandClass {
    heaviest_command_class(
        items
            .iter()
            .map(|item| CellCommandClass::classify(&item.command)),
    )
}

fn unix_time_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
