use cairn_common::executor_protocol::{
    EdgeId, EdgeRequirement, MaximumDisposition, WorkloadEnvelope,
};

use cairn_fleet::connection::AttachedMachine;
use cairn_fleet::model_room::{AdapterStageTarget, DedicatedStageTarget, InferenceWitnessSession};

use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EdgeWitness {
    pub edge: EdgeId,
    pub executor_build_id: String,
    pub boot_generation: String,
    pub fingerprint: String,
    pub measured_at_unix_ms: u64,
}

impl EdgeWitness {
    pub fn describe(&self) -> String {
        format!(
            "{:?} refused, measured at {} (unix ms) under build {}, boot {}, fingerprint {}",
            self.edge,
            self.measured_at_unix_ms,
            self.executor_build_id,
            self.boot_generation,
            self.fingerprint
        )
    }
}

pub fn edge_refused(machine: &AttachedMachine, edge: EdgeId) -> Result<EdgeWitness, String> {
    let name = &machine.name;
    let containment = machine
        .advertisement
        .capabilities
        .containment
        .as_ref()
        .ok_or_else(|| {
            format!("{name} reports no containment evidence, so its {edge:?} edge has none")
        })?;
    if edge == EdgeId::ExecutorInferenceRead
        && !containment
            .platform
            .is_some_and(|platform| platform.os() == "macos")
    {
        return Err(format!(
            "{name}: inference reads require a verified witness from the paired dev executor"
        ));
    }
    containment
        .satisfies(&WorkloadEnvelope {
            process_class: edge.definition().key.process_class,
            edges: vec![EdgeRequirement {
                edge,
                maximum_disposition: MaximumDisposition::Refused,
            }],
        })
        .map_err(|refusal| format!("{name}: {}", refusal.describe()))?;
    let observation = containment
        .observations
        .iter()
        .find(|observation| observation.edge == edge)
        .ok_or_else(|| format!("{name} carries no observation of {edge:?}"))?;
    let scope = observation
        .disposition
        .positive_scope()
        .ok_or_else(|| format!("{name}'s {edge:?} observation carries no positive scope"))?;
    Ok(EdgeWitness {
        edge,
        executor_build_id: containment.executor_build_id.clone(),
        boot_generation: containment.boot_generation.clone(),
        fingerprint: scope.invalidation_fingerprint.digest.clone(),
        measured_at_unix_ms: observation.observed_at_unix_ms,
    })
}

pub async fn executor_edge_refused(
    orch: &Orchestrator,
    executor_name: &str,
    edge: EdgeId,
) -> Result<EdgeWitness, String> {
    if edge == EdgeId::ExecutorInferenceRead && orch.fleet.has_inference_binding(executor_name) {
        return paired_linux_refused(orch, executor_name).await;
    }
    let machine = orch
        .fleet
        .attached_machines(cairn_fleet::unix_time_ms())
        .into_iter()
        .find(|machine| machine.name == executor_name)
        .ok_or_else(|| {
            format!(
                "{executor_name} is not connected, so its {edge:?} edge has no current measurement"
            )
        })?;
    edge_refused(&machine, edge)
}

const PAIRED_REFRESH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
const PAIRED_MAX_AGE_MS: u64 = 180_000;

async fn paired_deployment_scope(orch: &Orchestrator, host: &str) -> Result<String, String> {
    use sha2::{Digest, Sha256};
    let inventory = crate::orchestrator::inference::load_inventory(&orch.db.local).await?;
    let states = crate::orchestrator::inference_control::load_states(&orch.db.local).await?;
    let scope: Vec<_> = inventory
        .deployments
        .values()
        .filter(|deployment| {
            deployment
                .machines
                .iter()
                .any(|machine| machine.as_str() == host)
        })
        .map(|deployment| {
            let generation = states
                .get(&deployment.id)
                .map(|row| (row.updated_at, row.command_id.as_deref()));
            (
                deployment.id.as_str(),
                deployment.profile.as_str(),
                deployment.head.as_str(),
                &deployment.machines,
                generation,
            )
        })
        .collect();
    let bytes = serde_json::to_vec(&scope).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn reader_floor(
    orch: &Orchestrator,
    host: &str,
    evidence: Option<&cairn_fleet::model_room::PairedLinuxReadEvidence>,
) -> Result<EdgeWitness, String> {
    let machine = orch
        .fleet
        .attached_machines(cairn_fleet::unix_time_ms())
        .into_iter()
        .find(|machine| match evidence {
            Some(evidence) => {
                machine.identity.executor_id == evidence.general.executor_id
                    && machine.identity.device_id == evidence.general.device_id
                    && machine.executor_build_id.as_deref() == Some(evidence.general.build.as_str())
            }
            None => machine.name == host,
        })
        .ok_or_else(|| {
            format!("{host}: the paired reader's current containment evidence is absent")
        })?;
    edge_refused(&machine, EdgeId::KernelTlsAttach)
}

pub(crate) fn spawn_paired_linux_refresh(orch: Orchestrator) {
    cairn_common::task::spawn(async move {
        let mut ticks = tokio::time::interval(PAIRED_REFRESH_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            for host in orch.fleet.paired_inference_hosts() {
                if let Err(reason) = refresh_paired_linux(&orch, &host).await {
                    orch.fleet.clear_paired_linux_observation(&host);
                    log::debug!("paired inference witness for {host}: {reason}");
                }
            }
        }
    });
}

async fn refresh_paired_linux(orch: &Orchestrator, host: &str) -> Result<(), String> {
    let deployment_scope = paired_deployment_scope(orch, host).await?;
    let floor_before = reader_floor(orch, host, None)?;
    let evidence = orch.fleet.measure_paired_linux_reads(host).await?;
    let floor_after = reader_floor(orch, host, Some(&evidence))?;
    if paired_deployment_scope(orch, host).await? != deployment_scope
        || floor_before.boot_generation != floor_after.boot_generation
        || floor_before.fingerprint != floor_after.fingerprint
    {
        return Err(
            "paired inference deployment or reader floor changed during measurement".into(),
        );
    }
    orch.fleet.validate_paired_linux_sessions(host, &evidence)?;
    orch.fleet.record_paired_linux_observation(
        host,
        cairn_fleet::model_room::PairedLinuxObservation {
            evidence,
            deployment_scope,
            floor_scope: (floor_after.boot_generation, floor_after.fingerprint),
            measured_at_unix_ms: cairn_fleet::unix_time_ms(),
        },
    );
    Ok(())
}

async fn paired_linux_refused(orch: &Orchestrator, host: &str) -> Result<EdgeWitness, String> {
    paired_linux_witness(orch, host)
        .await
        .map(|paired| paired.witness)
}

#[doc(hidden)]
pub struct PairedReadWitness {
    pub witness: EdgeWitness,
    pub general: InferenceWitnessSession,
    pub inference: InferenceWitnessSession,
}

#[doc(hidden)]
pub async fn paired_host_containment(
    orch: &Orchestrator,
    target: &DedicatedStageTarget,
) -> Result<Vec<EdgeWitness>, String> {
    let paired = paired_linux_witness(orch, &target.host).await;
    let machines = orch.fleet.attached_machines(cairn_fleet::unix_time_ms());
    let witnesses = host_group_containment(target, &machines, paired)?;
    match orch.fleet.adapter_stage_target(&target.host)? {
        AdapterStageTarget::Dedicated(current) if current == *target => Ok(witnesses),
        _ => Err(format!(
            "{}'s inference pairing changed while its containment was checked",
            target.host
        )),
    }
}

#[doc(hidden)]
pub fn host_group_containment(
    target: &DedicatedStageTarget,
    machines: &[AttachedMachine],
    paired: Result<PairedReadWitness, String>,
) -> Result<Vec<EdgeWitness>, String> {
    let host = &target.host;
    let mut problems = Vec::new();
    let mut witnesses = Vec::new();
    let paired = match paired {
        Ok(paired) if paired.inference != target.session => {
            problems.push(format!(
                "{host}: the inference session is not the one its read witness measured"
            ));
            None
        }
        Ok(paired) => Some(paired),
        Err(problem) => {
            problems.push(problem);
            None
        }
    };
    if !target.group.contains(&target.general) {
        problems.push(format!(
            "{host}: its General enrollment is not in the enrolled host group"
        ));
    }
    for member in &target.group {
        let id = &member.executor_id;
        let Some(machine) = machines.iter().find(|machine| {
            machine.identity.executor_id == *id && machine.identity.device_id == member.device_id
        }) else {
            problems.push(format!(
                "{id} is enrolled on {host} but not attached, so its containment is unmeasured"
            ));
            continue;
        };
        match edge_refused(machine, EdgeId::KernelTlsAttach) {
            Ok(witness) => witnesses.push(witness),
            Err(problem) => problems.push(problem),
        }
        if *member != target.general {
            problems.push(format!(
                "{id} is enrolled on {host} and has no paired inference read witness"
            ));
            continue;
        }
        match &paired {
            Some(paired)
                if paired.general.executor_id == *id
                    && paired.general.device_id == member.device_id =>
            {
                witnesses.push(paired.witness.clone());
            }
            Some(_) => problems.push(format!(
                "{host}: the read witness measured a reader other than {id}"
            )),
            None => {}
        }
    }
    if problems.is_empty() {
        Ok(witnesses)
    } else {
        Err(problems.join("; "))
    }
}

async fn paired_linux_witness(
    orch: &Orchestrator,
    host: &str,
) -> Result<PairedReadWitness, String> {
    use cairn_common::executor_protocol::LinuxInferenceWitnessReply;
    use sha2::{Digest, Sha256};

    let observation = orch
        .fleet
        .paired_linux_observation(host)
        .ok_or_else(|| format!("{host}: no current paired inference read observation"))?;
    if cairn_fleet::unix_time_ms().saturating_sub(observation.measured_at_unix_ms)
        > PAIRED_MAX_AGE_MS
        || paired_deployment_scope(orch, host).await? != observation.deployment_scope
    {
        return Err(format!(
            "{host}: paired inference read observation is stale"
        ));
    }
    let evidence = observation.evidence;
    let floor = reader_floor(orch, host, Some(&evidence))?;
    if (floor.boot_generation.clone(), floor.fingerprint.clone()) != observation.floor_scope {
        return Err(format!(
            "{host}: the paired reader's kernel-floor scope has changed"
        ));
    }
    let reader_context = match &evidence.reads {
        LinuxInferenceWitnessReply::ReadsDenied { context } => context,
        LinuxInferenceWitnessReply::Ambient => {
            return Err(format!("{host}: inference reads reached their target"))
        }
        _ => {
            return Err(format!(
                "{host}: paired inference read evidence is incomplete"
            ))
        }
    };
    if evidence.target.credential_launch.is_none() {
        return Err(format!(
            "{host}: production credential launch evidence is absent"
        ));
    }
    orch.fleet
        .validate_paired_linux_target(host, &evidence)
        .await?;
    if cairn_fleet::unix_time_ms().saturating_sub(observation.measured_at_unix_ms)
        > PAIRED_MAX_AGE_MS
        || paired_deployment_scope(orch, host).await? != observation.deployment_scope
    {
        return Err(format!(
            "{host}: the paired observation expired or its deployment changed during validation"
        ));
    }
    let floor = reader_floor(orch, host, Some(&evidence))?;
    if (floor.boot_generation.clone(), floor.fingerprint.clone()) != observation.floor_scope {
        return Err(format!(
            "{host}: the paired reader floor changed during validation"
        ));
    }
    let measured_at_unix_ms = observation.measured_at_unix_ms;
    let scope = serde_json::to_vec(&(
        &evidence.general.executor_id,
        &evidence.general.device_id,
        evidence.general.generation,
        &evidence.general.build,
        &evidence.inference.executor_id,
        &evidence.inference.device_id,
        evidence.inference.generation,
        &evidence.inference.build,
        &evidence.target,
        reader_context,
        &floor.boot_generation,
        &floor.fingerprint,
    ))
    .map_err(|error| format!("encode paired witness scope: {error}"))?;
    orch.fleet.validate_paired_linux_sessions(host, &evidence)?;
    Ok(PairedReadWitness {
        witness: EdgeWitness {
            edge: EdgeId::ExecutorInferenceRead,
            executor_build_id: evidence.general.build.clone(),
            boot_generation: evidence.target.boot_id,
            fingerprint: format!("{:x}", Sha256::digest(scope)),
            measured_at_unix_ms,
        },
        general: evidence.general,
        inference: evidence.inference,
    })
}
