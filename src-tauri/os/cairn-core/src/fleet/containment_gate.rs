use cairn_common::executor_protocol::{
    EdgeId, EdgeRequirement, ExecutorInspection, MaximumDisposition, WorkloadEnvelope,
};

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

pub fn edge_refused(inspection: &ExecutorInspection, edge: EdgeId) -> Result<EdgeWitness, String> {
    let name = &inspection.name;
    let containment = inspection
        .health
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
    let inspection = orch
        .fleet
        .inspect_executors(cairn_fleet::unix_time_ms())
        .into_iter()
        .find(|inspection| inspection.name == executor_name)
        .ok_or_else(|| {
            format!(
                "{executor_name} is not connected, so its {edge:?} edge has no current measurement"
            )
        })?;
    edge_refused(&inspection, edge)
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
    let inspection = orch
        .fleet
        .inspect_executors(cairn_fleet::unix_time_ms())
        .into_iter()
        .find(|inspection| match evidence {
            Some(evidence) => {
                inspection.health.identity.executor_id == evidence.general.executor_id
                    && inspection.health.identity.device_id == evidence.general.device_id
                    && inspection.executor_build_id.as_deref()
                        == Some(evidence.general.build.as_str())
            }
            None => inspection.name == host,
        })
        .ok_or_else(|| {
            format!("{host}: the paired reader's current containment evidence is absent")
        })?;
    edge_refused(&inspection, EdgeId::KernelTlsAttach)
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

pub(crate) struct PairedReadWitness {
    pub witness: EdgeWitness,
    pub general: InferenceWitnessSession,
    pub inference: InferenceWitnessSession,
}

pub(crate) async fn paired_host_containment(
    orch: &Orchestrator,
    target: &DedicatedStageTarget,
) -> Result<Vec<EdgeWitness>, String> {
    let paired = paired_linux_witness(orch, &target.host).await;
    let inspections = orch.fleet.inspect_executors(cairn_fleet::unix_time_ms());
    let witnesses = host_group_containment(target, &inspections, paired)?;
    match orch.fleet.adapter_stage_target(&target.host)? {
        AdapterStageTarget::Dedicated(current) if current == *target => Ok(witnesses),
        _ => Err(format!(
            "{}'s inference pairing changed while its containment was checked",
            target.host
        )),
    }
}

pub(crate) fn host_group_containment(
    target: &DedicatedStageTarget,
    inspections: &[ExecutorInspection],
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
        let Some(inspection) = inspections.iter().find(|inspection| {
            inspection.health.identity.executor_id == *id
                && inspection.health.identity.device_id == member.device_id
        }) else {
            problems.push(format!(
                "{id} is enrolled on {host} but not attached, so its containment is unmeasured"
            ));
            continue;
        };
        match edge_refused(inspection, EdgeId::KernelTlsAttach) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeObservation, EffectClass,
        Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope, ProbeVersion,
        RemotePlatform, EXECUTOR_PROTOCOL_VERSION,
    };

    const EDGE: EdgeId = EdgeId::ExecutorInferenceRead;

    fn fingerprint(digest: &str) -> Fingerprint {
        Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: digest.into(),
            inputs: EDGE.definition().invalidation_inputs.to_vec(),
        }
    }

    fn observed() -> ObservedEffect {
        ObservedEffect {
            effect: EffectClass::Read,
            positive_control_passed: true,
            detail: "refused".into(),
        }
    }

    fn scope(build: &str, digest: &str) -> PositiveScope {
        let definition = EDGE.definition();
        PositiveScope {
            executor_build_id: build.into(),
            boot_generation: "g".into(),
            platform: RemotePlatform::DarwinArm64,
            process_class: definition.key.process_class,
            carrier: definition.key.carrier,
            policy_mode: definition.key.policy_mode,
            probe_version: ProbeVersion::V1,
            claim_revision: definition.claim_revision,
            invalidation_fingerprint: fingerprint(digest),
        }
    }

    fn scope_at_boot(build: &str, boot: &str, digest: &str) -> PositiveScope {
        PositiveScope {
            boot_generation: boot.into(),
            ..scope(build, digest)
        }
    }

    fn head(disposition: EdgeDisposition, current: &str) -> ExecutorInspection {
        let mut inspection =
            crate::resource_support::executors::testing::inspection("bginf-studio", false);
        inspection.protocol_version = Some(EXECUTOR_PROTOCOL_VERSION);
        inspection.health.advertisement.capabilities.containment = Some(ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: Some(RemotePlatform::DarwinArm64),
            current_fingerprints: vec![EdgeFingerprint {
                edge: EDGE,
                fingerprint: Some(fingerprint(current)),
            }],
            observations: vec![EdgeObservation {
                edge: EDGE,
                disposition,
                observed_at_unix_ms: 7,
            }],
        });
        inspection
    }

    fn refused(build: &str, digest: &str) -> EdgeDisposition {
        EdgeDisposition::Refused {
            scope: scope(build, digest),
            observed: observed(),
        }
    }

    #[test]
    fn a_linux_self_observation_is_not_a_paired_witness() {
        let mut inspection = head(refused("b", "f"), "f");
        inspection
            .health
            .advertisement
            .capabilities
            .containment
            .as_mut()
            .unwrap()
            .platform = Some(RemotePlatform::LinuxX86_64);
        assert!(edge_refused(&inspection, EDGE)
            .unwrap_err()
            .contains("paired dev"));
    }

    #[test]
    fn a_refused_current_measurement_is_the_witness() {
        let witness = edge_refused(&head(refused("b", "f"), "f"), EDGE).unwrap();
        assert_eq!(
            witness,
            EdgeWitness {
                edge: EDGE,
                executor_build_id: "b".into(),
                boot_generation: "g".into(),
                fingerprint: "f".into(),
                measured_at_unix_ms: 7,
            }
        );
    }

    #[test]
    fn anything_but_a_current_refusal_is_refused_with_its_reason() {
        let cases = [
            head(refused("b", "before the mount"), "after the mount"),
            head(refused("another build", "f"), "f"),
            head(
                EdgeDisposition::Ambient {
                    observed: observed(),
                    scope: Some(scope("b", "f")),
                },
                "f",
            ),
            head(
                EdgeDisposition::Unmeasured {
                    reason: "no roots held".into(),
                },
                "f",
            ),
        ];
        for inspection in cases {
            let reason = edge_refused(&inspection, EDGE).unwrap_err();
            assert!(reason.starts_with("bginf-studio"), "{reason}");
        }
        let mut stale = head(refused("b", "f"), "f");
        stale.health.advertisement.capabilities.containment = None;
        assert!(edge_refused(&stale, EDGE)
            .unwrap_err()
            .contains("no containment evidence"));
        let mut uncomputable = head(refused("b", "f"), "f");
        if let Some(containment) = uncomputable
            .health
            .advertisement
            .capabilities
            .containment
            .as_mut()
        {
            containment.current_fingerprints[0].fingerprint = None;
        }
        assert!(edge_refused(&uncomputable, EDGE).is_err());
    }

    const TLS: EdgeId = EdgeId::KernelTlsAttach;
    const HOST: &str = "linux-head";
    const SERVING: &str = "linux-serving";

    fn tls_refused() -> EdgeDisposition {
        let definition = TLS.definition();
        EdgeDisposition::Refused {
            scope: PositiveScope {
                executor_build_id: "b".into(),
                boot_generation: "g".into(),
                platform: RemotePlatform::LinuxX86_64,
                process_class: definition.key.process_class,
                carrier: definition.key.carrier,
                policy_mode: definition.key.policy_mode,
                probe_version: ProbeVersion::V1,
                claim_revision: definition.claim_revision,
                invalidation_fingerprint: Fingerprint {
                    algorithm: FingerprintAlgorithm::Sha256,
                    digest: "f".into(),
                    inputs: definition.invalidation_inputs.to_vec(),
                },
            },
            observed: observed(),
        }
    }

    fn member(id: &str, tls: EdgeDisposition) -> ExecutorInspection {
        let definition = TLS.definition();
        let mut inspection = crate::resource_support::executors::testing::inspection(id, false);
        inspection.health.identity.executor_id = id.into();
        inspection.health.identity.device_id = format!("{id}-device");
        inspection.protocol_version = Some(EXECUTOR_PROTOCOL_VERSION);
        inspection.health.advertisement.capabilities.containment = Some(ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: Some(RemotePlatform::LinuxX86_64),
            current_fingerprints: vec![EdgeFingerprint {
                edge: TLS,
                fingerprint: Some(Fingerprint {
                    algorithm: FingerprintAlgorithm::Sha256,
                    digest: "f".into(),
                    inputs: definition.invalidation_inputs.to_vec(),
                }),
            }],
            observations: vec![EdgeObservation {
                edge: TLS,
                disposition: tls,
                observed_at_unix_ms: 7,
            }],
        });
        inspection
    }

    fn enrollment(id: &str) -> cairn_fleet::model_room::ColocatedEnrollment {
        cairn_fleet::model_room::ColocatedEnrollment {
            executor_id: id.into(),
            device_id: format!("{id}-device"),
        }
    }

    fn session(id: &str, generation: u64) -> InferenceWitnessSession {
        InferenceWitnessSession {
            executor_id: id.into(),
            device_id: format!("{id}-device"),
            generation,
            build: "b".into(),
        }
    }

    fn target(group: &[&str]) -> DedicatedStageTarget {
        DedicatedStageTarget {
            host: HOST.into(),
            general: enrollment(HOST),
            session: session(SERVING, 1),
            colocated_with_runner: false,
            group: group.iter().map(|id| enrollment(id)).collect(),
        }
    }

    fn read_witness() -> EdgeWitness {
        EdgeWitness {
            edge: EDGE,
            executor_build_id: "b".into(),
            boot_generation: "boot".into(),
            fingerprint: "paired".into(),
            measured_at_unix_ms: 9,
        }
    }

    fn paired() -> Result<PairedReadWitness, String> {
        Ok(PairedReadWitness {
            witness: read_witness(),
            general: session(HOST, 3),
            inference: session(SERVING, 1),
        })
    }

    #[test]
    fn every_colocated_non_inference_enrollment_must_hold_both_current_refusals() {
        let general = member(HOST, tls_refused());
        let witnesses =
            host_group_containment(&target(&[HOST]), std::slice::from_ref(&general), paired())
                .unwrap();
        assert_eq!(
            witnesses,
            vec![edge_refused(&general, TLS).unwrap(), read_witness()]
        );

        let extra = member("linux-ci", tls_refused());
        let refused = host_group_containment(
            &target(&["linux-ci", HOST]),
            &[general.clone(), extra],
            paired(),
        )
        .unwrap_err();
        assert!(
            refused.contains(
                "linux-ci is enrolled on linux-head and has no paired inference read witness"
            ),
            "{refused}"
        );

        let refused = host_group_containment(
            &target(&["linux-ci", HOST]),
            std::slice::from_ref(&general),
            paired(),
        )
        .unwrap_err();
        assert!(
            refused.contains("linux-ci is enrolled on linux-head but not attached"),
            "{refused}"
        );

        let degraded = member(
            HOST,
            EdgeDisposition::Unmeasured {
                reason: "no floor".into(),
            },
        );
        let refused = host_group_containment(&target(&[HOST]), &[degraded], paired()).unwrap_err();
        assert!(refused.starts_with(HOST), "{refused}");
    }

    #[test]
    fn a_stale_mismatched_or_absent_read_witness_refuses() {
        let general = member(HOST, tls_refused());
        let stale = host_group_containment(
            &target(&[HOST]),
            std::slice::from_ref(&general),
            Err("linux-head: paired inference read observation is stale".into()),
        )
        .unwrap_err();
        assert!(stale.contains("is stale"), "{stale}");

        let mut replaced = paired().unwrap();
        replaced.inference = session(SERVING, 2);
        let refused = host_group_containment(
            &target(&[HOST]),
            std::slice::from_ref(&general),
            Ok(replaced),
        )
        .unwrap_err();
        assert!(
            refused.contains("not the one its read witness measured"),
            "{refused}"
        );

        let mut other_reader = paired().unwrap();
        other_reader.general = session("linux-ci", 3);
        let refused = host_group_containment(
            &target(&[HOST]),
            std::slice::from_ref(&general),
            Ok(other_reader),
        )
        .unwrap_err();
        assert!(
            refused.contains("a reader other than linux-head"),
            "{refused}"
        );

        let refused = host_group_containment(&target(&[]), &[general], paired()).unwrap_err();
        assert!(
            refused.contains("not in the enrolled host group"),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn a_paired_host_without_a_current_observation_is_refused() {
        let (orch, _) = crate::buckets::tests::fixture().await;
        let refused = paired_host_containment(&orch, &target(&[HOST]))
            .await
            .unwrap_err();
        assert!(
            refused.contains("no current paired inference read observation"),
            "{refused}"
        );
    }

    #[test]
    fn a_refusal_stands_however_old_until_its_build_boot_or_fingerprint_moves() {
        let mut ancient = head(refused("b", "f"), "f");
        if let Some(containment) = ancient
            .health
            .advertisement
            .capabilities
            .containment
            .as_mut()
        {
            containment.observations[0].observed_at_unix_ms = 1;
        }
        let witness = edge_refused(&ancient, EDGE).unwrap();
        assert_eq!(witness.measured_at_unix_ms, 1);
        assert!(
            witness.describe().contains("measured at 1 (unix ms)"),
            "{}",
            witness.describe()
        );

        let prior_boot = head(
            EdgeDisposition::Refused {
                scope: scope_at_boot("b", "an earlier boot", "f"),
                observed: observed(),
            },
            "f",
        );
        for moved in [
            prior_boot,
            head(refused("an earlier build", "f"), "f"),
            head(refused("b", "f"), "drifted"),
        ] {
            assert!(edge_refused(&moved, EDGE).is_err());
        }
    }
}
