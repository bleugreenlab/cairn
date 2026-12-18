use cairn_common::executor_protocol::{
    EdgeId, EdgeRequirement, ExecutorInspection, MaximumDisposition, PeerFeature, WorkloadEnvelope,
};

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

fn gate_of(edge: EdgeId) -> Option<PeerFeature> {
    match edge {
        EdgeId::ExecutorInferenceRead => Some(PeerFeature::ExecutorPrivateRoots),
        EdgeId::KernelTlsAttach => Some(PeerFeature::KernelFloor),
        _ => None,
    }
}

pub fn edge_refused(inspection: &ExecutorInspection, edge: EdgeId) -> Result<EdgeWitness, String> {
    let name = &inspection.name;
    if let (Some(feature), Some(version)) = (gate_of(edge), inspection.protocol_version) {
        if version < feature.since() {
            return Err(format!(
                "{name} speaks executor protocol v{version}, which predates {} (v{}), so its {edge:?} edge is not refused",
                feature.describe(),
                feature.since()
            ));
        }
    }
    let containment = inspection
        .health
        .advertisement
        .capabilities
        .containment
        .as_ref()
        .ok_or_else(|| {
            format!("{name} reports no containment evidence, so its {edge:?} edge has none")
        })?;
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

pub fn executor_edge_refused(
    orch: &Orchestrator,
    executor_name: &str,
    edge: EdgeId,
) -> Result<EdgeWitness, String> {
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
        let mut older = head(refused("b", "f"), "f");
        older.protocol_version = Some(PeerFeature::ExecutorPrivateRoots.since() - 1);
        assert!(edge_refused(&older, EDGE).unwrap_err().contains("predates"));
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
