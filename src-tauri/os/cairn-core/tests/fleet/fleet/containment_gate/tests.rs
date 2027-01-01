use super::*;
use cairn_common::executor_protocol::{
    ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeObservation, EffectClass,
    Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope, ProbeVersion, RemotePlatform,
};
use std::sync::Arc;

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

fn containment_of(machine: &mut AttachedMachine) -> &mut Option<ContainmentObservations> {
    &mut Arc::make_mut(&mut machine.advertisement)
        .capabilities
        .containment
}

fn head(disposition: EdgeDisposition, current: &str) -> AttachedMachine {
    let mut machine = cairn_core::internal::resource_support::executors::testing::attached_machine(
        "bginf-studio",
        false,
    );
    *containment_of(&mut machine) = Some(ContainmentObservations {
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
    machine
}

fn refused(build: &str, digest: &str) -> EdgeDisposition {
    EdgeDisposition::Refused {
        scope: scope(build, digest),
        observed: observed(),
    }
}

#[test]
fn a_linux_self_observation_is_not_a_paired_witness() {
    let mut machine = head(refused("b", "f"), "f");
    containment_of(&mut machine).as_mut().unwrap().platform = Some(RemotePlatform::LinuxX86_64);
    assert!(edge_refused(&machine, EDGE)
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
    for machine in cases {
        let reason = edge_refused(&machine, EDGE).unwrap_err();
        assert!(reason.starts_with("bginf-studio"), "{reason}");
    }
    let mut stale = head(refused("b", "f"), "f");
    *containment_of(&mut stale) = None;
    assert!(edge_refused(&stale, EDGE)
        .unwrap_err()
        .contains("no containment evidence"));
    let mut uncomputable = head(refused("b", "f"), "f");
    if let Some(containment) = containment_of(&mut uncomputable) {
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

fn member(id: &str, tls: EdgeDisposition) -> AttachedMachine {
    let definition = TLS.definition();
    let mut machine =
        cairn_core::internal::resource_support::executors::testing::attached_machine(id, false);
    machine.identity.executor_id = id.into();
    machine.identity.device_id = format!("{id}-device");
    *containment_of(&mut machine) = Some(ContainmentObservations {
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
    machine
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
        host_group_containment(&target(&[HOST]), std::slice::from_ref(&general), paired()).unwrap();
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
    let (orch, _) = cairn_core::bucket_testing::fixture().await;
    crate::unit_defaults(&orch);
    let refused = paired_host_containment(&orch.fleet, &orch.db.local, &target(&[HOST]))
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
    if let Some(containment) = containment_of(&mut ancient) {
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
