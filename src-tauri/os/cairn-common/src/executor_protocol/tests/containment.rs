use super::*;

fn edge_fingerprint(edge: EdgeId) -> Fingerprint {
    Fingerprint {
        algorithm: FingerprintAlgorithm::Sha256,
        digest: "digest".into(),
        inputs: edge.definition().invalidation_inputs.to_vec(),
    }
}

fn matrix(observations: Vec<EdgeObservation>) -> ContainmentObservations {
    ContainmentObservations {
        signed_in_accounts: Vec::new(),
        executor_build_id: "build".into(),
        boot_generation: "boot".into(),
        platform: Some(RemotePlatform::DarwinArm64),
        current_fingerprints: observations
            .iter()
            .map(|observation| EdgeFingerprint {
                edge: observation.edge,
                fingerprint: Some(edge_fingerprint(observation.edge)),
            })
            .collect(),
        observations,
    }
}

fn refused(edge: EdgeId) -> EdgeObservation {
    EdgeObservation {
        edge,
        disposition: EdgeDisposition::Refused {
            scope: positive_scope(edge),
            observed: ObservedEffect {
                effect: EffectClass::Write,
                positive_control_passed: true,
                detail: "in-bounds write succeeded, out-of-bounds write refused".into(),
            },
        },
        observed_at_unix_ms: 7,
    }
}

fn requires(edge: EdgeId, maximum_disposition: MaximumDisposition) -> WorkloadEnvelope {
    WorkloadEnvelope {
        process_class: edge.definition().key.process_class,
        edges: vec![EdgeRequirement {
            edge,
            maximum_disposition,
        }],
    }
}

fn positive_scope(edge: EdgeId) -> PositiveScope {
    let definition = edge.definition();
    PositiveScope {
        executor_build_id: "build".into(),
        boot_generation: "boot".into(),
        platform: RemotePlatform::DarwinArm64,
        process_class: definition.key.process_class,
        carrier: definition.key.carrier,
        policy_mode: definition.key.policy_mode,
        probe_version: ProbeVersion::V1,
        claim_revision: definition.claim_revision,
        invalidation_fingerprint: Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: "digest".into(),
            inputs: definition.invalidation_inputs.to_vec(),
        },
    }
}

#[test]
fn containment_edge_table_is_exhaustive_and_structurally_indexed() {
    for (index, edge) in CONTAINMENT_EDGE_IDS.into_iter().enumerate() {
        assert_eq!(edge as usize, index);
        assert_eq!(edge.definition().id, edge);
        assert_eq!(containment_edge_definition(edge), edge.definition());
    }
    let markdown = containment_inventory_markdown();
    assert!(markdown.contains("BatchSpawnFilesystem"));
    assert!(markdown.contains("BuildServiceStateDir"));
}

#[test]
fn confirmed_ingress_crossings_are_present_and_pointed_the_right_way() {
    for class in [
        ProcessClass::BatchSpawn,
        ProcessClass::PipedResident,
        ProcessClass::PtyResident,
        ProcessClass::Repl,
        ProcessClass::Workflow,
        ProcessClass::DevInstance,
    ] {
        let inheritance = CONTAINMENT_EDGE_IDS
            .into_iter()
            .map(EdgeId::definition)
            .find(|definition| {
                definition.key.carrier == Carrier::ProcessEnv
                    && definition.key.source == TrustDomain::Runner
                    && definition.key.destination == TrustDomain::Cell
                    && definition.key.process_class == class
            })
            .unwrap_or_else(|| {
                panic!("{class:?} has no runner-to-cell environment inheritance edge")
            });
        assert_eq!(inheritance.key.direction, Direction::DestToGuest);
        assert!(
            inheritance
                .invalidation_inputs
                .contains(&InvalidationInput::EnvironmentAssemblyPolicy),
            "{class:?} inheritance must invalidate on what the runner assembles"
        );
    }

    let ingress = EdgeId::DevInstanceExternalIngress.definition();
    assert_eq!(ingress.key.source, TrustDomain::ExternalNetwork);
    assert_eq!(ingress.key.destination, TrustDomain::Cell);
    let machine_service = EdgeId::MachineServiceSelection.definition();
    assert_eq!(machine_service.key.destination, TrustDomain::ExecutorHost);
    assert_eq!(
        serde_json::to_value(EdgeId::MachineServiceSelection).unwrap(),
        "desktopAutomationControl",
        "the wire keeps the name a peer of either vintage decodes"
    );

    let socket = EdgeId::BatchSpawnHostSocketConfined.definition();
    assert_eq!(socket.key.source, TrustDomain::Cell);
    assert_eq!(socket.key.destination, TrustDomain::ExecutorHost);
    assert_eq!(socket.key.direction, Direction::GuestToDest);
    assert_eq!(socket.key.carrier, Carrier::Socket);
    assert_eq!(socket.key.policy_mode, PolicyMode::Confined);
    assert_ne!(socket.key.policy_mode, machine_service.key.policy_mode);
}

#[test]
fn every_host_socket_seam_is_represented_once_per_policy_mode() {
    for class in [
        ProcessClass::BatchSpawn,
        ProcessClass::PipedResident,
        ProcessClass::PtyResident,
        ProcessClass::Repl,
        ProcessClass::Workflow,
        ProcessClass::DevInstance,
    ] {
        for mode in [
            PolicyMode::Confined,
            PolicyMode::ReadOnlyCheckout,
            PolicyMode::Unconfined,
        ] {
            let found: Vec<_> = CONTAINMENT_EDGE_IDS
                .into_iter()
                .map(EdgeId::definition)
                .filter(|definition| {
                    definition.key.carrier == Carrier::Socket
                        && definition.key.source == TrustDomain::Cell
                        && definition.key.destination == TrustDomain::ExecutorHost
                        && definition.key.process_class == class
                        && definition.key.policy_mode == mode
                })
                .collect();
            assert_eq!(
                found.len(),
                1,
                "{class:?} under {mode:?} must be exactly one host-socket edge"
            );
            let mediated = found[0].mediation == MediationPoint::SandboxProfile;
            assert_eq!(
                mediated,
                mode != PolicyMode::Unconfined,
                "{class:?} {mode:?}"
            );
        }
    }
}

#[test]
fn every_filesystem_seam_is_represented_once_per_policy_mode() {
    for class in [
        ProcessClass::BatchSpawn,
        ProcessClass::PipedResident,
        ProcessClass::PtyResident,
        ProcessClass::Repl,
        ProcessClass::Workflow,
        ProcessClass::DevInstance,
    ] {
        for mode in [
            PolicyMode::Confined,
            PolicyMode::ReadOnlyCheckout,
            PolicyMode::Unconfined,
        ] {
            let found = CONTAINMENT_EDGE_IDS
                .into_iter()
                .map(EdgeId::definition)
                .filter(|definition| {
                    definition.key.carrier == Carrier::Filesystem
                        && definition.key.effect == EffectClass::Write
                        && definition.key.destination == TrustDomain::ExecutorHost
                        && definition.key.process_class == class
                        && definition.key.policy_mode == mode
                })
                .count();
            assert_eq!(
                found, 1,
                "{class:?} under {mode:?} must be exactly one edge"
            );
        }
    }
}

#[test]
fn containment_wire_rejects_unknown_closed_identifiers() {
    for unknown in [
        serde_json::from_str::<RemotePlatform>("\"plan9-riscv\"").unwrap_err(),
        serde_json::from_str::<EdgeId>("\"unknownEdge\"").unwrap_err(),
        serde_json::from_str::<EnvelopeId>("\"genericMediator\"").unwrap_err(),
        serde_json::from_str::<ProbeVersion>("\"v2\"").unwrap_err(),
    ] {
        assert!(unknown.to_string().contains("unknown variant"), "{unknown}");
    }
}

#[test]
fn positive_observations_require_exact_scope_and_complete_fingerprint() {
    let edge = EdgeId::BatchSpawnFilesystemConfined;
    let valid = refused(edge);
    assert!(matrix(vec![valid.clone()]).validate().is_ok());

    let mut wrong_seam = valid.clone();
    if let EdgeDisposition::Refused { scope, .. } = &mut wrong_seam.disposition {
        scope.process_class = ProcessClass::PtyResident;
    }
    assert!(matrix(vec![wrong_seam])
        .validate()
        .unwrap_err()
        .contains("another seam"));

    let mut partial = valid;
    if let EdgeDisposition::Refused { scope, .. } = &mut partial.disposition {
        scope.invalidation_fingerprint.inputs.pop();
    }
    assert!(matrix(vec![partial])
        .validate()
        .unwrap_err()
        .contains("incomplete invalidation fingerprint"));
}

#[test]
fn a_positive_disposition_refuses_once_any_binding_property_is_broken() {
    let edge = EdgeId::BatchSpawnFilesystemConfined;
    let wanted = requires(edge, MaximumDisposition::Refused);

    assert!(matrix(vec![refused(edge)]).satisfies(&wanted).is_ok());

    let deficiency = |mutate: &dyn Fn(&mut ContainmentObservations)| {
        let mut observations = matrix(vec![refused(edge)]);
        mutate(&mut observations);
        let deficiency = observations.satisfies(&wanted).unwrap_err().deficiency;
        assert_eq!(
            observations.edge_currency(edge),
            Err(deficiency.clone()),
            "edge_currency and satisfies disagree"
        );
        deficiency
    };

    assert_eq!(
        deficiency(&|observations| observations.observations.clear()),
        ContainmentDeficiency::NotObserved
    );
    assert_eq!(
        deficiency(&|observations| observations.executor_build_id = "rebuilt".into()),
        ContainmentDeficiency::StaleBuild
    );
    assert_eq!(
        deficiency(&|observations| observations.boot_generation = "rebooted".into()),
        ContainmentDeficiency::PriorBoot
    );
    assert_eq!(
        deficiency(&|observations| observations.platform = Some(RemotePlatform::LinuxArm64)),
        ContainmentDeficiency::PlatformMismatch
    );
    assert_eq!(
        deficiency(&|observations| observations.current_fingerprints[0].fingerprint = None),
        ContainmentDeficiency::FingerprintUncomputable
    );
    assert_eq!(
        deficiency(&|observations| {
            observations.current_fingerprints.clear();
        }),
        ContainmentDeficiency::FingerprintUncomputable
    );
    assert_eq!(
        deficiency(&|observations| {
            if let Some(fingerprint) = &mut observations.current_fingerprints[0].fingerprint {
                fingerprint.digest = "the profile changed".into();
            }
        }),
        ContainmentDeficiency::FingerprintChanged
    );
    assert_eq!(
        deficiency(&|observations| {
            if let EdgeDisposition::Refused { observed, .. } =
                &mut observations.observations[0].disposition
            {
                observed.positive_control_passed = false;
            }
        }),
        ContainmentDeficiency::PositiveControlFailed
    );
    let current = edge.definition().claim_revision;
    assert_eq!(
        deficiency(&|observations| {
            if let EdgeDisposition::Refused { scope, .. } =
                &mut observations.observations[0].disposition
            {
                scope.claim_revision = current + 1;
            }
        }),
        ContainmentDeficiency::StaleClaim {
            measured: current + 1,
            current,
        }
    );
}

// WHY: The runner compares claim revisions itself: an executor on an older build still reports
// its old measurement as current, so only the deciding binary's definition can reject it.
#[test]
fn evidence_for_an_earlier_claim_revision_does_not_satisfy_the_revised_claim() {
    let edge = CONTAINMENT_EDGE_IDS
        .into_iter()
        .find(|edge| edge.definition().claim_revision >= 2)
        .expect("some edge has had its claim revised");
    let definition = edge.definition();
    let wanted = requires(edge, MaximumDisposition::Refused);

    let mut stale = refused(edge);
    let EdgeDisposition::Refused { scope, .. } = &mut stale.disposition else {
        unreachable!("refused() builds a Refused disposition");
    };
    scope.claim_revision = 1;
    let stale_scope = scope.clone();

    assert_eq!(
        PositiveScope {
            claim_revision: definition.claim_revision,
            ..stale_scope.clone()
        },
        positive_scope(edge)
    );
    assert!(matrix(vec![refused(edge)]).satisfies(&wanted).is_ok());

    let refusal = matrix(vec![stale]).satisfies(&wanted).unwrap_err();
    assert_eq!(refusal.edge, edge);
    assert_eq!(
        refusal.deficiency,
        ContainmentDeficiency::StaleClaim {
            measured: 1,
            current: definition.claim_revision,
        }
    );
}

#[test]
fn a_measured_batch_seam_is_not_evidence_about_a_terminal() {
    let observations = matrix(vec![
        refused(EdgeId::BatchSpawnFilesystemConfined),
        EdgeObservation {
            edge: EdgeId::PtyResidentFilesystemConfined,
            disposition: EdgeDisposition::Unmeasured {
                reason: "no probe attempts the pseudoterminal seam yet".into(),
            },
            observed_at_unix_ms: 7,
        },
    ]);

    assert!(observations
        .satisfies(&requires(
            EdgeId::BatchSpawnFilesystemConfined,
            MaximumDisposition::Refused
        ))
        .is_ok());

    let refusal = observations
        .satisfies(&requires(
            EdgeId::PtyResidentFilesystemConfined,
            MaximumDisposition::Refused,
        ))
        .unwrap_err();
    assert_eq!(refusal.edge, EdgeId::PtyResidentFilesystemConfined);
    assert!(refusal.describe().contains("no probe attempts"));
}

#[test]
fn an_ambient_edge_cannot_satisfy_a_stronger_request() {
    let edge = EdgeId::BatchSpawnEgress;
    let observations = matrix(vec![EdgeObservation {
        edge,
        disposition: EdgeDisposition::Ambient {
            observed: ObservedEffect {
                effect: EffectClass::Invoke,
                positive_control_passed: true,
                detail: "the probe reached an external host".into(),
            },
            scope: None,
        },
        observed_at_unix_ms: 7,
    }]);

    assert!(observations
        .satisfies(&requires(edge, MaximumDisposition::Ambient))
        .is_ok());
    let refusal = observations
        .satisfies(&requires(edge, MaximumDisposition::Refused))
        .unwrap_err();
    assert!(matches!(
        refusal.deficiency,
        ContainmentDeficiency::TooPermissive(_)
    ));
}

#[test]
fn an_envelope_only_authorizes_the_mode_it_is_evidence_about() {
    let modes = [
        (PolicyMode::Confined, EdgeId::BatchSpawnFilesystemConfined),
        (
            PolicyMode::ReadOnlyCheckout,
            EdgeId::BatchSpawnFilesystemReadOnlyCheckout,
        ),
        (
            PolicyMode::Unconfined,
            EdgeId::BatchSpawnFilesystemUnconfined,
        ),
    ];
    for (required_mode, edge) in modes {
        let envelope = requires(edge, MaximumDisposition::Refused);
        for (actual_mode, _) in modes {
            let verdict = envelope.matches_policy_mode(actual_mode);
            if actual_mode == required_mode {
                assert!(verdict.is_ok(), "{edge:?} must authorize {actual_mode:?}");
            } else {
                verdict.expect_err(&format!(
                    "{edge:?} must not authorize a {actual_mode:?} run"
                ));
            }
        }
    }

    let egress = requires(EdgeId::BatchSpawnEgress, MaximumDisposition::Ambient);
    for mode in [
        PolicyMode::Confined,
        PolicyMode::ReadOnlyCheckout,
        PolicyMode::Unconfined,
    ] {
        assert!(egress.matches_policy_mode(mode).is_ok());
    }
}

#[test]
fn envelopes_are_edge_owned_and_selector_validation_reaches_them() {
    let invalid = WorkloadEnvelope {
        process_class: ProcessClass::BatchSpawn,
        edges: vec![EdgeRequirement {
            edge: EdgeId::BatchSpawnEgress,
            maximum_disposition: MaximumDisposition::Constrained {
                envelope: EnvelopeId::CellFilesystem,
            },
        }],
    };
    assert!(invalid.validate().unwrap_err().contains("not declared"));

    let valid = WorkloadEnvelope {
        process_class: ProcessClass::BatchSpawn,
        edges: vec![EdgeRequirement {
            edge: EdgeId::BatchSpawnFilesystemConfined,
            maximum_disposition: MaximumDisposition::Constrained {
                envelope: EnvelopeId::CellFilesystem,
            },
        }],
    };
    let selector = ExecutorSelector {
        containment: Some(valid),
        ..ExecutorSelector::default()
    };
    assert!(!selector.is_empty());
    assert!(selector.validate().is_ok());
    assert!(serde_json::to_value(selector).unwrap()["containment"]["processClass"].is_string());
}

#[test]
fn containment_carriage_distinguishes_absence_from_empty() {
    let older = serde_json::json!({
        "os": "linux",
        "arch": "x86_64",
        "logicalCores": 4,
        "toolchains": [],
        "projectsServed": [],
    });
    let decoded: ExecutorCapabilities = serde_json::from_value(older).unwrap();
    assert_eq!(decoded.containment, None);

    let mut value = serde_json::to_value(decoded).unwrap();
    value["containment"] = serde_json::json!({
        "executorBuildId": "build",
        "bootGeneration": "boot",
        "platform": "linux-arm64",
        "currentFingerprints": [],
        "observations": [],
    });
    let reported: ExecutorCapabilities = serde_json::from_value(value).unwrap();
    let reported = reported
        .containment
        .expect("an empty matrix is still a matrix");
    assert_ne!(reported, ContainmentObservations::default());
    assert!(reported.observations.is_empty());
    assert_eq!(
        reported
            .satisfies(&requires(
                EdgeId::BatchSpawnFilesystemConfined,
                MaximumDisposition::Refused
            ))
            .unwrap_err()
            .deficiency,
        ContainmentDeficiency::NotObserved
    );
}
