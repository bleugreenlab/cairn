use super::*;

#[test]
fn a_residency_is_its_holder_and_its_repository_and_nothing_else() {
    let residency = CellResidency {
        dev_setup_memory_bytes: 0,
        shared_memory_acquisitions: Vec::new(),
        retirement: None,
        holder: ResidencyHolder::Job {
            job_id: "job".into(),
        },
        repository: sample_request().repository,
        owner_ref: None,
        selector: None,
        incarnation_id: "incarnation".into(),
        current_base_commit: "first".into(),
        phase: ResidencyPhase::Active,
        last_heartbeat_unix_ms: 1,
        reclaim_deadline_unix_ms: 2,
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: 30_000,
            reclaim_grace_ms: 10_000,
        },
        footprint: ResidencyFootprint {
            memory_bytes: 10,
            disk_growth_bytes: 20,
        },
        state_revision: 0,
        events: Vec::new(),
    };
    let repository = sample_request().repository.identity();
    assert!(residency.identity_matches(
        &ResidencyHolder::Job {
            job_id: "job".into()
        },
        &repository
    ));
    assert!(!residency.identity_matches(
        &ResidencyHolder::Job {
            job_id: "other".into()
        },
        &repository
    ));
    assert!(
        !residency.identity_matches(
            &ResidencyHolder::DevInstance {
                instance_id: "job".into()
            },
            &repository
        ),
        "a holder class is part of who holds the cell, not decoration on an id"
    );
}

#[test]
fn scratch_only_repository_uses_its_owner_as_its_stable_identity() {
    let repository = RepositoryLocator::ScratchOnly {
        owner_id: "channel-imessage".into(),
    };
    assert_eq!(repository.project_id(), "channel-imessage");
    assert_eq!(repository.repository_id(), "channel-imessage");
    assert_eq!(repository.identity().project_id, "channel-imessage");
}

#[test]
fn holder_storage_keys_round_trip_for_every_class() {
    for holder in [
        ResidencyHolder::Service {
            service_id: "channel-imessage".into(),
        },
        ResidencyHolder::Job {
            job_id: "job".into(),
        },
        ResidencyHolder::DevInstance {
            instance_id: "instance".into(),
        },
        ResidencyHolder::ProjectTerminals {
            project_id: "project".into(),
        },
        ResidencyHolder::Workflow {
            run_id: "run".into(),
        },
        ResidencyHolder::BranchPreview {
            preview_id: "preview".into(),
        },
    ] {
        assert_eq!(
            ResidencyHolder::parse_storage_key(&holder.storage_key()),
            Some(holder.clone()),
            "the storage key is how a holder survives a database column"
        );
    }
    assert_eq!(ResidencyHolder::parse_storage_key("job:"), None);
    assert_eq!(ResidencyHolder::parse_storage_key("nonsense"), None);
}

#[test]
fn only_live_resident_processes_are_charged() {
    let charged = ResourceReservation {
        stated: None,
        memory_bytes: 2_048,
        disk_growth_bytes: 4_096,
        concurrency_units: 1,
        source: ResourceReservationSource::Declared,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    };
    let process = |status: ResidentProcessStatus| ResidentProcess {
        recorded_descendants: Vec::new(),
        generation: 1,
        kind: ResidentProcessKind::DevInstance {
            source_terminal_session_id: None,
        },
        spec: None,
        status,
        reservation: Some(charged.clone()),
        live_usage: None,
        charge: None,
    };
    let declared = |_: &str, process: &ResidentProcess| {
        process
            .reservation
            .as_ref()
            .map_or(0, |reservation| reservation.memory_bytes)
    };
    let mut occupancy = CellOccupancy {
        command: None,
        command_ownership: None,
        draining: None,
        processes: std::collections::BTreeMap::from([(
            "server".to_string(),
            process(ResidentProcessStatus::Running {
                started_at_unix_ms: 1,
                process_group_id: None,
                ownership: None,
            }),
        )]),
        clone_source: None,
    };
    assert_eq!(
        occupancy.resident_reservation(declared).concurrency_units,
        1
    );
    assert_eq!(
        occupancy.resident_reservation(|_, _| 64).memory_bytes,
        64,
        "memory is charged at the figure the machine prices the process by"
    );

    occupancy.processes.insert(
        "server".into(),
        process(ResidentProcessStatus::Exited {
            exit_signal: None,
            finished_at_unix_ms: 2,
            exit_code: Some(0),
            restartable: true,
            executor_lost: false,
            evidence: None,
        }),
    );
    assert_eq!(
        occupancy.resident_reservation(declared).concurrency_units,
        0
    );
    assert_eq!(occupancy.resident_reservation(|_, _| 64).memory_bytes, 0);
}

fn declaring_units(concurrency_units: u32) -> ResourceReservation {
    ResourceReservation {
        stated: None,
        memory_bytes: 2_048,
        disk_growth_bytes: 0,
        concurrency_units,
        source: ResourceReservationSource::Declared,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

#[test]
fn charged_concurrency_units_policy_covers_every_kind() {
    let preview = |role| ResidentProcessKind::BranchPreview {
        branch: "agent/ui".into(),
        role,
    };
    let cases: [(ResidentProcessKind, [u32; 3]); 7] = [
        (
            ResidentProcessKind::Terminal { slug: "dev".into() },
            [0, 0, 0],
        ),
        (ResidentProcessKind::Repl { slug: "py".into() }, [0, 0, 0]),
        (preview(PreviewProcessRole::Vite), [0, 0, 3]),
        (preview(PreviewProcessRole::Runner), [1, 1, 3]),
        (
            ResidentProcessKind::Service {
                name: "axon".into(),
                role: "server".into(),
            },
            [1, 1, 3],
        ),
        (
            ResidentProcessKind::DevInstance {
                source_terminal_session_id: None,
            },
            [1, 1, 3],
        ),
        (
            ResidentProcessKind::WorkflowRuntime {
                workflow: "review".into(),
            },
            [1, 1, 3],
        ),
    ];
    let zero = declaring_units(0);
    let three = declaring_units(3);
    for (kind, [undeclared, declared_zero, declared_three]) in cases {
        assert_eq!(
            charged_concurrency_units(&kind, None),
            undeclared,
            "{kind:?} declaring nothing"
        );
        assert_eq!(
            charged_concurrency_units(&kind, Some(&zero)),
            declared_zero,
            "{kind:?} declaring 0"
        );
        assert_eq!(
            charged_concurrency_units(&kind, Some(&three)),
            declared_three,
            "{kind:?} declaring 3"
        );
    }
}

#[test]
fn idle_terminals_and_repls_leave_concurrency_free() {
    let running = || ResidentProcessStatus::Running {
        started_at_unix_ms: 1,
        process_group_id: None,
        ownership: None,
    };
    let processes = (0..20)
        .map(|index| {
            let kind = if index % 2 == 0 {
                ResidentProcessKind::Terminal {
                    slug: format!("t{index}"),
                }
            } else {
                ResidentProcessKind::Repl {
                    slug: format!("r{index}"),
                }
            };
            let reservation = (index % 3 == 0).then(|| declaring_units(1));
            (
                format!("p{index}"),
                ResidentProcess {
                    recorded_descendants: Vec::new(),
                    generation: 1,
                    kind,
                    spec: None,
                    status: running(),
                    reservation,
                    live_usage: None,
                    charge: None,
                },
            )
        })
        .collect();
    let occupancy = CellOccupancy {
        command: None,
        command_ownership: None,
        draining: None,
        processes,
        clone_source: None,
    };
    let charged = occupancy.resident_reservation(|_, _| 10);
    assert_eq!(charged.concurrency_units, 0);
    assert_eq!(charged.memory_bytes, 200);
}

#[test]
fn a_preview_vite_is_charged_its_memory_and_no_unit() {
    let zero = declaring_units(0);
    let preview = |role| ResidentProcessKind::BranchPreview {
        branch: "agent/ui".into(),
        role,
    };
    let running = ResidentProcessStatus::Running {
        started_at_unix_ms: 1,
        process_group_id: None,
        ownership: None,
    };
    let occupancy = CellOccupancy {
        command: None,
        command_ownership: None,
        draining: None,
        processes: std::collections::BTreeMap::from([(
            "vite".to_string(),
            ResidentProcess {
                recorded_descendants: Vec::new(),
                generation: 1,
                kind: preview(PreviewProcessRole::Vite),
                spec: None,
                status: running,
                reservation: Some(zero.clone()),
                live_usage: None,
                charge: None,
            },
        )]),
        clone_source: None,
    };
    let charged = occupancy.resident_reservation(|_, _| 2_048);
    assert_eq!(charged.concurrency_units, 0);
    assert_eq!(charged.memory_bytes, 2_048);
}

#[test]
fn pre_start_proof_binds_execution_but_not_transient_link_context() {
    let request = sample_request();
    let config = ExecutorConfig {
        project_id: request.project_id.clone(),
        project_key: "project".into(),
        default_timeout_seconds: 5,
        setup_commands: vec!["prepare".into()],
        populate: Default::default(),
        population_source_root: None,
    };
    let batch: ProcessBatch = serde_json::from_value(serde_json::json!({
        "sequential": true,
        "stopOnError": false,
        "sandboxMode": "confined",
        "runnerContextId": "before",
        "items": [{
            "header": "accepted command",
            "streamId": "before",
            "program": "sh",
            "args": ["-c", "true"],
            "timeoutMs": 1000
        }],
        "nodeScratch": {
            "scratchId": "scratch",
            "ownerUri": "cairn://p/p/1/1/builder",
            "headSeq": 5,
            "ceilingBytes": 1024,
            "requireExactHead": true,
            "holderAddress": "before",
            "acceptedSnapshot": { "attemptId": request.attempt_id, "claimId": "claim" }
        }
    }))
    .unwrap();
    let prove = |config: &ExecutorConfig, request: &CellRequest, batch: &ProcessBatch| {
        accepted_scratch_pre_start_proof("runner", "executor", config, request, Some(batch))
            .unwrap()
            .unwrap()
    };
    let original = prove(&config, &request, &batch);
    let wire = FleetSnapshot {
        pre_start_attempts: vec![original.clone()],
        ..FleetSnapshot::default()
    };
    assert_eq!(
        serde_json::from_value::<FleetSnapshot>(serde_json::to_value(&wire).unwrap()).unwrap(),
        wire
    );
    let mut rebuilt = batch.clone();
    rebuilt.runner_context_id = Some("new context".into());
    rebuilt.items[0].stream_id = "new stream".into();
    rebuilt.node_scratch.as_mut().unwrap().holder_address = Some("new address".into());
    assert_eq!(prove(&config, &request, &rebuilt), original);

    rebuilt.items[0].args[1] = "false".into();
    assert_ne!(prove(&config, &request, &rebuilt), original);

    let mut changed = config.clone();
    changed.setup_commands.clear();
    assert_ne!(prove(&changed, &request, &batch), original);

    let mut changed = request.clone();
    changed.wait_horizon_unix_ms += 1;
    assert_ne!(prove(&config, &changed, &batch), original);
}

// WHY: Under older spellings these two names decode as absent, read as zero, and evict every
// queued request on arrival.
#[test]
fn a_requests_wait_horizon_and_seniority_survive_the_wire() {
    let acquire = sample_acquire_request();
    let json = serde_json::to_value(&acquire).unwrap();
    assert_eq!(json.get("waitHorizonUnixMs"), Some(&serde_json::json!(10)));
    assert_eq!(json.get("waitingSinceUnixMs"), Some(&serde_json::json!(4)));
    assert!(json.get("deadlineUnixMs").is_none());
    assert_eq!(
        serde_json::from_value::<ResidencyAcquireRequest>(json).unwrap(),
        acquire
    );

    let mut json = serde_json::to_value(sample_request()).unwrap();
    json.as_object_mut().unwrap().remove("waitingSinceUnixMs");
    assert_eq!(
        serde_json::from_value::<CellRequest>(json)
            .unwrap()
            .waiting_since_unix_ms,
        0
    );
}
