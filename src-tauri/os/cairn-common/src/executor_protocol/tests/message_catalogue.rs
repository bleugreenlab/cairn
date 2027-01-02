use super::*;

fn every_message_variant() -> Vec<ExecutorMessage> {
    let request = sample_request();
    let outcome = sample_outcome();
    let snapshot = FleetSnapshot::default();
    let advertisement = sample_advertisement();
    vec![
        ExecutorMessage::Hello {
            box_setup: None,
            reach_report: None,
            protocol_version: EXECUTOR_PROTOCOL_VERSION,
            advertisement: advertisement.clone(),
            warm_roots: WarmRootInventory {
                revision: 1,
                repositories: vec![sample_warm_roots(&["a", "b"])],
            },
            enrollment: ExecutorEnrollmentIdentity::Colocated {
                supervision_nonce: "nonce".into(),
            },
            executor_build_id: Some("executor-build".into()),
            last_update: Some(sample_update_report()),
        },
        ExecutorMessage::WarmRootsChanged {
            revision: 2,
            change: WarmRootChange::Delta {
                base_revision: 1,
                added: vec![sample_warm_roots(&["c"])],
                removed: vec![sample_warm_roots(&["a"])],
            },
        },
        ExecutorMessage::WarmRootsChanged {
            revision: 3,
            change: WarmRootChange::Whole {
                repositories: vec![sample_warm_roots(&["b", "c"])],
            },
        },
        ExecutorMessage::InferenceWitnessRequest {
            request_id: uuid::Uuid::nil(),
            nonce: uuid::Uuid::nil(),
            generation: 1,
            deadline_unix_ms: INFERENCE_WITNESS_REQUEST_TIMEOUT_MS,
            operation: LinuxInferenceWitnessOperation::Prepare,
        },
        ExecutorMessage::InferenceWitnessResponse {
            request_id: uuid::Uuid::nil(),
            nonce: uuid::Uuid::nil(),
            generation: 1,
            result: LinuxInferenceWitnessReply::Incomplete,
        },
        ExecutorMessage::WarmRootsRequest {},
        ExecutorMessage::GithubProbeRequest {
            repositories: vec!["https://github.com/bleugreen/tm-cards".into()],
        },
        ExecutorMessage::Ready {
            protocol_version: EXECUTOR_PROTOCOL_VERSION,
            identity: advertisement.identity.clone(),
            runner_device_id: "runner".into(),
            generation: 2,
            issued_credential: None,
            object_channel: None,
            listener: Some(ExecutorListenerAdvertisement {
                endpoints: vec!["wss://runner.example:3850/api/executor".into()],
                cert_sha256: vec!["a".repeat(64)],
            }),
            github_probe_repositories: vec!["https://github.com/bleugreen/tm-cards".into()],
            checkout_settlement: true,
        },
        ExecutorMessage::ObjectChannelUpdated {
            credential: ObjectChannelCredential {
                base_url: "https://runner.example/api/executor/objects".into(),
                bearer_token: "rotated".into(),
                expires_at_unix_ms: 10,
            },
            executor_id: "e".into(),
            generation: 2,
        },
        ExecutorMessage::EnrollmentCredentialUpdated {
            credential: "replacement".into(),
            expires_at_unix_ms: 10,
            runner_device_id: "runner".into(),
            executor_id: "e".into(),
            generation: 2,
        },
        ExecutorMessage::EnrollmentCredentialAccepted {
            credential: "replacement".into(),
            runner_device_id: "runner".into(),
            executor_id: "e".into(),
            generation: 2,
        },
        ExecutorMessage::EnrollmentRejected {
            reason: EnrollmentRejectionReason::Revoked,
            diagnostic: "revoked".into(),
            uninstall: false,
        },
        ExecutorMessage::EnrollmentRejected {
            reason: EnrollmentRejectionReason::Revoked,
            diagnostic: "removed".into(),
            uninstall: true,
        },
        ExecutorMessage::Heartbeat {
            advertisement: advertisement.clone(),
            health: ExecutorSubstrateReport::default(),
            last_update: Some(sample_update_report()),
            machine: Some(MachineSample {
                cpu: Measurement::measured(
                    7,
                    CpuPressure {
                        utilization: 0.5,
                        user: 0.25,
                        system: 0.25,
                        logical_cores: 8,
                        clusters: None,
                    },
                ),
                ..MachineSample::default()
            }),
        },
        ExecutorMessage::MachineSampled {
            sample: MachineSample {
                memory: Measurement::measured(
                    8,
                    MachineMemory {
                        total_bytes: 16,
                        available_bytes: 4,
                    },
                ),
                build_volume: Some(Measurement::unavailable(
                    8,
                    MeasurementGap::BuildVolumeAbsent,
                )),
                cpu_admission: StallInstrumentHealth {
                    state: StallInstrumentState::Accepting,
                    reading: Some(0.5),
                    state_since_unix_ms: Some(1),
                    measured_at_unix_ms: Some(8),
                },
                batch_progress: vec![crate::batch_progress::BatchItemProgress {
                    request_id: "r".into(),
                    attempt_id: "a".into(),
                    stream_id: "toolu_1:0".into(),
                    snapshot: crate::batch_progress::ProgressSnapshot {
                        fields: crate::batch_progress::ProgressFields {
                            phase: Some("prefill".into()),
                            current: Some(3),
                            total: Some(9),
                            unit: Some("shards".into()),
                            message: None,
                            metrics: Default::default(),
                        },
                        written_at_unix_ms: 5,
                        sampled_at_unix_ms: 8,
                    },
                }],
                ..MachineSample::default()
            },
        },
        ExecutorMessage::AdvertisementUpdated { advertisement },
        ExecutorMessage::ListenerUpdated {
            listener: ExecutorListenerAdvertisement {
                endpoints: vec!["wss://runner.example:3850/api/executor".into()],
                cert_sha256: vec!["b".repeat(64)],
            },
        },
        ExecutorMessage::ListenerAccepted {
            endpoints: vec!["wss://runner.example:3850/api/executor".into()],
            cert_sha256: vec!["b".repeat(64)],
        },
        ExecutorMessage::ProtocolIncompatible {
            expected: 1,
            received: 2,
            manifest_url: Some("/api/executor/artifact/manifest".into()),
        },
        ExecutorMessage::ResidentProcessEvent {
            event: ResidentProcessEvent {
                holder: sample_holder(),
                incarnation_id: "incarnation".into(),
                cell_epoch: 3,
                process_key: "main".into(),
                process_generation: 4,
                event: ResidentProcessEventKind::Output {
                    sequence: 5,
                    stream: ResidentProcessStream::Stdout,
                    data: b"hello".to_vec(),
                },
            },
        },
        ExecutorMessage::RuntimePolicyRequest {
            correlation_id: "policy".into(),
            policy: ExecutorRuntimePolicy::default(),
        },
        ExecutorMessage::RuntimePolicyResponse {
            correlation_id: "policy".into(),
            result: Ok(ExecutorRuntimePolicy::default()),
        },
        ExecutorMessage::DrainModeRequest {
            correlation_id: "drain".into(),
            enabled: true,
        },
        ExecutorMessage::DrainModeResponse {
            correlation_id: "drain".into(),
            result: Ok(true),
        },
        ExecutorMessage::CellOutput {
            event: CellOutputEvent {
                executor_id: "e".into(),
                cell_id: "slot".into(),
                request_id: "r".into(),
                attempt_id: "a".into(),
                stream_id: "stdout".into(),
                chunk: "hello".into(),
                emitted_at_unix_ms: 1,
            },
        },
        ExecutorMessage::ReleaseHeadroom {
            entry_id: "entry".into(),
        },
        ExecutorMessage::HeadroomReleased {
            entry_id: "entry".into(),
        },
        ExecutorMessage::Offer {
            entry_id: "entry".into(),
            summary: OfferSummary {
                shared_memory_grant_id: None,
                affinity_key: None,
                headroom: None,
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                project_id: request.project_id.clone(),
                repository: request.repository.clone(),
                base_commit: request.base_commit.clone(),
                reservation: request.resource_reservation.clone(),
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                priority: request.priority,
                waiting_since_unix_ms: request.waiting_since_unix_ms,
                wait_horizon_unix_ms: request.wait_horizon_unix_ms,
                predicted_cost_ms: Some(4_000),
                command_class: CellCommandClass::CargoTest,
                execution_residency: Some(ResidencyFence {
                    holder: sample_holder(),
                    incarnation_id: "incarnation".into(),
                    cell_epoch: 3,
                }),
            },
        },
        ExecutorMessage::Claim {
            entry_id: "entry".into(),
        },
        ExecutorMessage::Decline {
            entry_id: "entry".into(),
            reason: DeclineReason::Pressure,
            detail: Some("needs 2 GiB of memory, has 900 MiB".into()),
            disk: None,
        },
        ExecutorMessage::Decline {
            entry_id: "entry".into(),
            reason: DeclineReason::Disk,
            detail: Some("disk free 1 bytes (floor 2 bytes)".into()),
            disk: Some(DiskDecline {
                free_bytes: 1,
                floor_bytes: 2,
                outlook: DiskReliefOutlook::Unrelieved { held_bytes: 3 },
            }),
        },
        ExecutorMessage::Granted {
            entry_id: "entry".into(),
            config: ExecutorConfig {
                project_id: "p".into(),
                project_key: "p".into(),
                default_timeout_seconds: 30,
                setup_commands: vec![],
                populate: Default::default(),
                population_source_root: None,
            },
            request: request.clone(),
            batch: None,
            object_routes: vec![ObjectMirrorRoute {
                mirror: crate::identity::PrincipalRef::Machine {
                    device_id: "bbs".into(),
                },
                endpoints: vec!["192.168.1.20:3851".into()],
                spki_sha256: "q83vEjRWeJA=".into(),
                grant: crate::object_grant::ObjectGrantToken::from_authorization(
                    "CairnObjectGrant e30.c2ln",
                )
                .unwrap(),
            }],
        },
        ExecutorMessage::Lost {
            entry_id: "entry".into(),
        },
        ExecutorMessage::Result {
            request_id: "r".into(),
            attempt_id: "a".into(),
            outcome,
        },
        ExecutorMessage::Cancel {
            request_id: "r".into(),
            attempt_id: "a".into(),
        },
        ExecutorMessage::CancelJob { job_id: "j".into() },
        ExecutorMessage::DeploymentCommand {
            command_id: "start-1".into(),
            deployment: "dsv4f-tp2".into(),
            operation: DeploymentOperation::Start {
                script: "cd /home/dev/dsv4f-recipe && ./start.sh".into(),
                timeout_secs: 1_800,
                health_url: "http://10.20.20.40:8888/v1/models".into(),
                cleanup: Some(DeploymentScript {
                    script: "./stop.sh".into(),
                    timeout_secs: 600,
                }),
                api_key: None,
                peer_sources: vec![PeerBlobSource {
                    sha256: "ab".repeat(32),
                    holder: "local".into(),
                    endpoints: vec!["192.168.1.20:3851".into()],
                    spki_sha256: "q83vEjRWeJA=".into(),
                    token: BlobToken::new("secret".into()),
                }],
                serves: Some(DeploymentServes {
                    url: "http://10.20.20.40:8888/v1/models".into(),
                    model: "deepseek-v4-flash".into(),
                }),
            },
        },
        ExecutorMessage::DeploymentCommand {
            command_id: "stop-1".into(),
            deployment: "dsv4f-tp2".into(),
            operation: DeploymentOperation::Stop {
                script: "./stop.sh".into(),
                health_url: "http://10.20.20.40:8888/v1/models".into(),
                timeout_secs: 600,
                stopped_health_wait_secs: 120,
                api_key: None,
                serves: None,
            },
        },
        ExecutorMessage::DeploymentCommand {
            command_id: "probe-1".into(),
            deployment: "dsv4f-tp2".into(),
            operation: DeploymentOperation::Probe {
                health_url: "http://10.20.20.40:8888/v1/models".into(),
                api_key: None,
                serves: None,
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "start-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Starting { progress: None },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "start-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Starting {
                progress: Some(StartProgress {
                    step: StartStep::Weights,
                    rank: 1,
                    weights: WeightBytes {
                        done: 8_000_000_000,
                        cached: 727,
                        total: Some(16_800_000_000),
                    },
                }),
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "start-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Starting {
                progress: Some(StartProgress {
                    step: StartStep::Prepare(PrepareStep::Image),
                    rank: 0,
                    weights: WeightBytes {
                        done: 4_096,
                        cached: 0,
                        total: None,
                    },
                }),
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "start-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: Some(StartTiming {
                    total_ms: 524_000,
                    download_ms: 511_000,
                    prepare_ms: 8_000,
                    engine_load_ms: Some(5_000),
                    steps: vec![StepTiming {
                        step: PrepareStep::Image,
                        rank: 0,
                        ms: 2_000,
                        cached: true,
                    }],
                    weights: WeightTotals {
                        transferred: 16_800_000_000,
                        cached: 0,
                        total: Some(16_800_000_000),
                        files_fetched: 4,
                        files_cached: 0,
                        by_source: vec![
                            WeightSourceTotals {
                                source: WeightFetchSource::Peer {
                                    holder: "local".into(),
                                },
                                files: 3,
                                bytes: 16_000_000_000,
                                ms: 70_000,
                            },
                            WeightSourceTotals {
                                source: WeightFetchSource::HuggingFace,
                                files: 1,
                                bytes: 800_000_000,
                                ms: 9_000,
                            },
                        ],
                        reused: vec![WeightReuseTotals {
                            dir: "/Users/dev/models/model".into(),
                            files: 1,
                            bytes: 5_000_000_000,
                            ms: 4_000,
                        }],
                    },
                }),
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "start-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Healthy {
                ran_start: true,
                timing: Some(StartTiming {
                    total_ms: 30_000,
                    download_ms: 0,
                    prepare_ms: 30_000,
                    engine_load_ms: None,
                    steps: vec![],
                    weights: WeightTotals::default(),
                }),
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "probe-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Healthy {
                ran_start: false,
                timing: None,
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "start-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Failed {
                reason: "the start script exited 1".into(),
                infrastructure: false,
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "start-2".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Failed {
                reason: "pinned file o/m@r/a on rank 0 could not be downloaded".into(),
                infrastructure: true,
            },
        },
        ExecutorMessage::DeploymentReport {
            command_id: "stop-1".into(),
            deployment: "dsv4f-tp2".into(),
            phase: DeploymentPhaseReport::Stopped,
        },
        ExecutorMessage::WeightHoldings {
            files: vec![HeldWeight {
                repo: "org/model".into(),
                revision: "c".repeat(40),
                path: "model-00001-of-00002.safetensors".into(),
                size: 4_000_000_000,
            }],
            refs: vec![HeldWeightRef {
                repo: "org/model".into(),
                name: "main".into(),
                revision: "c".repeat(40),
            }],
            local: vec![LocalWeight {
                path: "/Users/dev/models/model/model-00001-of-00002.safetensors".into(),
                size: 4_000_000_000,
                name: "model-00001-of-00002.safetensors".into(),
                revision: Some("c".repeat(40)),
                sha256: Some("ab".repeat(32)),
            }],
            roots: vec![WeightRootReport {
                path: "/Users/other/.cache/huggingface".into(),
                kind: WeightRootKind::Configured,
                unreadable: Some("permission denied".into()),
                files: 0,
            }],
        },
        ExecutorMessage::WeightRoots {
            roots: vec!["/Users/other/.cache/huggingface".into()],
        },
        ExecutorMessage::BlobGrants {
            correlation_id: "grants-1".into(),
            grants: vec![BlobGrant {
                grant_id: "g1".into(),
                sha256: "ab".repeat(32),
                token: BlobToken::new("secret".into()),
                requester: "fedora".into(),
                root: BlobRoot::WeightCache,
                rel_path: "models--org--model/snapshots/c/model.safetensors".into(),
                size: 4_000_000_000,
                expires_at_unix_ms: 1_800_000_000_000,
            }],
        },
        ExecutorMessage::BlobGrantsAck {
            correlation_id: "grants-1".into(),
            accepted: vec!["g1".into()],
            serving: Some(BlobServing {
                endpoints: vec!["192.168.1.20:3851".into()],
                spki_sha256: "q83vEjRWeJA=".into(),
            }),
        },
        ExecutorMessage::RevokeBlobGrants {
            grant_ids: vec!["g1".into()],
        },
        ExecutorMessage::StageAdapter {
            request_id: "stage-1".into(),
            deployment: "inkling".into(),
            content_key: "bucket-0123456789abcdef".into(),
            files: vec![StageFile {
                relpath: "adapter_config.json".into(),
                sha256: "ab".repeat(32),
                size: 361,
                url: crate::adapter_bundle::GrantUrl::new(
                    "https://s3.example/blob?X-Amz-Signature=secret",
                ),
                authorization: Some(crate::adapter_bundle::GrantHeader::new(
                    "authorization",
                    "Bearer ticket",
                )),
            }],
            deadline_ms: 120_000,
        },
        ExecutorMessage::SetWorkPolicy {
            generation: 3,
            revision: 2,
            max_cpu_cores: Some(24),
            lower_priority: true,
        },
        ExecutorMessage::WorkPolicyApplied {
            generation: 3,
            revision: 2,
            status: WorkPolicyStatus::Applied {
                max_cpu_cores: Some(24),
                priority_pending: true,
            },
        },
        ExecutorMessage::AdapterStaged {
            request_id: "stage-1".into(),
            outcome: AdapterStageOutcome::Staged {
                already_present: false,
                bytes: 361,
            },
        },
        ExecutorMessage::AdapterStaged {
            request_id: "stage-2".into(),
            outcome: AdapterStageOutcome::Failed {
                reason: "sha mismatch".into(),
            },
        },
        ExecutorMessage::PeerSourceFailed {
            holder: "local".into(),
            file: Some("org/model@main/model.safetensors".into()),
            reason: PeerSourceFailure::Checksum,
        },
        ExecutorMessage::ObjectProofKey {
            alg: "ed25519".into(),
            public_key: vec![7; 32],
        },
        ExecutorMessage::ObjectMirrorAssigned {
            verifying_keys: vec![crate::object_grant::VerifyingKey::ed25519(vec![9; 32])],
            store_cap_bytes: 64 << 30,
            pack_cache_cap_bytes: 2 << 30,
        },
        ExecutorMessage::ObjectMirrorRevoked {},
        ExecutorMessage::ObjectMirrorReady {
            serving: BlobServing {
                endpoints: vec!["192.168.1.20:3851".into()],
                spki_sha256: "q83vEjRWeJA=".into(),
            },
        },
        ExecutorMessage::ReplicateCommits {
            repository: sample_request().repository.identity(),
            commits: vec!["a".repeat(40)],
        },
        ExecutorMessage::MirrorHoldings {
            repository: sample_request().repository.identity(),
            added: vec!["a".repeat(40)],
            removed: vec!["b".repeat(40)],
            full: false,
        },
        ExecutorMessage::ObjectServeReport {
            events: vec![
                ObjectServeEvent {
                    grant_id: "g1".into(),
                    outcome: ObjectServeOutcome::Served {
                        bytes: 1_024,
                        packs: 1,
                        build: ObjectPackBuild::Coalesced,
                        build_ms: Some(40),
                    },
                },
                ObjectServeEvent {
                    grant_id: "g2".into(),
                    outcome: ObjectServeOutcome::Refused {
                        reason: crate::object_grant::ObjectGrantRefusal::NotHeld,
                    },
                },
            ],
        },
        ExecutorMessage::ResidencyRequest {
            object_routes: Vec::new(),
            granted_entry_id: None,
            correlation_id: "lease-request".into(),
            config: ResidencyRuntimeConfig::Install(ExecutorConfig {
                project_id: "p".into(),
                project_key: "p".into(),
                default_timeout_seconds: 30,
                setup_commands: vec![],
                populate: Default::default(),
                population_source_root: None,
            }),
            operation: ResidencyOperation::Acquire {
                request: Box::new(sample_acquire_request()),
            },
        },
        ExecutorMessage::ResidencyResponse {
            correlation_id: "lease-response".into(),
            result: ResidencyResult::Released {
                holder: sample_holder(),
                cell_epoch: 3,
            },
        },
        ExecutorMessage::MaterializationReadRequest {
            correlation_id: "read-request".into(),
            request: MaterializationReadRequest {
                fence: ResidencyFence {
                    holder: sample_holder(),
                    incarnation_id: "incarnation".into(),
                    cell_epoch: 3,
                },
                cell_id: "cell".into(),
                project_id: "p".into(),
                repository: sample_request().repository.identity(),
                base_commit: "base".into(),
                materialization_generation: Some("generation".into()),
                path: "ignored/output.txt".into(),
                deadline_unix_ms: 10,
                byte_cap: 1024,
            },
        },
        ExecutorMessage::MaterializationReadResponse {
            correlation_id: "read-response".into(),
            result: MaterializationReadResult::Bytes {
                bytes: b"ok".to_vec(),
            },
        },
        ExecutorMessage::SnapshotRequest {
            correlation_id: "c".into(),
        },
        ExecutorMessage::SnapshotResponse {
            correlation_id: "c".into(),
            snapshot: snapshot.clone(),
            health: ExecutorSubstrateReport::default(),
        },
        ExecutorMessage::SnapshotUpdated {
            snapshot,
            health: ExecutorSubstrateReport::default(),
        },
        ExecutorMessage::HealthUpdated {
            health: ExecutorSubstrateReport::default(),
        },
        ExecutorMessage::Shutdown {
            reason: "the runner is recycling this link".into(),
        },
        ExecutorMessage::CallbackRequest {
            correlation_id: "denial".into(),
            callback: RunnerCallback::SandboxDenied {
                runner_context_id: "ctx".into(),
                stream_id: Some("tool:1".into()),
                command: "touch /outside".into(),
                cwd: "/tmp/worktree".into(),
                denial: SandboxDenial::Path("/outside".into()),
                reported_denial: None,
                rerun: Some(CrossingRerun::Widened {
                    access: CrossingAccess::Write,
                }),
            },
        },
        ExecutorMessage::CallbackRequest {
            correlation_id: "c".into(),
            callback: RunnerCallback::CacheCheckpoint {
                runner_context_id: "ctx".into(),
                command: "echo ok".into(),
                cwd: "/tmp/worktree".into(),
                exit_code: Some(0),
            },
        },
        ExecutorMessage::CallbackResponse {
            correlation_id: "c".into(),
            result: RunnerCallbackResult::Completed,
        },
        ExecutorMessage::McpRelayRequest {
            correlation_id: "mcp-request".into(),
            runner_context_id: "ctx".into(),
            request: CallbackRequest {
                cwd: "/tmp/worktree".into(),
                run_id: Some("run".into()),
                tool: "read".into(),
                payload: serde_json::json!({"paths": ["cairn:~/todos"]}),
                ..CallbackRequest::default()
            },
        },
        ExecutorMessage::McpRelayResponse {
            correlation_id: "mcp-success".into(),
            result: McpRelayResult::Success {
                response: CallbackResponse {
                    result: "ok".into(),
                    ..CallbackResponse::default()
                },
            },
        },
        ExecutorMessage::McpRelayResponse {
            correlation_id: "mcp-rejected".into(),
            result: McpRelayResult::Rejected {
                diagnostic: "context expired".into(),
            },
        },
        ExecutorMessage::ResidentRelayRequest {
            correlation_id: "resident-request".into(),
            relay_id: ResidentRelayId("relay".into()),
            holder: sample_holder(),
            process_key: "shell".into(),
            process_generation: 3,
            authorization: RelayAuthorization("Bearer capability".into()),
            request: CallbackRequest {
                cwd: "/tmp/worktree".into(),
                run_id: Some("run".into()),
                tool: "read".into(),
                payload: serde_json::json!({"paths": ["cairn:~"]}),
                ..CallbackRequest::default()
            },
        },
        ExecutorMessage::RelayReattach {
            relays: vec![
                RelayIdentity::Resident {
                    relay_id: ResidentRelayId("relay".into()),
                    holder: sample_holder(),
                    process_key: "shell".into(),
                    process_generation: 3,
                },
                RelayIdentity::Batch {
                    runner_context_id: "ctx".into(),
                    request_id: "request".into(),
                    attempt_id: "attempt".into(),
                },
            ],
        },
        ExecutorMessage::RelayReattach { relays: Vec::new() },
        ExecutorMessage::InfrastructureDiagnostic {
            diagnostic: "lost".into(),
        },
        ExecutorMessage::WaitingRequests {
            shared_memory_ack: None,
            shared_memory_tracking: None,
            request_ids: vec!["r1".into(), "r2".into()],
        },
        ExecutorMessage::WaitingRequests {
            shared_memory_ack: None,
            shared_memory_tracking: None,
            request_ids: Vec::new(),
        },
        ExecutorMessage::UpdateDirected {
            manifest_url: EXECUTOR_ARTIFACT_MANIFEST_PATH.into(),
            build_id: "content-v2:build".into(),
        },
        ExecutorMessage::MemoryDiagnosticRequest {
            correlation_id: "detach".into(),
            expected_generation: 7,
            attach: None,
        },
        ExecutorMessage::MemoryDiagnosticResponse {
            correlation_id: "detach".into(),
            result: Err("not registered".into()),
        },
        ExecutorMessage::ProcessTreeAdoptionRequest {
            correlation_id: "release".into(),
            expected_generation: 3,
            change: ProcessTreeAdoptionChange::Release {
                key: "rebuild:attempt".into(),
            },
        },
        ExecutorMessage::ProcessTreeAdoptionResponse {
            correlation_id: "refused".into(),
            result: Err("no live process 42".into()),
        },
        ExecutorMessage::ResultAck {
            request_id: "r".into(),
            attempt_id: "a".into(),
        },
        ExecutorMessage::CancelPreStart {
            nonce: uuid::Uuid::nil(),
            request_id: "r".into(),
            attempt_id: "a".into(),
        },
        ExecutorMessage::PreStartCancelled {
            nonce: uuid::Uuid::nil(),
            cancelled: true,
        },
        ExecutorMessage::ReauthorizeTransfers {
            request_id: "r".into(),
            attempt_id: "a".into(),
        },
        ExecutorMessage::TransfersReauthorized {
            request_id: "r".into(),
            attempt_id: "a".into(),
            transfers: Vec::new(),
        },
        ExecutorMessage::ExactScratchProbe {
            correlation_id: "probe".into(),
            executor_id: "executor".into(),
            generation: 1,
            scratch_id: "scratch".into(),
        },
        ExecutorMessage::ExactScratchProbeResult {
            correlation_id: "probe".into(),
            scratch_id: "scratch".into(),
            result: Ok(vec!["wait for batch batch-id".into()]),
            finite_holders_only: true,
        },
        ExecutorMessage::DeleteNodeScratch {
            scratch_id: "scratch".into(),
        },
        ExecutorMessage::NodeScratchDeleted {
            scratch_id: "scratch".into(),
        },
        ExecutorMessage::Room {
            seq: 1,
            room: AnnouncedRoom {
                standing: StandingRoom::default(),
                slots: CompileSlots::of(20),
                compiling: 1,
                test_cores: 0,
                cores: Allowance {
                    limit: 20,
                    committed: 10,
                },
                memory: None,
                memory_budget: None,
                disk: None,
                disk_budget: None,
                reclaimable_memory_bytes: 0,
                alone: None,
                cell_room: None,
                provisioning: Vec::new(),
                holds: Vec::new(),
                closures: Vec::new(),
                transient_work: None,
            },
        },
    ]
}

const MESSAGE_VARIANTS: usize = 84;
fn message_variant_ordinal(message: &ExecutorMessage) -> usize {
    use ExecutorMessage::*;
    match message {
        Hello { .. } => 0,
        Ready { .. } => 1,
        ObjectChannelUpdated { .. } => 2,
        EnrollmentCredentialUpdated { .. } => 3,
        EnrollmentCredentialAccepted { .. } => 4,
        EnrollmentRejected { .. } => 5,
        Heartbeat { .. } => 6,
        MachineSampled { .. } => 7,
        WaitingRequests { .. } => 8,
        AdvertisementUpdated { .. } => 9,
        WarmRootsChanged { .. } => 10,
        WarmRootsRequest { .. } => 11,
        ListenerUpdated { .. } => 12,
        ListenerAccepted { .. } => 13,
        ProtocolIncompatible { .. } => 14,
        UpdateDirected { .. } => 15,
        MemoryDiagnosticRequest { .. } => 16,
        MemoryDiagnosticResponse { .. } => 17,
        RuntimePolicyRequest { .. } => 18,
        RuntimePolicyResponse { .. } => 19,
        DrainModeRequest { .. } => 20,
        DrainModeResponse { .. } => 21,
        ProcessTreeAdoptionRequest { .. } => 22,
        ProcessTreeAdoptionResponse { .. } => 23,
        Offer { .. } => 24,
        Claim { .. } => 25,
        Decline { .. } => 26,
        Granted { .. } => 27,
        Lost { .. } => 28,
        Result { .. } => 29,
        ResultAck { .. } => 30,
        ReauthorizeTransfers { .. } => 31,
        TransfersReauthorized { .. } => 32,
        CellOutput { .. } => 33,
        Cancel { .. } => 34,
        CancelJob { .. } => 35,
        DeleteNodeScratch { .. } => 36,
        NodeScratchDeleted { .. } => 37,
        DeploymentCommand { .. } => 38,
        DeploymentReport { .. } => 39,
        ResidencyRequest { .. } => 40,
        ResidencyResponse { .. } => 41,
        ResidentProcessEvent { .. } => 42,
        MaterializationReadRequest { .. } => 43,
        MaterializationReadResponse { .. } => 44,
        SnapshotRequest { .. } => 45,
        SnapshotResponse { .. } => 46,
        SnapshotUpdated { .. } => 47,
        Shutdown { .. } => 48,
        CallbackRequest { .. } => 49,
        CallbackResponse { .. } => 50,
        McpRelayRequest { .. } => 51,
        McpRelayResponse { .. } => 52,
        ResidentRelayRequest { .. } => 53,
        RelayReattach { .. } => 54,
        InfrastructureDiagnostic { .. } => 55,
        ReleaseHeadroom { .. } => 56,
        HeadroomReleased { .. } => 57,
        Room { .. } => 58,
        HealthUpdated { .. } => 59,
        WeightHoldings { .. } => 60,
        BlobGrants { .. } => 61,
        BlobGrantsAck { .. } => 62,
        RevokeBlobGrants { .. } => 63,
        PeerSourceFailed { .. } => 64,
        WeightRoots { .. } => 65,
        ObjectProofKey { .. } => 66,
        ObjectMirrorAssigned { .. } => 67,
        ObjectMirrorRevoked { .. } => 68,
        ObjectMirrorReady { .. } => 69,
        ReplicateCommits { .. } => 70,
        MirrorHoldings { .. } => 71,
        ObjectServeReport { .. } => 72,
        ExactScratchProbe { .. } => 73,
        ExactScratchProbeResult { .. } => 74,
        StageAdapter { .. } => 75,
        AdapterStaged { .. } => 76,
        SetWorkPolicy { .. } => 77,
        WorkPolicyApplied { .. } => 78,
        InferenceWitnessRequest { .. } => 79,
        InferenceWitnessResponse { .. } => 80,
        CancelPreStart { .. } => 81,
        PreStartCancelled { .. } => 82,
        GithubProbeRequest { .. } => 83,
    }
}

#[test]
fn a_resident_relay_frame_cannot_carry_a_dispatch_origin() {
    let frame = ExecutorMessage::ResidentRelayRequest {
        correlation_id: "resident-request".into(),
        relay_id: ResidentRelayId("relay".into()),
        holder: ResidencyHolder::Job {
            job_id: "job".into(),
        },
        process_key: "shell".into(),
        process_generation: 3,
        authorization: RelayAuthorization("Bearer capability".into()),
        request: CallbackRequest {
            cwd: "/tmp".into(),
            run_id: Some("run-finalized".into()),
            tool: "write".into(),
            payload: serde_json::json!({"changes": []}),
            ..CallbackRequest::default()
        },
    };
    fn forge(value: &mut serde_json::Value) -> bool {
        match value {
            serde_json::Value::Object(map)
                if map.get("tool") == Some(&serde_json::json!("write")) =>
            {
                map.insert(
                    "origin".into(),
                    serde_json::json!({"RelayedJobProcess": {"job_id": "job",
                        "process": {"relay_id": "relay", "process_key": "shell"}}}),
                );
                true
            }
            serde_json::Value::Object(map) => map.values_mut().any(forge),
            serde_json::Value::Array(items) => items.iter_mut().any(forge),
            _ => false,
        }
    }
    let mut wire = serde_json::to_value(&frame).unwrap();
    assert!(forge(&mut wire), "the frame carries its request");
    let ExecutorMessage::ResidentRelayRequest { request, .. } =
        serde_json::from_value::<ExecutorMessage>(wire).unwrap()
    else {
        panic!("the frame decodes as itself");
    };
    assert_eq!(request.origin, None);
    assert!(request.relayed_job_process().is_none());
    assert_eq!(request.run_id.as_deref(), Some("run-finalized"));
}

#[test]
fn every_message_variant_round_trips() {
    let messages = every_message_variant();
    let covered: std::collections::BTreeSet<usize> =
        messages.iter().map(message_variant_ordinal).collect();
    let missing: Vec<usize> = (0..MESSAGE_VARIANTS)
        .filter(|ordinal| !covered.contains(ordinal))
        .collect();
    assert!(missing.is_empty(), "variants without a frame: {missing:?}");
}

#[test]
fn link_codec_decodes_every_frame_as_the_derived_decoder_does() {
    for message in every_message_variant() {
        let wire = encode_executor_message(&message).unwrap();
        assert_eq!(wire, serde_json::to_string(&message).unwrap());
        if matches!(&message, ExecutorMessage::HealthUpdated { .. }) {
            let value: serde_json::Value = serde_json::from_str(&wire).unwrap();
            assert_eq!(value["type"], "healthUpdated");
            assert!(value.get("health").is_some());
            assert!(value.get("snapshot").is_none());
        }
        let plain = serde_json::from_str::<ExecutorMessage>(&wire).unwrap();
        assert_eq!(decode_executor_message(&wire).unwrap(), plain);
        assert_eq!(
            decode_executor_message_tagged(&wire, &executor_message_type(&wire).unwrap()).unwrap(),
            plain
        );
        assert_eq!(plain, message);
    }
}

#[test]
fn link_codec_fails_unreadable_frames_as_the_derived_decoder_does() {
    let snapshot = serde_json::to_string(&ExecutorMessage::SnapshotUpdated {
        snapshot: FleetSnapshot::default(),
        health: ExecutorSubstrateReport::default(),
    })
    .unwrap();
    let response = serde_json::to_string(&ExecutorMessage::SnapshotResponse {
        correlation_id: "snapshot-1".into(),
        snapshot: FleetSnapshot::default(),
        health: ExecutorSubstrateReport::default(),
    })
    .unwrap();
    let ordinary = serde_json::to_string(&ExecutorMessage::ResultAck {
        request_id: "r".into(),
        attempt_id: "a".into(),
    })
    .unwrap();
    let frames = [
        r#"{"type":"noSuchFrame","correlation_id":"x"}"#.to_string(),
        r#"{"correlation_id":"x"}"#.to_string(),
        r#"{"type":5}"#.to_string(),
        r#"{"type":"snapshotUpdated","snapshot":5}"#.to_string(),
        r#"{"type":"healthUpdated"}"#.to_string(),
        r#"{"type":"healthUpdated","health":5}"#.to_string(),
        r#"{"type":"snapshotResponse","snapshot":{},"health":{}}"#.to_string(),
        snapshot[..snapshot.len() / 2].to_string(),
        response[..response.len() - 1].to_string(),
        ordinary[..ordinary.len() / 2].to_string(),
        "not json".to_string(),
        String::new(),
    ];
    for frame in frames {
        let plain = serde_json::from_str::<ExecutorMessage>(&frame)
            .expect_err("the derived decoder refuses the frame");
        let codec = decode_executor_message(&frame).expect_err("the codec refuses the frame");
        assert_eq!(
            codec.classify(),
            plain.classify(),
            "frame {frame:?}: {codec} vs {plain}"
        );
    }
}
