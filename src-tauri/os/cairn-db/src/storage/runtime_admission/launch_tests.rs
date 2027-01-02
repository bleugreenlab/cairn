use std::collections::HashSet;

use super::*;
use crate::storage::LocalDb;
use crate::turso::params;

#[tokio::test]
async fn a_seatless_launch_is_leased_only_on_a_paced_grant_that_has_not_refused_it() {
    let (db, request, mut launch) = ordinary_launch_fixture("paced-lane.db").await;
    launch.origin = LaunchOrigin::Background;
    enqueue_prepared_ordinary_launch(&db, request, launch, None, None)
        .await
        .unwrap();
    db.execute(
        "INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place) VALUES('x','i',1,1,0)",
        (),
    )
    .await
    .unwrap();
    let grant = |id: Option<&str>| {
        let json = id.map(|id| format!("{{\"id\":\"{id}\",\"grantedAt\":1}}"));
        let db = &db;
        async move {
            db.execute("UPDATE run_queue SET paced_grant=?1", (json,))
                .await
                .unwrap();
        }
    };
    let lease = || async {
        lease_next_admission(&db, "w", "codex-process", "owner", 1, 100)
            .await
            .unwrap()
    };

    assert!(lease().await.is_none(), "no seat and no grant");
    assert!(
        !launch_awaits_host(&db).await.unwrap(),
        "a launch waiting for a seat is not waiting on the host"
    );

    grant(Some("g1")).await;
    db.execute("UPDATE run_queue SET parked_at=1", ())
        .await
        .unwrap();
    assert!(lease().await.is_none(), "parked");
    db.execute("UPDATE run_queue SET parked_at=NULL", ())
        .await
        .unwrap();
    assert!(launch_awaits_host(&db).await.unwrap());
    let leased = lease().await.expect("the grant admits it");

    record_paced_refusal(&db, &leased.request_id, "g1")
        .await
        .unwrap();
    assert!(transition_admission(
        &db,
        &leased.request_id,
        "owner",
        leased.lease_generation,
        "leased",
        "queued",
        2,
    )
    .await
    .unwrap());
    assert!(lease().await.is_none(), "the same grant refused it");
    grant(None).await;
    assert!(lease().await.is_none());
    grant(Some("g2")).await;
    assert!(
        lease().await.is_some(),
        "a later grant is a fresh admission"
    );
}

async fn ordinary_launch_fixture(
    name: &str,
) -> (LocalDb, NewAdmissionRequest, PreparedOrdinaryLaunch) {
    let db = crate::storage::migrated_test_db(name).await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,account_id,created_at,updated_at) VALUES('s','j','codex','open','account-1',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','r','j',1,'running','retry',1,1);
             UPDATE jobs SET current_session_id='s',current_turn_id='t' WHERE id='j';
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('e','r','s','t',1,1,'user','{\"role\":\"launch\",\"content\":\"durable prompt\"}',1);",
        ).await.unwrap();
    let launch = PreparedOrdinaryLaunch {
        launch_branch: Some(PreparedLaunchBranch {
            branch: "agent/builder".into(),
            base_ref: "main".into(),
            base: "a".repeat(40),
            head: "b".repeat(40),
        }),
        initial_input_is_operator: true,
        credential_prompt_allowed: true,
        login_account_id: Some("waited-account".into()),
        resume_json: Some(r#"{"cause":"addressed","message":"original inline input"}"#.into()),
        request_id: "ordinary".into(),
        job_id: "j".into(),
        run_id: "r".into(),
        session_id: "s".into(),
        turn_id: "t".into(),
        execution_id: "x".into(),
        prompt: "durable prompt".into(),
        reason: crate::models::TurnStartReason::Retry,
        session_start: PreparedSessionStart::Fork {
            session_id: "s".into(),
            source_backend_id: "provider-thread".into(),
        },
        model: "gpt-5.6-sol".into(),
        agent_config: serde_json::json!({"id":"builder","tools":["read","write"]}),
        output_schema: Some(serde_json::json!({"type":"object","required":["content"]})),
        runtime_capability: PreparedRuntimeCapability {
            pool_replacements: 0,
            class: PreparedRuntimeClass::DedicatedProcess,
            lane: "codex-process".into(),
            host_requirement: PreparedRuntimeHostRequirement::ResidentOn(
                PreparedRuntimeHostKind::Runner,
            ),
            claim: RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: None,
                logical_stream_units: 1,
                estimated_memory_bytes: Some(1024),
                requires_network: false,
            },
            supports_warm_reuse: true,
            provider: Some("codex".into()),
        },
        provider_account_id: Some("account-1".into()),
        origin: LaunchOrigin::Operator,
        identity_override: Some(PreparedUserIdentity {
            user_id: "user-1".into(),
            email: "user@example.com".into(),
            name: "Example User".into(),
        }),
        created_at: 2,
    };
    let ordinary_request = NewAdmissionRequest {
        request_id: "ordinary".into(),
        workspace_key: "w".into(),
        resource_lane: "codex-process".into(),
        launch_key: "ordinary:r".into(),
        resource_claim: RuntimeResourceClaim {
            resident_process_units: 1,
            server_instance_key: None,
            logical_stream_units: 1,
            estimated_memory_bytes: Some(1024),
            requires_network: false,
        },
        urgent: false,
        now: 1,
    };
    (db, ordinary_request, launch)
}

#[tokio::test]
async fn loaded_codex_resume_does_not_need_a_new_process_unit() {
    let (db, mut request, mut launch) = ordinary_launch_fixture("loaded-codex-resume.db").await;
    request.resource_claim.server_instance_key = Some("codex:credential@codex-2".into());
    launch.runtime_capability.class = PreparedRuntimeClass::MultiplexedServer;
    launch.runtime_capability.claim = request.resource_claim.clone();
    launch.session_start = PreparedSessionStart::Resume {
        session_id: "s".into(),
        backend_id: "provider-thread".into(),
    };
    enqueue_prepared_ordinary_launch(&db, request, launch, None, None)
        .await
        .unwrap();
    for (thread_id, can_lease) in [("another-thread", false), ("provider-thread", true)] {
        let room =
            SharedServerRoom::default().with_released_threads(HashSet::from([thread_id.into()]));
        let decision = lease_next_admission_within(
            &db,
            "w",
            "codex-process",
            "runner",
            10,
            300,
            RuntimeResourceCapacity {
                resident_process_units: 0,
                logical_stream_units: 1,
            },
            None,
            None,
            MemoryPriority::Interactive,
            None,
            None,
            Some(&room),
        )
        .await
        .unwrap();
        if can_lease {
            assert!(matches!(decision, LeaseDecision::Leased(_)), "{decision:?}");
        } else {
            assert!(
                matches!(decision, LeaseDecision::Blocked { .. }),
                "{decision:?}"
            );
        }
    }
}

#[tokio::test]
async fn prepared_ordinary_launch_round_trips_and_is_immutable() {
    let (db, ordinary_request, launch) =
        ordinary_launch_fixture("prepared-ordinary-launch.db").await;
    let admission =
        enqueue_prepared_ordinary_launch(&db, ordinary_request.clone(), launch.clone(), None, None)
            .await
            .unwrap();
    assert_eq!(admission.request_id, "ordinary");
    assert_eq!(
        get_prepared_ordinary_launch(&db, &launch.request_id)
            .await
            .unwrap(),
        Some(launch.clone())
    );

    let mut old_packet = serde_json::to_value(&launch).unwrap();
    for added_later in [
        "initial_input_is_operator",
        "credential_prompt_allowed",
        "login_account_id",
    ] {
        old_packet.as_object_mut().unwrap().remove(added_later);
    }
    let old_packet: PreparedOrdinaryLaunch = serde_json::from_value(old_packet).unwrap();
    assert!(!old_packet.initial_input_is_operator);
    assert!(!old_packet.credential_prompt_allowed);
    assert_eq!(old_packet.login_account_id, None);

    let mut duplicate_request = ordinary_request;
    duplicate_request.request_id = "duplicate-wake".into();
    duplicate_request.now = 3;
    let mut duplicate_launch = launch.clone();
    duplicate_launch.request_id = "duplicate-wake".into();
    let duplicate = enqueue_prepared_ordinary_launch(
        &db,
        duplicate_request.clone(),
        duplicate_launch.clone(),
        None,
        None,
    )
    .await
    .unwrap();
    duplicate_launch.initial_input_is_operator = false;
    assert!(
        enqueue_prepared_ordinary_launch(&db, duplicate_request, duplicate_launch, None, None)
            .await
            .is_err()
    );
    assert_eq!(duplicate.request_id, admission.request_id);
    assert_eq!(duplicate.enqueue_seq, admission.enqueue_seq);
    assert!(
        get_prepared_ordinary_launch(&db, &launch.request_id)
            .await
            .unwrap()
            .unwrap()
            .initial_input_is_operator
    );
    assert!(get_admission_request(&db, "duplicate-wake")
        .await
        .unwrap()
        .is_none());

    assert!(cancel_queued_admission(
        &db,
        &admission.request_id,
        Some("job stopped while queued"),
        4,
    )
    .await
    .unwrap());

    let mut replacement = launch.clone();
    replacement.model = "different-model".into();
    assert!(persist_prepared_ordinary_launch(&db, replacement)
        .await
        .is_err());
    assert_eq!(
        get_prepared_ordinary_launch(&db, "ordinary")
            .await
            .unwrap()
            .unwrap()
            .model,
        "gpt-5.6-sol"
    );

    let capacity = [LaneBudget {
        lane: "codex-process".into(),
        active_units: 0,
        queued: 1,
        in_flight_bytes: 0,
        ceiling: Some(2),
        memory: None,
        measured_at: None,
        per_process_bytes: 1024,
        shortfall: None,
        boot_ramp: None,
    }];
    assert!(provider_admission_records(&db, &capacity)
        .await
        .unwrap()
        .is_empty());

    let mut live_launch = launch.clone();
    live_launch.request_id = "ordinary-live".into();
    live_launch.run_id = "r-live".into();
    enqueue_prepared_ordinary_launch(
        &db,
        NewAdmissionRequest {
            request_id: "ordinary-live".into(),
            workspace_key: "w".into(),
            resource_lane: "codex-process".into(),
            launch_key: "ordinary:r-live".into(),
            resource_claim: live_launch.runtime_capability.claim.clone(),
            urgent: false,
            now: 1,
        },
        live_launch,
        None,
        None,
    )
    .await
    .unwrap();
    let projected = provider_admission_records(&db, &capacity).await.unwrap();
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0].request_id, "ordinary-live");
    let projected = &projected[0];
    assert_eq!(projected.owner.job_id.as_deref(), Some("j"));
    assert_eq!(projected.owner.project_id.as_deref(), Some("p"));
    assert_eq!(
        (
            projected.session_id.as_deref(),
            projected.model.as_deref(),
            projected.account_id.as_deref(),
            projected.provider.as_deref(),
        ),
        (
            Some("s"),
            Some("gpt-5.6-sol"),
            Some("account-1"),
            Some("codex")
        )
    );
    assert_eq!(projected.owner.issue_number, None);
    assert_eq!(
        projected.reason,
        Some(RuntimeAdmissionReason::WaitingForRuntimeCapacity)
    );
    let startup_capacity = [LaneBudget {
        shortfall: Some(LaneShortfall::StartupRecovery),
        ..capacity[0].clone()
    }];
    assert_eq!(
        provider_admission_records(&db, &startup_capacity)
            .await
            .unwrap()[0]
            .reason,
        Some(RuntimeAdmissionReason::WaitingForStartupRecovery)
    );
    assert_eq!(
        (
            projected.position,
            projected.behind_count,
            projected.enqueued_at_unix_ms
        ),
        (Some(1), Some(0), Some(1_000))
    );
    assert_eq!(
        projected.runtime_class,
        PreparedRuntimeClass::DedicatedProcess
    );
    assert_eq!(
        projected
            .effective_capacity
            .as_ref()
            .unwrap()
            .resident_process_units,
        2
    );
    let wire = serde_json::to_value(projected).unwrap();
    let fields = wire.as_object().unwrap();
    assert!(!fields.contains_key("laneBudget"));
    for field in [
        "memory",
        "availableBytes",
        "reserveBytes",
        "inFlightBytes",
        "shortfall",
        "measuredAt",
    ] {
        assert!(
            !serde_json::to_string(&wire).unwrap().contains(field),
            "{field}"
        );
    }
    assert_eq!(projected.runtime_host, None);
    assert_eq!(
        projected.host_constraint,
        Some(PreparedRuntimeHostRequirement::ResidentOn(
            PreparedRuntimeHostKind::Runner
        ))
    );
}

#[tokio::test]
async fn provider_records_include_prepared_calls_and_follow_lane_cursor() {
    let db = crate::storage::migrated_test_db("provider-records.db").await;
    let changes = db.subscribe_provider_admission_changes();
    for (id, urgent, lane) in [
        ("ordinary", false, "a"),
        ("urgent", true, "a"),
        ("other", false, "b"),
    ] {
        enqueue_call_admission(
            &db,
            NewAdmissionRequest {
                request_id: id.into(),
                workspace_key: CALL_ADMISSION_WORKSPACE.into(),
                resource_lane: lane.into(),
                launch_key: format!("call:{id}"),
                resource_claim: RuntimeResourceClaim {
                    resident_process_units: 1,
                    server_instance_key: None,
                    logical_stream_units: 1,
                    estimated_memory_bytes: None,
                    requires_network: false,
                },
                urgent,
                now: 10,
            },
            PreparedRuntimeCall {
                request_id: id.into(),
                run_id: format!("run:{id}"),
                prepared_json: serde_json::json!({"job_id":"job", "execution_id":"execution",
                "session_id":format!("session:{id}"), "selected_model":"haiku",
                "prompt":"secret prompt", "agent_config":{"credential":"secret"}})
                .to_string(),
            },
        )
        .await
        .unwrap();
    }
    let rows = provider_admission_records(&db, &[]).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r.request_id.as_str())
            .collect::<Vec<_>>(),
        ["urgent", "ordinary", "other"]
    );
    assert_eq!(
        rows.iter().map(|r| r.position).collect::<Vec<_>>(),
        [Some(1), Some(2), Some(1)]
    );
    assert_eq!(rows[0].enqueue_sequence, Some(2));
    assert_eq!(rows[0].enqueued_at_unix_ms, Some(10_000));
    assert_eq!(rows[0].owner.job_id.as_deref(), Some("job"));
    assert_eq!(rows[0].owner.execution_id.as_deref(), Some("execution"));
    assert_eq!(rows[0].host_constraint, None);
    assert_eq!(rows[0].session_id.as_deref(), Some("session:urgent"));
    assert_eq!(rows[0].model.as_deref(), Some("haiku"));
    assert_eq!(
        (rows[0].account_id.as_deref(), rows[0].provider.as_deref()),
        (None, None)
    );
    let wire = serde_json::to_string(&rows).unwrap();
    assert!(!wire.contains("secret"));
    assert!(!wire.contains("agent_config"));
    let lease = lease_next_admission(&db, CALL_ADMISSION_WORKSPACE, "a", "promoter@boot", 11, 99)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.request_id, "urgent");
    let before = *changes.borrow();
    assert!(before > 0, "admission-changing commits advance the signal");
    assert!(heartbeat_admission(
        &db,
        "urgent",
        "promoter@boot",
        lease.lease_generation,
        12,
        100
    )
    .await
    .unwrap());
    assert_eq!(
        *changes.borrow(),
        before,
        "heartbeats do not invalidate provider snapshots"
    );
    for (from, to, state) in [
        ("leased", "starting", RuntimeAdmissionState::Starting),
        ("starting", "active", RuntimeAdmissionState::Active),
    ] {
        assert!(transition_admission(
            &db,
            "urgent",
            "promoter@boot",
            lease.lease_generation,
            from,
            to,
            13
        )
        .await
        .unwrap());
        let rows = provider_admission_records(&db, &[]).await.unwrap();
        let active = rows.iter().find(|row| row.request_id == "urgent").unwrap();
        assert_eq!(active.state, Some(state));
        assert_eq!(active.enqueue_sequence, Some(2));
        assert_eq!(active.owner.run_id.as_deref(), Some("run:urgent"));
        assert_eq!(active.runtime_host, None, "promoter is not a host");
    }
    assert_eq!(
        requeue_orphaned_admissions(&db, CALL_ADMISSION_WORKSPACE, Some("new-boot"), 14)
            .await
            .unwrap(),
        1
    );
    let rows = provider_admission_records(&db, &[]).await.unwrap();
    assert_eq!(
        rows[0].request_id, "urgent",
        "recovery preserves durable identity"
    );
    db.execute("UPDATE runtime_admission_cursors SET urgent_streak=?1 WHERE workspace_key=?2 AND resource_lane='a'",
        params![DEFAULT_URGENT_BURST, CALL_ADMISSION_WORKSPACE]).await.unwrap();
    let rows = provider_admission_records(&db, &[]).await.unwrap();
    assert_eq!(
        rows[0].request_id, "ordinary",
        "the fairness cursor changes candidate order"
    );
    cancel_queued_admission(&db, "urgent", None, 15)
        .await
        .unwrap();
    assert_eq!(provider_admission_records(&db, &[]).await.unwrap().len(), 2);
}
