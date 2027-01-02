use std::collections::HashSet;

use super::*;
use crate::storage::{LocalDb, RowExt};

fn request(id: &str, urgent: bool, now: i64) -> NewAdmissionRequest {
    claimed_request(id, urgent, now, 1, None, 1)
}

fn claimed_request(
    id: &str,
    urgent: bool,
    now: i64,
    process_units: u32,
    server_key: Option<&str>,
    stream_units: u32,
) -> NewAdmissionRequest {
    NewAdmissionRequest {
        request_id: id.into(),
        workspace_key: "w".into(),
        resource_lane: "process".into(),
        launch_key: id.into(),
        resource_claim: RuntimeResourceClaim {
            resident_process_units: process_units,
            server_instance_key: server_key.map(str::to_string),
            logical_stream_units: stream_units,
            estimated_memory_bytes: None,
            requires_network: false,
        },
        urgent,
        now,
    }
}

fn prepared_call(id: &str, run_id: &str) -> PreparedRuntimeCall {
    PreparedRuntimeCall {
        request_id: id.into(),
        run_id: run_id.into(),
        prepared_json: r#"{"prompt":"persisted"}"#.into(),
    }
}

#[tokio::test]
async fn an_account_repin_holds_only_under_the_current_lease() {
    let db = crate::storage::migrated_test_db("repin-prepared-account.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,account_id,created_at,updated_at) VALUES('s','j','claude','open','gone',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','r','j',1,'pending','follow_up',1,1);",
        )
        .await
        .unwrap();
    let claim = RuntimeResourceClaim {
        resident_process_units: 1,
        server_instance_key: None,
        logical_stream_units: 1,
        estimated_memory_bytes: None,
        requires_network: false,
    };
    let launch = PreparedOrdinaryLaunch {
        launch_branch: None,
        resume_json: None,
        initial_input_is_operator: false,
        credential_prompt_allowed: false,
        login_account_id: None,
        request_id: "ordinary".into(),
        job_id: "j".into(),
        run_id: "r".into(),
        session_id: "s".into(),
        turn_id: "t".into(),
        execution_id: "x".into(),
        prompt: "hello".into(),
        reason: crate::models::TurnStartReason::FollowUp,
        session_start: PreparedSessionStart::New {
            session_id: "s".into(),
        },
        model: "claude/opus".into(),
        agent_config: serde_json::Value::Null,
        output_schema: None,
        runtime_capability: PreparedRuntimeCapability {
            pool_replacements: 0,
            class: PreparedRuntimeClass::DedicatedProcess,
            lane: "process".into(),
            host_requirement: PreparedRuntimeHostRequirement::ResidentOn(
                PreparedRuntimeHostKind::Runner,
            ),
            claim: claim.clone(),
            supports_warm_reuse: true,
            provider: Some("claude".into()),
        },
        provider_account_id: Some("gone".into()),
        origin: LaunchOrigin::Background,
        identity_override: None,
        created_at: 1,
    };
    let mut ordinary = request("ordinary", false, 1);
    ordinary.launch_key = "ordinary:r".into();
    enqueue_prepared_ordinary_launch(&db, ordinary, launch, None, None)
        .await
        .unwrap();
    enqueue_admission_request(&db, self::request("no-prepared-launch", false, 2))
        .await
        .unwrap();
    let jobs = waiting_supply_jobs(&db, None).await.unwrap();
    let [job] = jobs.as_slice() else {
        panic!("only the queued ordinary launch contributes waiting demand")
    };
    assert_eq!(job.project_id, "p");
    assert_eq!(job.model.as_deref(), Some("claude/opus"));
    assert_eq!(job.pinned_account_id.as_deref(), Some("gone"));
    assert!(waiting_supply_jobs(&db, Some("j"))
        .await
        .unwrap()
        .is_empty());

    db.execute(
            "UPDATE prepared_ordinary_launches SET runtime_capability_json=json_set(runtime_capability_json,'$.launch_gate',1) WHERE request_id='ordinary'",
            (),
        )
        .await
        .unwrap();
    assert!(waiting_supply_jobs(&db, None).await.unwrap().is_empty());
    db.execute(
            "UPDATE prepared_ordinary_launches SET runtime_capability_json=json_remove(runtime_capability_json,'$.launch_gate') WHERE request_id='ordinary'",
            (),
        )
        .await
        .unwrap();

    db.execute(
            "UPDATE runtime_admission_requests SET state='leased', lease_owner='promoter', lease_generation=2, lease_expires_at=9999999999 WHERE request_id='ordinary'",
            (),
        )
        .await
        .unwrap();
    async fn account(db: &LocalDb) -> Option<String> {
        get_prepared_ordinary_launch(db, "ordinary")
            .await
            .unwrap()
            .unwrap()
            .provider_account_id
    }

    assert!(
        !repin_prepared_launch_account(&db, "ordinary", 1, Some("other"))
            .await
            .unwrap(),
        "a replaced lease cannot repin"
    );
    assert_eq!(account(&db).await.as_deref(), Some("gone"));

    assert!(
        repin_prepared_launch_account(&db, "ordinary", 2, Some("other"))
            .await
            .unwrap()
    );
    assert_eq!(account(&db).await.as_deref(), Some("other"));
    assert!(waiting_supply_jobs(&db, None).await.unwrap().is_empty());

    db.execute_script(
            "INSERT INTO jobs(id,project_id,execution_id,status,agent_config_id,model,created_at,updated_at)
                VALUES('held','p','x','pending','Reviewer','codex/gpt-5.6-sol',1,1),
                      ('stale','p','x','running','Builder','claude/opus',1,1),
                      ('settled','p','x','pending','Builder','claude/opus',1,1);
             INSERT INTO provider_limit_holds(id,job_id,backend,boundary_source,kind,state,created_at,updated_at)
                VALUES('active-launch','held','codex','supply_reset','launch','active',1,1),
                      ('stale-launch','stale','claude','supply_reset','launch','active',1,1),
                      ('settled-launch','settled','claude','supply_reset','launch','resolved',1,1);",
        )
        .await
        .unwrap();
    let jobs = waiting_supply_jobs(&db, None).await.unwrap();
    let [job] = jobs.as_slice() else {
        panic!("only the active launch hold owning a pending job contributes")
    };
    assert_eq!(job.agent_config_id.as_deref(), Some("Reviewer"));
    assert_eq!(job.model.as_deref(), Some("codex/gpt-5.6-sol"));
    assert!(job.pinned_account_id.is_none());
    assert!(waiting_supply_jobs(&db, Some("held"))
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn prepared_call_payload_survives_reopen_and_is_reconstructable() {
    let db = crate::storage::migrated_test_db("prepared-runtime-call.db").await;
    let prepared = prepared_call("one", "run-one");
    let admission = enqueue_call_admission(&db, request("one", false, 1), prepared.clone())
        .await
        .unwrap();
    assert_eq!(admission.state, "queued");
    let again = enqueue_call_admission(&db, request("one", false, 2), prepared.clone())
        .await
        .unwrap();
    assert_eq!(again, admission, "a repeated enqueue is the same request");
    assert_eq!(
        get_prepared_runtime_call(&db, &admission.request_id)
            .await
            .unwrap(),
        Some(prepared)
    );
    assert_eq!(
        get_admission_request_by_launch_key(&db, "w", "one")
            .await
            .unwrap()
            .unwrap()
            .request_id,
        admission.request_id
    );
}

#[tokio::test]
async fn a_call_whose_payload_is_refused_leaves_no_admission_row() {
    let db = crate::storage::migrated_test_db("call-enqueue-atomic.db").await;
    enqueue_call_admission(
        &db,
        request("other", false, 1),
        prepared_call("other", "run-one"),
    )
    .await
    .unwrap();

    enqueue_call_admission(
        &db,
        request("one", false, 2),
        prepared_call("one", "run-one"),
    )
    .await
    .expect_err("a payload naming a run another call already holds is refused");

    assert_eq!(
        get_admission_request_by_launch_key(&db, "w", "one")
            .await
            .unwrap(),
        None,
        "the refused payload took its admission row with it"
    );
}

#[tokio::test]
async fn many_leases_renew_in_one_write_and_each_keeps_its_own_fence() {
    let db = crate::storage::migrated_test_db("admission-batch-renewal.db").await;
    let mut leases = Vec::new();
    for (seq, id) in ["one", "two", "three"].into_iter().enumerate() {
        enqueue_admission_request(&db, request(id, false, seq as i64 + 1))
            .await
            .unwrap();
        let lease = lease_next_admission(&db, "w", "process", "promoter", 2, 10)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.request_id, id);
        leases.push(LeaseRenewal {
            request_id: lease.request_id,
            owner: "promoter".into(),
            generation: lease.lease_generation,
            expires_at: 400,
        });
    }
    leases[1].generation += 1;
    leases[2].owner = "someone-else".into();
    let writes = db.write_transaction_count();
    let renewed = renew_admission_leases(&db, &leases, 100).await.unwrap();
    assert_eq!(db.write_transaction_count() - writes, 1);
    assert_eq!(renewed, [true, false, false]);
    let expiry = |id: &'static str| {
        let db = &db;
        async move {
            get_admission_request(db, id)
                .await
                .unwrap()
                .unwrap()
                .lease_expires_at
        }
    };
    assert_eq!(expiry("one").await, Some(400));
    assert_eq!(expiry("two").await, Some(10));
    assert_eq!(expiry("three").await, Some(10));

    let writes = db.write_transaction_count();
    assert!(renew_admission_leases(&db, &[], 100)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        db.write_transaction_count(),
        writes,
        "nothing to renew writes nothing"
    );
}

#[tokio::test]
async fn expired_generation_is_reaped_and_stale_callbacks_are_fenced() {
    let db = crate::storage::migrated_test_db("admission-reaping.db").await;
    enqueue_admission_request(&db, request("one", false, 1))
        .await
        .unwrap();
    let first = lease_next_admission(&db, "w", "process", "old", 2, 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reap_expired_admissions(&db, 11).await.unwrap(), 1);
    let second = lease_next_admission(&db, "w", "process", "new", 12, 20)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.lease_generation, first.lease_generation + 1);
    assert!(
        !heartbeat_admission(&db, "one", "old", first.lease_generation, 13, 30)
            .await
            .unwrap()
    );
    assert!(
        heartbeat_admission(&db, "one", "new", second.lease_generation, 13, 30)
            .await
            .unwrap()
    );
    assert!(finish_admission_by_launch_key(
        &db,
        "w",
        "one",
        "new",
        second.lease_generation,
        "released",
        None,
        14
    )
    .await
    .unwrap());
    assert!(!finish_admission_by_launch_key(
        &db,
        "w",
        "one",
        "old",
        first.lease_generation,
        "failed",
        None,
        15
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn startup_requeue_spares_this_boots_leases_and_reclaims_earlier_ones() {
    let db = crate::storage::migrated_test_db("admission-restart-boot-fence.db").await;
    for (n, id) in ["current", "earlier", "legacy", "ownerless"]
        .iter()
        .enumerate()
    {
        enqueue_admission_request(&db, request(id, false, n as i64))
            .await
            .unwrap();
    }
    db.execute_script(
            "UPDATE runtime_admission_requests SET state='active',lease_generation=1,lease_expires_at=99999 WHERE workspace_key='w';
             UPDATE runtime_admission_requests SET lease_owner='promoter@200' WHERE request_id='current';
             UPDATE runtime_admission_requests SET state='leased',lease_owner='promoter@100' WHERE request_id='earlier';
             UPDATE runtime_admission_requests SET state='starting',lease_owner='promoter' WHERE request_id='legacy';
             UPDATE runtime_admission_requests SET lease_owner=NULL WHERE request_id='ownerless';",
        )
        .await
        .unwrap();

    assert_eq!(
        requeue_orphaned_admissions(&db, "w", Some("promoter@200"), 5)
            .await
            .unwrap(),
        3
    );
    let current = get_admission_request(&db, "current")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (current.state.as_str(), current.lease_owner.as_deref()),
        ("active", Some("promoter@200"))
    );
    assert!(
        heartbeat_admission(&db, "current", "promoter@200", 1, 6, 30_000)
            .await
            .unwrap(),
        "this boot's lease keeps its generation and heartbeat"
    );
    for id in ["earlier", "legacy", "ownerless"] {
        let row = get_admission_request(&db, id).await.unwrap().unwrap();
        assert_eq!(
            (row.state.as_str(), row.lease_owner.as_deref()),
            ("queued", None),
            "{id} belongs to an earlier boot"
        );
    }
}

#[tokio::test]
async fn queued_cancellation_prevents_promotion_and_status_is_one_based() {
    let db = crate::storage::migrated_test_db("admission-cancel.db").await;
    enqueue_admission_request(&db, request("first", false, 1))
        .await
        .unwrap();
    enqueue_admission_request(&db, request("cancelled", false, 2))
        .await
        .unwrap();
    let status = admission_status(&db, "cancelled", 12)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (status.position, status.behind_count, status.enqueue_age_ms),
        (Some(2), Some(0), 10_000)
    );
    assert!(
        cancel_queued_admission(&db, "cancelled", Some("job stopped"), 13)
            .await
            .unwrap()
    );
    assert_eq!(
        lease_next_admission(&db, "w", "process", "runner", 15, 20)
            .await
            .unwrap()
            .unwrap()
            .request_id,
        "first"
    );
    assert!(lease_next_admission(&db, "w", "process", "runner", 15, 20)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn enqueue_is_idempotent_by_launch_identity() {
    let db = crate::storage::migrated_test_db("admission-idempotency.db").await;
    let first = enqueue_admission_request(&db, request("one", false, 1))
        .await
        .unwrap();
    let mut duplicate = request("two", true, 2);
    duplicate.launch_key = "one".into();
    let second = enqueue_admission_request(&db, duplicate).await.unwrap();
    assert_eq!(second.request_id, first.request_id);
    assert_eq!(second.enqueue_seq, first.enqueue_seq);
}

#[tokio::test]
async fn urgent_burst_is_bounded_and_lease_is_fenced() {
    let db = crate::storage::migrated_test_db("admission-fairness.db").await;
    enqueue_admission_request(&db, request("ordinary", false, 1))
        .await
        .unwrap();
    for n in 1..=4 {
        enqueue_admission_request(&db, request(&format!("urgent-{n}"), true, n + 1))
            .await
            .unwrap();
    }
    let mut leased = Vec::new();
    for n in 0..4 {
        leased.push(
            lease_next_admission(&db, "w", "process", "runner", 10 + n, 100 + n)
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(
        leased
            .iter()
            .map(|r| r.request_id.as_str())
            .collect::<Vec<_>>(),
        vec!["urgent-1", "urgent-2", "urgent-3", "ordinary"]
    );
    let first = &leased[0];
    assert!(!transition_admission(
        &db,
        &first.request_id,
        "runner",
        first.lease_generation + 1,
        "leased",
        "starting",
        20
    )
    .await
    .unwrap());
    assert!(transition_admission(
        &db,
        &first.request_id,
        "runner",
        first.lease_generation,
        "leased",
        "starting",
        20
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn unmetered_stateless_http_proceeds_while_ordinary_dedicated_process_waits() {
    let db = crate::storage::migrated_test_db("admission-capacity.db").await;
    let mut active = claimed_request("claude-active", false, 1, 1, None, 1);
    active.launch_key = "ordinary:run-active".into();
    let mut queued = claimed_request("claude-queued", false, 2, 1, None, 1);
    queued.launch_key = "ordinary:run-queued".into();
    let mut stateless = claimed_request("http-stateless", false, 3, 0, None, 1);
    stateless.launch_key = "ordinary:run-http".into();
    for request in [active, queued, stateless] {
        enqueue_admission_request(&db, request).await.unwrap();
    }

    let capacity = RuntimeResourceCapacity {
        resident_process_units: 1,
        logical_stream_units: u32::MAX,
    };
    let active = lease_next_admission_with_capacity(&db, "w", "process", "runner", 4, 30, capacity)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(active.request_id, "claude-active");
    assert!(transition_admission(
        &db,
        &active.request_id,
        "runner",
        active.lease_generation,
        "leased",
        "active",
        5,
    )
    .await
    .unwrap());

    let bypass = lease_next_admission_with_capacity(&db, "w", "process", "runner", 6, 30, capacity)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(bypass.request_id, "http-stateless");
    assert_eq!(
        admission_status(&db, "claude-queued", 6)
            .await
            .unwrap()
            .unwrap()
            .request
            .state,
        "queued"
    );
}

#[tokio::test]
async fn ordinary_restart_preserves_queued_work_and_replaces_leased_generation() {
    let db = crate::storage::migrated_test_db("ordinary-restart-mixed.db").await;
    let mut queued = request("ordinary-queued", false, 1);
    queued.launch_key = "ordinary:run-queued".into();
    let mut leased = request("ordinary-leased", false, 2);
    leased.launch_key = "ordinary:run-leased".into();
    enqueue_admission_request(&db, queued).await.unwrap();
    enqueue_admission_request(&db, leased).await.unwrap();

    let first = lease_next_admission(&db, "w", "process", "old-host", 3, 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.request_id, "ordinary-queued");
    assert!(transition_admission(
        &db,
        &first.request_id,
        "old-host",
        first.lease_generation,
        "leased",
        "active",
        4,
    )
    .await
    .unwrap());

    assert_eq!(
        requeue_orphaned_admissions(&db, "w", None, 5)
            .await
            .unwrap(),
        1
    );
    let replacement = lease_next_admission(&db, "w", "process", "new-host", 6, 30_000)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement.request_id, first.request_id);
    assert_eq!(replacement.lease_generation, first.lease_generation + 1);
    assert!(!heartbeat_admission(
        &db,
        &first.request_id,
        "old-host",
        first.lease_generation,
        7,
        30_000,
    )
    .await
    .unwrap());

    let still_queued = admission_status(&db, "ordinary-leased", 7)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_queued.request.state, "queued");
}

const MIB: u64 = 1024 * 1024;

fn estimated(id: &str, now: i64, bytes: Option<u64>) -> NewAdmissionRequest {
    let mut request = request(id, false, now);
    request.resource_claim.estimated_memory_bytes = bytes;
    request
}

fn unbounded() -> RuntimeResourceCapacity {
    RuntimeResourceCapacity {
        resident_process_units: u32::MAX,
        logical_stream_units: u32::MAX,
    }
}

fn envelope(available_mib: u64, reserve_mib: u64) -> Option<HostMemoryEnvelope> {
    Some(HostMemoryEnvelope {
        available_bytes: available_mib * MIB,
        reserve_bytes: reserve_mib * MIB,
        unmeasured_claim_bytes: 1024 * MIB,
    })
}

async fn lease_within(
    db: &LocalDb,
    capacity: RuntimeResourceCapacity,
    memory: Option<HostMemoryEnvelope>,
) -> LeaseDecision {
    lease_next_admission_within(
        db,
        "w",
        "process",
        "runner",
        10,
        300,
        capacity,
        memory,
        None,
        MemoryPriority::Interactive,
        None,
        None,
        None,
    )
    .await
    .unwrap()
}

const INTERACTIVE: &str = "w";
const BATCH: &str = "calls";

fn batch_request(id: &str, now: i64) -> NewAdmissionRequest {
    let mut request = estimated(id, now, Some(450 * MIB));
    request.workspace_key = BATCH.into();
    request
}

async fn lease_batch(
    db: &LocalDb,
    capacity: RuntimeResourceCapacity,
    memory: Option<HostMemoryEnvelope>,
) -> LeaseDecision {
    lease_next_admission_within(
        db,
        BATCH,
        "process",
        "runner",
        10,
        300,
        capacity,
        memory,
        None,
        MemoryPriority::YieldsTo {
            workspace: INTERACTIVE,
            room: &SharedServerRoom::default(),
        },
        None,
        None,
        None,
    )
    .await
    .unwrap()
}

async fn lease_ramped(db: &LocalDb, warming: u64) -> LeaseDecision {
    lease_next_admission_within(
        db,
        "w",
        "process",
        "runner",
        10,
        300,
        unbounded(),
        None,
        Some(SpawnWindow { warming, window: 4 }),
        MemoryPriority::Interactive,
        None,
        None,
        None,
    )
    .await
    .unwrap()
}

fn leased_id(decision: LeaseDecision) -> String {
    match decision {
        LeaseDecision::Leased(request) => request.request_id,
        other => panic!("expected a lease, got {other:?}"),
    }
}

#[tokio::test]
async fn a_full_spawn_window_holds_background_spawns_and_leases_urgent_ones() {
    let db = crate::storage::migrated_test_db("admission-ramp-full.db").await;
    enqueue_admission_request(&db, request("background", false, 1))
        .await
        .unwrap();
    assert_eq!(
        lease_ramped(&db, 4).await,
        LeaseDecision::Blocked {
            head_request_id: "background".into(),
            shortfall: LaneShortfall::Ramp {
                warming: 4,
                window: 4
            },
            in_flight_requests: 0,
        }
    );
    assert_eq!(state_of(&db, "background").await, "queued");

    enqueue_admission_request(&db, request("operator", true, 2))
        .await
        .unwrap();
    assert_eq!(leased_id(lease_ramped(&db, 5).await), "operator");
    assert_eq!(state_of(&db, "background").await, "queued");
}

#[tokio::test]
async fn below_the_spawn_window_admission_stays_fifo() {
    let db = crate::storage::migrated_test_db("admission-ramp-below.db").await;
    for (n, id) in ["first", "second"].iter().enumerate() {
        enqueue_admission_request(&db, request(id, false, n as i64))
            .await
            .unwrap();
    }
    assert_eq!(leased_id(lease_ramped(&db, 3).await), "first");
    assert_eq!(leased_id(lease_ramped(&db, 3).await), "second");
}

#[tokio::test]
async fn a_full_spawn_window_does_not_hold_a_request_that_adds_no_process() {
    let db = crate::storage::migrated_test_db("admission-ramp-no-process.db").await;
    enqueue_admission_request(&db, claimed_request("server", false, 1, 1, Some("srv"), 1))
        .await
        .unwrap();
    enqueue_admission_request(&db, claimed_request("stream", false, 2, 1, Some("srv"), 1))
        .await
        .unwrap();
    db.execute(
        "UPDATE runtime_admission_requests SET state='active' WHERE request_id='server'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(leased_id(lease_ramped(&db, 4).await), "stream");
}

async fn state_of(db: &LocalDb, id: &str) -> String {
    get_admission_request(db, id).await.unwrap().unwrap().state
}

#[tokio::test]
async fn in_flight_memory_is_charged_across_lanes_while_units_stay_lane_local() {
    let db = crate::storage::migrated_test_db("admission-cross-lane-memory.db").await;
    for (id, now, lane, bytes) in [
        ("codex-resident", 1, "codex", 1024 * MIB),
        ("codex-spawn", 2, "codex", 1024 * MIB),
        ("claude-resident", 3, "process", 450 * MIB),
        ("claude-next", 4, "process", 450 * MIB),
    ] {
        let mut request = estimated(id, now, Some(bytes));
        request.resource_lane = lane.into();
        enqueue_admission_request(&db, request).await.unwrap();
    }
    db.execute_script(
            "UPDATE runtime_admission_requests SET state='active' WHERE request_id IN ('codex-resident','claude-resident');
             UPDATE runtime_admission_requests SET state='leased',lease_owner='runner',lease_generation=1 WHERE request_id='codex-spawn';",
        )
        .await
        .unwrap();

    let decision = lease_within(&db, unbounded(), envelope(1_000 + 1_229, 1_000)).await;
    assert!(
        matches!(
            decision,
            LeaseDecision::Blocked {
                shortfall: LaneShortfall::Memory { in_flight_bytes, .. },
                ..
            } if in_flight_bytes == 1024 * MIB
        ),
        "the other lane's spawn in flight is charged: {decision:?}"
    );
    assert_eq!(state_of(&db, "claude-next").await, "queued");

    let decision = lease_within(
        &db,
        RuntimeResourceCapacity {
            resident_process_units: 1,
            logical_stream_units: u32::MAX,
        },
        None,
    )
    .await;
    assert!(
        matches!(
            decision,
            LeaseDecision::Blocked {
                shortfall: LaneShortfall::Units {
                    active: 1,
                    ceiling: 1
                },
                ..
            }
        ),
        "{decision:?}"
    );
}

#[test]
fn concurrent_leases_on_two_lanes_never_spend_the_same_headroom() {
    const LANES: [&str; 2] = ["codex", "process"];
    let runtime = crate::storage::race_runtime();
    let db = runtime.block_on(crate::storage::migrated_test_db(
        "admission-cross-lane-race.db",
    ));
    runtime.block_on(async {
        for (n, lane) in LANES.iter().enumerate() {
            let id = format!("{lane}-resident");
            let mut resident = estimated(&id, n as i64, Some(600 * MIB));
            resident.resource_lane = (*lane).into();
            enqueue_admission_request(&db, resident).await.unwrap();
        }
        db.execute("UPDATE runtime_admission_requests SET state='active'", ())
            .await
            .unwrap();
    });

    const ROUNDS: usize = 20;
    for round in 0..ROUNDS {
        runtime.block_on(async {
            for lane in LANES {
                let mut spawn = estimated(&format!("{lane}-{round}"), 10, Some(600 * MIB));
                spawn.resource_lane = lane.into();
                enqueue_admission_request(&db, spawn).await.unwrap();
            }
        });

        let (rt, db) = (&runtime, &db);
        let leased = crate::storage::race_on_threads(LANES.map(|lane| {
            move || {
                rt.block_on(lease_next_admission_within(
                    db,
                    "w",
                    lane,
                    "runner",
                    10,
                    300,
                    unbounded(),
                    envelope(2_000, 1_000),
                    None,
                    MemoryPriority::Interactive,
                    None,
                    None,
                    None,
                ))
                .unwrap()
            }
        }))
        .into_iter()
        .filter(|decision| matches!(decision, LeaseDecision::Leased(_)))
        .count();
        assert_eq!(
            leased, 1,
            "round {round}: two lanes leased against the same host headroom"
        );

        runtime
            .block_on(db.execute_script(
                "UPDATE runtime_admission_requests SET state='released' WHERE state='leased';
                     UPDATE runtime_admission_requests SET state='cancelled' WHERE state='queued';",
            ))
            .unwrap();
    }

    let guarded = runtime
        .block_on(db.query_opt_i64(
            "SELECT process_leases FROM runtime_admission_host_guard",
            (),
        ))
        .unwrap();
    assert_eq!(
        guarded,
        Some(ROUNDS as i64),
        "each process lease writes the guard once"
    );
}

#[tokio::test]
async fn memory_envelope_admits_while_headroom_holds_and_blocks_past_it() {
    let db = crate::storage::migrated_test_db("admission-memory-envelope.db").await;
    for (id, now) in [("one", 1), ("two", 2), ("three", 3)] {
        enqueue_admission_request(&db, estimated(id, now, Some(400 * MIB)))
            .await
            .unwrap();
    }
    let mut leased = Vec::new();
    for id in ["one", "two"] {
        let LeaseDecision::Leased(request) =
            lease_within(&db, unbounded(), envelope(2_000, 1_000)).await
        else {
            panic!("{id} fits inside the 1000 MiB of headroom");
        };
        assert_eq!(request.request_id, id);
        leased.push(request);
    }
    match lease_within(&db, unbounded(), envelope(2_000, 1_000)).await {
        LeaseDecision::Blocked {
            head_request_id,
            shortfall,
            in_flight_requests,
        } => {
            assert_eq!(head_request_id, "three");
            assert_eq!(in_flight_requests, 2);
            assert_eq!(
                shortfall,
                LaneShortfall::Memory {
                    available_bytes: 2_000 * MIB,
                    reserve_bytes: 1_000 * MIB,
                    in_flight_bytes: 800 * MIB,
                    head_estimate_bytes: 400 * MIB,
                    interactive_room_bytes: 0,
                }
            );
        }
        other => panic!("expected a memory shortfall, got {other:?}"),
    }

    for request in &leased {
        assert!(transition_admission(
            &db,
            &request.request_id,
            "runner",
            request.lease_generation,
            "leased",
            "active",
            11,
        )
        .await
        .unwrap());
    }
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
        LeaseDecision::Leased(request) if request.request_id == "three"
    ));
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
        LeaseDecision::Empty
    ));
}

#[tokio::test]
async fn an_undeclared_estimate_is_charged_the_unmeasured_default() {
    let db = crate::storage::migrated_test_db("admission-memory-unestimated.db").await;
    enqueue_admission_request(&db, estimated("first", 1, Some(10 * MIB)))
        .await
        .unwrap();
    enqueue_admission_request(&db, estimated("codex", 2, None))
        .await
        .unwrap();
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
        LeaseDecision::Leased(_)
    ));
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(2_000, 1_000)).await,
        LeaseDecision::Blocked {
            shortfall: LaneShortfall::Memory { head_estimate_bytes, .. },
            ..
        } if head_estimate_bytes == 1024 * MIB
    ));
}

#[tokio::test]
async fn an_empty_lane_admits_one_even_below_the_reserve() {
    let db = crate::storage::migrated_test_db("admission-memory-liveness.db").await;
    enqueue_admission_request(&db, estimated("one", 1, Some(400 * MIB)))
        .await
        .unwrap();
    enqueue_admission_request(&db, estimated("two", 2, Some(400 * MIB)))
        .await
        .unwrap();
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(500, 1_000)).await,
        LeaseDecision::Leased(request) if request.request_id == "one"
    ));
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(500, 1_000)).await,
        LeaseDecision::Blocked { .. }
    ));
}

#[tokio::test]
async fn a_batch_call_waits_at_the_reserve_with_nothing_of_its_own_in_flight() {
    let db = crate::storage::migrated_test_db("admission-batch-at-reserve.db").await;
    enqueue_admission_request(&db, batch_request("call", 1))
        .await
        .unwrap();
    assert_eq!(
        lease_batch(&db, unbounded(), envelope(2_200, 1_000)).await,
        LeaseDecision::Blocked {
            head_request_id: "call".into(),
            shortfall: LaneShortfall::Memory {
                available_bytes: 2_200 * MIB,
                reserve_bytes: 1_000 * MIB,
                in_flight_bytes: 0,
                head_estimate_bytes: 450 * MIB,
                interactive_room_bytes: 1_024 * MIB,
            },
            in_flight_requests: 0,
        }
    );
    assert!(matches!(
        lease_batch(&db, unbounded(), envelope(2_500, 1_000)).await,
        LeaseDecision::Leased(request) if request.request_id == "call"
    ));
}

#[tokio::test]
async fn an_interactive_session_wins_the_last_unit_over_a_batch_call() {
    let db = crate::storage::migrated_test_db("admission-batch-yields.db").await;
    enqueue_admission_request(&db, estimated("resident", 1, Some(450 * MIB)))
        .await
        .unwrap();
    db.execute(
        "UPDATE runtime_admission_requests SET state='active' WHERE request_id='resident'",
        (),
    )
    .await
    .unwrap();
    enqueue_admission_request(&db, estimated("session", 2, Some(450 * MIB)))
        .await
        .unwrap();
    enqueue_admission_request(&db, batch_request("call", 3))
        .await
        .unwrap();
    let host = || envelope(1_600, 1_000);

    assert!(
        matches!(
            lease_batch(&db, unbounded(), host()).await,
            LeaseDecision::Blocked { shortfall: LaneShortfall::Memory { interactive_room_bytes, .. }, .. }
                if interactive_room_bytes == 1_024 * MIB
        ),
        "a batch call never takes the room a queued session needs"
    );
    assert_eq!(state_of(&db, "call").await, "queued");
    assert!(matches!(
        lease_within(&db, unbounded(), host()).await,
        LeaseDecision::Leased(request) if request.request_id == "session"
    ));
    assert!(matches!(
        lease_batch(&db, unbounded(), host()).await,
        LeaseDecision::Blocked { shortfall: LaneShortfall::Memory { in_flight_bytes, .. }, .. }
            if in_flight_bytes == 450 * MIB
    ));
}

#[tokio::test]
async fn a_batch_lane_leaves_room_for_every_queued_interactive_launch() {
    let db = crate::storage::migrated_test_db("admission-batch-room-sum.db").await;
    for (id, now) in [("first", 1), ("second", 2), ("third", 3)] {
        enqueue_admission_request(&db, estimated(id, now, Some(450 * MIB)))
            .await
            .unwrap();
    }
    let mut server = claimed_request("server", false, 4, 1, Some("srv"), 1);
    server.resource_lane = "pooled".into();
    let mut stream = claimed_request("stream", false, 5, 1, Some("srv"), 1);
    stream.resource_lane = "pooled".into();
    enqueue_admission_request(&db, server).await.unwrap();
    enqueue_admission_request(&db, stream).await.unwrap();
    db.execute(
        "UPDATE runtime_admission_requests SET state='active' WHERE request_id='server'",
        (),
    )
    .await
    .unwrap();
    enqueue_admission_request(&db, batch_request("call", 6))
        .await
        .unwrap();
    assert_eq!(
        lease_batch(&db, unbounded(), envelope(1_000 + 1_350 + 449, 1_000)).await,
        LeaseDecision::Blocked {
            head_request_id: "call".into(),
            shortfall: LaneShortfall::Memory {
                available_bytes: (1_000 + 1_350 + 449) * MIB,
                reserve_bytes: 1_000 * MIB,
                in_flight_bytes: 0,
                head_estimate_bytes: 450 * MIB,
                interactive_room_bytes: 1_350 * MIB,
            },
            in_flight_requests: 0,
        }
    );
    assert!(matches!(
        lease_batch(&db, unbounded(), envelope(1_000 + 1_350 + 450, 1_000)).await,
        LeaseDecision::Leased(request) if request.request_id == "call"
    ));
}

fn hosted(id: &str, now: i64) -> NewAdmissionRequest {
    let mut request = request(id, false, now);
    request.resource_claim.requires_network = true;
    request
}

fn outage() -> HostOfflineHold {
    HostOfflineHold {
        episode_id: "episode".into(),
        since: 7,
    }
}

async fn lease_offline(
    db: &LocalDb,
    capacity: RuntimeResourceCapacity,
    hold: Option<&HostOfflineHold>,
) -> LeaseDecision {
    lease_next_admission_within(
        db,
        "w",
        "process",
        "runner",
        10,
        300,
        capacity,
        None,
        None,
        MemoryPriority::Interactive,
        None,
        hold,
        None,
    )
    .await
    .unwrap()
}

async fn network_wait(db: &LocalDb, id: &str) -> (Option<String>, Option<i64>) {
    db.query_one(
            "SELECT network_wait_episode_id,network_wait_since FROM runtime_admission_requests WHERE request_id=?1",
            (id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn an_offline_host_passes_over_hosted_launches_to_the_local_work_behind_them() {
    let db = crate::storage::migrated_test_db("admission-host-offline.db").await;
    enqueue_admission_request(&db, hosted("hosted", 1))
        .await
        .unwrap();
    enqueue_admission_request(&db, request("local", false, 2))
        .await
        .unwrap();
    let hold = outage();
    let full = RuntimeResourceCapacity {
        resident_process_units: 0,
        logical_stream_units: u32::MAX,
    };
    assert_eq!(
        lease_offline(&db, full, Some(&hold)).await,
        LeaseDecision::Blocked {
            head_request_id: "local".into(),
            shortfall: LaneShortfall::Units {
                active: 0,
                ceiling: 0
            },
            in_flight_requests: 0,
        },
        "the eligible row's shortfall heads the lane, not the outage"
    );
    assert_eq!(
        network_wait(&db, "hosted").await,
        (Some("episode".into()), Some(10))
    );
    assert_eq!(network_wait(&db, "local").await, (None, None));
    assert_eq!(
        leased_id(lease_offline(&db, unbounded(), Some(&hold)).await),
        "local"
    );
    assert_eq!(
        lease_offline(&db, unbounded(), Some(&hold)).await,
        LeaseDecision::Blocked {
            head_request_id: "hosted".into(),
            shortfall: LaneShortfall::HostOffline {
                episode_id: "episode".into(),
                since: 7,
                held: 1,
            },
            in_flight_requests: 1,
        }
    );
    assert_eq!(state_of(&db, "hosted").await, "queued");
    assert_eq!(
        leased_id(lease_offline(&db, unbounded(), None).await),
        "hosted"
    );
}

#[tokio::test]
async fn held_interactive_launches_leave_no_room_reserved_for_them() {
    let db = crate::storage::migrated_test_db("admission-host-offline-room.db").await;
    for (id, now) in [("first", 1), ("second", 2), ("third", 3)] {
        let mut held = estimated(id, now, Some(450 * MIB));
        held.resource_claim.requires_network = true;
        enqueue_admission_request(&db, held).await.unwrap();
    }
    enqueue_admission_request(&db, batch_request("call", 6))
        .await
        .unwrap();
    async fn lease(db: &LocalDb, hold: Option<HostOfflineHold>) -> LeaseDecision {
        lease_next_admission_within(
            db,
            BATCH,
            "process",
            "runner",
            10,
            300,
            unbounded(),
            envelope(1_000 + 1_024 + 450, 1_000),
            None,
            MemoryPriority::YieldsTo {
                workspace: INTERACTIVE,
                room: &SharedServerRoom::default(),
            },
            None,
            hold.as_ref(),
            None,
        )
        .await
        .unwrap()
    }
    assert!(
        matches!(lease(&db, None).await, LeaseDecision::Blocked { .. }),
        "online, the three sessions' 1350 MiB is kept for them"
    );
    assert_eq!(
        leased_id(lease(&db, Some(outage())).await),
        "call",
        "offline, only the one-claim floor is kept"
    );
}

#[tokio::test]
async fn the_pipe_floor_holds_process_launches_and_passes_the_rest() {
    use cairn_common::pipe_health::{PipeCapacity, PipeHealth, PipeHealthAssessment};
    use cairn_common::wire_vocabulary::Measurement;
    let db = crate::storage::migrated_test_db("admission-pipe-floor.db").await;
    enqueue_admission_request(&db, estimated("spawn", 1, Some(400 * MIB)))
        .await
        .unwrap();
    let mut stream = request("stream", false, 2);
    stream.resource_claim.resident_process_units = 0;
    enqueue_admission_request(&db, stream).await.unwrap();
    let mut health = PipeHealth::new(true);
    health.observe(Measurement::measured(
        0,
        PipeCapacity {
            accepted_bytes: 512,
            at_least: false,
        },
    ));
    let degraded = health.assess(0);
    async fn lease_floored(db: &LocalDb, floor: Option<PipeHealthAssessment>) -> LeaseDecision {
        lease_next_admission_within(
            db,
            "w",
            "process",
            "runner",
            10,
            300,
            unbounded(),
            envelope(1024 * 1024, 1),
            None,
            MemoryPriority::Interactive,
            floor.as_ref(),
            None,
            None,
        )
        .await
        .unwrap()
    }
    let lease = |floor| lease_floored(&db, floor);
    assert!(matches!(
        lease(Some(degraded.clone())).await,
        LeaseDecision::Leased(request) if request.request_id == "stream"
    ));
    match lease(Some(degraded.clone())).await {
        LeaseDecision::Blocked {
            head_request_id,
            shortfall: LaneShortfall::PipeHealth { assessment },
            ..
        } => {
            assert_eq!(head_request_id, "spawn");
            assert_eq!(assessment, degraded);
        }
        other => panic!("expected a pipe-health hold, got {other:?}"),
    }
    assert!(matches!(
        lease(Some(PipeHealthAssessment::not_reported("never sampled"))).await,
        LeaseDecision::Leased(request) if request.request_id == "spawn"
    ));
}

#[tokio::test]
async fn the_fan_out_cap_bounds_a_batch_lane_on_a_huge_host() {
    let db = crate::storage::migrated_test_db("admission-batch-cap.db").await;
    for n in 0..5 {
        enqueue_admission_request(&db, batch_request(&format!("call-{n}"), n))
            .await
            .unwrap();
    }
    let cap = RuntimeResourceCapacity {
        resident_process_units: 3,
        logical_stream_units: u32::MAX,
    };
    let huge = || envelope(1024 * 1024, 100 * 1024);
    for n in 0..3 {
        assert!(matches!(
            lease_batch(&db, cap, huge()).await,
            LeaseDecision::Leased(request) if request.request_id == format!("call-{n}")
        ));
    }
    assert!(matches!(
        lease_batch(&db, cap, huge()).await,
        LeaseDecision::Blocked {
            shortfall: LaneShortfall::Units {
                active: 3,
                ceiling: 3
            },
            ..
        }
    ));
}

#[tokio::test]
async fn host_in_flight_bytes_spans_every_workspace() {
    let db = crate::storage::migrated_test_db("admission-host-in-flight.db").await;
    enqueue_admission_request(&db, estimated("session", 1, Some(450 * MIB)))
        .await
        .unwrap();
    enqueue_admission_request(&db, batch_request("call", 2))
        .await
        .unwrap();
    enqueue_admission_request(&db, estimated("unestimated", 3, None))
        .await
        .unwrap();
    enqueue_admission_request(&db, batch_request("queued-call", 4))
        .await
        .unwrap();
    db.execute(
            "UPDATE runtime_admission_requests SET state='leased' WHERE request_id IN ('session','call','unestimated')",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        host_in_flight_bytes(&db, 1024 * MIB).await.unwrap(),
        (450 + 450 + 1024) * MIB
    );
}

#[tokio::test]
async fn a_memory_blocked_head_is_not_passed_by_a_later_process_claim() {
    let db = crate::storage::migrated_test_db("admission-memory-fifo.db").await;
    enqueue_admission_request(&db, estimated("running", 1, Some(100 * MIB)))
        .await
        .unwrap();
    enqueue_admission_request(&db, estimated("large", 2, Some(900 * MIB)))
        .await
        .unwrap();
    enqueue_admission_request(&db, estimated("small", 3, Some(10 * MIB)))
        .await
        .unwrap();
    let mut http = claimed_request("http", false, 4, 0, None, 1);
    http.resource_claim.estimated_memory_bytes = None;
    enqueue_admission_request(&db, http).await.unwrap();
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(1_500, 1_000)).await,
        LeaseDecision::Leased(request) if request.request_id == "running"
    ));
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(1_500, 1_000)).await,
        LeaseDecision::Leased(request) if request.request_id == "http"
    ));
    assert_eq!(state_of(&db, "small").await, "queued");
    assert!(matches!(
        lease_within(&db, unbounded(), envelope(1_500, 1_000)).await,
        LeaseDecision::Blocked { head_request_id, .. } if head_request_id == "large"
    ));
}

#[tokio::test]
async fn withdrawal_cancels_only_a_queued_row_and_pending_launches_exclude_active() {
    let db = crate::storage::migrated_test_db("admission-withdraw.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at) VALUES('s','j','claude','open',1,1);",
        )
        .await
        .unwrap();
    for (seq, (state, run)) in [
        ("queued", "run-queued"),
        ("leased", "run-leased"),
        ("starting", "run-starting"),
        ("active", "run-active"),
    ]
    .into_iter()
    .enumerate()
    {
        db.execute_script(format!(
                "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,created_at,updated_at)
                   VALUES('req-{run}','private-runtime','lane','ordinary:{run}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'{state}','owner',1,1,1);
                 INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,runtime_capability_json,created_at)
                   VALUES('req-{run}','j','{run}','s','t-{run}','x','p','resume','{{}}','','null','{{}}',1);"
            ))
            .await
            .unwrap();
    }
    let pending = pending_launch_run_ids(&db).await.unwrap();
    assert_eq!(
        pending,
        ["run-queued", "run-leased", "run-starting"]
            .into_iter()
            .map(String::from)
            .collect::<HashSet<_>>()
    );

    for run in ["run-queued", "run-leased", "run-starting", "run-active"] {
        let expected = (run == "run-queued").then(|| "req-run-queued".to_string());
        let run = run.to_string();
        let withdrawn = db
            .write(move |conn| {
                let run = run.clone();
                Box::pin(async move {
                    withdraw_queued_ordinary_admission(conn, &run, "run settled", 5).await
                })
            })
            .await
            .unwrap();
        if let Some(withdrawn) = &withdrawn {
            assert_eq!(withdrawn.turn_id.as_deref(), Some("t-run-queued"));
        }
        assert_eq!(withdrawn.map(|withdrawn| withdrawn.request_id), expected);
    }
    assert_eq!(state_of(&db, "req-run-queued").await, "cancelled");
    assert_eq!(state_of(&db, "req-run-leased").await, "leased");
    assert_eq!(state_of(&db, "req-run-starting").await, "starting");
    assert_eq!(state_of(&db, "req-run-active").await, "active");
    assert_eq!(
        get_admission_request(&db, "req-run-queued")
            .await
            .unwrap()
            .unwrap()
            .failure_detail
            .as_deref(),
        Some("run settled")
    );

    let occupancy = lane_occupancy(&db, "private-runtime").await.unwrap();
    assert_eq!(occupancy.len(), 1);
    assert_eq!(occupancy[0].active_units, 3);
    assert_eq!(occupancy[0].in_flight_requests, 2);
    assert_eq!(occupancy[0].in_flight_unestimated, 2);
    assert_eq!(occupancy[0].queued, 0);
}

#[tokio::test]
async fn call_rows_are_launch_claims_until_active_and_only_queued_ones_withdraw() {
    let db = crate::storage::migrated_test_db("admission-call-claims.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1);",
        )
        .await
        .unwrap();
    for (seq, (state, run, run_status)) in [
        ("queued", "call-queued", "starting"),
        ("leased", "call-leased", "starting"),
        ("starting", "call-starting", "starting"),
        ("active", "call-active", "crashed"),
        ("released", "call-released", "exited"),
    ]
    .into_iter()
    .enumerate()
    {
        db.execute_script(format!(
                "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at) VALUES('{run}','p','j','{run_status}',1,1);
                 INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,created_at,updated_at)
                   VALUES('call-admission:{run}','local-runtime','claude-cli','call:{run}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'{state}','local-call-promoter',1,1,1);
                 INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('call-admission:{run}','{run}','{{}}',1);"
            ))
            .await
            .unwrap();
    }

    assert_eq!(
        pending_launch_run_ids(&db).await.unwrap(),
        ["call-queued", "call-leased", "call-starting"]
            .into_iter()
            .map(String::from)
            .collect::<HashSet<_>>(),
        "a call awaiting launch is a claim; an active one is not"
    );

    let unsettled = list_unsettled_call_admissions(&db).await.unwrap();
    assert_eq!(
        unsettled
            .iter()
            .map(|row| (
                row.run_id.as_str(),
                row.state.as_str(),
                row.local_run_status.as_deref()
            ))
            .collect::<Vec<_>>(),
        vec![
            ("call-queued", "queued", Some("starting")),
            ("call-leased", "leased", Some("starting")),
            ("call-starting", "starting", Some("starting")),
            ("call-active", "active", Some("crashed")),
        ]
    );

    for run in ["call-queued", "call-leased", "call-starting", "call-active"] {
        let run_owned = run.to_string();
        let withdrawn = db
            .write(move |conn| {
                let run = run_owned.clone();
                Box::pin(async move {
                    withdraw_queued_call_admission(conn, &run, "run settled", 5).await
                })
            })
            .await
            .unwrap();
        assert_eq!(withdrawn, run == "call-queued", "{run}");
    }
    assert_eq!(
        state_of(&db, "call-admission:call-queued").await,
        "cancelled"
    );
    assert_eq!(state_of(&db, "call-admission:call-leased").await, "leased");
    assert_eq!(
        state_of(&db, "call-admission:call-starting").await,
        "starting"
    );
    assert_eq!(state_of(&db, "call-admission:call-active").await, "active");
    assert!(!pending_launch_run_ids(&db)
        .await
        .unwrap()
        .contains("call-queued"));
}

#[tokio::test]
async fn a_claim_needs_a_prepared_record_and_a_key_that_names_its_run() {
    let db = crate::storage::migrated_test_db("admission-claim-shapes.db").await;
    for (seq, (request, key)) in [
        ("req-bare", "ordinary:run-bare"),
        ("req-odd", "unprefixed-run"),
        ("req-ready", "call:run-ready"),
    ]
    .into_iter()
    .enumerate()
    {
        db.execute_script(format!(
                "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
                   VALUES('{request}','local-runtime','lane','{key}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'queued',0,1,1);"
            ))
            .await
            .unwrap();
    }
    db.execute_script(
            "INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('req-odd','run-odd','{}',1);
             INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('req-ready','run-ready','{}',1);",
        )
        .await
        .unwrap();
    assert_eq!(
        pending_launch_run_ids(&db).await.unwrap(),
        HashSet::from(["run-ready".to_string()])
    );
}

#[tokio::test]
async fn session_launch_fence_covers_ordinary_and_call_phases_but_not_registered_processes() {
    let db = crate::storage::migrated_test_db("admission-session-fence.db").await;
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO executions(id,recipe_id,project_id,status,started_at) VALUES('x','recipe','p','running',1);
             INSERT INTO jobs(id,project_id,execution_id,status,created_at,updated_at) VALUES('j','p','x','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at) VALUES('s','j','claude','open',1,1);
             INSERT INTO runs(id,project_id,job_id,session_id,status,created_at,updated_at) VALUES('run','p','j','s','starting',1,1);
             INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
               VALUES('req','private-runtime','lane','ordinary:run','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'queued',0,1,1);
             INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,runtime_capability_json,created_at)
               VALUES('req','j','run','s','turn','x','p','resume','{}','','null','{}',1);",
        ).await.unwrap();
    for call in [false, true] {
        if call {
            db.execute_script(
                    "DELETE FROM prepared_ordinary_launches WHERE request_id='req';
                     INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES('req','run','{\"session_id\":\"s\"}',1);",
                ).await.unwrap();
        }
        for state in ["queued", "leased", "starting", "active", "released"] {
            db.execute(
                "UPDATE runtime_admission_requests SET state=?1 WHERE request_id='req'",
                [state],
            )
            .await
            .unwrap();
            let expected = matches!(state, "queued" | "leased" | "starting").then_some("run");
            assert_eq!(
                awaiting_launch_run_for_session(&db, "s")
                    .await
                    .unwrap()
                    .as_deref(),
                expected,
                "call={call}, phase={state}"
            );
            assert_eq!(
                awaiting_launch_run_for_session(&db, "other-session")
                    .await
                    .unwrap(),
                None
            );
        }
    }
}

#[tokio::test]
async fn session_launch_fence_reads_team_call_packets_without_local_run_rows() {
    let db = crate::storage::migrated_test_db("admission-team-call-session.db").await;
    db.execute_script(
            "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
               VALUES('call-request','local-runtime','lane','call:team-run','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'queued',0,1,1);
             INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at)
               VALUES('call-request','team-run','{\"session_id\":\"team-session\"}',1);",
        ).await.unwrap();
    assert_eq!(
        awaiting_launch_run_for_session(&db, "team-session")
            .await
            .unwrap()
            .as_deref(),
        Some("team-run")
    );
    assert_eq!(
        awaiting_launch_run_for_session(&db, "other-session")
            .await
            .unwrap(),
        None
    );
    db.execute(
        "UPDATE prepared_runtime_calls SET prepared_json='invalid' WHERE request_id='call-request'",
        (),
    )
    .await
    .unwrap();
    assert!(
        awaiting_launch_run_for_session(&db, "team-session")
            .await
            .is_err(),
        "corrupt launch facts must fail closed"
    );
}

#[tokio::test]
async fn session_launch_fence_is_absent_on_a_replica_without_admission_tables() {
    let root = tempfile::tempdir().unwrap();
    let db = LocalDb::open(root.path().join("replica.db")).await.unwrap();
    assert_eq!(
        awaiting_launch_run_for_session(&db, "session")
            .await
            .unwrap(),
        None
    );
}

#[test]
fn lane_budget_expresses_headroom_as_units_under_the_ceiling() {
    let budget = LaneBudget {
        lane: "claude-cli".into(),
        active_units: 9,
        queued: 0,
        in_flight_bytes: 0,
        ceiling: None,
        memory: envelope(13_000, 1_000),
        measured_at: Some(1),
        per_process_bytes: 450 * MIB,
        shortfall: None,
        boot_ramp: None,
    };
    assert_eq!(budget.resident_process_units(), 9 + 26);
    assert_eq!(
        LaneBudget {
            ceiling: Some(12),
            ..budget.clone()
        }
        .resident_process_units(),
        12
    );
    assert_eq!(
        LaneBudget {
            memory: None,
            ..budget
        }
        .resident_process_units(),
        u32::MAX
    );
}

#[tokio::test]
async fn multi_unit_claim_is_charged_at_its_declared_cost() {
    let db = crate::storage::migrated_test_db("admission-multi-unit.db").await;
    enqueue_admission_request(&db, claimed_request("large", false, 1, 2, None, 3))
        .await
        .unwrap();
    let insufficient = RuntimeResourceCapacity {
        resident_process_units: 1,
        logical_stream_units: 3,
    };
    assert!(
        lease_next_admission_with_capacity(&db, "w", "process", "runner", 2, 30, insufficient,)
            .await
            .unwrap()
            .is_none()
    );
}

async fn open_server(db: &LocalDb, server_id: &str, pool_key: &str) {
    db.execute(
            "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,started_at) VALUES(?1,?2,'process',1)",
            (server_id.to_string(), pool_key.to_string()),
        )
        .await
        .unwrap();
}

fn ceiling(units: u32) -> RuntimeResourceCapacity {
    RuntimeResourceCapacity {
        resident_process_units: units,
        logical_stream_units: u32::MAX,
    }
}

fn units_blocked(decision: &LeaseDecision, active: u64) -> bool {
    matches!(
        decision,
        LeaseDecision::Blocked {
            shortfall: LaneShortfall::Units { active: a, .. },
            ..
        } if *a == active
    )
}

#[tokio::test]
async fn an_open_shared_server_is_charged_once_across_lanes() {
    let db = crate::storage::migrated_test_db("admission-open-server.db").await;
    open_server(&db, "s1", "codex:k@codex-1").await;
    let concrete = "codex:k@codex-1#s1";
    enqueue_admission_request(&db, claimed_request("here", false, 1, 1, Some(concrete), 1))
        .await
        .unwrap();
    let mut elsewhere = claimed_request("elsewhere", false, 2, 1, Some(concrete), 1);
    elsewhere.resource_lane = "other".into();
    enqueue_admission_request(&db, elsewhere).await.unwrap();
    assert_eq!(leased_id(lease_within(&db, ceiling(1), None).await), "here");
    lease_next_admission_within(
        &db,
        "w",
        "other",
        "runner",
        10,
        300,
        unbounded(),
        None,
        None,
        MemoryPriority::Interactive,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    enqueue_admission_request(&db, claimed_request("dedicated", false, 3, 1, None, 1))
        .await
        .unwrap();
    let decision = lease_within(&db, ceiling(2), envelope(1024 + 1024, 1024)).await;
    assert_eq!(
        leased_id(decision),
        "dedicated",
        "the server and both claims on it cost one unit and no in-flight memory"
    );
}

#[tokio::test]
async fn a_closed_shared_server_frees_its_unit() {
    let db = crate::storage::migrated_test_db("admission-closed-server.db").await;
    open_server(&db, "s1", "codex:k@codex-1").await;
    enqueue_admission_request(&db, claimed_request("dedicated", false, 1, 1, None, 1))
        .await
        .unwrap();
    assert!(units_blocked(&lease_within(&db, ceiling(1), None).await, 1));
    close_pool_server(&db, "s1", 5).await.unwrap();
    assert_eq!(
        leased_id(lease_within(&db, ceiling(1), None).await),
        "dedicated"
    );
}

const POOL: &str = "codex:k@codex-1";

fn on(mut request: NewAdmissionRequest, workspace: &str, lane: &str) -> NewAdmissionRequest {
    request.workspace_key = workspace.into();
    request.resource_lane = lane.into();
    request
}

async fn open_server_on(db: &LocalDb, server_id: &str, lane: &str) {
    db.execute(
            "INSERT INTO codex_pool_servers(server_id,pool_key,resource_lane,started_at) VALUES(?1,?2,?3,1)",
            (server_id.to_string(), POOL.to_string(), lane.to_string()),
        )
        .await
        .unwrap();
}

async fn set_state(db: &LocalDb, id: &str, state: &str) {
    db.execute(
        "UPDATE runtime_admission_requests SET state=?2 WHERE request_id=?1",
        (id.to_string(), state.to_string()),
    )
    .await
    .unwrap();
}

async fn lease_on(
    db: &LocalDb,
    (workspace, lane): (&str, &str),
    capacity: RuntimeResourceCapacity,
    memory: Option<HostMemoryEnvelope>,
    priority: MemoryPriority<'_>,
    room: Option<&SharedServerRoom>,
) -> LeaseDecision {
    lease_next_admission_within(
        db, workspace, lane, "runner", 10, 300, capacity, memory, None, priority, None, None, room,
    )
    .await
    .unwrap()
}

fn pool_room() -> SharedServerRoom {
    SharedServerRoom::new(HashSet::from([POOL.to_string()]))
}

async fn host_spawns(db: &LocalDb) -> i64 {
    db.query_opt_i64(
        "SELECT process_leases FROM runtime_admission_host_guard WHERE host='local'",
        (),
    )
    .await
    .unwrap()
    .unwrap_or(0)
}

#[tokio::test]
async fn an_open_servers_in_flight_claim_charges_no_memory_on_another_lane() {
    for joined_lane in ["process", "third"] {
        let db = crate::storage::migrated_test_db(&format!(
            "admission-open-server-in-flight-{joined_lane}.db"
        ))
        .await;
        open_server(&db, "s1", POOL).await;
        let concrete = format!("{POOL}#s1");
        enqueue_admission_request(
            &db,
            on(
                claimed_request("joined", false, 1, 1, Some(&concrete), 1),
                "w",
                joined_lane,
            ),
        )
        .await
        .unwrap();
        set_state(&db, "joined", "starting").await;
        enqueue_admission_request(&db, on(request("busy", false, 2), "w", "other"))
            .await
            .unwrap();
        set_state(&db, "busy", "active").await;
        enqueue_admission_request(&db, on(request("dedicated", false, 3), "w", "other"))
            .await
            .unwrap();
        let decision = lease_on(
            &db,
            ("w", "other"),
            unbounded(),
            envelope(1024 + 1024, 1024),
            MemoryPriority::Interactive,
            None,
        )
        .await;
        assert_eq!(
            leased_id(decision),
            "dedicated",
            "a claim starting on the open server, on lane {joined_lane}, charges nothing"
        );
    }
}

#[tokio::test]
async fn every_surface_counts_the_ledger_the_lease_admits_against() {
    let db = crate::storage::migrated_test_db("admission-one-ledger.db").await;
    open_server(&db, "s1", POOL).await;
    open_server_on(&db, "s9", "idle").await;
    let (s1, s2) = (format!("{POOL}#s1"), format!("{POOL}#s2"));
    type Row<'a> = (
        &'a str,
        &'a str,
        &'a str,
        Option<&'a String>,
        Option<u64>,
        &'a str,
    );
    let rows: [Row; 7] = [
        ("d1", "w", "process", Some(&s2), Some(300 * MIB), "starting"),
        ("a1", "w", "process", Some(&s1), None, "active"),
        ("a2", "w", "process", Some(&s1), None, "starting"),
        ("b1", "w", "other", Some(&s1), None, "starting"),
        ("c1", "w2", "process", Some(&s1), None, "starting"),
        (
            "d2",
            "w2",
            "process",
            Some(&s2),
            Some(300 * MIB),
            "starting",
        ),
        ("e1", "w", "process", None, Some(450 * MIB), "starting"),
    ];
    for (now, (id, workspace, lane, key, bytes, state)) in (1..).zip(rows) {
        let mut request = on(
            claimed_request(id, false, now, 1, key.map(String::as_str), 1),
            workspace,
            lane,
        );
        request.resource_claim.estimated_memory_bytes = bytes;
        enqueue_admission_request(&db, request).await.unwrap();
        set_state(&db, id, state).await;
    }

    let host = host_in_flight_bytes(&db, 1024 * MIB).await.unwrap();
    assert_eq!(
        host,
        (300 + 450) * MIB,
        "the unopened server once, the dedicated spawn, nothing for the open one"
    );
    let occupancy = lane_occupancy(&db, "w").await.unwrap();
    let lane = |name: &str| {
        let lane = occupancy.iter().find(|lane| lane.lane == name).unwrap();
        (
            lane.active_units,
            lane.in_flight_requests,
            lane.in_flight_estimated_bytes,
            lane.in_flight_unestimated,
            lane.queued,
        )
    };
    assert_eq!(lane("process"), (3, 3, (300 + 450) * MIB, 0, 0));
    assert_eq!(
        lane("other"),
        (1, 1, 0, 0, 0),
        "a claim starting on an open server adds no in-flight memory"
    );
    assert_eq!(
        lane("idle"),
        (1, 0, 0, 0, 0),
        "an open server on a lane with no rows at all holds its unit"
    );
    assert!(
        lane_occupancy(&db, CALL_ADMISSION_WORKSPACE)
            .await
            .unwrap()
            .is_empty(),
        "the call workspace never leases a shared server's lane"
    );

    enqueue_admission_request(&db, estimated("big", 100, Some(10_000 * MIB)))
        .await
        .unwrap();
    match lease_within(&db, unbounded(), envelope(2_000, 1_000)).await {
        LeaseDecision::Blocked {
            shortfall: LaneShortfall::Memory {
                in_flight_bytes, ..
            },
            ..
        } => assert_eq!(
            in_flight_bytes, host,
            "the lease nets out what the surface reports"
        ),
        other => panic!("expected a memory hold, got {other:?}"),
    }
}

#[tokio::test]
async fn a_bare_pool_key_joins_free_only_where_the_pool_has_room() {
    let db = crate::storage::migrated_test_db("admission-shared-room.db").await;
    open_server(&db, "s1", POOL).await;
    enqueue_admission_request(&db, request("busy", false, 1))
        .await
        .unwrap();
    set_state(&db, "busy", "active").await;
    enqueue_admission_request(&db, claimed_request("bare", false, 2, 1, Some(POOL), 1))
        .await
        .unwrap();
    let (lane, full) = (("w", "process"), envelope(1_000, 1_000));
    let interactive = MemoryPriority::Interactive;
    assert!(units_blocked(
        &lease_on(&db, lane, ceiling(2), full, interactive, None).await,
        2
    ));
    let spawns = host_spawns(&db).await;
    let room = pool_room();
    assert_eq!(
        leased_id(lease_on(&db, lane, ceiling(2), full, interactive, Some(&room)).await),
        "bare"
    );
    assert_eq!(host_spawns(&db).await, spawns, "a join starts no process");

    set_state(&db, "bare", "cancelled").await;
    let pinned = format!("{POOL}#s1");
    enqueue_admission_request(
        &db,
        claimed_request("pinned", false, 3, 1, Some(&pinned), 1),
    )
    .await
    .unwrap();
    assert_eq!(
        leased_id(lease_on(&db, lane, ceiling(2), full, interactive, None).await),
        "pinned"
    );
}

#[tokio::test]
async fn a_batch_lane_reserves_no_spawn_for_a_queued_join() {
    let db = crate::storage::migrated_test_db("admission-batch-join.db").await;
    open_server(&db, "s1", POOL).await;
    let mut join = claimed_request("join", false, 1, 1, Some(POOL), 1);
    join.resource_claim.estimated_memory_bytes = Some(2_000 * MIB);
    enqueue_admission_request(&db, join).await.unwrap();
    enqueue_admission_request(&db, batch_request("call", 2))
        .await
        .unwrap();
    let memory = envelope(1_000 + 450 + 1_024, 1_000);
    let batch = (BATCH, "process");
    let (none, room) = (SharedServerRoom::default(), pool_room());
    fn yields(room: &SharedServerRoom) -> MemoryPriority<'_> {
        MemoryPriority::YieldsTo {
            workspace: INTERACTIVE,
            room,
        }
    }
    assert!(matches!(
        lease_on(&db, batch, unbounded(), memory, yields(&none), None).await,
        LeaseDecision::Blocked {
            shortfall: LaneShortfall::Memory { interactive_room_bytes, .. },
            ..
        } if interactive_room_bytes == 2_000 * MIB
    ));
    assert_eq!(
        leased_id(lease_on(&db, batch, unbounded(), memory, yields(&room), None).await),
        "call"
    );
}

#[tokio::test]
async fn pooled_server_reuse_deduplicates_process_but_charges_each_stream() {
    let db = crate::storage::migrated_test_db("admission-pooled-reuse.db").await;
    for (id, now) in [("first", 1), ("second", 2), ("third", 3)] {
        enqueue_admission_request(&db, claimed_request(id, false, now, 1, Some("pool-a"), 1))
            .await
            .unwrap();
    }
    let capacity = RuntimeResourceCapacity {
        resident_process_units: 1,
        logical_stream_units: 2,
    };
    for expected in ["first", "second"] {
        let leased =
            lease_next_admission_with_capacity(&db, "w", "process", "runner", 10, 30, capacity)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(leased.request_id, expected);
    }
    assert!(
        lease_next_admission_with_capacity(&db, "w", "process", "runner", 11, 30, capacity,)
            .await
            .unwrap()
            .is_none()
    );
}
