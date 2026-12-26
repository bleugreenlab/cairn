use cairn_common::executor_protocol::{CellOwnerRef, MutationPolicy};
use cairn_common::wire_vocabulary::CellPriority;
use cairn_core::execution::checks::requests::planned::{
    checkpoint, compact_settled_backlog, context, drive, drive_inner, drive_passes_for_test, file,
    filing_id, finalize_planned_check_request, lane_state, launch_as_filed, load_planned_fold,
    record_planned_fold, report_progress, retire_settled_requests, submit_with_progress, Context,
    Returned, Snapshot, WriteLanePhase,
};
use cairn_core::execution::checks::requests::{
    accept_with_context, load_request_by_id, progress_writer, settle, subscribe_settlements,
    CheckRequestAnswer, CheckRequestSpec, Coordinate,
};
use cairn_core::execution::checks::{
    CheckConsumer, CheckProducer, PlannedCheckBatchItem, PlannedCheckBatchOutcome,
    PlannedCheckRequest,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use cairn_db::storage::{check_request_payloads as payloads, check_transports};
use cairn_fleet::execution_lifetime::CancelCause;
use serde::Serialize;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

fn request() -> PlannedCheckRequest {
    let plan = cairn_core::execution::selection::CheckPlan {
        workspace_inputs_reusable: true,
        name: "fix".into(),
        applies: true,
        command: "echo ok".into(),
        scope: cairn_core::execution::selection::CheckScope::Full,
        resource_class: cairn_core::config::project_settings::CheckResourceClass::Shared,
        verdict_environment_names: vec!["SECRET".into()],
        verdict_platforms: vec!["macos".into()],
        reuse_refusal: None,
        verdict_runtime: Vec::new(),
        verdict_executor_ids: None,
        config_error: None,
        memory_class: Default::default(),
        fixes: false,
    };
    let producer = CheckProducer::new(CheckConsumer::Write, "wave");
    let coordinate = cairn_core::execution::cache::SealedCheckCoordinate::new(
        "commit",
        cairn_config::project_source::ConfigRevision::InTreeCommit("commit".into()),
        "tree",
        "input",
    );
    let recording = cairn_core::execution::checks::CheckAdoptionRecordingPlan::new(
        &plan,
        &coordinate,
        "j",
        "diagnostic",
        &[],
        &producer,
    );
    PlannedCheckRequest {
        producer,
        project_id: "p".into(),
        repository: "/unused".into(),
        store_dir: PathBuf::from("/unused"),
        sealed_commit: "commit".into(),
        requesting_job_id: "j".into(),
        owner: CellOwnerRef {
            project_id: "p".into(),
            project_key: Some("proj".into()),
            issue_number: None,
            job_id: Some("j".into()),
            execution_seq: None,
            node_kind: None,
        },
        priority: CellPriority::WriteCheck,
        env: vec![("SECRET".into(), "credential-must-not-persist".into())],
        item: PlannedCheckBatchItem {
            explicit_executor_name: None,
            recording_plan: Some(recording),
            sealed_workspace_check: None,
            index: 0,
            name: plan.name.clone(),
            input_hash: "input".into(),
            resource_identity:
                cairn_core::execution::wire::CheckResourceIdentityInput::Checkpoint {
                    name: "fix".into(),
                    command: plan.command.clone(),
                },
            command: plan.command.clone(),
            stream_id: "opaque".into(),
            env: vec![
                ("SECRET".into(), "credential-must-not-persist".into()),
                ("CAIRN_CHECK_CHANGED_FILES_CONTENT".into(), "file.rs".into()),
            ],
            verdict_environment_names: plan.verdict_environment_names,
            timeout_ms: 0,
            executor: None,
            verdict_platforms: plan.verdict_platforms,
            resource_class: plan.resource_class,
            infra_scopes: cairn_core::execution::cache::InfraScopes::head_only("j", "commit"),
            avoid_executor_ids: Vec::new(),
        },
        run_context: None,
        status_board: None,
        on_complete: None,
        seat: cairn_fleet::seat::CheckSeat::Ordinary,
        publication: None,
    }
}

#[test]
fn only_requested_checks_carry_name_authority_to_dispatch() {
    use cairn_common::executor_protocol::{ExecutorSelector, MutationPolicy};

    for consumer in [
        CheckConsumer::Requested,
        CheckConsumer::Write,
        CheckConsumer::TurnEnd,
        CheckConsumer::MainCadence,
    ] {
        let mut planned = request();
        planned.producer.consumer = consumer;
        let selector = ExecutorSelector {
            name: Some("h100-burst".into()),
            ..Default::default()
        };
        planned.item.executor = Some(selector.clone());
        for direct_name in [false, true] {
            planned.item.explicit_executor_name = direct_name.then(|| "h100-burst".to_string());
            let batch = planned.clone().into_batch(MutationPolicy::PureVerdict);
            let wire = cairn_core::execution::wire::build_check_batch_wire(
                &batch,
                "request".into(),
                "attempt".into(),
                Some(selector.clone()),
                vec!["linux".into()],
                Vec::new(),
            );
            assert_eq!(wire.request.executor.as_ref(), Some(&selector));
            assert_eq!(wire.request.verdict_platforms, ["linux"]);
            assert_eq!(
                wire.request.explicit_executor_name.as_deref(),
                (direct_name && consumer == CheckConsumer::Requested).then_some("h100-burst"),
                "{consumer:?}"
            );
        }
    }
}

fn returned() -> Returned {
    Returned {
        results: HashMap::from([(
            0,
            Ok(cairn_core::runs::batches::checks::CheckExecResult {
                exit_code: Some(0),
                output: "ok".into(),
                timed_out: false,
                duration_ms: Some(1),
                provenance: None,
                publication: None,
                unapplied_changes: Vec::new(),
            }),
        )]),
        identity: Some(("physical".into(), "attempt".into())),
        delta: Some(cairn_common::executor_protocol::MutationDelta {
            base_commit: "commit".into(),
            delta_commit: "rewrite".into(),
            upload_receipt: None,
        }),
    }
}

async fn accepted(orch: &Orchestrator, key: &str, phase: WriteLanePhase) -> String {
    accepted_with(orch, key, phase, request()).await
}

fn base_content() -> (String, String) {
    (
        "CAIRN_CHECK_BASE_CONTENT_CONTENT".into(),
        "b".repeat(2 << 20),
    )
}

fn terminal() -> cairn_core::execution::checks::ManualConfiguredCheckResult {
    serde_json::from_value(serde_json::json!({
        "checkName":"fix","commitSha":"commit","treeHash":"tree","inputHash":"input","environmentFingerprint":"",
        "observationRef":null,"ranAt":null,"reusable":false,"notRecorded":"no verdict","disposition":"fresh",
        "passed":false,"verified":false,"unverifiedReason":null,"tier":null,"exitCode":null,"noVerdict":null,
        "outputTail":"","executor":null,"verdictPlatform":null,"runtime":null,"placementNote":null,"placementUnmet":null,"capture":null
    }))
    .unwrap()
}

async fn context_bytes(orch: &Orchestrator, id: &str) -> i64 {
    orch.db
        .local
        .query_one(
            "SELECT coalesce(length(context_json),0) + coalesce((SELECT sum(length(payload_json)) FROM check_request_payloads WHERE request_id=?1 AND slot<>'outcome'),0) FROM check_requests WHERE id=?1",
            (id.to_string(),),
            |row| row.i64(0),
        )
        .await
        .unwrap()
}

const SETTLED_ROW_BYTES: i64 = 4 * 1024;

async fn accepted_with(
    orch: &Orchestrator,
    key: &str,
    phase: WriteLanePhase,
    request: PlannedCheckRequest,
) -> String {
    let (snapshot, payload) = Snapshot::capture(&request, phase).unwrap();
    let c = Context {
        write_lane: snapshot,
        returned: None,
        recorded: false,
        local_observation: None,
        fold: None,
        final_recording: None,
        terminal: None,
        delivery_refused: None,
    };
    let spec = CheckRequestSpec {
        consumer: CheckConsumer::Write,
        cadence: Some("write"),
        priority: CellPriority::WriteCheck,
        project_id: "p".into(),
        project_key: "proj".into(),
        suite: "fix".into(),
        revision: Some("commit".into()),
        subject_job_id: "j".into(),
        placement: None,
        retry: false,
        requester_ref: "wave".into(),
        requester_job_id: Some("j".into()),
        selection: cairn_fleet::check_declaration::RequestedSelection::Related,
        paced_origin: false,
    };
    let id = filing_id("p", key);
    let json = serde_json::to_string(&c).unwrap();
    accept_with_context(
        &orch.db.local,
        &spec,
        "fix",
        &Coordinate::Commit("commit".into()),
        Some(&id),
        Some((json.as_str(), &payload)),
    )
    .await
    .unwrap();
    id
}

#[tokio::test]
async fn durable_write_phase_identity_is_a_resource_uuid_and_never_joins_another_phase() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let first = accepted(&orch, "wave:fixer", WriteLanePhase::Fixer).await;
    let convergence = accepted(&orch, "wave:convergence", WriteLanePhase::Convergence).await;
    assert_eq!(filing_id("rekeyed-project", "wave:fixer"), first);
    assert_ne!(first, convergence);
    let row = load_request_by_id(&orch.db.local, &first)
        .await
        .unwrap()
        .unwrap();
    settle(
        &orch,
        &orch.db.local,
        &row,
        CheckRequestAnswer::Cancelled {
            reason: "wave ended".into(),
        },
    )
    .await;
    assert_eq!(
        accepted(&orch, "wave:fixer", WriteLanePhase::Fixer).await,
        first
    );
    let count = orch
        .db
        .local
        .query_opt(
            "SELECT COUNT(*) FROM check_requests WHERE consumer='write'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 2);
}

#[tokio::test]
async fn returned_fixer_checkpoint_replays_delta_and_cannot_fold_a_convergence_phase() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "wave:fixer", WriteLanePhase::Fixer).await;
    let serialized = orch
        .db
        .local
        .query_text(
            "SELECT payload_json FROM check_request_payloads WHERE request_id=?1 AND slot='context'",
            (id.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(!serialized.contains("credential-must-not-persist"));
    let digest = context(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap()
        .write_lane
        .transport_ref
        .unwrap();
    assert!(serialized.contains(&digest));
    let stored = check_transports::load(&orch.db.local, "p", &digest)
        .await
        .unwrap();
    assert!(stored
        .iter()
        .any(|(name, _)| name == "CAIRN_CHECK_CHANGED_FILES_CONTENT"));
    checkpoint(&orch.db.local, &id, "returned", &returned())
        .await
        .unwrap();
    drive_inner(&orch, orch.db.local.clone(), &id, None)
        .await
        .unwrap();
    let c = context(&orch.db.local, &id).await.unwrap().unwrap();
    let replay = c.returned.unwrap().outcome(&orch, &id, &c.write_lane);
    assert!(
        replay.results[&0]
            .as_ref()
            .unwrap()
            .publication
            .as_ref()
            .unwrap()
            .is_delivered_by_durable_request(),
        "a wave recording this result again must not deliver for the request's lane"
    );
    assert_eq!(replay.delta.unwrap().delta_commit, "rewrite");
    assert_eq!(replay.request.unwrap().request_id, "physical");
    assert_eq!(
        load_request_by_id(&orch.db.local, &id)
            .await
            .unwrap()
            .unwrap()
            .state,
        "accepted"
    );
    let fold = Ok(cairn_core::runs::publication::PublishedSlotDelta {
        commit: "folded".into(),
        patch: "patch".into(),
        paths: vec!["file.rs".into()],
        landed_on_tested_base: true,
        withheld: Vec::new(),
        unpublished: None,
    });
    record_planned_fold(&orch, "p", "wave:fixer", &fold)
        .await
        .unwrap();
    record_planned_fold(&orch, "p", "wave:fixer", &fold)
        .await
        .unwrap();
    assert_eq!(
        load_planned_fold(&orch, "p", "wave:fixer")
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .commit,
        "folded"
    );
    let convergence = accepted(&orch, "wave:convergence", WriteLanePhase::Convergence).await;
    checkpoint(&orch.db.local, &convergence, "returned", &returned())
        .await
        .unwrap();
    assert!(record_planned_fold(&orch, "p", "wave:convergence", &fold)
        .await
        .unwrap_err()
        .contains("only the original fixer"));
    drive_inner(&orch, orch.db.local.clone(), &id, None)
        .await
        .unwrap();
    assert_eq!(
        context(&orch.db.local, &id)
            .await
            .unwrap()
            .unwrap()
            .returned
            .unwrap()
            .identity
            .unwrap()
            .0,
        "physical"
    );
}

#[tokio::test]
async fn relocated_checkpoints_replay_despite_different_object_key_order() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "wave:fixer", WriteLanePhase::Fixer).await;
    let db = &orch.db.local;
    let raw = payloads::read_context(db, &id).await.unwrap().unwrap();
    let observation = cairn_domain::RecordedCheckObservation {
        id: "observation".into(),
        number: 1,
        ran_at: 1,
        environment_fingerprint: "environment".into(),
        executor_id: None,
        reusable: true,
    };
    let terminal = terminal();
    fn sorted(value: &impl Serialize) -> String {
        let fields: std::collections::BTreeMap<String, serde_json::Value> =
            serde_json::from_str(&serde_json::to_string(value).unwrap()).unwrap();
        serde_json::to_string(&fields).unwrap()
    }
    let local = sorted(&observation);
    let answer = sorted(&terminal);
    assert_ne!(local, serde_json::to_string(&observation).unwrap());
    assert_ne!(answer, serde_json::to_string(&terminal).unwrap());
    db.execute(
        "DELETE FROM check_request_payloads WHERE request_id=?1",
        (id.clone(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE check_requests SET context_json=json_set(?2,'$.local_observation',json(?3),
             '$.terminal',json(?4),'$.recorded',json('false')) WHERE id=?1",
        (id.clone(), raw, local, answer),
    )
    .await
    .unwrap();
    let request = id.clone();
    db.write(move |conn| {
        let request = request.clone();
        Box::pin(async move { payloads::normalize(conn, &request).await })
    })
    .await
    .unwrap();
    checkpoint(db, &id, "local_observation", &observation)
        .await
        .unwrap();
    checkpoint(db, &id, "terminal", &terminal).await.unwrap();
    assert!(!context(db, &id).await.unwrap().unwrap().recorded);
    assert!(
        checkpoint(db, &id, "terminal", &serde_json::json!({"different":true}))
            .await
            .unwrap_err()
            .contains("different value")
    );
}

#[tokio::test]
async fn a_recorded_checkpoint_finishes_settlement_without_executing_or_recording_again() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "wave:fixer", WriteLanePhase::Fixer).await;
    checkpoint(&orch.db.local, &id, "returned", &returned())
        .await
        .unwrap();
    checkpoint(&orch.db.local, &id, "terminal", &terminal())
        .await
        .unwrap();
    checkpoint(&orch.db.local, &id, "recorded", &true)
        .await
        .unwrap();
    drive_inner(&orch, orch.db.local.clone(), &id, None)
        .await
        .unwrap();
    drive_inner(&orch, orch.db.local.clone(), &id, None)
        .await
        .unwrap();
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "recorded");
    assert!(row.outcome_json.is_some());
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM check_result_observations",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap()
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn a_verifier_recorded_and_settled_answers_its_result_not_its_settlement() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let db = orch.db.local.clone();
    let id = accepted(&orch, "wave:verifier", WriteLanePhase::Verifier).await;
    checkpoint(&db, &id, "returned", &returned()).await.unwrap();
    assert!(
        lane_state(&db, &id)
            .await
            .unwrap()
            .unwrap()
            .answer()
            .is_none(),
        "a returned verifier waits for its recording"
    );
    checkpoint(&db, &id, "terminal", &terminal()).await.unwrap();
    checkpoint(&db, &id, "recorded", &true).await.unwrap();
    drive_inner(&orch, db.clone(), &id, None).await.unwrap();
    let settled = lane_state(&db, &id).await.unwrap().unwrap();
    assert_eq!(settled.state, "recorded");
    assert!(matches!(settled.answer(), Some(Ok(_))));

    let lost = accepted(&orch, "wave:lost", WriteLanePhase::Verifier).await;
    db.execute(
        "UPDATE check_requests SET state='lost',evidence='lane died',open_key=NULL WHERE id=?1",
        (lost.clone(),),
    )
    .await
    .unwrap();
    let lost = lane_state(&db, &lost).await.unwrap().unwrap();
    assert!(matches!(lost.answer(), Some(Err(e)) if e == "lane died"));
}

#[tokio::test]
async fn a_recorded_write_request_stores_kilobytes_not_its_launch_transport() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let mut request = request();
    request.item.env.push(base_content());
    let id = accepted_with(&orch, "wave:verdict", WriteLanePhase::Fixer, request).await;
    let open = context(&orch.db.local, &id).await.unwrap().unwrap();
    let transport = open
        .write_lane
        .launch_transport(&orch.db.local, "p")
        .await
        .unwrap();
    let relaunch = open.write_lane.restore(&orch, &id, transport);
    assert!(
        relaunch
            .item
            .env
            .iter()
            .any(|(name, value)| name == "CAIRN_CHECK_BASE_CONTENT_CONTENT"
                && value.len() == 2 << 20),
        "an open request relaunches with its whole transport"
    );
    checkpoint(&orch.db.local, &id, "returned", &returned())
        .await
        .unwrap();
    checkpoint(&orch.db.local, &id, "terminal", &terminal())
        .await
        .unwrap();
    checkpoint(&orch.db.local, &id, "recorded", &true)
        .await
        .unwrap();
    drive_inner(&orch, orch.db.local.clone(), &id, None)
        .await
        .unwrap();

    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "recorded");
    let settled = context_bytes(&orch, &id).await;
    assert!(settled < SETTLED_ROW_BYTES, "{settled} bytes");
    let c = context(&orch.db.local, &id).await.unwrap().unwrap();
    assert!(c.recorded && c.write_lane.transport_ref.is_none());
    let replay = c.returned.unwrap().outcome(&orch, &id, &c.write_lane);
    assert_eq!(replay.delta.unwrap().delta_commit, "rewrite");
    assert_eq!(replay.request.unwrap().request_id, "physical");

    let retired = orch
        .db
        .local
        .write(|conn| Box::pin(async move { retire_settled_requests(conn, "j").await }))
        .await
        .unwrap();
    assert_eq!(retired, 1);
    let retired_bytes = context_bytes(&orch, &id).await;
    assert!(retired_bytes < settled, "{retired_bytes} of {settled}");
    let c = context(&orch.db.local, &id).await.unwrap().unwrap();
    let returned = c.returned.unwrap();
    assert!(returned.results.is_empty() && returned.delta.is_none() && c.terminal.is_none());
    assert_eq!(
        returned.identity,
        Some(("physical".into(), "attempt".into())),
        "consumer delivery still names the physical lane"
    );
    drive_inner(&orch, orch.db.local.clone(), &id, None)
        .await
        .unwrap();
}

#[tokio::test]
async fn the_boot_sweep_releases_ended_rows_and_leaves_open_ones_whole() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let db = &orch.db.local;
    db.execute(
        "INSERT INTO runs(id, job_id, status, created_at, updated_at) VALUES('r','j','exited',1,1)",
        (),
    )
    .await
    .unwrap();
    let mut ids = Vec::new();
    for key in ["old-retired", "old-held", "open"] {
        let mut request = request();
        request.item.env.push(base_content());
        let id = accepted_with(&orch, key, WriteLanePhase::Fixer, request).await;
        checkpoint(db, &id, "returned", &returned()).await.unwrap();
        ids.push(id);
    }
    db.execute(
        "UPDATE check_requests SET state='recorded',subject_job_id='x' WHERE id=?1",
        (ids[0].clone(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE check_requests SET state='cancelled' WHERE id=?1",
        (ids[1].clone(),),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO write_check_waves(id,project_id,job_id,run_id,tool_use_id,driven_by,snapshot_json,created_at_ms)
         VALUES('pending','p','j','r','pending','runner','{}',1)",
        (),
    )
    .await
    .unwrap();
    let acknowledged = check_transports::TransportPayload::encode(&exact_transport());
    db.execute(
        "INSERT INTO write_check_waves(id,project_id,job_id,run_id,tool_use_id,driven_by,snapshot_json,completed,delivered,created_at_ms)
         VALUES('acknowledged','p','j','r','acknowledged','runner',
            json_object('planned',json_object('transport_ref',?1)),1,1,2)",
        (acknowledged.digest().to_string(),),
    )
    .await
    .unwrap();
    db.write(move |conn| {
        let payload = acknowledged.clone();
        Box::pin(async move {
            check_transports::attach(
                conn,
                "p",
                check_transports::OwnerKind::Wave,
                "acknowledged",
                0,
                &payload,
                1,
            )
            .await
        })
    })
    .await
    .unwrap();
    assert_eq!(count(&orch, "check_transport_payloads").await, 2);
    assert_eq!(count(&orch, "check_transport_owners").await, 4);

    compact_settled_backlog(orch.clone()).await;

    let retired = context_bytes(&orch, &ids[0]).await;
    assert!(retired < SETTLED_ROW_BYTES, "{retired} bytes");
    let held = context(db, &ids[1]).await.unwrap().unwrap();
    assert!(held.write_lane.transport_ref.is_none());
    assert!(
        held.returned.unwrap().delta.is_some(),
        "a pending wave of the job may still replay it"
    );
    assert!(context_bytes(&orch, &ids[1]).await < SETTLED_ROW_BYTES);
    let open = context(db, &ids[2]).await.unwrap().unwrap();
    assert!(
        open.write_lane
            .launch_transport(db, "p")
            .await
            .unwrap()
            .contains(&base_content()),
        "an open request keeps what its relaunch needs"
    );
    assert_eq!(
        db.query_text(
            "SELECT snapshot_json FROM write_check_waves WHERE id='acknowledged'",
            (),
        )
        .await
        .unwrap()
        .unwrap(),
        r#"{"planned":{}}"#,
        "a wave acknowledged just before the runner stopped is compacted at boot"
    );
    assert_eq!(count(&orch, "check_transport_payloads").await, 1);
    assert_eq!(count(&orch, "check_transport_owners").await, 1);
}

async fn accepted_inline(orch: &Orchestrator, key: &str, phase: WriteLanePhase) -> String {
    let id = accepted(orch, key, phase).await;
    orch.db
        .local
        .execute(
            "UPDATE check_request_payloads SET payload_json=json_set(
             json_remove(payload_json,'$.write_lane.transport_ref'),
             '$.write_lane.transport',json('[[\"CAIRN_CHECK_CHANGED_FILES_CONTENT\",\"file.rs\"]]'))
         WHERE request_id=?1 AND slot='context'",
            (id.clone(),),
        )
        .await
        .unwrap();
    id
}

#[tokio::test]
async fn an_open_request_naming_no_transport_settles_lost_instead_of_launching_without_it() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let db = &orch.db.local;
    for (key, live) in [
        ("wave:rearmed", None),
        ("wave:refiled", Some(Box::new(request()))),
    ] {
        let id = accepted_inline(&orch, key, WriteLanePhase::Verifier).await;
        drive_inner(&orch, db.clone(), &id, live).await.unwrap();
        let row = load_request_by_id(db, &id).await.unwrap().unwrap();
        assert_eq!(row.state, "lost", "{key}");
        assert!(row.request_id.is_none(), "{key}: no lane was asked for");
        assert!(
            row.evidence
                .as_deref()
                .is_some_and(|e| e.contains("cannot be relaunched")),
            "{key}: {:?}",
            row.evidence
        );
    }
}

#[tokio::test]
async fn a_checkpointed_result_answers_without_a_launch_transport() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let db = &orch.db.local;
    let id = accepted_inline(&orch, "wave:returned", WriteLanePhase::Fixer).await;
    checkpoint(db, &id, "returned", &returned()).await.unwrap();
    drive_inner(&orch, db.clone(), &id, None).await.unwrap();
    let lane = lane_state(db, &id).await.unwrap().unwrap();
    assert_eq!(lane.state, "accepted", "the wave still has to fold it");
    assert_eq!(
        lane.answer().unwrap().unwrap().identity,
        returned().identity
    );
}

#[tokio::test]
async fn granted_write_without_grant_evidence_settles_lost_and_is_not_replaced() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "missing-grant", WriteLanePhase::Fixer).await;
    orch.db.local.execute("UPDATE check_requests SET state='running',request_id='missing-physical',executor='offline-host' WHERE id=?1",
        (id.clone(),)).await.unwrap();
    drive_to_completion(&orch, &id).await;
    assert_eq!(drive_passes_for_test(&id), 1);
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "lost");
    let evidence = row.evidence.unwrap();
    assert!(
        evidence.contains("no grant was recorded") && evidence.contains("missing-physical"),
        "{evidence}"
    );
    assert!(context(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap()
        .returned
        .is_none());
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT COUNT(*) FROM check_requests WHERE consumer='write'",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap()
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn a_write_row_bound_to_another_suites_lane_settles_lost() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "cross-wired", WriteLanePhase::Verifier).await;
    let sibling = cairn_core_base::storage::check_lane_adoptions::Claim {
        request_id: "sibling-physical".into(),
        check_names: vec!["git-init-branch".into()],
        consumer: "write".into(),
        consumer_ref: "sibling-request".into(),
        state: "cancelled".into(),
        evidence: Some("cancelled by restart".into()),
        ..lane()
    };
    cairn_core_base::storage::check_lane_adoptions::insert_grant(&orch.db.local, &sibling, &[])
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE check_requests SET state='running',request_id='sibling-physical',executor='host' WHERE id=?1",
            (id.clone(),),
        )
        .await
        .unwrap();
    drive_to_completion(&orch, &id).await;
    assert_eq!(drive_passes_for_test(&id), 1);
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "lost");
    let evidence = row.evidence.unwrap();
    assert!(
        evidence.contains("sibling-physical")
            && evidence.contains("git-init-branch")
            && evidence.contains("not fix"),
        "{evidence}"
    );
}

#[tokio::test]
async fn a_queued_lane_records_its_own_progress_not_a_running_siblings() {
    use cairn_checks::board::CheckPhaseStatus;
    use cairn_checks::board::CheckStatusBoard;
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "own-lane", WriteLanePhase::Verifier).await;
    let plan = request().item.recording_plan.unwrap().plan;
    let sibling_plan = cairn_core::execution::selection::CheckPlan {
        workspace_inputs_reusable: true,
        name: "git-init-branch".into(),
        ..plan.clone()
    };
    let board =
        CheckStatusBoard::for_write_wave([sibling_plan.name, plan.name], Arc::new(|_, _| {}));
    let sibling = board.for_lane(0);
    let mut own = board.for_lane(1);
    let (progress, writer) = progress_writer(&orch, orch.db.local.clone(), id.clone(), None);
    report_progress(&mut own, progress);

    own.note_request("own-physical");
    sibling.note_request("sibling-physical");
    sibling.show_phase(CheckPhaseStatus {
        phase: Some("running".into()),
        executor: Some("bbs".into()),
        ..Default::default()
    });
    sibling.transition(0, "running", None);
    own.set_phase(
        Some("queued"),
        Some("queued"),
        Some("waiting for check capacity".into()),
    );
    drop(own);
    writer.await.unwrap();

    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "queued");
    assert_eq!(row.request_id.as_deref(), Some("own-physical"));
    assert_eq!(row.executor, None);
}

#[tokio::test]
async fn returned_delta_checkpoint_rejects_a_different_second_result() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "immutable-return", WriteLanePhase::Fixer).await;
    let first = returned();
    checkpoint(&orch.db.local, &id, "returned", &first)
        .await
        .unwrap();
    checkpoint(&orch.db.local, &id, "returned", &first)
        .await
        .unwrap();
    let mut different = first;
    different.delta.as_mut().unwrap().delta_commit = "another-rewrite".into();
    assert!(checkpoint(&orch.db.local, &id, "returned", &different)
        .await
        .is_err());
    assert_eq!(
        context(&orch.db.local, &id)
            .await
            .unwrap()
            .unwrap()
            .returned
            .unwrap()
            .delta
            .unwrap()
            .delta_commit,
        "rewrite"
    );
}

#[tokio::test]
async fn write_request_settles_lost_only_from_its_granted_death_evidence() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "death-evidence", WriteLanePhase::Fixer).await;
    let claim = cairn_core_base::storage::check_lane_adoptions::Claim {
        executor_protocol_version: None,
        request_id: "dead-physical".into(),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        check_names: vec!["fix".into()],
        platform: "macos".into(),
        commit_sha: "commit".into(),
        input_hashes: vec!["input".into()],
        recording_plans: Vec::new(),
        consumer: "write".into(),
        consumer_ref: id.clone(),
        executor_id: "executor".into(),
        machine: "dead-host".into(),
        granted_at_ms: 1,
        state: "lost".into(),
        stopped_at_ms: Some(2),
        evidence: Some("executor enrollment removed".into()),
        observation_id: None,
        updated_ms: 2,
    };
    cairn_core_base::storage::check_lane_adoptions::insert_grant(&orch.db.local, &claim, &[])
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE check_requests SET state='running',request_id='dead-physical' WHERE id=?1",
            (id.clone(),),
        )
        .await
        .unwrap();
    drive_inner(&orch, orch.db.local.clone(), &id, None)
        .await
        .unwrap();
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "lost");
    let finalized = finalize_planned_check_request(&orch, "death-evidence", &request())
        .await
        .unwrap();
    assert!(finalized.results.is_empty());
    assert!(finalized.delta.is_none());
    assert!(row
        .evidence
        .unwrap()
        .contains("executor enrollment removed"));
    assert!(context(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap()
        .returned
        .is_none());
}

fn lane() -> cairn_core_base::storage::check_lane_adoptions::Claim {
    cairn_core_base::storage::check_lane_adoptions::Claim {
        executor_protocol_version: None,
        request_id: "physical".into(),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        check_names: vec!["fix".into()],
        platform: "macos".into(),
        commit_sha: "commit".into(),
        input_hashes: vec!["input".into()],
        recording_plans: Vec::new(),
        consumer: "requested".into(),
        consumer_ref: "leader".into(),
        executor_id: "executor".into(),
        machine: "host".into(),
        granted_at_ms: 1,
        state: "lost".into(),
        stopped_at_ms: Some(2),
        evidence: Some("its claim settlement was refused".into()),
        observation_id: None,
        updated_ms: 2,
    }
}

fn lane_consumer(
    lane: &cairn_core_base::storage::check_lane_adoptions::Claim,
    consumer_ref: &str,
    state: &str,
) -> cairn_core_base::storage::check_lane_adoptions::Waiter {
    cairn_core_base::storage::check_lane_adoptions::Waiter {
        request_id: lane.request_id.clone(),
        attempt_id: lane.attempt_id.clone(),
        check_name: "fix".into(),
        item_index: 0,
        consumer: "write".into(),
        consumer_ref: consumer_ref.into(),
        state: state.into(),
        observation_id: Some("write-source".into()),
        evidence: None,
        updated_ms: 2,
    }
}

async fn recorded_verifier(orch: &Orchestrator, key: &str) -> String {
    let id = accepted(orch, key, WriteLanePhase::Verifier).await;
    let db = &orch.db.local;
    checkpoint(db, &id, "returned", &returned()).await.unwrap();
    checkpoint(db, &id, "terminal", &terminal()).await.unwrap();
    checkpoint(db, &id, "recorded", &true).await.unwrap();
    db.execute_script(
        "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
             environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
             ran_at,duration_ms,cadence,output_tail)
         SELECT 'write-source',project_id,commit_sha,tree_hash,'fix',input_hash,
             environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,
             ran_at,duration_ms,cadence,output_tail
           FROM check_result_observations WHERE id='source';",
    )
    .await
    .unwrap();
    cairn_core::execution::cache::attach_manual_check_observation(
        db,
        "p",
        &id,
        "write-source",
        "commit",
        "tree",
        "input",
        "fresh",
    )
    .await
    .unwrap();
    id
}

async fn drive_to_completion(orch: &Orchestrator, id: &str) {
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        drive(orch, orch.db.local.clone(), id, None),
    )
    .await
    .expect("the driver finishes instead of retrying the delivery");
}

#[tokio::test]
async fn a_request_whose_lane_consumer_is_already_terminal_is_driven_once() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = recorded_verifier(&orch, "terminal-consumer").await;
    let lane = lane();
    cairn_core_base::storage::check_lane_adoptions::insert_grant(
        &orch.db.local,
        &lane,
        &[lane_consumer(&lane, &id, "recorded_undelivered")],
    )
    .await
    .unwrap();
    drive_to_completion(&orch, &id).await;
    assert_eq!(drive_passes_for_test(&id), 1);
    let consumers = cairn_core_base::storage::check_lane_adoptions::waiters(
        &orch.db.local,
        "physical",
        "attempt",
    )
    .await
    .unwrap();
    assert_eq!(consumers[0].state, "recorded_undelivered");
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert!(!row.is_open());
    assert_eq!(row.observation_id.as_deref(), Some("write-source"));
}

#[tokio::test]
async fn a_refused_delivery_ends_the_request_instead_of_retrying_it() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = recorded_verifier(&orch, "refused-consumer").await;
    let lane = lane();
    cairn_core_base::storage::check_lane_adoptions::insert_grant(
        &orch.db.local,
        &lane,
        &[lane_consumer(&lane, "another-request", "recorded")],
    )
    .await
    .unwrap();
    drive_to_completion(&orch, &id).await;
    assert_eq!(drive_passes_for_test(&id), 1);
    let refused = context(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap()
        .delivery_refused
        .expect("the refusal is the request's durable delivery outcome");
    assert!(refused.contains("no durable write consumer"), "{refused}");
    drive_to_completion(&orch, &id).await;
    assert_eq!(drive_passes_for_test(&id), 2);
}

fn running_lane() -> cairn_core_base::storage::check_lane_adoptions::Claim {
    cairn_core_base::storage::check_lane_adoptions::Claim {
        state: "running".into(),
        stopped_at_ms: None,
        evidence: None,
        ..lane()
    }
}

async fn claim_state(orch: &Orchestrator) -> String {
    cairn_core_base::storage::check_lane_adoptions::lookup(&orch.db.local, "physical", "attempt")
        .await
        .unwrap()
        .unwrap()
        .state
}

async fn consumer_of(
    orch: &Orchestrator,
    id: &str,
) -> cairn_core_base::storage::check_lane_adoptions::Waiter {
    cairn_core_base::storage::check_lane_adoptions::waiters(&orch.db.local, "physical", "attempt")
        .await
        .unwrap()
        .into_iter()
        .find(|waiter| waiter.consumer_ref == id)
        .unwrap()
}

#[tokio::test]
async fn a_result_recorded_without_its_lane_identity_still_reaches_its_consumer() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = recorded_verifier(&orch, "unstamped-consumer").await;
    let lane = running_lane();
    let consumer = cairn_core_base::storage::check_lane_adoptions::Waiter {
        observation_id: None,
        ..lane_consumer(&lane, &id, "running")
    };
    cairn_core_base::storage::check_lane_adoptions::insert_grant(
        &orch.db.local,
        &lane,
        &[consumer],
    )
    .await
    .unwrap();
    drive_to_completion(&orch, &id).await;
    let consumer = consumer_of(&orch, &id).await;
    assert_eq!(consumer.state, "delivered");
    assert_eq!(consumer.observation_id.as_deref(), Some("write-source"));
    assert_eq!(claim_state(&orch).await, "recorded");
    let c = context(&orch.db.local, &id).await.unwrap().unwrap();
    assert_eq!(c.delivery_refused, None);
}

#[tokio::test]
async fn cancelling_a_granted_fixer_withdraws_its_waiter_before_the_result() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "cancel-granted-fixer", WriteLanePhase::Fixer).await;
    let lane = running_lane();
    let consumer = lane_consumer(&lane, &id, "running");
    cairn_core_base::storage::check_lane_adoptions::insert_grant(
        &orch.db.local,
        &lane,
        &[consumer],
    )
    .await
    .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE check_requests SET state='running',request_id=?2,attempt_id=?3 WHERE id=?1",
            (id.clone(), lane.request_id, lane.attempt_id),
        )
        .await
        .unwrap();
    let driver = cairn_common::task::spawn(std::future::pending::<()>());
    cairn_core::execution::checks::requests::DRIVERS
        .lock()
        .unwrap()
        .insert(
            id.clone(),
            cairn_core::execution::checks::requests::RequestDriver {
                abort: driver.abort_handle(),
                stop: Arc::new(cairn_fleet::execution_lifetime::PlacementStop::default()),
            },
        );
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    let cancel = cairn_core::execution::checks::requests::cancel_check_request(
        &orch,
        &orch.db.local,
        &row,
        "operator",
        CancelCause::OperatorRetracted,
    )
    .await;
    cairn_core::execution::checks::requests::forget_driver_for_test(&id);
    cancel.unwrap();
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "cancelled");
    assert_eq!(consumer_of(&orch, &id).await.state, "cancelled");
    assert!(context(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap()
        .returned
        .is_none());
}

#[tokio::test]
async fn a_refused_delivery_withdraws_its_lane_consumer() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = recorded_verifier(&orch, "refused-own-consumer").await;
    let lane = running_lane();
    let consumer = cairn_core_base::storage::check_lane_adoptions::Waiter {
        observation_id: Some("another-observation".into()),
        ..lane_consumer(&lane, &id, "recorded")
    };
    cairn_core_base::storage::check_lane_adoptions::insert_grant(
        &orch.db.local,
        &lane,
        &[consumer],
    )
    .await
    .unwrap();
    drive_to_completion(&orch, &id).await;
    let refused = context(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap()
        .delivery_refused
        .expect("the refusal is kept");
    assert!(refused.contains("committed observation"), "{refused}");
    let consumer = consumer_of(&orch, &id).await;
    assert_eq!(consumer.state, "recorded_undelivered");
    assert!(consumer.evidence.unwrap().contains("delivery was refused"));
    assert_eq!(claim_state(&orch).await, "recorded");
}

#[tokio::test]
async fn a_refused_requests_withdrawal_is_retried_until_its_lane_settles() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = recorded_verifier(&orch, "refused-settlement-retry").await;
    let lane = running_lane();
    let consumer = cairn_core_base::storage::check_lane_adoptions::Waiter {
        observation_id: Some("another-observation".into()),
        ..lane_consumer(&lane, &id, "recorded")
    };
    cairn_core_base::storage::check_lane_adoptions::insert_grant(
        &orch.db.local,
        &lane,
        &[consumer],
    )
    .await
    .unwrap();
    orch.db
        .local
        .execute_script("CREATE TRIGGER reject_physical_record BEFORE UPDATE OF state ON check_lane_adoptions WHEN NEW.state='recorded' BEGIN SELECT RAISE(ABORT,'reject physical record'); END;")
        .await
        .unwrap();
    let mut settled = subscribe_settlements();
    let driver = cairn_common::task::spawn({
        let orch = orch.clone();
        let id = id.clone();
        async move { drive(&orch, orch.db.local.clone(), &id, None).await }
    });
    while drive_passes_for_test(&id) < 2 {
        settled.changed().await.unwrap();
    }
    assert!(
        !driver.is_finished(),
        "a failed settlement ended the driver"
    );
    assert_eq!(consumer_of(&orch, &id).await.state, "recorded_undelivered");
    assert_eq!(claim_state(&orch).await, "running");
    orch.db
        .local
        .execute_script("DROP TRIGGER reject_physical_record;")
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), driver)
        .await
        .expect("the driver finishes once the settlement commits")
        .unwrap();
    assert_eq!(claim_state(&orch).await, "recorded");
}

#[tokio::test]
async fn an_already_refused_request_withdraws_its_running_consumer() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = recorded_verifier(&orch, "previously-refused").await;
    checkpoint(
        &orch.db.local,
        &id,
        "delivery_refused",
        &"check consumer must have a committed observation before delivery",
    )
    .await
    .unwrap();
    let lane = running_lane();
    let consumer = cairn_core_base::storage::check_lane_adoptions::Waiter {
        observation_id: None,
        ..lane_consumer(&lane, &id, "running")
    };
    cairn_core_base::storage::check_lane_adoptions::insert_grant(
        &orch.db.local,
        &lane,
        &[consumer],
    )
    .await
    .unwrap();
    drive_to_completion(&orch, &id).await;
    let consumer = consumer_of(&orch, &id).await;
    assert_eq!(consumer.state, "cancelled");
    assert!(consumer.evidence.unwrap().contains("delivery was refused"));
}

#[tokio::test]
async fn a_transient_error_is_retried_until_a_pass_succeeds() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let id = accepted(&orch, "transient-driver", WriteLanePhase::Fixer).await;
    let readable = orch
        .db
        .local
        .query_text(
            "SELECT payload_json FROM check_request_payloads WHERE request_id=?1 AND slot='context'",
            (id.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE check_request_payloads SET payload_json='{\"write_lane\":0}' WHERE request_id=?1 AND slot='context'",
            (id.clone(),),
        )
        .await
        .unwrap();
    let mut settled = subscribe_settlements();
    let driver = cairn_common::task::spawn({
        let orch = orch.clone();
        let id = id.clone();
        async move { drive(&orch, orch.db.local.clone(), &id, None).await }
    });
    while drive_passes_for_test(&id) < 2 {
        settled.changed().await.unwrap();
    }
    assert!(!driver.is_finished(), "a transient error ended the driver");
    let waiting = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap()
        .waiting_to_learn
        .unwrap();
    assert!(waiting.contains("invalid durable write lane"), "{waiting}");
    orch.db
        .local
        .execute(
            "UPDATE check_request_payloads SET payload_json=?2 WHERE request_id=?1 AND slot='context'",
            (id.clone(), readable),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE check_requests SET cancel_requested_by='operator' WHERE id=?1",
            (id.clone(),),
        )
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(20), driver)
        .await
        .expect("the driver finishes on the pass that succeeds")
        .unwrap();
    assert!(drive_passes_for_test(&id) >= 3);
    let row = load_request_by_id(&orch.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, "cancelled");
}

#[test]
fn coalesced_return_checkpoint_retains_the_physical_publication_not_subscriber_identity() {
    let mut result = returned().results.remove(&0).unwrap().unwrap();
    result.publication = Some(
        cairn_core::internal::fleet::PublicationCoordination::for_request((
            "leader".into(),
            "grant".into(),
        )),
    );
    let outcome = PlannedCheckBatchOutcome {
        results: HashMap::from([(0, Ok(result))]),
        request: None,
        delta: None,
        store_dir: None,
    };
    let captured = Returned::capture(&outcome);
    assert_eq!(captured.identity, Some(("leader".into(), "grant".into())));
    let json = serde_json::to_string(&captured).unwrap();
    let recovered: Returned = serde_json::from_str(&json).unwrap();
    assert_eq!(recovered.identity, captured.identity);
}

const IN_FLIGHT_ROW_BYTES: i64 = 8 * 1024;

async fn count(orch: &Orchestrator, table: &str) -> i64 {
    orch.db
        .local
        .query_one(format!("SELECT count(*) FROM {table}"), (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
}

async fn assert_rows_small(orch: &Orchestrator, ids: &[String], step: &str) {
    for id in ids {
        let bytes = context_bytes(orch, id).await;
        assert!(
            bytes < IN_FLIGHT_ROW_BYTES,
            "{step}: request {id} stores {bytes} bytes"
        );
    }
    let inline = orch
        .db
        .local
        .query_one(
            "SELECT (SELECT count(*) FROM check_requests WHERE instr(context_json,'bbbbbbbbbbbbbbbb')>0)
                    + (SELECT count(*) FROM check_request_payloads WHERE instr(payload_json,'bbbbbbbbbbbbbbbb')>0)",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(inline, 0, "{step}: a request row carries the bundle inline");
}

#[tokio::test]
async fn a_waves_requests_store_its_bundle_once_and_stay_small_in_flight() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let mut ids = Vec::new();
    for suite in ["executor-protocol", "rust-lint", "typecheck", "frontend"] {
        let mut request = request();
        request.item.env.push(base_content());
        ids.push(
            accepted_with(
                &orch,
                &format!("wave:{suite}"),
                WriteLanePhase::Fixer,
                request,
            )
            .await,
        );
    }
    assert_rows_small(&orch, &ids, "filed").await;
    assert_eq!(count(&orch, "check_transport_payloads").await, 1);
    assert_eq!(count(&orch, "check_transport_owners").await, 4);

    for (settled, id) in ids.iter().enumerate() {
        for (field, step) in ["returned", "terminal", "recorded"].into_iter().zip(1..) {
            match field {
                "returned" => checkpoint(&orch.db.local, id, field, &returned()).await,
                "terminal" => checkpoint(&orch.db.local, id, field, &terminal()).await,
                _ => checkpoint(&orch.db.local, id, field, &true).await,
            }
            .unwrap();
            assert_rows_small(&orch, &ids, &format!("request {settled} checkpoint {step}")).await;
        }
        drive_inner(&orch, orch.db.local.clone(), id, None)
            .await
            .unwrap();
        assert_rows_small(&orch, &ids, &format!("request {settled} settled")).await;
        let held = (ids.len() - settled - 1) as i64;
        assert_eq!(count(&orch, "check_transport_owners").await, held);
        assert_eq!(
            count(&orch, "check_transport_payloads").await,
            i64::from(held > 0),
            "the bundle stays exactly while a request may still launch from it"
        );
    }
}

fn exact_transport() -> Vec<(String, String)> {
    vec![
        (
            "CAIRN_CHECK_CHANGED_FILES_CONTENT".into(),
            "a.rs\nümläut/ß.rs\nwith space.ts".into(),
        ),
        (
            "CAIRN_CHECK_BASE_CONTENT_CONTENT".into(),
            format!("{}✓\u{0}\"", "x".repeat(1 << 20)),
        ),
        (
            cairn_fleet::check_declaration::LINT_BASELINE_CONTENT_ENV.into(),
            String::new(),
        ),
    ]
}

#[tokio::test]
async fn an_open_request_relaunches_with_the_exact_bytes_it_was_filed_with() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let db = &orch.db.local;
    let mut filing = request();
    filing.item.env = std::iter::once(("SECRET".into(), "credential-must-not-persist".into()))
        .chain(exact_transport())
        .collect();
    let id = accepted_with(&orch, "wave:exact", WriteLanePhase::Verifier, filing).await;

    let open = context(db, &id).await.unwrap().unwrap();
    assert!(open.write_lane.transport_ref.is_some());
    let transport = open.write_lane.launch_transport(db, "p").await.unwrap();
    assert_eq!(transport, exact_transport());
    let relaunch = open.write_lane.restore(&orch, &id, transport);
    let launched: Vec<_> = relaunch
        .item
        .env
        .iter()
        .filter(|(name, _)| {
            cairn_fleet::check_declaration::CHECK_CONTENT_TRANSPORTS
                .iter()
                .any(|(content, _)| name == content)
        })
        .cloned()
        .collect();
    assert_eq!(launched, exact_transport());
    assert!(!relaunch
        .item
        .env
        .iter()
        .any(|(_, value)| value == "credential-must-not-persist"));

    let filed = open.write_lane.transport_ref.clone();
    let mut refiled = request();
    refiled.item.env.push(base_content());
    assert_eq!(
        accepted_with(&orch, "wave:exact", WriteLanePhase::Verifier, refiled).await,
        id
    );
    assert_eq!(
        context(db, &id)
            .await
            .unwrap()
            .unwrap()
            .write_lane
            .transport_ref,
        filed
    );
    assert_eq!(count(&orch, "check_transport_payloads").await, 1);

    db.execute_script(
        "DELETE FROM check_transport_owners; DELETE FROM check_transport_pins;
         DELETE FROM check_transport_payloads;",
    )
    .await
    .unwrap();
    drive_inner(&orch, db.clone(), &id, None).await.unwrap();
    let row = load_request_by_id(db, &id).await.unwrap().unwrap();
    assert_eq!(row.state, "lost");
    assert!(
        row.evidence
            .as_deref()
            .is_some_and(|e| e.contains("cannot be relaunched")),
        "{:?}",
        row.evidence
    );
}

#[tokio::test]
async fn a_refiling_launches_the_filed_transport_not_its_recomputation() {
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let db = &orch.db.local;
    let mut filing = request();
    filing.item.env = std::iter::once(("SECRET".into(), "credential-must-not-persist".into()))
        .chain(exact_transport())
        .collect();
    let id = accepted_with(&orch, "wave:refile", WriteLanePhase::Verifier, filing).await;
    let filed = context(db, &id).await.unwrap().unwrap().write_lane;

    let mut recomputed = request();
    recomputed.item.env.push(base_content());
    launch_as_filed(&mut recomputed, &filed, db, "p")
        .await
        .unwrap();
    let launched: Vec<_> = recomputed
        .item
        .env
        .iter()
        .filter(|(name, _)| {
            cairn_fleet::check_declaration::CHECK_CONTENT_TRANSPORTS
                .iter()
                .any(|(content, _)| name == content)
        })
        .cloned()
        .collect();
    assert_eq!(launched, exact_transport());
    assert_eq!(
        recomputed.item.recording_plan.unwrap().effective_env,
        recomputed.item.env
    );
    assert!(recomputed.item.env.iter().any(|(name, _)| name == "SECRET"));
}

#[test]
fn workspace_seal_survives_request_checkpoint_and_overrides_runner_inputs() {
    use cairn_common::executor_protocol::WorkspaceCheckConfig;
    use cairn_config::project_source::ConfigRevision;
    let mut request = request();
    let revision = ConfigRevision::WorkspaceCommit {
        project_id: "p".into(),
        sha: "sealed-store".into(),
    };
    let seal = WorkspaceCheckConfig {
        project_id: "p".into(),
        sha: "sealed-store".into(),
        setup_commands: vec!["echo sealed-setup".into()],
        populate: Default::default(),
        requires: Vec::new(),
        runner_inputs: r#"{"version":1,"extraInputs":{"rust:sealed":[]}}"#.into(),
    };
    request
        .item
        .recording_plan
        .as_mut()
        .unwrap()
        .governing_revision = revision.clone();
    request.item.sealed_workspace_check = Some(seal.clone());
    let (snapshot, _) = Snapshot::capture(&request, WriteLanePhase::Verifier).unwrap();
    let json = serde_json::to_string(&snapshot).unwrap();
    assert!(!json.contains("credential-must-not-persist"));
    let recovered: Snapshot = serde_json::from_str(&json).unwrap();
    assert_eq!(
        recovered
            .item
            .recording_plan
            .as_ref()
            .unwrap()
            .governing_revision,
        revision
    );
    assert_eq!(recovered.item.sealed_workspace_check, Some(seal.clone()));
    request.item = recovered.item;
    request.item.env.push((
        cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV.into(),
        "unsealed override".into(),
    ));
    let wire = cairn_core::execution::wire::build_check_batch_wire(
        &request.into_batch(MutationPolicy::PureVerdict),
        "request".into(),
        "attempt".into(),
        None,
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(wire.request.sealed_workspace_check, Some(seal.clone()));
    let payloads: Vec<_> = wire.items[0]
        .process
        .env
        .iter()
        .filter(|(name, _)| name == cairn_fleet::check_declaration::CHECK_RUNNER_INPUTS_ENV)
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(payloads, vec![seal.runner_inputs.as_str()]);
}

#[test]
fn cross_verdict_declaration_is_wired_for_branch_but_not_main_cadence() {
    let mut request = request();
    let check: cairn_core::config::project_settings::CheckCommand = serde_yaml::from_str(
        "command: bun run check:rust\nverdictPlatforms: [linux]\ncrossTargets:\n  - hostOs: macos\n    triple: aarch64-unknown-linux-gnu\n    sysrootDigest: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n",
    ).unwrap();
    request.item.resource_identity =
        cairn_core::execution::wire::CheckResourceIdentityInput::Configured {
            name: "rust-lint".into(),
            check,
            memory_class: Default::default(),
        };
    request.item.verdict_platforms = vec!["linux".into()];
    let mut batch = request.into_batch(MutationPolicy::PureVerdict);
    let wire = |batch: &cairn_core::execution::checks::PlannedCheckBatchRequest| {
        cairn_core::execution::wire::build_check_batch_wire(
            batch,
            "request".into(),
            "attempt".into(),
            None,
            vec!["linux".into()],
            Vec::new(),
        )
    };
    let branch = wire(&batch);
    assert_eq!(branch.request.cross_verdict_targets.len(), 1);
    assert_eq!(branch.request.cross_verdict_targets[0].host_os, "macos");
    assert!(branch.request.required_peer_features.is_empty());
    assert!(branch.items[0].process.verdict_target.is_none());
    batch.producer.consumer = CheckConsumer::MainCadence;
    let main = wire(&batch);
    assert_eq!(main.request.verdict_platforms, vec!["linux"]);
    assert!(main.request.cross_verdict_targets.is_empty());
}

#[tokio::test]
async fn write_check_submission_futures_stay_small() {
    use cairn_core::stack_headroom::assert_state;

    const FILE_STATE: usize = 14 * 1024;
    const DRIVE_STATE: usize = 23 * 1024;
    const SUBMIT_STATE: usize = 13 * 1024;
    let (_root, orch) = crate::execution::checks::requests::tests::row_fixture().await;
    let db = orch.db.local.clone();
    assert_state(
        "planned::file",
        FILE_STATE,
        &file(
            &orch,
            "size-only".into(),
            request(),
            WriteLanePhase::Verifier,
        ),
    );
    assert_state(
        "planned::drive_inner",
        DRIVE_STATE,
        &drive_inner(&orch, db.clone(), "size-only", Some(Box::new(request()))),
    );
    assert_state(
        "planned::submit_with_progress",
        SUBMIT_STATE,
        &submit_with_progress(
            &orch,
            db,
            "size-only",
            request(),
            WriteLanePhase::Verifier,
            None,
        ),
    );
}
