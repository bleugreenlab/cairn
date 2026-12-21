//! Remote retained results must earn their acknowledgement through the recorder.
use super::*;
use crate::execution::check_placement::EffectiveCheckPlacement;
use crate::execution::selection::CheckScope;
use crate::runs::batches::adopted::{adopt, Adoption};
use cairn_common::executor_protocol::{ExecutorMessage, ProcessBatchItemOutcome};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{check_lane_adoptions as claims, RowExt, SearchIndex};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc;

const REMOTE: &str = "retained-check-remote";
const REQUEST: &str = "retained-check-request";
const ATTEMPT: &str = "retained-check-attempt";

pub(super) fn claim(state: &str, consumer: &str) -> claims::Claim {
    claims::Claim {
        executor_protocol_version: None,
        request_id: REQUEST.into(),
        attempt_id: ATTEMPT.into(),
        project_id: "project-a".into(),
        check_names: vec!["smoke".into()],
        platform: "linux".into(),
        commit_sha: "original-commit".into(),
        input_hashes: vec!["original-input".into()],
        recording_plans: vec![recording_plan(
            "smoke",
            "original-input",
            "main:project-a",
            "main-cadence:project-a:smoke:linux",
            &CheckProducer::new(
                CheckConsumer::MainCadence,
                "main-cadence:project-a:smoke:linux",
            ),
        )],
        consumer: consumer.into(),
        consumer_ref: "main-cadence:project-a:smoke:linux".into(),
        executor_id: REMOTE.into(),
        machine: REMOTE.into(),
        granted_at_ms: 10,
        state: state.into(),
        stopped_at_ms: (state != "running").then_some(20),
        evidence: None,
        observation_id: None,
        updated_ms: chrono::Utc::now().timestamp_millis(),
    }
}

fn waiter(claim: &claims::Claim) -> claims::Waiter {
    claims::Waiter {
        request_id: claim.request_id.clone(),
        attempt_id: claim.attempt_id.clone(),
        check_name: claim.check_names[0].clone(),
        item_index: 0,
        consumer: claim.consumer.clone(),
        consumer_ref: claim.consumer_ref.clone(),
        state: claim.state.clone(),
        observation_id: None,
        evidence: None,
        updated_ms: claim.updated_ms,
    }
}

async fn runner(home: &Path, claim: &claims::Claim) -> Orchestrator {
    let local = Arc::new(
        LocalDb::open_migrated_for_test(home.join("runner.db"))
            .await
            .unwrap(),
    );
    claims::insert_grant(&local, claim, &[waiter(claim)])
        .await
        .unwrap();
    boot(home, local).await
}

pub(super) async fn boot(home: &Path, local: Arc<LocalDb>) -> Orchestrator {
    let search = Arc::new(SearchIndex::open_or_create(home.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(local, search)),
        Arc::new(TestServicesBuilder::new().build()),
        home.to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(cairn_core_base::jj::tests::jj_bin().unwrap_or_else(|| "jj".into()))
    .build();
    orch.fleet.await_restart_adoptions_loaded().await;
    orch
}

pub(super) fn result(orch: &Orchestrator) -> cairn_fleet::execution_lifetime::UnboundResult {
    let environment = cairn_checkenv::verdict_environment_hash(Vec::<String>::new(), |_| None);
    let item = ProcessBatchItemOutcome {
        teardown: None,
        header: "smoke".into(),
        body: "remote smoke passed".into(),
        succeeded: true,
        suspended: false,
        images: vec![],
        exit_code: Some(0),
        timed_out: false,
        started_at_unix_ms: 10,
        finished_at_unix_ms: 30,
        duration_ms: 20,
        peak_rss_bytes: None,
        peak_process: None,
        cpu: None,
        granted_units: None,
        disk_delta_bytes: None,
        sandbox_denials: vec![],
        tracked_modifications: None,
        environment_fingerprint: "remote-environment".into(),
        verdict_platform: Some("linux".into()),
        verdict_arch: Some("x86_64".into()),
        toolchain_fingerprint: Some(check_toolchain_identity().into()),
        verdict_environment_hash: Some(environment.clone()),
        stop: None,
        build_jobs: None,
        unrecorded_cache_checkpoint: None,
        profile_refusal: None,
        withheld_login_provider: None,
        build_job_processes: None,
        operator_environment: None,
    };
    let mut metadata = orch.fleet.execution_meta_for_test();
    // Executors leave authenticated identity stamping to the runner link.
    metadata.executor_id.clear();
    metadata.executor_device_id.clear();
    metadata.executor_connection_generation = 1;
    metadata.environment_fingerprint = "remote-environment".into();
    metadata.verdict_platform = Some("linux".into());
    metadata.verdict_arch = Some("x86_64".into());
    metadata.toolchain_fingerprint = Some(check_toolchain_identity().into());
    metadata.verdict_environment_hash = Some(environment);
    cairn_fleet::execution_lifetime::UnboundResult {
        executor_id: REMOTE.into(),
        machine: REMOTE.into(),
        request_id: REQUEST.into(),
        attempt_id: ATTEMPT.into(),
        outcome: CellOutcome::Completed {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            exit_code: Some(0),
            output: serde_json::to_string(&[item]).unwrap(),
            timed_out: false,
            metadata,
            mutation_delta: None,
            sandbox_denials: vec![],
            tracked_modifications: None,
            node_scratch: None,
        },
    }
}

fn contract(orch: &Orchestrator, home: &Path) -> CheckContractSnapshot {
    let configured: CheckCommand = serde_yaml::from_str("command: echo smoke\n").unwrap();
    CheckContractSnapshot {
        context: ManualCheckCacheContext {
            project_id: "project-a".into(),
            project_key: "PA".into(),
            job_id: "main:project-a".into(),
            commit_sha: "original-commit".into(),
            tree_hash: "original-tree".into(),
            input_hash: "original-input".into(),
            cacheable: true,
            entry: None,
        },
        sealed_coordinate: crate::execution::cache::SealedCheckCoordinate::new(
            "original-commit",
            cairn_config::project_source::ConfigRevision::InTreeCommit("original-commit".into()),
            "original-tree",
            "original-input",
        ),
        repository_path: home.to_string_lossy().into_owned(),
        change: BaseRelativeChange {
            jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
            repository: home.to_path_buf(),
            base: "original-base".into(),
            head: "original-commit".into(),
            target: "main".into(),
            changed: vec![],
            base_entries: None,
            base_findings: None,
        },
        governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
            "original-commit".into(),
        ),
        workspace_policy: None,
        sealed_workspace_check: None,
        configured_check: configured,
        placement: EffectiveCheckPlacement {
            selector: None,
            verdict_platforms: vec!["linux".into()],
            executor_name: None,
            explicit_name_override: false,
            note: None,
        },
        plan: CheckPlan {
            workspace_inputs_reusable: true,
            name: "smoke".into(),
            applies: true,
            command: "echo smoke".into(),
            scope: CheckScope::Full,
            resource_class: crate::config::project_settings::CheckResourceClass::Shared,
            verdict_environment_names: vec![],
            verdict_executor_ids: None,
            config_error: None,
            verdict_platforms: vec!["linux".into()],
            reuse_refusal: None,
            verdict_runtime: vec![],
            memory_class: Default::default(),
        },
        related: None,
        timeout_ms: 1000,
        capture: None,
        project_caches: None,
    }
}

fn producer() -> CheckRunProducer {
    CheckRunProducer {
        identity: CheckProducer::new(
            CheckConsumer::MainCadence,
            "main-cadence:project-a:smoke:linux",
        ),
        adopt: Some(AdoptedAttempt {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            executor_id: REMOTE.into(),
            item_index: 0,
            item_count: 1,
        }),
        tool_use_id: "main-cadence:project-a:smoke:linux".into(),
        node_kind: "main-check".into(),
        owner_job_id: None,
        seat: cairn_fleet::seat::CheckSeat::Cadence {
            purpose: cairn_fleet::purpose::PurposeKey::main_cadence("project-a", "smoke", "linux"),
            standing_from_unix_ms: 0,
        },
    }
}

pub(super) fn assert_no_release(frames: &mut mpsc::UnboundedReceiver<ExecutorMessage>) {
    while let Ok(frame) = frames.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::ResultAck { .. } | ExecutorMessage::Cancel { .. }
            ),
            "retained attempt released before a durable decision: {frame:?}"
        );
    }
}

pub(super) async fn project_db(home: &Path) -> Arc<LocalDb> {
    let db = Arc::new(
        LocalDb::open_migrated_for_test(home.join("project.db"))
            .await
            .unwrap(),
    );
    db.execute(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
        VALUES('project-a','default','A','PA','/fixture',1,1)",
        (),
    )
    .await
    .unwrap();
    db
}

async fn adopted_result_is_recorded_before_ack(state: &str) {
    let home = tempfile::tempdir().unwrap();
    let orch = runner(home.path(), &claim(state, "main_cadence")).await;
    let mut frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    let retained = result(&orch);

    // The remote resend arrives while the project's recorder database is not open.
    assert!(!home.path().join("project.db").exists());
    orch.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome.clone(),
        },
    );
    assert_eq!(adopt(&orch, retained).await, Adoption::HeldForCheckLane);
    // Executors resend retained results before their opening account. An empty
    // account must not turn the already-held result into lost work.
    orch.fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    assert_no_release(&mut frames);

    let db = project_db(home.path()).await;
    let observed = Arc::new(AtomicUsize::new(0));
    let probe_count = observed.clone();
    let probe_db = db.clone();
    let local = orch.db.local.clone();
    orch.fleet
        .set_result_ack_probe_for_test(Arc::new(move |request, attempt| {
            assert_eq!((request, attempt), (REQUEST, ATTEMPT));
            // This runs synchronously BEFORE the frame is sent. A separate checkout
            // cannot see the writer's uncommitted row, unlike checking after recv().
            let (observations, cached, settled) =
                cairn_core_base::storage::run_db_blocking(|| async {
                    let observations = probe_db.query_opt(
                "SELECT COUNT(*) FROM check_result_observations WHERE project_id='project-a'
                 AND commit_sha='original-commit' AND check_name='smoke' AND verdict='passed'
                 AND executor_id='retained-check-remote'
                 AND executor_device_id='device-retained-check-remote'",
                (), |row| row.i64(0)).await.map_err(|e| e.to_string())?.unwrap();
                    let cached = probe_db
                        .query_opt(
                            "SELECT COUNT(*) FROM check_result_cache WHERE project_id='project-a'
                 AND input_hash='original-input' AND check_name='smoke' AND passed=1",
                            (),
                            |row| row.i64(0),
                        )
                        .await
                        .map_err(|e| e.to_string())?
                        .unwrap();
                    let settled = claims::lookup(&local, REQUEST, ATTEMPT)
                        .await
                        .map_err(|e| e.to_string())?
                        .unwrap();
                    Ok((observations, cached, settled))
                })
                .unwrap();
            assert_eq!(
                observations, 1,
                "the observation must commit before ResultAck"
            );
            assert_eq!(cached, 1, "the verdict cache must commit before ResultAck");
            assert_eq!(settled.state, "recorded");
            assert!(settled.observation_id.is_some());
            probe_count.fetch_add(1, Ordering::SeqCst);
        }));
    let outcome = execute_check_contract(
        &orch,
        db.clone(),
        contract(&orch, home.path()),
        producer(),
        true,
        Arc::new(|_| {}),
    )
    .await
    .unwrap();
    assert!(outcome.observation_id.is_some(), "{outcome:?}");
    assert_no_release(&mut frames);
    let pending = claims::waiters(&orch.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap();
    assert_eq!(pending[0].state, "recorded");
    orch.fleet
        .deliver_check_waiter(&pending[0], outcome.observation_id.as_deref().unwrap())
        .await
        .unwrap();
    assert_eq!(observed.load(Ordering::SeqCst), 1);
    let mut ack_count = 0;
    while let Ok(frame) = frames.try_recv() {
        match frame {
            ExecutorMessage::ResultAck {
                request_id,
                attempt_id,
            } => {
                assert_eq!(
                    (request_id.as_str(), attempt_id.as_str()),
                    (REQUEST, ATTEMPT)
                );
                ack_count += 1;
            }
            ExecutorMessage::Offer { .. }
            | ExecutorMessage::Granted { .. }
            | ExecutorMessage::Cancel { .. } => {
                panic!("adopting must not dispatch or cancel: {frame:?}")
            }
            _ => {}
        }
    }
    assert_eq!(ack_count, 1);
}

#[tokio::test]
async fn retained_check_before_project_open_records_row_and_cache_before_ack_frame() {
    adopted_result_is_recorded_before_ack("awaiting_adoption").await;
}

#[tokio::test]
async fn abrupt_running_claim_uses_the_same_held_result_recorder_and_ack_order() {
    adopted_result_is_recorded_before_ack("running").await;
}

#[tokio::test]
async fn noncadence_stray_result_commits_loss_before_ack_frame() {
    let home = tempfile::tempdir().unwrap();
    let orch = runner(home.path(), &claim("cancelled", "turn_end")).await;
    let mut frames = orch.fleet.attach_reported_machine_for_test(REMOTE, &[]);
    let local = orch.db.local.clone();
    let probes = Arc::new(AtomicUsize::new(0));
    let seen = probes.clone();
    orch.fleet
        .set_result_ack_probe_for_test(Arc::new(move |request, attempt| {
            let claim = cairn_core_base::storage::run_db_blocking(|| async {
                claims::lookup(&local, request, attempt)
                    .await
                    .map_err(|e| e.to_string())
            })
            .unwrap()
            .unwrap();
            assert_eq!(claim.state, "lost");
            seen.fetch_add(1, Ordering::SeqCst);
        }));
    assert_eq!(adopt(&orch, result(&orch)).await, Adoption::Unclaimed);
    assert_eq!(probes.load(Ordering::SeqCst), 1);
    assert!(matches!(
        frames.try_recv(),
        Ok(ExecutorMessage::ResultAck { .. })
    ));
    assert_no_release(&mut frames);
}

#[tokio::test]
async fn unreadable_claim_store_is_undecided_and_sends_no_ack() {
    let home = tempfile::tempdir().unwrap();
    let orch = runner(home.path(), &claim("running", "main_cadence")).await;
    let mut frames = orch.fleet.attach_reported_machine_for_test(REMOTE, &[]);
    // Schema sabotage is confined to this test's disposable database.
    orch.db
        .local
        .execute(
            "ALTER TABLE check_lane_adoptions RENAME TO unavailable_claims",
            (),
        )
        .await
        .unwrap();
    assert_eq!(adopt(&orch, result(&orch)).await, Adoption::Undecided);
    assert_no_release(&mut frames);
}

#[tokio::test]
#[serial_test::serial(smoke_recording_retries)]
async fn replay_after_observation_commit_before_claim_commit_reuses_the_original_observation() {
    let home = tempfile::tempdir().unwrap();
    let handle = uuid::Uuid::new_v4().to_string();
    let original_stream = format!("manual-check:original-run:handle={handle}:0");
    let mut physical = claim("running", "main_cadence");
    physical.recording_plans = vec![recording_plan(
        "smoke",
        "original-input",
        "main:project-a",
        &original_stream,
        &CheckProducer {
            consumer: CheckConsumer::Requested,
            consumer_ref: handle.clone(),
            request_id: Some(handle.clone()),
        },
    )];
    let orch = runner(home.path(), &physical).await;
    let mut frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    let retained = result(&orch);
    orch.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome,
        },
    );
    orch.fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    let db = project_db(home.path()).await;
    db.execute(
        "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms) VALUES(?1,'project-a',1,'smoke','requested','test','review_check','queued',1,1)",
        (handle.clone(),),
    )
    .await
    .unwrap();
    let claim_hold = HeldConflict::hold(&orch.db.local, 1).await;
    orch.db
        .local
        .execute_script(
            "CREATE TRIGGER fail_claim_commit BEFORE UPDATE OF state ON check_lane_adoption_waiters
         WHEN NEW.state='recorded' BEGIN
         UPDATE fixture_conflict SET n = n + 1 WHERE id = 1; END;",
        )
        .await
        .unwrap();
    let (_retry_guard, mut retries) =
        observe_retry(format!("remote-check:{REQUEST}:{ATTEMPT}:smoke"));
    let first_orch = orch.clone();
    let first_db = db.clone();
    let first_contract = contract(&orch, home.path());
    let first = cairn_common::task::spawn(async move {
        execute_check_contract(
            &first_orch,
            first_db,
            first_contract,
            producer(),
            true,
            Arc::new(|_| {}),
        )
        .await
    });
    let failure = tokio::time::timeout(std::time::Duration::from_secs(20), retries.recv())
        .await
        .expect("the waiter commit must actually be rejected after observation commit")
        .expect("the retry listener stays installed");
    assert!(failure.contains("Write-write conflict"), "{failure}");
    assert!(
        !first.is_finished(),
        "persistence failures must retain the recorder for retry"
    );
    assert_no_release(&mut frames);
    let original_id = db
        .query_opt_text(
            "SELECT id FROM check_result_observations WHERE check_name='smoke'",
            (),
        )
        .await
        .unwrap()
        .expect("the recorder committed before the claim failure");
    let receipt = db
        .query_opt_text(
            "SELECT observation_id FROM check_requests WHERE id=?1",
            (handle.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(receipt.as_deref(), Some(original_id.as_str()));
    db.execute(
        "UPDATE check_requests SET outcome_json='{}' WHERE id=?1",
        (handle.clone(),),
    )
    .await
    .unwrap();
    let persisted = claims::lookup(&orch.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(persisted.state, "recorded");
    first.abort();
    assert!(
        first.await.unwrap_err().is_cancelled(),
        "the first recorder is killed at the crash window"
    );
    assert_no_release(&mut frames);

    let local = orch.db.local.clone();
    claim_hold.release().await;
    local
        .execute("DROP TRIGGER fail_claim_commit", ())
        .await
        .unwrap();
    // A fresh fleet must discover the unfinished claim, not an in-memory waiter
    // or a cache-only short circuit from the previous recorder.
    let restarted_home = home.path().join("restarted");
    std::fs::create_dir_all(&restarted_home).unwrap();
    let restarted = boot(&restarted_home, local).await;
    let mut restarted_frames = restarted.fleet.attach_unreported_machine_for_test(REMOTE);
    restarted.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: result(&restarted).outcome,
        },
    );
    restarted
        .fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    assert_no_release(&mut restarted_frames);
    let probe_db = db.clone();
    let ack_count = Arc::new(AtomicUsize::new(0));
    let ack_seen = ack_count.clone();
    restarted
        .fleet
        .set_result_ack_probe_for_test(Arc::new(move |_, _| {
            let count = cairn_core_base::storage::run_db_blocking(|| async {
                probe_db
                    .query_opt(
                        "SELECT COUNT(*) FROM check_result_observations",
                        (),
                        |row| row.i64(0),
                    )
                    .await
                    .map_err(|error| error.to_string())
            })
            .unwrap()
            .unwrap();
            assert_eq!(
                count, 1,
                "replay must not append a second immutable observation"
            );
            ack_seen.fetch_add(1, Ordering::SeqCst);
        }));
    // Replay the frozen original producer, including its settled receipt,
    // rather than substituting the current cadence caller's stream.
    let replay = execute_adopted_check_item(&restarted, db.clone(), &persisted, 0)
        .await
        .unwrap();
    assert_eq!(replay.observation_id.as_deref(), Some(original_id.as_str()));
    let receipt = db
        .query_opt(
            "SELECT observation_id,outcome_json FROM check_requests WHERE id=?1",
            (handle,),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        receipt,
        (original_id.clone(), "{}".into()),
        "replay must preserve the settled original receipt"
    );
    assert_no_release(&mut restarted_frames);
    let pending = claims::waiters(&restarted.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap();
    restarted
        .fleet
        .deliver_check_waiter(&pending[0], &original_id)
        .await
        .unwrap();
    assert_eq!(ack_count.load(Ordering::SeqCst), 1);
}

/// What each check request's adopt driver does once its item is recorded:
/// deliver its waiter. The batch tests run the cadence adopter alone, so this
/// stands in for the request drivers they do not start.
async fn deliver_recorded_request_waiters(orch: Orchestrator, local: Arc<LocalDb>) {
    loop {
        if let Ok(waiters) = claims::waiters(&local, REQUEST, ATTEMPT).await {
            for waiter in waiters
                .iter()
                .filter(|w| w.consumer == "requested" && w.state == "recorded")
            {
                if let Some(observation) = waiter.observation_id.clone() {
                    let _ = orch.fleet.deliver_check_waiter(waiter, &observation).await;
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// A runner restarted with one check request whose lane an earlier runner
/// granted on `REMOTE`: the request row is `running` and names that fleet
/// request, and the claim's one waiter is the request.
async fn requested_lane(home: &Path) -> (Orchestrator, String) {
    durable_lane(home, CheckConsumer::Requested).await
}

async fn durable_lane(home: &Path, consumer: CheckConsumer) -> (Orchestrator, String) {
    durable_lane_recording_for(home, consumer, None).await
}

/// [`durable_lane`], whose physical recording contract names `recorded_for`
/// as its producer's handle instead of the request now driving it.
async fn durable_lane_recording_for(
    home: &Path,
    consumer: CheckConsumer,
    recorded_for: Option<&str>,
) -> (Orchestrator, String) {
    seeded_lane(home, consumer, recorded_for, "running", |_| {}).await
}

/// [`durable_lane_recording_for`], with the request row already in
/// `request_state` and the physical claim shaped by `edit` before boot.
async fn seeded_lane(
    home: &Path,
    consumer: CheckConsumer,
    recorded_for: Option<&str>,
    request_state: &str,
    edit: impl FnOnce(&mut claims::Claim),
) -> (Orchestrator, String) {
    let local = Arc::new(
        LocalDb::open_migrated_for_test(home.join("runner.db"))
            .await
            .unwrap(),
    );
    local
        .execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('project-a','default','A','PA','/fixture',1,1)",
            (),
        )
        .await
        .unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let recorded_for = recorded_for.map_or_else(|| id.clone(), str::to_string);
    let mut physical = claim("running", consumer.as_str());
    physical.consumer_ref = id.clone();
    physical.recording_plans = vec![recording_plan(
        "smoke",
        "original-input",
        "job-a",
        &format!("manual-check:job-a:handle={recorded_for}:smoke"),
        &CheckProducer {
            consumer,
            consumer_ref: recorded_for.clone(),
            request_id: Some(recorded_for.clone()),
        },
    )];
    edit(&mut physical);
    let sealed_input = physical.input_hashes[0].clone();
    let mut consumer_waiter = waiter(&physical);
    consumer_waiter.state = "running".into();
    claims::insert_grant(&local, &physical, &[consumer_waiter])
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO check_requests(id,project_id,suite,subject_job_id,consumer,requester_ref,requester_job_id,
                priority,state,request_id,executor,input_hash,accepted_at_ms,state_since_ms,updated_ms)
             VALUES(?1,'project-a','smoke','job-a',?4,'cairn://p/PA/1/1/builder','job-a',
                'review_check',?5,?2,?3,?6,1,1,1)",
            (id.clone(), REQUEST.to_string(), REMOTE.to_string(),consumer.as_str().to_string(), request_state.to_string(), sealed_input),
        )
        .await
        .unwrap();
    if consumer == CheckConsumer::Write {
        crate::execution::checks::requests::install_granted_write_for_test(&local, &id, &physical)
            .await;
    }
    (boot(home, local).await, id)
}

async fn request_row(
    orch: &Orchestrator,
    id: &str,
) -> crate::execution::checks::requests::CheckRequestRow {
    crate::execution::checks::requests::load_request(&orch.db.local, "project-a", id)
        .await
        .unwrap()
        .unwrap()
}

async fn until_settled(orch: &Orchestrator, id: &str) {
    use crate::execution::checks::requests;
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let mut settled = requests::subscribe_settlements();
            if !request_row(orch, id).await.is_open() {
                return;
            }
            let _ = tokio::time::timeout(std::time::Duration::from_millis(200), settled.changed())
                .await;
        }
    })
    .await
    .expect("the request settles");
}

/// A restart alone is not death evidence. A request whose granted lane has
/// not been heard from since stays `running`, owned for adoption rather than
/// cancelled, and says what it is waiting to learn.
#[tokio::test]
async fn a_granted_request_with_no_evidence_stays_running_and_says_what_it_waits_for() {
    for consumer in [CheckConsumer::Requested, CheckConsumer::Write] {
        a_granted_request_with_no_evidence_stays_running_and_says_what_it_waits_for_for(consumer)
            .await;
    }
}

async fn a_granted_request_with_no_evidence_stays_running_and_says_what_it_waits_for_for(
    consumer: CheckConsumer,
) {
    let home = tempfile::tempdir().unwrap();
    let (orch, id) = durable_lane(home.path(), consumer).await;
    assert_eq!(
        orch.fleet
            .adoption_owner(&(REQUEST.to_string(), ATTEMPT.to_string())),
        Some(crate::fleet::AdoptionOwner::CheckRequest)
    );
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let row = request_row(&orch, &id).await;
    assert_eq!(row.state, "running");
    let waiting = row.waiting_to_learn.clone().unwrap();
    assert_eq!(
        crate::execution::checks::requests::standing(&row),
        waiting,
        "every surface says the same thing"
    );
    let claim = claims::lookup(&orch.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(
        claim.state, "cancelled",
        "a restart cancelled a requested lane"
    );
}

/// A runner that shuts down while an adopted request's lane is still running
/// leaves the request open and `running` for the next runner to adopt again.
/// It is not settled, and its lane is not cancelled.
#[tokio::test]
async fn a_runner_shutting_down_leaves_an_adopted_request_running_for_the_next() {
    use crate::execution::checks::requests;
    let home = tempfile::tempdir().unwrap();
    let (orch, id) = requested_lane(home.path()).await;
    let _frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    requests::rearm_at_boot(&orch).await;
    assert!(
        requests::driving_for_test(&id),
        "the request re-bound to its lane"
    );
    orch.fleet.begin_runner_shutdown();
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        while requests::driving_for_test(&id) {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the driver returns when its runner shuts down");
    let row = request_row(&orch, &id).await;
    assert_eq!(row.state, "running", "{:?}", row.evidence);
    assert!(
        row.outcome_json.is_none(),
        "a left-running lane was settled"
    );
    row.waiting_to_learn.unwrap();
    let claim = claims::lookup(&orch.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(claim.state, "cancelled");
}

/// The machine's first report after the restart omits the item: that is
/// death evidence, and the request settles `lost` naming the machine and its
/// last sign of life. It is never a pass.
#[tokio::test]
async fn a_granted_request_whose_machine_reports_it_gone_settles_lost() {
    for consumer in [CheckConsumer::Requested, CheckConsumer::Write] {
        a_granted_request_whose_machine_reports_it_gone_settles_lost_for(consumer).await;
    }
}

async fn a_granted_request_whose_machine_reports_it_gone_settles_lost_for(consumer: CheckConsumer) {
    let home = tempfile::tempdir().unwrap();
    let (orch, id) = durable_lane(home.path(), consumer).await;
    let _frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    orch.fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    until_settled(&orch, &id).await;
    let row = request_row(&orch, &id).await;
    assert_eq!(row.state, "lost");
    row.evidence.unwrap();
    let outcome: serde_json::Value = serde_json::from_str(&row.outcome_json.unwrap()).unwrap();
    assert_eq!(outcome["state"], "lost");
}

/// The machine resends the result it retained across the restart: the request
/// adopts it, records exactly one observation, and settles `recorded`.
#[tokio::test]
async fn a_granted_request_adopts_its_retained_result_and_records_once() {
    for consumer in [CheckConsumer::Requested, CheckConsumer::Write] {
        a_granted_request_adopts_its_retained_result_and_records_once_for(consumer).await;
    }
}

async fn a_granted_request_adopts_its_retained_result_and_records_once_for(
    consumer: CheckConsumer,
) {
    let home = tempfile::tempdir().unwrap();
    let (orch, id) = durable_lane(home.path(), consumer).await;
    let mut frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    let retained = result(&orch);
    orch.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome.clone(),
        },
    );
    assert_eq!(adopt(&orch, retained).await, Adoption::HeldForCheckLane);
    orch.fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    until_settled(&orch, &id).await;
    let row = request_row(&orch, &id).await;
    assert_eq!(row.state, "recorded", "{:?}", row.evidence);
    let observations = orch
        .db
        .local
        .query_opt(
            "SELECT COUNT(*) FROM check_result_observations WHERE check_name='smoke'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observations, 1);
    assert!(row.observation_id.is_some());
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        take_frames_contain_ack(&mut frames),
        "the delivered request releases the retained result"
    );
}

/// The live write request adopting a lane whose recording contract still
/// names a handle retention has since deleted: the evidence records
/// unattached on the first attempt, the live request settles with it, and the
/// retained result is released. Nothing is retried.
#[tokio::test]
#[serial_test::serial(smoke_recording_retries)]
async fn a_retained_result_naming_a_retired_handle_records_unattached_without_retrying() {
    let home = tempfile::tempdir().unwrap();
    let (orch, id) =
        durable_lane_recording_for(home.path(), CheckConsumer::Write, Some("retired-handle")).await;
    let (_retry_guard, mut retries) =
        observe_retry(format!("remote-check:{REQUEST}:{ATTEMPT}:smoke"));
    let mut frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    let retained = result(&orch);
    orch.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome.clone(),
        },
    );
    assert_eq!(adopt(&orch, retained).await, Adoption::HeldForCheckLane);
    orch.fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    until_settled(&orch, &id).await;
    let row = request_row(&orch, &id).await;
    assert_eq!(row.state, "recorded", "{:?}", row.evidence);
    assert_eq!(
        row.observation_id.as_deref(),
        Some(format!("remote-check:{REQUEST}:{ATTEMPT}:smoke").as_str())
    );
    assert!(
        retries.try_recv().is_err(),
        "a retired handle is an outcome, not a retry"
    );
    assert!(orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM check_requests WHERE id='retired-handle'",
            ()
        )
        .await
        .unwrap()
        .is_none());
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        take_frames_contain_ack(&mut frames),
        "the settled request releases the retained result"
    );
}

/// A recording the recorder itself refuses (its id already names different
/// immutable evidence, or the store rejects the write outright, whether the
/// observation's own write or the claim settlement after it) can never
/// succeed. It is not retried: the claim settles `lost` naming the refusal,
/// and the request answers with that loss, never with a verdict.
#[tokio::test]
#[serial_test::serial(smoke_recording_retries)]
async fn a_refused_recording_settles_the_request_lost_without_retrying() {
    for fault in [
        Refusal::ConflictingObservation,
        Refusal::StoreRefusesObservation,
        Refusal::StoreRefusesClaimSettlement,
    ] {
        for consumer in [CheckConsumer::Requested, CheckConsumer::Write] {
            a_refused_recording_settles_the_request_lost_without_retrying_for(consumer, fault)
                .await;
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Refusal {
    ConflictingObservation,
    StoreRefusesObservation,
    StoreRefusesClaimSettlement,
}

async fn a_refused_recording_settles_the_request_lost_without_retrying_for(
    consumer: CheckConsumer,
    fault: Refusal,
) {
    let home = tempfile::tempdir().unwrap();
    let (orch, id) = durable_lane(home.path(), consumer).await;
    let observation = format!("remote-check:{REQUEST}:{ATTEMPT}:smoke");
    let refusal = match fault {
        Refusal::ConflictingObservation => {
            let mut conflicting = reusable_smoke_observation("conflicting-input", "env".into());
            conflicting.id = observation.clone();
            conflicting.project_id = "project-a".into();
            record_fresh_check_observation(orch.db.local.clone(), conflicting).unwrap();
            "already exists with different immutable fields"
        }
        Refusal::StoreRefusesObservation => {
            orch.db
                .local
                .execute_script(
                    "CREATE TRIGGER refuse_observation BEFORE INSERT ON check_result_observations
                     BEGIN SELECT RAISE(ABORT,'fixture store refuses the observation'); END;",
                )
                .await
                .unwrap();
            "fixture store refuses the observation"
        }
        Refusal::StoreRefusesClaimSettlement => {
            orch.db
                .local
                .execute_script(
                    "CREATE TRIGGER refuse_settlement BEFORE UPDATE OF state ON check_lane_adoption_waiters
                     WHEN NEW.state='recorded'
                     BEGIN SELECT RAISE(ABORT,'fixture store refuses claim settlement'); END;",
                )
                .await
                .unwrap();
            "fixture store refuses claim settlement"
        }
    };
    let (_retry_guard, mut retries) = observe_retry(observation.clone());
    let _frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    let retained = result(&orch);
    orch.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome.clone(),
        },
    );
    assert_eq!(adopt(&orch, retained).await, Adoption::HeldForCheckLane);
    orch.fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    until_settled(&orch, &id).await;
    let row = request_row(&orch, &id).await;
    assert_eq!(
        row.state, "lost",
        "{consumer:?} {fault:?}: {:?}",
        row.evidence
    );
    assert!(
        row.evidence
            .as_deref()
            .is_some_and(|evidence| evidence.contains(refusal)),
        "{consumer:?} {fault:?}: {:?}",
        row.evidence
    );
    let outcome: serde_json::Value = serde_json::from_str(&row.outcome_json.unwrap()).unwrap();
    assert_eq!(
        outcome["state"], "lost",
        "{consumer:?} {fault:?}: no verdict, never pass or fail"
    );
    let claim = claims::lookup(&orch.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(claim.state, "lost");
    assert!(
        retries.try_recv().is_err(),
        "{consumer:?} {fault:?}: a refusal is not retried"
    );
    // Once the claim is lost, the executor's next resend of the result is
    // acknowledged and dropped.
    assert_eq!(adopt(&orch, result(&orch)).await, Adoption::Unclaimed);
}

/// The machine's retained result for `REQUEST`, as its link resends it.
fn resend(orch: &Orchestrator) {
    orch.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: result(orch).outcome,
        },
    );
}

/// Waits for the physical claim to leave every state that still holds the
/// machine's result, and returns it.
async fn until_claim_released(orch: &Orchestrator) -> claims::Claim {
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let claim = claims::lookup(&orch.db.local, REQUEST, ATTEMPT)
                .await
                .unwrap()
                .unwrap();
            if !matches!(
                claim.state.as_str(),
                "running" | "joined" | "awaiting_adoption"
            ) {
                return claim;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the claim is released")
}

/// The fleet incident: an adopted lane whose request settled `failed` days
/// ago, with its waiter left `running`. Rearming reads only open requests, so
/// nothing would ever bind the lane, and the machine's resent result would sit
/// held without a `ResultAck`, keeping its granted attempt (and its self-update)
/// pinned forever. Boot withdraws the orphaned waiter whichever way the resend
/// races it, and the result is recorded unowned and acknowledged.
#[tokio::test]
#[serial_test::serial(smoke_recording_retries)]
async fn a_lane_whose_request_already_settled_is_released_at_boot() {
    for consumer in [CheckConsumer::Requested, CheckConsumer::Write] {
        for result_first in [true, false] {
            a_lane_whose_request_already_settled_is_released_at_boot_for(consumer, result_first)
                .await;
        }
    }
}

async fn a_lane_whose_request_already_settled_is_released_at_boot_for(
    consumer: CheckConsumer,
    result_first: bool,
) {
    let home = tempfile::tempdir().unwrap();
    let (orch, id) = seeded_lane(home.path(), consumer, None, "failed", |physical| {
        physical.state = "joined".into();
    })
    .await;
    crate::runs::batches::adopted::start(&orch);
    let key = (REQUEST.to_string(), ATTEMPT.to_string());
    assert_eq!(
        orch.fleet.adoption_owner(&key),
        Some(crate::fleet::AdoptionOwner::CheckRequest),
        "the reloaded waiter still claims the lane"
    );
    let mut frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    if result_first {
        resend(&orch);
        orch.fleet
            .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    }
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    assert_eq!(orch.fleet.adoption_owner(&key), None, "{consumer:?}");
    if !result_first {
        resend(&orch);
    }
    let released = until_claim_released(&orch).await;
    assert_eq!(
        released.state, "recorded",
        "{consumer:?} result_first={result_first}: {:?}",
        released.evidence
    );
    let waiters = claims::waiters(&orch.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap();
    assert_eq!(waiters[0].state, "cancelled");
    assert!(waiters[0]
        .evidence
        .as_deref()
        .is_some_and(|evidence| evidence.contains("already settled failed")));
    let row = request_row(&orch, &id).await;
    assert_eq!(
        row.state, "failed",
        "a settled request is never re-answered"
    );
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        take_frames_contain_ack(&mut frames),
        "{consumer:?} result_first={result_first}: the retained result is acknowledged"
    );
}

/// An adopted request whose recording fails without the fleet settling its
/// lane (here, a recording contract that disagrees with its grant, standing in
/// for an observation write that exhausts its retries) settles `failed`. It
/// withdraws its waiter as it does, so the held result is not stranded: the
/// lane settles and the machine is acknowledged. A `write` request re-arms
/// through its planned continuation, which withdraws on its own.
#[tokio::test]
#[serial_test::serial(smoke_recording_retries)]
async fn an_adopted_request_that_fails_to_record_releases_its_lane() {
    let home = tempfile::tempdir().unwrap();
    let (orch, id) = seeded_lane(
        home.path(),
        CheckConsumer::Requested,
        None,
        "running",
        |physical| physical.input_hashes = vec!["drifted-input".into()],
    )
    .await;
    crate::runs::batches::adopted::start(&orch);
    let mut frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    resend(&orch);
    orch.fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    until_settled(&orch, &id).await;
    let row = request_row(&orch, &id).await;
    assert_eq!(row.state, "failed", "{:?}", row.evidence);
    let released = until_claim_released(&orch).await;
    assert_eq!(released.state, "lost", "{:?}", released.evidence);
    let waiters = claims::waiters(&orch.db.local, REQUEST, ATTEMPT)
        .await
        .unwrap();
    assert_ne!(waiters[0].state, "running");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        take_frames_contain_ack(&mut frames),
        "the retained result is acknowledged"
    );
}

/// The incident's boot: a `write` claim still open on its machine, whose
/// request was settled and then deleted by retention, so no request row
/// remains and its one consumer was cancelled. Nothing adopts it, yet the run
/// completed at sealed coordinates. The resent result is recorded from the
/// claim's own recording contract, unattached to the retired handle and
/// without filing any request; the claim finishes, and the result is
/// acknowledged exactly once.
#[tokio::test]
#[serial_test::serial(smoke_recording_retries)]
async fn a_retained_result_with_no_consumer_left_is_recorded_unattached_and_acknowledged_once() {
    let home = tempfile::tempdir().unwrap();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(home.path().join("runner.db"))
            .await
            .unwrap(),
    );
    local
        .execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('project-a','default','A','PA','/fixture',1,1)",
            (),
        )
        .await
        .unwrap();
    let retired = CheckProducer {
        consumer: CheckConsumer::Write,
        consumer_ref: "retired-handle".into(),
        request_id: Some("retired-handle".into()),
    };
    let mut physical = claim("joined", "write");
    physical.consumer_ref = "retired-handle".into();
    physical.recording_plans = vec![recording_plan(
        "smoke",
        "original-input",
        "job-a",
        "manual-check:job-a:handle=retired-handle:smoke",
        &retired,
    )];
    let mut consumer = waiter(&physical);
    consumer.state = "cancelled".into();
    consumer.evidence = Some("branch_retired (issue_merged)".into());
    claims::insert_grant(&local, &physical, &[consumer])
        .await
        .unwrap();
    let orch = boot(home.path(), local.clone()).await;
    let observation = format!("remote-check:{REQUEST}:{ATTEMPT}:smoke");
    let (_retry_guard, mut retries) = observe_retry(observation.clone());
    let mut frames = orch.fleet.attach_unreported_machine_for_test(REMOTE);
    let retained = result(&orch);
    orch.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome.clone(),
        },
    );
    assert_eq!(adopt(&orch, retained).await, Adoption::HeldForCheckLane);
    crate::execution::checks::requests::rearm_at_boot(&orch).await;
    let settled = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let claim = claims::lookup(&local, REQUEST, ATTEMPT)
                .await
                .unwrap()
                .unwrap();
            if claim.state != "joined" {
                break claim;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the unowned result is recorded and its claim finishes");
    assert_eq!(settled.state, "recorded", "{:?}", settled.evidence);
    assert_eq!(
        settled.observation_id.as_deref(),
        Some(observation.as_str())
    );
    assert_eq!(
        local
            .query_opt(
                "SELECT COUNT(*) FROM check_result_observations WHERE id=?1 AND verdict='passed'",
                (observation.clone(),),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
        Some(1),
        "the sealed run's evidence is kept"
    );
    assert_eq!(
        local
            .query_opt("SELECT COUNT(*) FROM check_requests", (), |row| row.i64(0))
            .await
            .unwrap(),
        Some(0),
        "no request is filed for a retired consumer"
    );
    let waiter = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
    assert_eq!(waiter[0].state, "cancelled");
    assert_eq!(
        waiter[0].observation_id.as_deref(),
        Some(observation.as_str())
    );
    assert!(retries.try_recv().is_err(), "nothing is retried");
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut acks = 0;
    while let Ok(frame) = frames.try_recv() {
        match frame {
            ExecutorMessage::ResultAck { .. } => acks += 1,
            ExecutorMessage::Cancel { .. } => {
                panic!("a recorded result is acknowledged, not cancelled")
            }
            _ => {}
        }
    }
    assert_eq!(acks, 1, "the retained result is acknowledged exactly once");
}

fn recording_plan(
    name: &str,
    input: &str,
    job: &str,
    stream: &str,
    producer: &CheckProducer,
) -> serde_json::Value {
    let plan = CheckPlan {
        workspace_inputs_reusable: true,
        name: name.into(),
        applies: true,
        command: format!("echo {name}"),
        scope: CheckScope::Full,
        resource_class: crate::config::project_settings::CheckResourceClass::Shared,
        verdict_environment_names: vec![],
        verdict_executor_ids: None,
        config_error: None,
        verdict_platforms: vec!["linux".into()],
        reuse_refusal: None,
        verdict_runtime: vec![],
        memory_class: Default::default(),
    };
    let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
        "original-commit",
        cairn_config::project_source::ConfigRevision::InTreeCommit("original-commit".into()),
        "original-tree",
        input,
    );
    serde_json::to_value(CheckAdoptionRecordingPlan::new(
        &plan,
        &coordinate,
        job,
        stream,
        &[],
        producer,
    ))
    .unwrap()
}

pub(super) fn batch_item(
    name: &str,
    input: &str,
    stream: &str,
) -> crate::fleet::PureVerdictBatchItem {
    use cairn_common::executor_protocol::{ProcessBatchExecution, ProcessBatchItem};
    crate::fleet::PureVerdictBatchItem {
        manual_request_id: None,
        result_identity: cairn_domain::CheckResultIdentity::new("p", name, input),
        process: ProcessBatchItem {
            files: Vec::new(),
            stop_grace_ms: None,
            stated_admission: None,
            header: name.into(),
            stream_id: stream.into(),
            execution: ProcessBatchExecution::NativeShell,
            program: String::new(),
            args: vec![format!("echo {name}")],
            env: vec![],
            stdin: None,
            timeout_ms: 1000,
            command_resource_identity: None,
            verdict_environment_names: vec![],
            silence_bound_ms: 0,
            sandbox_mode: None,
            environment: Default::default(),
        },
    }
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn cadence_joining_a_manual_grant_survives_restart_and_acks_after_every_disposition() {
    shared_manual_grant(false, false, false, false, false).await;
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_rejected_observation_retains_the_grant_until_the_store_recovers() {
    shared_manual_grant(true, false, false, false, false).await;
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_withdrawn_cadence_consumer_stays_terminal_while_its_active_sibling_is_adopted() {
    shared_manual_grant(false, true, false, false, false).await;
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn cadence_adoption_hash_mismatch_commits_loss_before_releasing_retained_result() {
    shared_manual_grant(false, false, true, false, false).await;
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_manual_consumer_withdrawn_before_result_keeps_its_cancelled_receipt_when_cadence_adopts()
{
    shared_manual_grant(false, false, false, true, false).await;
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn cadence_adoption_delivered_receipt_retries_physical_commit_before_ack() {
    // The request consumers are withdrawn, so the cadence is the lane's last
    // live consumer and its delivery is the one that finalizes the lane.
    shared_manual_grant(false, false, false, true, true).await;
}

/// A manual check grant for `second`, joined by that suite's main cadence,
/// left running across a runner restart and then adopted from the retained
/// remote result.
async fn shared_manual_grant(
    reject_observation: bool,
    withdrawn_sibling: bool,
    hash_mismatch: bool,
    cancelled_manual: bool,
    reject_finalization: bool,
) {
    use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
    jj_bin().expect("this mandatory adoption regression requires the pinned jj tool");
    let home = tempfile::tempdir().unwrap();
    let repo = home.path().join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    init_project(&repo);
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(repo.join(".cairn/config.yaml"),
        "checks:\n  second:\n    command: echo second\n    executor: {os: linux}\n    verdictPlatforms: [linux]\n    mainCadence:\n      platforms: [linux]\n      notify: testing\n"
    ).unwrap();
    git(&repo, &["add", "-A"]);
    git(
        &repo,
        &["commit", "-q", "-m", "declare retained manual suite"],
    );
    let commit = git_stdout(&repo, &["rev-parse", "HEAD"]);
    let local = Arc::new(
        LocalDb::open_migrated_for_test(home.path().join("shared.db"))
            .await
            .unwrap(),
    );
    local
        .execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
        VALUES('p','default','P','P',?1,'main',1,1)",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
    crate::projects::library_trust::trust_for_test(&local, "p").await;
    local.execute_script(
        "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
           VALUES('testing','p','testing','active','none',1,1);
         INSERT INTO jobs(id,thread_id,project_id,node_name,uri_segment,status,created_at,updated_at)
           VALUES('testing-job','testing','p','thread','thread','idle',1,1);"
    ).await.unwrap();
    let orch = boot(home.path(), local.clone()).await;
    let mut frames = orch.fleet.attach_reported_machine_for_test(REMOTE, &[]);
    let contract = resolve_check_contract_at_commit(
        &orch,
        local.clone(),
        CheckRunTarget {
            job_id: "manual-job".into(),
            project_id: "p".into(),
            project_key: "P".into(),
            repository_path: repo.to_string_lossy().into_owned(),
            attribution_target: "main".into(),
            attribution_commit: None,
        },
        commit.clone(),
        "second",
        None,
        cairn_fleet::check_declaration::RequestedSelection::Full,
    )
    .await
    .expect("the original manual contract is resolved from the real sealed commit");
    let input = contract.context.input_hash.clone();
    let handle = uuid::Uuid::new_v4().to_string();
    let stream = format!("manual-check:run:handle={handle}:0");
    local
        .execute(
            "INSERT INTO check_requests(id,project_id,accepted_at_ms,suite,consumer,requester_ref,priority,state,state_since_ms,updated_ms) VALUES(?1,'p',1,'second','requested','test','review_check','queued',1,1)",
            (handle.clone(),),
        )
        .await
        .unwrap();
    let mut physical = claim("running", "requested");
    physical.project_id = "p".into();
    physical.commit_sha = commit.clone();
    physical.check_names = vec!["second".into()];
    physical.input_hashes = vec![input.clone()];
    physical.consumer_ref = handle.clone();
    physical.recording_plans = vec![serde_json::to_value(CheckAdoptionRecordingPlan::new(
        &contract.plan,
        &contract.sealed_coordinate,
        "manual-job",
        &stream,
        &[],
        &CheckProducer {
            consumer: CheckConsumer::Requested,
            consumer_ref: handle.clone(),
            request_id: Some(handle.clone()),
        },
    ))
    .unwrap()];
    orch.fleet
        .register_check_claim((REQUEST.into(), ATTEMPT.into()), physical);
    let request = |id: &str, attempt: &str, job: &str| {
        let mut request = orch.fleet.cell_request_for_test(id);
        request.attempt_id = attempt.into();
        request.base_commit = commit.clone();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: "p".into(),
        };
        request.pinned_executor_id = Some(REMOTE.into());
        request.placement_work_class = crate::fleet::PlacementWorkClass::ReviewChecks;
        request.requesting_job_id = Some(job.into());
        request.wait_horizon_unix_ms = u64::MAX;
        request
    };
    let manual_request = request(REQUEST, ATTEMPT, "manual-job");
    let mut manual_item = batch_item("second", &input, &stream);
    manual_item.manual_request_id = Some(handle.clone());
    manual_item.process.args = vec![contract.plan.command.clone()];
    let manual_orch = orch.clone();
    let mut manual = cairn_common::task::spawn(async move {
        manual_orch
            .fleet
            .submit_pure_verdict_check(
                &manual_orch,
                manual_request,
                manual_item,
                None,
                None,
                cairn_fleet::seat::CheckSeat::Ordinary,
            )
            .await
    });
    let entry_id = loop {
        if let ExecutorMessage::Offer { entry_id, .. } = next_submission_frame(
            &orch,
            &mut frames,
            &(REQUEST.into(), ATTEMPT.into()),
            "awaiting initial Offer",
            &mut manual,
        )
        .await
        {
            break entry_id;
        }
    };
    orch.fleet
        .handle_executor_message(REMOTE, 1, ExecutorMessage::Claim { entry_id });
    let granted = loop {
        if let ExecutorMessage::Granted {
            request,
            batch: Some(batch),
            ..
        } = next_submission_frame(
            &orch,
            &mut frames,
            &(REQUEST.into(), ATTEMPT.into()),
            "awaiting Granted after Claim",
            &mut manual,
        )
        .await
        {
            assert_eq!(
                batch.items.len(),
                1,
                "a check grant carries exactly its one suite"
            );
            break request;
        }
    };
    assert_eq!(
        (granted.request_id.as_str(), granted.attempt_id.as_str()),
        (REQUEST, ATTEMPT)
    );
    assert!(
        claims::lookup(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .is_some(),
        "the claim is durable at grant"
    );

    let key = cairn_fleet::purpose::PurposeKey::main_cadence("p", "second", "linux");
    let mut joined_template = claim("running", "main_cadence");
    joined_template.request_id = "cadence-join".into();
    joined_template.attempt_id = "cadence-attempt".into();
    joined_template.project_id = "p".into();
    joined_template.commit_sha = commit.clone();
    joined_template.check_names = vec!["second".into()];
    joined_template.input_hashes = vec![input.clone()];
    joined_template.consumer_ref = key.to_string();
    joined_template.recording_plans = vec![serde_json::to_value(CheckAdoptionRecordingPlan::new(
        &contract.plan,
        &contract.sealed_coordinate,
        "main:p",
        "main-cadence:p:second:linux",
        &[],
        &CheckProducer::new(CheckConsumer::MainCadence, key.to_string()),
    ))
    .unwrap()];
    orch.fleet.register_check_claim(
        ("cadence-join".into(), "cadence-attempt".into()),
        joined_template,
    );
    let cadence_request = request("cadence-join", "cadence-attempt", "main:p");
    let cadence_orch = orch.clone();
    let cadence_input = input.clone();
    let cadence = cairn_common::task::spawn(async move {
        cadence_orch
            .fleet
            .submit_pure_verdict_check(
                &cadence_orch,
                cadence_request,
                batch_item("second", &cadence_input, "main-cadence:p:second:linux"),
                None,
                None,
                cairn_fleet::seat::CheckSeat::Cadence {
                    purpose: key,
                    standing_from_unix_ms: 0,
                },
            )
            .await
    });
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let count = local
                .query_opt(
                    "SELECT COUNT(*) FROM check_lane_adoption_waiters
                 WHERE request_id=?1 AND attempt_id=?2 AND consumer='main_cadence'",
                    (REQUEST.to_string(), ATTEMPT.to_string()),
                    |row| row.i64(0),
                )
                .await
                .unwrap()
                .unwrap();
            if count == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the late cadence join is durably attached to the existing physical grant");
    // A second cadence consumer of the same suite on the same grant, standing
    // in for one that will commit its observation and then withdraw.
    let sibling_ref = "main_cadence:p:second:linux:withdrawn-sibling";
    if withdrawn_sibling {
        claims::insert_waiter(
            &local,
            &claims::Waiter {
                request_id: REQUEST.into(),
                attempt_id: ATTEMPT.into(),
                check_name: "second".into(),
                item_index: 0,
                consumer: "main_cadence".into(),
                consumer_ref: sibling_ref.into(),
                state: "running".into(),
                observation_id: None,
                evidence: None,
                updated_ms: chrono::Utc::now().timestamp_millis(),
            },
        )
        .await
        .unwrap();
    }
    if cancelled_manual {
        let original = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
        let manuals = original
            .into_iter()
            .filter(|w| w.consumer == "requested")
            .collect::<Vec<_>>();
        assert_eq!(manuals.len(), 1);
        assert_eq!(
            orch.fleet.cancel_job_requests(
                "manual-job",
                cairn_fleet::execution_lifetime::CancelCause::OperatorRetracted,
            ),
            1,
            "ending the manual job detaches its real subscriber, not the cadence joiner"
        );
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                let waiters = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
                if waiters
                    .iter()
                    .filter(|w| w.consumer == "requested")
                    .all(|w| w.state == "cancelled" && w.observation_id.is_none())
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a detached manual consumer must commit cancellation before the result");
        // The caller has already received its cancellation response; replaying
        // the physical result must not overwrite that user-visible settlement.
        local
            .execute(
                "UPDATE check_requests SET outcome_json=?2,commit_sha=?3,tree_hash=?4,input_hash=?5
             WHERE id=?1 AND observation_id IS NULL",
                cairn_db::turso::params![
                    handle.clone(),
                    r#"{"cancelled":true}"#.to_string(),
                    commit.clone(),
                    contract.context.tree_hash.clone(),
                    input.clone(),
                ],
            )
            .await
            .unwrap();
        let before_result = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
        let manuals = before_result
            .iter()
            .filter(|w| w.consumer == "requested")
            .collect::<Vec<_>>();
        assert_eq!(manuals.len(), 1);
        assert!(
            manuals
                .iter()
                .all(|w| w.state == "cancelled" && w.observation_id.is_none()),
            "the manual consumer is already cancelled before recording: {manuals:?}"
        );
        assert!(before_result.iter().any(|w| w.consumer == "main_cadence"
            && matches!(w.state.as_str(), "running" | "awaiting_adoption" | "joined")));
        assert_eq!(
            local
                .query_opt("SELECT COUNT(*) FROM check_result_observations", (), |r| r
                    .i64(0))
                .await
                .unwrap(),
            Some(0)
        );
        assert!(orch
            .fleet
            .adoption_owner(&(REQUEST.into(), ATTEMPT.into()))
            .is_some());
    }
    assert_no_release(&mut frames);
    orch.fleet.begin_runner_shutdown();
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        let _ = manual.await.unwrap();
        let _ = cadence.await.unwrap();
    })
    .await
    .expect("shutdown releases old runner waiters without cancelling their remote grant");
    assert_no_release(&mut frames);

    // Faults are installed while no runner is writing: the restarted runner's
    // own adoption work holds write transactions, and DDL issued alongside it
    // waits out the pool's busy timeout. Neither trigger can fire before the
    // driver below, since nothing records an observation or finalizes the
    // physical claim until then.
    let mut observation_hold = None;
    if reject_observation {
        observation_hold = Some(HeldConflict::hold(&local, 2).await);
        local.execute_script(
            "CREATE TRIGGER reject_second_observation BEFORE INSERT ON check_result_observations
             WHEN NEW.check_name='second' BEGIN
             UPDATE fixture_conflict SET n = n + 1 WHERE id = 2; END;"
        ).await.unwrap();
    }
    let mut finalization_hold = None;
    if reject_finalization {
        finalization_hold = Some(HeldConflict::hold(&local, 3).await);
        local.execute_script(
            "CREATE TRIGGER reject_physical_finalization BEFORE UPDATE OF state ON check_lane_adoptions
             WHEN NEW.state='recorded' BEGIN
             UPDATE fixture_conflict SET n = n + 1 WHERE id = 3; END;"
        ).await.unwrap();
    }
    let restarted_home = home.path().join("restarted-shared");
    std::fs::create_dir_all(&restarted_home).unwrap();
    let mut restarted = boot(&restarted_home, local.clone()).await;
    let mut restarted_frames = restarted.fleet.attach_unreported_machine_for_test(REMOTE);
    let mut retained = result(&restarted);
    if let CellOutcome::Completed { output, .. } = &mut retained.outcome {
        let specimen: Vec<ProcessBatchItemOutcome> = serde_json::from_str(output).unwrap();
        let mut item = specimen[0].clone();
        item.header = "second".into();
        item.body = "second passed remotely".into();
        *output = serde_json::to_string(&vec![item]).unwrap();
    }
    let retained_outcome = retained.outcome;
    restarted.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained_outcome.clone(),
        },
    );
    restarted
        .fleet
        .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
    assert_no_release(&mut restarted_frames);
    let mut sibling_observation = None;
    if withdrawn_sibling {
        // Commit the grant's real observation, then withdraw the sibling
        // consumer. A second boot must not turn its terminal receipt back into
        // an adopter, while the still-active cadence consumer is delivered.
        let physical = claims::lookup(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .unwrap();
        let recorded = execute_adopted_check_item(&restarted, local.clone(), &physical, 0)
            .await
            .unwrap();
        assert!(recorded.observation_id.is_some());
        restarted
            .fleet
            .withdraw_check_consumer(
                &(REQUEST.into(), ATTEMPT.into()),
                "second",
                "main_cadence",
                sibling_ref,
                "sibling cadence consumer withdrew after its observation committed",
            )
            .await
            .unwrap();
        let withdrawn = claims::waiters(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .into_iter()
            .find(|w| w.consumer_ref == sibling_ref)
            .unwrap();
        assert_eq!(withdrawn.state, "recorded_undelivered");
        assert_eq!(withdrawn.observation_id, recorded.observation_id);
        sibling_observation = recorded.observation_id;
        assert_no_release(&mut restarted_frames);
        restarted.fleet.begin_runner_shutdown();
        let again = home.path().join("restarted-with-withdrawn-consumer");
        std::fs::create_dir_all(&again).unwrap();
        restarted = boot(&again, local.clone()).await;
        restarted_frames = restarted.fleet.attach_unreported_machine_for_test(REMOTE);
        restarted.fleet.handle_executor_message(
            REMOTE,
            1,
            ExecutorMessage::Result {
                request_id: REQUEST.into(),
                attempt_id: ATTEMPT.into(),
                outcome: retained_outcome,
            },
        );
        restarted
            .fleet
            .apply_executor_snapshot(REMOTE, 1, Default::default(), Default::default());
        assert_no_release(&mut restarted_frames);
    }
    if hash_mismatch {
        let mut physical = claims::lookup(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .unwrap();
        physical.input_hashes[0] = "corrupted-granted-cadence-input".into();
        let probes = Arc::new(AtomicUsize::new(0));
        let seen = probes.clone();
        let store = local.clone();
        restarted.fleet.set_result_ack_probe_for_test(Arc::new(move |request, attempt| {
            assert_eq!((request, attempt), (REQUEST, ATTEMPT));
            cairn_core_base::storage::run_db_blocking(|| async {
                let lost = claims::lookup(&store, REQUEST, ATTEMPT).await.map_err(|e| e.to_string())?.unwrap();
                assert_eq!(lost.state, "lost");
                assert!(claims::waiters(&store, REQUEST, ATTEMPT).await.map_err(|e| e.to_string())?
                    .iter().all(|w| matches!(w.state.as_str(), "lost" | "cancelled")));
                assert_eq!(store.query_opt("SELECT COUNT(*) FROM check_result_observations WHERE project_id='p'", (), |r| r.i64(0))
                    .await.map_err(|e| e.to_string())?, Some(0));
                Ok(())
            }).unwrap();
            seen.fetch_add(1, Ordering::SeqCst);
        }));
        let waiters = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(30),
            crate::execution::checks_main::adopt_check_batch(&restarted, &physical, waiters),
        )
        .await
        .expect("hash mismatch must durably settle and release the retained result");
        assert_eq!(probes.load(Ordering::SeqCst), 1);
        assert!(claims::open(&local)
            .await
            .unwrap()
            .iter()
            .all(|c| c.request_id != REQUEST));
        let mut ack = 0;
        while let Ok(frame) = restarted_frames.try_recv() {
            match frame {
                ExecutorMessage::ResultAck { .. } => ack += 1,
                ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. } => {
                    panic!("mismatch dispatched new work")
                }
                _ => {}
            }
        }
        assert_eq!(ack, 1);
        return;
    }
    let probes = Arc::new(AtomicUsize::new(0));
    let probe_count = probes.clone();
    let probe_db = local.clone();
    restarted.fleet.set_result_ack_probe_for_test(Arc::new(move |request, attempt| {
        assert_eq!((request, attempt), (REQUEST, ATTEMPT));
        let (observations, cached, manual, cadence) = cairn_core_base::storage::run_db_blocking(|| async {
            let count = |sql: &'static str| {
                let db = probe_db.clone();
                async move {
                    db.query_opt(sql, (), |row| row.i64(0)).await
                        .map_err(|e| e.to_string()).map(|n| n.unwrap())
                }
            };
            Ok((
                count("SELECT COUNT(*) FROM check_result_observations WHERE project_id='p'
                    AND verdict='passed'").await?,
                count("SELECT COUNT(*) FROM check_result_cache WHERE project_id='p' AND passed=1").await?,
                count(if cancelled_manual {
                    "SELECT COUNT(*) FROM check_lane_adoption_waiters WHERE consumer='requested'
                     AND state='cancelled' AND observation_id IS NOT NULL"
                } else {
                    "SELECT COUNT(*) FROM check_lane_adoption_waiters WHERE consumer='requested'
                     AND state='delivered' AND observation_id IS NOT NULL"
                }).await?,
                count("SELECT COUNT(*) FROM check_lane_adoption_waiters WHERE consumer='main_cadence'
                    AND state='delivered' AND observation_id IS NOT NULL").await?,
            ))
        }).unwrap();
        assert_eq!((observations, cached, manual, cadence), (1, 1, 1, 1),
            "ResultAck must follow the observation/cache and every consumer's durable disposition");
        if cancelled_manual {
            cairn_core_base::storage::run_db_blocking(|| async {
                assert_eq!(probe_db.query_opt(
                    "SELECT COUNT(*) FROM check_requests WHERE project_id='p' AND outcome_json=?1",
                    (r#"{"cancelled":true}"#.to_string(),), |row| row.i64(0),
                ).await.map_err(|e| e.to_string())?, Some(1),
                    "adoption must preserve the original manual cancellation response");
                let waiters = claims::waiters(&probe_db, REQUEST, ATTEMPT).await.map_err(|e| e.to_string())?;
                for waiter in waiters.into_iter().filter(|w| w.consumer == "requested") {
                    assert_eq!(waiter.state, "cancelled");
                    assert_eq!(waiter.observation_id.as_deref(),
                        Some(format!("remote-check:{REQUEST}:{ATTEMPT}:{}", waiter.check_name).as_str()));
                    assert!(waiter.evidence.as_deref().is_some_and(|e| e.contains("live consumer dropped before its projection and delivery completed")),
                        "cancellation evidence must survive physical recording: {waiter:?}");
                }
                Ok(())
            }).unwrap();
        }
        probe_count.fetch_add(1, Ordering::SeqCst);
    }));
    let physical = claims::lookup(&local, REQUEST, ATTEMPT)
        .await
        .unwrap()
        .unwrap();
    let waiters = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
    let (_retry_guard, mut retries) =
        observe_retry(format!("remote-check:{REQUEST}:{ATTEMPT}:second"));
    let driver_orch = restarted.clone();
    let driver_claim = physical.clone();
    let driver = cairn_common::task::spawn(async move {
        crate::execution::checks_main::adopt_check_batch(&driver_orch, &driver_claim, waiters)
            .await;
    });
    let request_drivers = cairn_common::task::spawn(deliver_recorded_request_waiters(
        restarted.clone(),
        local.clone(),
    ));
    if reject_finalization {
        let failure = tokio::time::timeout(std::time::Duration::from_secs(20), retries.recv())
            .await
            .expect("the physical finalization UPDATE must actually be rejected")
            .expect("the finalization retry listener remains installed");
        assert!(failure.contains("Write-write conflict"), "{failure}");
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let consumers = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
                if consumers
                    .iter()
                    .any(|w| w.consumer == "main_cadence" && w.state == "delivered")
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the cadence receipt commits delivered before physical finalization is rejected");
        assert_ne!(
            claims::lookup(&local, REQUEST, ATTEMPT)
                .await
                .unwrap()
                .unwrap()
                .state,
            "recorded"
        );
        assert!(
            !driver.is_finished(),
            "a delivered receipt is not proof physical finalization succeeded"
        );
        assert_eq!(probes.load(Ordering::SeqCst), 0);
        assert_no_release(&mut restarted_frames);
        if let Some(hold) = finalization_hold.take() {
            hold.release().await;
        }
        local
            .execute_script("DROP TRIGGER reject_physical_finalization;")
            .await
            .unwrap();
    }
    if reject_observation {
        let failure = tokio::time::timeout(std::time::Duration::from_secs(20), retries.recv())
            .await
            .expect("the observation insert must actually fail, not merely run slowly")
            .expect("the recording retry probe remains installed");
        assert!(failure.contains("Write-write conflict"), "{failure}");
        assert_eq!(
            local
                .query_opt(
                    "SELECT COUNT(*) FROM check_result_observations WHERE project_id='p'",
                    (),
                    |row| row.i64(0)
                )
                .await
                .unwrap(),
            Some(0)
        );
        assert!(
            !driver.is_finished(),
            "a temporary observation-store refusal is not adoption loss"
        );
        assert_eq!(probes.load(Ordering::SeqCst), 0);
        assert_no_release(&mut restarted_frames);
        let pending = claims::lookup(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .unwrap();
        assert!(!matches!(
            pending.state.as_str(),
            "lost" | "cancelled" | "recorded"
        ));
        if let Some(hold) = observation_hold.take() {
            hold.release().await;
        }
        local
            .execute("DROP TRIGGER reject_second_observation", ())
            .await
            .unwrap();
    }
    tokio::time::timeout(std::time::Duration::from_secs(30), driver)
        .await
        .expect("the same physical grant finishes after observation storage recovers")
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while probes.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the lane is released once every request has its observation");
    request_drivers.abort();
    assert_eq!(probes.load(Ordering::SeqCst), 1);
    if withdrawn_sibling {
        let withdrawn = claims::waiters(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .into_iter()
            .find(|w| w.consumer_ref == sibling_ref)
            .unwrap();
        assert_eq!(
            withdrawn.state, "recorded_undelivered",
            "the withdrawn sibling's receipt stays terminal across the second boot"
        );
        assert_eq!(withdrawn.observation_id, sibling_observation);
        let outcomes = crate::execution::checks_main::last_outcomes(&restarted, "p");
        assert_eq!(
            outcomes
                .iter()
                .map(|o| o.check.as_str())
                .collect::<Vec<_>>(),
            vec!["second"],
            "the active cadence consumer reports once"
        );
    }
    let rows = local
        .query_all(
            "SELECT check_name,input_hash FROM check_result_observations WHERE project_id='p'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![("second".to_string(), input.clone())],
        "the grant records exactly one observation, even when adopted across two boots"
    );
    let mut ack_count = 0;
    while let Ok(frame) = restarted_frames.try_recv() {
        match frame {
            ExecutorMessage::ResultAck { .. } => ack_count += 1,
            ExecutorMessage::Cancel { .. }
            | ExecutorMessage::Offer { .. }
            | ExecutorMessage::Granted { .. } => {
                panic!("adoption must not cancel or dispatch another physical request: {frame:?}")
            }
            _ => {}
        }
    }
    assert_eq!(ack_count, 1);
}

/// A remote `when: write` batch whose physical result reached the runner, but
/// whose sole direct consumer was answered from the verdict cache instead: the
/// write wave filters cache misses before it submits, then the shared engine
/// resolves the cache again, and a hit leaves the parked batch outcome (and its
/// direct consumer guard) unused. The completed physical attempt must still
/// settle durably and be acknowledged, or the executor keeps it forever.
#[tokio::test]
async fn direct_write_check_answered_from_cache_still_settles_and_acks_its_physical_result() {
    direct_write_settlement(false, false).await;
}

#[tokio::test]
async fn direct_write_check_rejected_settlement_retains_result_until_retry() {
    direct_write_settlement(true, true).await;
}

#[tokio::test]
async fn stopped_regeneration_waits_for_executor_settlement() {
    regeneration_dispatch_stop(true).await;
}

#[tokio::test]
async fn regeneration_stopped_before_grant_leaves_no_fleet_debt() {
    regeneration_dispatch_stop(false).await;
}

async fn regeneration_dispatch_stop(grant: bool) {
    use cairn_common::executor_protocol::CellOutcome;
    use std::time::Duration;

    let home = tempfile::tempdir().unwrap();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(home.path().join("runner.db"))
            .await
            .unwrap(),
    );
    local
        .execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','default','P','P','/fixture',1,1)",
            (),
        )
        .await
        .unwrap();
    let orch = boot(home.path(), local).await;
    let mut frames = orch.fleet.attach_reported_machine_for_test(REMOTE, &[]);
    let generation = orch.fleet.link_generation(REMOTE).unwrap();
    let control = Arc::new(crate::fleet::purpose::RegenerationLease {
        owner: format!("regen-{}", uuid::Uuid::new_v4()),
        stop: Default::default(),
    });
    let owner = orch.fleet.hold_regeneration_owner(&control.owner);
    let mut request = orch.fleet.cell_request_for_test(REQUEST);
    request.attempt_id = ATTEMPT.into();
    request.project_id = "p".into();
    request.base_commit = "original-commit".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: "p".into(),
    };
    request.pinned_executor_id = Some(REMOTE.into());
    request.mutation_policy = MutationPolicy::AllowDelta;
    request.wait_horizon_unix_ms = u64::MAX;
    if !grant {
        control.stop.stop();
    }
    let mut submission = cairn_common::task::spawn({
        let orch = orch.clone();
        let control = control.clone();
        async move {
            let process = batch_item("smoke", "original-input", "regenerate").process;
            orch.fleet
                .submit_write_check_batch(&orch, request, vec![process], None, None, Some(&control))
                .await
        }
    });
    if grant {
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                tokio::select! {
                    frame = frames.recv() => {
                        if let Some(ExecutorMessage::Offer { entry_id, .. }) = frame {
                            orch.fleet.handle_executor_message(
                                REMOTE, generation, ExecutorMessage::Claim { entry_id }
                            );
                        } else if let Some(ExecutorMessage::Granted { request, .. }) = frame {
                            assert_eq!((request.request_id.as_str(), request.attempt_id.as_str()), (REQUEST, ATTEMPT));
                            break;
                        }
                    }
                    ended = &mut submission => panic!("regeneration ended before grant: {:?}", ended.map(|r| r.outcome)),
                }
            }
        }).await.unwrap();
        control.stop.stop();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                tokio::select! {
                    frame = frames.recv() => {
                        if let Some(ExecutorMessage::Cancel { request_id, attempt_id }) = frame {
                            assert_eq!((request_id.as_str(), attempt_id.as_str()), (REQUEST, ATTEMPT));
                            break;
                        }
                    }
                    ended = &mut submission => panic!("regeneration returned without a terminal report: {:?}", ended.map(|r| r.outcome)),
                }
            }
        }).await.unwrap();
        assert!(!submission.is_finished());
        orch.fleet.handle_executor_message(
            REMOTE,
            generation,
            ExecutorMessage::Result {
                request_id: REQUEST.into(),
                attempt_id: ATTEMPT.into(),
                outcome: CellOutcome::Cancelled {
                    request_id: REQUEST.into(),
                    attempt_id: ATTEMPT.into(),
                },
            },
        );
    }
    let result = tokio::time::timeout(Duration::from_secs(15), submission)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(result.outcome, CellOutcome::Cancelled { .. }),
        "{:?}",
        result.outcome
    );
    if !grant {
        while let Ok(frame) = frames.try_recv() {
            assert!(!matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. }
            ));
        }
    }
    drop(owner);
    assert!(orch
        .fleet
        .orphaned_regeneration_drained(&control.owner)
        .await
        .unwrap());
}

async fn direct_write_settlement(withdraw_first: bool, reject_settlement: bool) {
    let home = tempfile::tempdir().unwrap();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(home.path().join("runner.db"))
            .await
            .unwrap(),
    );
    local
        .execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('p','default','P','P','/fixture',1,1)",
            (),
        )
        .await
        .unwrap();
    let orch = boot(home.path(), local.clone()).await;
    // The test fleet's machines serve project `p`.
    let mut frames = orch.fleet.attach_reported_machine_for_test(REMOTE, &[]);
    let key: (String, String) = (REQUEST.into(), ATTEMPT.into());

    // What the write wave registers before submitting (checks.rs, the
    // non-pure-verdict arm of the planned batch submission).
    let mut template = claim("running", "write");
    template.consumer_ref = "write-job".into();
    template.project_id = "p".into();
    orch.fleet
        .register_check_claim(key.clone(), template.clone());
    let guard = orch
        .fleet
        .check_consumer_guard_for(&key, "smoke", &template);

    let mut request = orch.fleet.cell_request_for_test(REQUEST);
    request.attempt_id = ATTEMPT.into();
    request.project_id = "p".into();
    request.base_commit = "original-commit".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: "p".into(),
    };
    request.pinned_executor_id = Some(REMOTE.into());
    request.mutation_policy = MutationPolicy::AllowDelta;
    request.requesting_job_id = Some("write-job".into());
    request.wait_horizon_unix_ms = u64::MAX;
    let submitting = orch.clone();
    let process = batch_item("smoke", "original-input", "write-checks:run:0").process;
    let mut submission = cairn_common::task::spawn(async move {
        submitting
            .fleet
            .submit_write_check_batch(&submitting, request, vec![process], None, None, None)
            .await
    });
    let next_frame = |frames: &mut mpsc::UnboundedReceiver<ExecutorMessage>| {
        let frame = frames.try_recv();
        frame.ok()
    };
    let entry_id = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            tokio::select! {
                frame = frames.recv() => if let Some(ExecutorMessage::Offer { entry_id, .. }) = frame { break entry_id; },
                ended = &mut submission => panic!("write submission ended before Offer: {:?}", ended.map(|e| format!("{:?}", e.outcome))),
            }
        }
    })
    .await
    .expect("the AllowDelta write batch is offered to the pinned remote");
    let generation = orch.fleet.link_generation(REMOTE).unwrap();
    orch.fleet
        .handle_executor_message(REMOTE, generation, ExecutorMessage::Claim { entry_id });
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            if let Some(ExecutorMessage::Granted {
                request,
                batch: Some(batch),
                ..
            }) = frames.recv().await
            {
                assert_eq!((request.request_id, request.attempt_id), key);
                assert_eq!(batch.items.len(), 1);
                break;
            }
        }
    })
    .await
    .expect("the remote claim is granted");
    let granted = claims::lookup(&local, REQUEST, ATTEMPT)
        .await
        .unwrap()
        .expect("a remote write grant is durably claimed");
    assert_eq!(granted.state, "running");
    let consumers = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
    assert_eq!(
        consumers.len(),
        1,
        "the direct write consumer is the sole consumer"
    );
    assert_eq!(
        (consumers[0].consumer.as_str(), consumers[0].state.as_str()),
        ("write", "running")
    );

    let acks = Arc::new(AtomicUsize::new(0));
    let probe_acks = acks.clone();
    let probe_db = local.clone();
    orch.fleet
        .set_result_ack_probe_for_test(Arc::new(move |request, attempt| {
            assert_eq!((request, attempt), (REQUEST, ATTEMPT));
            // Runs synchronously before the frame is sent, on a separate
            // checkout: only committed rows are visible here.
            let (settled, consumers) = cairn_core_base::storage::run_db_blocking(|| async {
                let settled = claims::lookup(&probe_db, REQUEST, ATTEMPT)
                    .await
                    .map_err(|e| e.to_string())?
                    .expect("the physical row outlives its settlement");
                let consumers = claims::waiters(&probe_db, REQUEST, ATTEMPT)
                    .await
                    .map_err(|e| e.to_string())?;
                Ok((settled, consumers))
            })
            .unwrap();
            assert_eq!(
                settled.state, "cancelled",
                "ResultAck must follow the durable physical disposition: {settled:?}"
            );
            assert!(
                settled
                    .evidence
                    .as_deref()
                    .is_some_and(|e| e.contains("no live consumer")),
                "{settled:?}"
            );
            assert!(
                consumers
                    .iter()
                    .all(|w| w.state == "cancelled" && w.observation_id.is_none()),
                "{consumers:?}"
            );
            probe_acks.fetch_add(1, Ordering::SeqCst);
        }));

    if withdraw_first {
        drop(guard);
        submission.abort();
        assert!(matches!(submission.await, Err(error) if error.is_cancelled()));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap()[0].state != "cancelled" {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            claims::lookup(&local, REQUEST, ATTEMPT)
                .await
                .unwrap()
                .unwrap()
                .state,
            "running"
        );
        assert_eq!(acks.load(Ordering::SeqCst), 0);
        while let Ok(frame) = frames.try_recv() {
            assert!(!matches!(frame, ExecutorMessage::ResultAck { .. }));
        }
        let mut retries = orch.fleet.direct_settlement_retries_for_test();
        if reject_settlement {
            local.execute_script("CREATE TRIGGER reject_direct_settlement BEFORE UPDATE OF state ON check_lane_adoptions WHEN NEW.state='cancelled' BEGIN SELECT RAISE(ABORT,'reject direct settlement'); END;").await.unwrap();
        }
        // Aborting the submission removed its queue binding. The retained result
        // must converge with bound ingest, not become generic no-adopter loss.
        orch.fleet.handle_executor_message(
            REMOTE,
            generation,
            ExecutorMessage::Result {
                request_id: REQUEST.into(),
                attempt_id: ATTEMPT.into(),
                outcome: result(&orch).outcome,
            },
        );
        if reject_settlement {
            let (retried, _) =
                tokio::time::timeout(std::time::Duration::from_secs(10), retries.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(retried, key);
            assert_eq!(acks.load(Ordering::SeqCst), 0);
            assert!(orch.fleet.check_claim(&key).is_some());
            assert_no_release(&mut frames);
            local
                .execute_script("DROP TRIGGER reject_direct_settlement;")
                .await
                .unwrap();
        }
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(ExecutorMessage::ResultAck {
                    request_id,
                    attempt_id,
                }) = frames.recv().await
                {
                    assert_eq!((request_id, attempt_id), key);
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(acks.load(Ordering::SeqCst), 1);
        orch.fleet.assert_check_settlement_drained_for_test(&key);
        assert!(claims::open(&local)
            .await
            .unwrap()
            .iter()
            .all(|claim| claim.request_id != REQUEST));
        return;
    }

    // The remote formatter succeeded and reports one typed item outcome.
    orch.fleet.handle_executor_message(
        REMOTE,
        generation,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: result(&orch).outcome,
        },
    );
    let executed = tokio::time::timeout(std::time::Duration::from_secs(15), submission)
        .await
        .expect("the write submission returns the remote result")
        .unwrap();
    assert!(
        matches!(
            executed.outcome,
            CellOutcome::Completed {
                exit_code: Some(0),
                ..
            }
        ),
        "{:?}",
        executed.outcome
    );
    assert_eq!(
        acks.load(Ordering::SeqCst),
        0,
        "a claimed grant defers its ack"
    );
    assert_no_release(&mut frames);

    // The wave parks the item with its direct guard (checks.rs, after
    // `submit_write_check_batch`), exactly as production does.
    let (mut items, delta) =
        split_write_check_batch_outcome(executed.outcome, &executed.account, 1);
    assert!(delta.is_none());
    for item in items.iter_mut() {
        let parked = item.as_mut().expect("the remote item outcome is usable");
        parked.publication = Some(
            crate::fleet::PublicationCoordination::for_request(key.clone())
                .with_consumer_guard(guard.clone()),
        );
    }
    drop(guard);
    let batched_results: Arc<
        std::sync::Mutex<HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>>,
    > = Arc::new(std::sync::Mutex::new(
        items.into_iter().enumerate().collect(),
    ));

    // The race: another lane recorded a reusable verdict for the same input
    // after the wave's miss filter and before the engine's cache phase.
    let configured: CheckCommand = serde_yaml::from_str(
        "command: \"echo smoke\"\nexecutor: {requiredToolchains: [bun, rust]}\n",
    )
    .unwrap();
    let plan = CheckPlan {
        workspace_inputs_reusable: true,
        name: "smoke".into(),
        applies: true,
        command: "echo smoke".into(),
        scope: CheckScope::Full,
        resource_class: crate::config::project_settings::CheckResourceClass::Shared,
        verdict_environment_names: crate::execution::check_identity::verdict_environment_names(
            &configured,
        ),
        verdict_executor_ids: None,
        config_error: None,
        verdict_platforms: vec![crate::execution::check_identity::gating_platform().to_string()],
        reuse_refusal: None,
        verdict_runtime: crate::execution::check_identity::expected_verdict_runtime(
            &crate::execution::check_identity::verdict_runtime(&configured),
            check_toolchain_identity(),
        ),
        memory_class: Default::default(),
    };
    record_fresh_check_observation(
        local.clone(),
        reusable_smoke_observation("original-input", plan_environment_fingerprint(&plan)),
    )
    .unwrap();
    let parked = batched_results.clone();
    let outcomes = run_planned_checks(
        local.clone(),
        "p",
        "original-tree",
        "write-job",
        &[(plan, "original-input".into())],
        "write-checks:run",
        CheckExecMode::Shared,
        Some(&orch),
        move |index, _command, _stream| {
            let parked = parked.clone();
            async move {
                parked.lock().unwrap().remove(&index).unwrap_or_else(|| {
                    Err(CheckExecutionFailure::from(
                        "no parked write outcome".to_string(),
                    ))
                })
            }
        },
        |_| {},
    )
    .await;
    assert!(
        outcomes[0].cached && outcomes[0].passed,
        "the engine must answer from the seeded reusable verdict"
    );
    assert!(outcomes[0].consumer_guard.is_none());
    assert!(
        batched_results.lock().unwrap().contains_key(&0),
        "the cache hit left the physical item outcome untaken"
    );
    // The wave ends; its parked outcomes (and their direct guard) drop unused.
    drop(batched_results);

    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let consumers = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
            if consumers[0].state == "cancelled" {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropping the last direct guard withdraws the sole consumer");
    let withdrawn = claims::waiters(&local, REQUEST, ATTEMPT).await.unwrap();
    assert!(withdrawn[0].observation_id.is_none());
    assert!(withdrawn[0]
        .evidence
        .as_deref()
        .is_some_and(|e| e.contains("live consumer dropped")));
    // Whatever settles the physical row may do so together with the
    // withdrawal; while it still reads `running`, nothing may have released
    // the executor's retained result.
    let physical = claims::lookup(&local, REQUEST, ATTEMPT)
        .await
        .unwrap()
        .unwrap();
    assert!(physical.observation_id.is_none());
    if physical.state == "running" {
        assert_eq!(acks.load(Ordering::SeqCst), 0);
        while let Some(frame) = next_frame(&mut frames) {
            assert!(
                !matches!(
                    frame,
                    ExecutorMessage::ResultAck { .. } | ExecutorMessage::Cancel { .. }
                ),
                "released before any durable settlement: {frame:?}"
            );
        }
    }

    // The completed physical attempt has no consumer left and its result is in
    // hand: it must settle durably and then be acknowledged exactly once.
    let acked = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(ExecutorMessage::ResultAck {
                request_id,
                attempt_id,
            }) = frames.recv().await
            {
                break (request_id, attempt_id);
            }
        }
    })
    .await;
    let physical = claims::lookup(&local, REQUEST, ATTEMPT).await.unwrap();
    assert!(
        acked.is_ok(),
        "no ResultAck: the completed remote write attempt was never settled after its sole \
         direct consumer withdrew; physical row = {:?}, in-memory claim open = {}, \
         consumers = {:?}",
        physical
            .as_ref()
            .map(|c| (&c.state, &c.observation_id, &c.evidence)),
        orch.fleet.check_claim(&key).is_some(),
        claims::waiters(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .iter()
            .map(|w| (&w.consumer, &w.state))
            .collect::<Vec<_>>(),
    );
    assert_eq!(acked.unwrap(), key);
    assert_eq!(physical.unwrap().state, "cancelled");
    assert_eq!(acks.load(Ordering::SeqCst), 1);
    // No debt remains in memory or in the open-claim scan a restart reads.
    orch.fleet.assert_check_settlement_drained_for_test(&key);
    assert!(claims::open(&local)
        .await
        .unwrap()
        .iter()
        .all(|claim| claim.request_id != REQUEST));
    assert!(
        !take_frames_contain_ack(&mut frames),
        "exactly one ResultAck"
    );
}

fn take_frames_contain_ack(frames: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> bool {
    let mut acked = false;
    while let Ok(frame) = frames.try_recv() {
        acked |= matches!(frame, ExecutorMessage::ResultAck { .. });
    }
    acked
}

fn reusable_smoke_observation(input_hash: &str, environment: String) -> FreshCheckObservationWrite {
    FreshCheckObservationWrite {
        executor_protocol_version: None,
        manual_handle: None,
        publication_id: None,
        sealed_coordinate: crate::execution::cache::SealedCheckCoordinate::new(
            "commit-source",
            cairn_config::project_source::ConfigRevision::InTreeCommit("commit-source".into()),
            "tree-source",
            input_hash,
        ),
        id: "obs-smoke-review-lane".into(),
        public_handle: "handle-smoke-review-lane".into(),
        infra_reset_scopes: Vec::new(),
        nested_sandbox_lane: None,
        compile_diagnostic_json: None,
        failure_signature: None,
        placement_facts: None,
        substrate_shape: None,
        selection: None,
        deferred_count: 0,
        plan_audit_state: None,
        plan_audit_note: None,
        audit_findings: Vec::new(),
        phases: None,
        execution_warmth: None,
        cell_origin: None,
        build_jobs: None,
        project_id: "p".into(),
        commit_sha: "commit-source".into(),
        governing_revision: cairn_config::project_source::ConfigRevision::InTreeCommit(
            "commit-source".into(),
        ),
        tree_hash: "tree-source".into(),
        check_name: "smoke".into(),
        input_hash: input_hash.into(),
        environment_fingerprint: environment,
        exit_code: 0,
        verdict: "passed".into(),
        failure_kind: None,
        complete: true,
        reusable: true,
        non_reusable_reason: None,
        parser_version: crate::execution::check_identity::CHECK_PARSER_VERSION as i64,
        result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
        ran_at: 100,
        duration_ms: 1,
        job_id: Some("review-job".into()),
        run_id: None,
        cadence: "write".into(),
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        runner_build_id: Some(cairn_checkenv::implementation_identity().to_string()),
        check_semantics_id: Some(cairn_checkenv::check_semantics_identity().to_string()),
        toolchain_fingerprint: Some(check_toolchain_identity().to_string()),
        output_tail: "cached".into(),
        target_results_json: None,
        tests: Vec::new(),
        verdict_platform: Some(crate::execution::check_identity::gating_platform().to_string()),
        verdict_arch: Some(std::env::consts::ARCH.to_string()),
        verdict_environment_hash: Some(cairn_checkenv::verdict_environment_with_runtime(
            &cairn_checkenv::verdict_environment_hash(Vec::<String>::new(), |_| None),
            &cairn_checkenv::runtime_versions(["bun", "rustc"], Some(check_toolchain_identity())),
        )),
    }
}

type RetryListeners = std::collections::HashMap<String, mpsc::UnboundedSender<String>>;
static RECORDING_RETRIES: std::sync::LazyLock<std::sync::Mutex<RetryListeners>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

pub(super) fn notify_observation_retry(id: &str, error: &str) {
    if let Some(listener) = RECORDING_RETRIES.lock().unwrap().get(id) {
        let _ = listener.send(error.to_string());
    }
}

pub(super) struct RetryListener(String);
impl Drop for RetryListener {
    fn drop(&mut self) {
        RECORDING_RETRIES.lock().unwrap().remove(&self.0);
    }
}

/// Holds one row of `fixture_conflict` in an open transaction, so a trigger
/// body that writes that row fails the guarded write with the engine's own
/// write-write conflict, which the recorders retry, until [`Self::release`].
/// A `RAISE` reports a constraint failure, which they rightly treat as a
/// refusal.
pub(super) struct HeldConflict(cairn_db::storage::TrackedConnection);

impl HeldConflict {
    pub(super) async fn hold(db: &cairn_core_base::storage::LocalDb, row: i64) -> Self {
        db.execute_script(format!(
            "CREATE TABLE IF NOT EXISTS fixture_conflict(id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
             INSERT OR IGNORE INTO fixture_conflict(id, n) VALUES ({row}, 0);"
        ))
        .await
        .unwrap();
        let conn = db.connect().await.unwrap();
        conn.execute("BEGIN CONCURRENT", ()).await.unwrap();
        conn.execute(
            format!("UPDATE fixture_conflict SET n = n + 1 WHERE id = {row}").as_str(),
            (),
        )
        .await
        .unwrap();
        Self(conn)
    }

    pub(super) async fn release(self) {
        self.0.execute("ROLLBACK", ()).await.unwrap();
    }
}

pub(super) fn observe_retry(id: String) -> (RetryListener, mpsc::UnboundedReceiver<String>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    assert!(RECORDING_RETRIES
        .lock()
        .unwrap()
        .insert(id.clone(), sender)
        .is_none());
    (RetryListener(id), receiver)
}

#[tokio::test]
async fn explicit_turn_end_producer_ignores_a_misleading_requested_stream_label() {
    let home = tempfile::tempdir().unwrap();
    let db = project_db(home.path()).await;
    let physical = claim("running", "main_cadence");
    let recording: CheckAdoptionRecordingPlan =
        serde_json::from_value(physical.recording_plans[0].clone()).unwrap();
    let coordinate = crate::execution::cache::SealedCheckCoordinate::new(
        "head",
        cairn_config::project_source::ConfigRevision::InTreeCommit("head".into()),
        "tree",
        "explicit-turn-end-input",
    );
    let producer = CheckProducer::new(CheckConsumer::TurnEnd, "existing-review-attempt");
    let outcomes = run_planned_checks_with_board(
        db.clone(),
        "project-a",
        CheckRunCommit {
            evaluated: "head",
            governing_revision: &cairn_config::project_source::ConfigRevision::InTreeCommit(
                "head".into(),
            ),
        },
        "tree",
        "job",
        &[(recording.plan.clone(), "explicit-turn-end-input".into())],
        &[coordinate],
        &[InfraScopes::head_only("job", "head")],
        "manual-check:misleading:handle=not-authority:0",
        &producer,
        CheckExecMode::Shared,
        None,
        None,
        &[],
        true,
        |_, _, _| {
            std::future::ready(Ok::<_, String>(CheckExecResult {
                exit_code: Some(0),
                output: "ok".into(),
                timed_out: false,
                duration_ms: Some(1),
                provenance: None,
                publication: None,
            }))
        },
        |_| {},
    )
    .await;
    let observed = outcomes[0].recorded.as_ref().unwrap_or_else(|| {
        panic!(
            "producer result was not recorded: {:?}",
            outcomes[0].not_recorded
        )
    });
    assert_eq!(
        db.query_opt_text(
            "SELECT cadence FROM check_result_observations WHERE id=?1",
            (observed.id.clone(),)
        )
        .await
        .unwrap()
        .as_deref(),
        Some("review"),
    );
    assert!(db
        .query_opt_text("SELECT id FROM check_requests LIMIT 1", ())
        .await
        .unwrap()
        .is_none());
}

pub(super) async fn next_submission_frame(
    orch: &Orchestrator,
    frames: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    identity: &(String, String),
    boundary: &str,
    submission: &mut tokio::task::JoinHandle<crate::fleet::CoalescedDelivery>,
) -> ExecutorMessage {
    let received = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        tokio::select! {
            frame = frames.recv() => frame.expect("remote fake link stays open"),
            result = submission => {
                let outcome = match result.expect("submission task must not panic before a protocol frame") {
                    Ok(delivery) => format!("{:?}", delivery.outcome),
                    Err(error) => format!("{error:?}"),
                };
                panic!("{boundary}: submission ended before the expected frame: {outcome}");
            }
        }
    }).await;
    received.unwrap_or_else(|_| {
        panic!(
            "{boundary}: no frame; dispatch={:?}; health={}",
            orch.fleet.request_dispatch_phase(identity),
            serde_json::to_string(
                &orch
                    .fleet
                    .executor_health(chrono::Utc::now().timestamp_millis() as u64)
            )
            .unwrap(),
        )
    })
}

/// The executor's mutation is authoritative even when the runner crashes before
/// journaling it. A new runner adopts that exact retained result, not a new fix.
#[tokio::test]
async fn write_delta_returned_before_checkpoint_survives_a_fresh_runner_without_regrant() {
    use crate::execution::checks::requests;
    let home = tempfile::tempdir().unwrap();
    let (first, id) = durable_lane(home.path(), CheckConsumer::Write).await;
    first.db.local.execute(
        "UPDATE check_requests SET context_json=json_set(context_json,'$.write_lane.phase','fixer') WHERE id=?1",
        (id.clone(),)).await.unwrap();
    first
        .db
        .local
        .execute_script(
            "CREATE TRIGGER reject_returned_delta BEFORE UPDATE OF context_json ON check_requests
         WHEN json_type(NEW.context_json,'$.returned')='object'
         BEGIN SELECT RAISE(ABORT,'reject returned delta checkpoint'); END;",
        )
        .await
        .unwrap();
    let mut frames = first.fleet.attach_unreported_machine_for_test(REMOTE);
    let mut retained = result(&first);
    if let CellOutcome::Completed { mutation_delta, .. } = &mut retained.outcome {
        *mutation_delta = Some(Box::new(crate::fleet::MutationDelta {
            base_commit: "original-commit".into(),
            delta_commit: "retained-fixer-delta".into(),
            upload_receipt: None,
        }));
    } else {
        panic!("retained fixture must carry a completed command");
    }
    first.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome.clone(),
        },
    );
    assert_eq!(adopt(&first, retained).await, Adoption::HeldForCheckLane);
    requests::rearm_at_boot(&first).await;
    tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let mut changed = requests::subscribe_settlements();
            if request_row(&first, &id)
                .await
                .waiting_to_learn
                .as_deref()
                .is_some_and(|why| why.contains("reject returned delta checkpoint"))
            {
                break;
            }
            let _ = tokio::time::timeout(std::time::Duration::from_millis(200), changed.changed())
                .await;
        }
    })
    .await
    .expect("the returned delta reaches the intentionally rejected durability boundary");
    assert_no_release(&mut frames);
    let raw = first
        .db
        .local
        .query_text(
            "SELECT json_extract(context_json,'$.returned') FROM check_requests WHERE id=?1 AND json_type(context_json,'$.returned')='object'",
            (id.clone(),),
        )
        .await
        .unwrap();
    assert!(raw.is_none(), "the first runner did not journal the delta");
    assert!(request_row(&first, &id).await.is_open());
    let db = first.db.clone();
    let local = db.local.clone();
    first.fleet.begin_runner_shutdown();
    requests::forget_driver_for_test(&id);
    drop(frames);
    drop(first);
    local
        .execute_script("DROP TRIGGER reject_returned_delta;")
        .await
        .unwrap();

    // Search is process-scoped in this fixture; reuse its writer while the
    // aborted old driver releases its last Orchestrator clone asynchronously.
    let second = Orchestrator::builder(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        crate::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(cairn_core_base::jj::tests::jj_bin().unwrap_or_else(|| "jj".into()))
    .build();
    second.fleet.await_restart_adoptions_loaded().await;
    let mut frames = second.fleet.attach_unreported_machine_for_test(REMOTE);
    let mut retained = result(&second);
    if let CellOutcome::Completed { mutation_delta, .. } = &mut retained.outcome {
        *mutation_delta = Some(Box::new(crate::fleet::MutationDelta {
            base_commit: "original-commit".into(),
            delta_commit: "retained-fixer-delta".into(),
            upload_receipt: None,
        }));
    }
    second.fleet.handle_executor_message(
        REMOTE,
        1,
        ExecutorMessage::Result {
            request_id: REQUEST.into(),
            attempt_id: ATTEMPT.into(),
            outcome: retained.outcome.clone(),
        },
    );
    assert_eq!(adopt(&second, retained).await, Adoption::HeldForCheckLane);
    requests::rearm_at_boot(&second).await;
    let raw=tokio::time::timeout(std::time::Duration::from_secs(20),async {
        loop {
            let mut changed=requests::subscribe_settlements();
            if let Some(raw)=local.query_text(
                "SELECT json_extract(context_json,'$.returned') FROM check_requests WHERE id=?1 AND json_type(context_json,'$.returned')='object'",(id.clone(),)).await.unwrap() {
                break serde_json::from_str::<serde_json::Value>(&raw).unwrap();
            }
            let _=tokio::time::timeout(std::time::Duration::from_millis(200),changed.changed()).await;
        }
    }).await.expect("the fresh runner journals the original retained mutation");
    assert_eq!(raw["delta"]["deltaCommit"], "retained-fixer-delta");
    assert_eq!(raw["identity"], serde_json::json!([REQUEST, ATTEMPT]));
    let row = request_row(&second, &id).await;
    assert!(
        row.is_open(),
        "a fixer is not recorded before its wave proves the final tree"
    );
    assert_eq!(row.request_id.as_deref(), Some(REQUEST));
    assert!(row.observation_id.is_none());
    assert_eq!(
        local
            .query_opt("SELECT COUNT(*) FROM check_requests", (), |r| r.i64(0))
            .await
            .unwrap()
            .unwrap(),
        1
    );
    assert_no_release(&mut frames);
    assert_eq!(
        claims::lookup(&local, REQUEST, ATTEMPT)
            .await
            .unwrap()
            .unwrap()
            .consumer_ref,
        id
    );
    second.fleet.begin_runner_shutdown();
    requests::forget_driver_for_test(&id);
}
