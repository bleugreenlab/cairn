use super::attempts::{BatchAttempts, PlacedBatch};
use super::budget::CallDeadlines;
use super::placement::settle_bound_joined_batch;
use super::provisional::resolve_provisional_for_batch;
use cairn_common::executor_protocol::CellOutcome;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::fleet::{CoreFleetExt as _, DispatchFleetExt as _, HealthFleetExt as _};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::records::{BatchResidence, RunBatchSettlement};
use cairn_core::internal::runs::batches::settlement::settle_adopted_result_for_test;
use cairn_core::internal::runs::batches::{
    cancel, detached, ledger, BatchControl, PersistedSettlement,
};
use cairn_core::internal::runs::publication::testing::*;
use cairn_core_base::jj::tests::{git, git_stdout};
use cairn_core_base::storage::RowExt as _;

pub struct AdoptableBatch {
    pub id: String,
    pub attempt: String,
    pub base: String,
    pub(super) persisted: PersistedSettlement,
}

pub async fn bind_adoptable_batch(
    orch: &Orchestrator,
    fx: &Straddle,
    run: &str,
    job: &str,
    id: &str,
) -> AdoptableBatch {
    let callback = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: fx.home().to_string_lossy().into_owned(),
        run_id: Some(run.into()),
        tool: "run".into(),
        tool_use_id: Some(format!("call-{id}")),
        payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"the batch"}),
        origin: None,
        callback_id: None,
    };
    let mut request = fx.request.clone();
    request.request_id = id.into();
    request.attempt_id = format!("attempt-{id}");
    request.requesting_job_id = Some(job.into());
    let control = BatchControl::with_request_id(id, true);
    control
        .ledger
        .open(
            orch,
            &callback,
            id,
            true,
            chrono::Utc::now().timestamp_millis(),
            ledger::Recorded::default(),
        )
        .await;
    resolve_provisional_for_batch(
        orch,
        &callback,
        &control,
        true,
        CallDeadlines::for_request(tokio::time::Instant::now(), &callback),
    )
    .await
    .expect("the batch is recorded");
    bind_publication_batch(orch, fx, &callback, &control, &mut request).await;
    let stored = orch
        .db
        .local
        .query_text(
            "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
            (id.to_string(),),
        )
        .await
        .unwrap()
        .unwrap();
    drop(control);
    AdoptableBatch {
        id: id.into(),
        attempt: request.attempt_id,
        base: request.base_commit,
        persisted: serde_json::from_str(&stored).unwrap(),
    }
}

pub async fn finish_adopted_batch(
    orch: &Orchestrator,
    batch: &AdoptableBatch,
    delta: &str,
) -> (String, String) {
    let output = serde_json::to_string(&serde_json::json!([{
        "header": "true", "body": "", "succeeded": true, "suspended": false,
        "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
    }]))
    .unwrap();
    let (text, verdict) = settle_adopted_result_for_test(
        orch,
        &batch.id,
        &batch.persisted,
        0,
        CellOutcome::Completed {
            request_id: batch.id.clone(),
            attempt_id: batch.attempt.clone(),
            exit_code: Some(0),
            output,
            timed_out: false,
            metadata: serde_json::from_value(serde_json::json!({
                "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
            }))
            .unwrap(),
            mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
                base_commit: batch.base.clone(),
                delta_commit: delta.into(),
                upload_receipt: None,
            })),
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        },
        "fake executor",
    )
    .await;
    detached::settle_answered_inline(orch, &orch.db.local, &batch.id, &verdict, &text).await;
    ledger::testing::seed_end(
        &orch.db.local,
        &batch.id,
        ledger::End::Answered,
        None,
        chrono::Utc::now().timestamp_millis(),
    )
    .await;
    (text, verdict)
}

pub async fn verify_queued_grant_binding() {
    let completed_items: Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome> =
        serde_json::from_value(serde_json::json!([{
            "header": "true", "body": "", "succeeded": true, "suspended": false,
            "exitCode": 0, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
        }]))
        .unwrap();
    let completed_output = serde_json::to_string(&completed_items).unwrap();
    let Some(mut fx) = straddle(None, &[("mine.rs", "the batch's work\n")]).await else {
        eprintln!(
                "skipping a_queued_committing_batch_binds_after_sibling_write_and_recovers_its_grant_base: jj not resolvable"
            );
        return;
    };
    let orch = orchestrator(&fx).await;
    seed_publisher_agent(&orch).await;
    let origin = tempfile::tempdir().unwrap();
    git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
    git(
        &fx.repository,
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(&fx.repository, &["push", "-q", "origin", "main"]);
    let observed = cairn_core_base::jj::fetch_origin_observation(fx.store(), "main")
        .unwrap()
        .expect("origin holds the pushed default branch");
    assert_eq!(observed, fx.base);
    cairn_core_base::jj::record_default_origin_observation(&fx.jj, fx.store(), "main", &observed)
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO merge_requests
                   (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                    status, github_state, opened_at, updated_at)
                 VALUES ('mr-feature', ?1, 'project', 'issue-1', 'PR', 'feature', 'main',
                    'open', 'OPEN', 1, 1)",
            (FEATURE_JOB.to_string(),),
        )
        .await
        .unwrap();
    let origin_tip = || {
        git_stdout(
            origin.path(),
            &[
                "for-each-ref",
                "--format=%(objectname)",
                "refs/heads/feature",
            ],
        )
    };

    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: fx.home().to_string_lossy().into_owned(),
        run_id: Some("run-feature".into()),
        tool: "run".into(),
        tool_use_id: Some("own-call".into()),
        payload: serde_json::json!({"commands":[{"command":"true"}],"commit_msg":"the batch"}),
        origin: None,
        callback_id: None,
    };
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        std::time::Duration::from_secs(120),
        std::time::Duration::from_secs(5),
        std::time::Duration::from_secs(180),
        None,
    );
    let control = BatchControl::with_request_id(&fx.request.request_id, true);
    let _live = detached::LiveBatch::claim(&control);
    let captured = resolve_provisional_for_batch(&orch, &request, &control, true, deadlines)
        .await
        .expect("capture and durable admission");
    let row = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .expect("its authority is durable");
    assert_eq!(row.reason, detached::INLINE_CAPTURE);
    assert!(!row.holds_branch);
    assert_eq!(row.state, detached::DetachedState::Parked);
    let mut bound_request = fx.request.clone();
    let repository_before = serde_json::to_value(&bound_request.repository).unwrap();
    use cairn_common::executor_protocol::{ExecutorMessage, ProcessBatch, ProcessSandboxMode};
    let mut persisted =
        PersistedSettlement::for_test(Some("the batch"), Some(bound_request.clone()), None)
            .publishing_to_for_test("project", &fx.repository, fx.store(), "feature", &fx.base);
    persisted.set_callback_for_test(&request);
    control.set_persisted(persisted);
    let fence = cairn_common::executor_protocol::ResidencyFence {
        holder: cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: FEATURE_JOB.into(),
        },
        incarnation_id: "home-incarnation".into(),
        cell_epoch: 7,
    };
    let cell: cairn_common::executor_protocol::PersistentCellState =
            serde_json::from_value(serde_json::json!({
                "sizeBytes": 0, "classCompletions": [], "executorId": cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                "projectId": "project", "slotId": "home", "path": "/cells/home",
                "workspaceName": "home", "repository": "repository", "authorityPath": "/authority/home",
                "lifecycle": "active", "cellEpoch": 7, "lastSealedCommit": fx.base,
                "lastUsedUnixMs": 1, "occupancy": {},
                "residency": {
                    "holder": fence.holder, "repository": bound_request.repository,
                    "incarnationId": fence.incarnation_id, "currentBaseCommit": fx.base,
                    "phase": "active", "lastHeartbeatUnixMs": 1, "reclaimDeadlineUnixMs": 0,
                    "deathPolicy": {"heartbeatTimeoutMs": 30000, "reclaimGraceMs": 10000},
                    "footprint": {"memoryBytes": 0, "diskGrowthBytes": 0}, "stateRevision": 1, "events": []
                }
            })).unwrap();
    assert!(fence.is_active_among("project", [&cell]));
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![serde_json::from_value(serde_json::json!({
            "header": "true", "streamId": "stream:0", "program": "",
            "args": ["true"], "timeoutMs": 30000
        }))
        .unwrap()],
        runner_context_id: None,
        execution_residency: Some(fence.clone()),
        containment: None,
        node_scratch: None,
    };
    bound_request.pinned_executor_id =
        Some(cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID.into());
    bound_request.timeout_ms = 30_000;
    let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    assert!(orch.fleet.set_executor_snapshot(
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
        generation,
        cairn_common::executor_protocol::FleetSnapshot {
            cells: vec![cell.clone()],
            ..Default::default()
        },
        Default::default(),
    ));
    let submitting = cairn_common::task::spawn({
        let (orch, routed, control) = (orch.clone(), bound_request.clone(), control.clone());
        async move {
            orch.fleet
                .submit_bound_for_test(&orch, routed, batch, &control.fleet_grant_binding(&orch))
                .await
        }
    });
    let entry_id = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            match machine
                .recv()
                .await
                .expect("fake executor remains attached")
            {
                ExecutorMessage::Offer { entry_id, summary } => {
                    break (entry_id, summary.reservation);
                }
                ExecutorMessage::Granted { .. } => panic!("cannot grant before claim"),
                _ => {}
            }
        }
    })
    .await;
    let (entry_id, claimed_reservation) = match entry_id {
        Ok(offered) => offered,
        Err(error) => {
            if submitting.is_finished() {
                let executed = submitting.await.unwrap();
                panic!("batch ended before offer: {:?}", executed.outcome);
            }
            panic!(
                "batch is not offered ({error}); queue: {:?}",
                orch.fleet.snapshot().queued_requests
            );
        }
    };
    assert!(
        !control.holds_branch(),
        "an offered but unclaimed batch holds nothing"
    );
    let sibling_write = super::super::write::handle_write(&orch, &McpCallbackRequest {
            tool: "write".into(),
            payload: serde_json::json!({
                "commit_msg": "sibling while queued",
                "changes": [{"target": "file:sibling.rs", "mode": "create", "payload": {"content": "sibling\n"}}]
            }),
            ..request.clone()
        }).await;
    let sibling_report: serde_json::Value = serde_json::from_str(&sibling_write).unwrap();
    assert!(
        sibling_report
            .get("failures")
            .is_none_or(|failures| failures.as_array().is_some_and(Vec::is_empty)),
        "{sibling_write}"
    );
    let sibling_head = fx.bookmark();
    assert_ne!(sibling_head, captured.commit_id, "{sibling_write}");
    assert_eq!(fx.blob(&sibling_head, "sibling.rs"), "sibling");
    fx.delta.delta_commit = sibling_head.clone();
    assert_eq!(
        orch.db
            .local
            .query_one("SELECT COUNT(*) FROM held_publications", (), |row| row
                .i64(0),)
            .await
            .unwrap(),
        0
    );

    let (_, delta) = absorbing_delta(&fx, &[("after-grant.rs", "new work\n")]);
    let tree = git_stdout(
        &fx.repository,
        &["rev-parse", &format!("{}^{{tree}}", delta.delta_commit)],
    );
    let child = git_stdout(
        &fx.repository,
        &[
            "commit-tree",
            &tree,
            "-p",
            &sibling_head,
            "-m",
            "bound batch",
        ],
    );
    fx.delta = cairn_common::executor_protocol::MutationDelta {
        base_commit: sibling_head.clone(),
        delta_commit: child,
        upload_receipt: None,
    };
    let holder = orch
        .acquire_jj_store_lock_with_timeout(
            fx.store(),
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "acceptance holder",
            Some(std::time::Duration::from_secs(2)),
        )
        .await
        .unwrap();
    let waiter = cairn_common::task::spawn({
        let orch = orch.clone();
        let store = fx.store().to_path_buf();
        async move {
            orch.acquire_jj_store_lock_with_timeout(
                &store,
                cairn_core::internal::orchestrator::StoreLockClass::Foreground,
                "acceptance waiter",
                Some(std::time::Duration::from_secs(3)),
            )
            .await
            .unwrap()
        }
    });
    assert!(
        orch.wait_for_store_lock_waiter(
            fx.store(),
            "acceptance waiter",
            std::time::Duration::from_secs(2)
        )
        .await
    );
    orch.fleet.handle_executor_message(
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    assert!(
        orch.wait_for_store_lock_waiter(
            fx.store(),
            "run batch grant",
            std::time::Duration::from_secs(2)
        )
        .await,
        "the claimed bind participates in the fair queue"
    );
    drop(holder);
    drop(waiter.await.unwrap());
    bound_request = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            match machine
                .recv()
                .await
                .expect("fake executor remains attached")
            {
                ExecutorMessage::Granted { request, batch, .. } => {
                    assert_eq!(batch.unwrap().execution_residency, Some(fence.clone()));
                    assert_eq!(
                        cell.residency.as_ref().unwrap().current_base_commit,
                        captured.commit_id
                    );
                    assert_ne!(
                        request.base_commit,
                        cell.residency.as_ref().unwrap().current_base_commit
                    );
                    break request;
                }
                ExecutorMessage::Lost { .. } | ExecutorMessage::Offer { .. } => {
                    panic!("bounded fair handoff must keep the original claim")
                }
                ExecutorMessage::ResidencyRequest { .. } => {
                    panic!("head advance must not reacquire the home")
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the machine receives the bound request");
    let ordinary = finish_exported_landing(&orch, fx.store(), "feature", &sibling_head).await;
    let refusal = ordinary.expect_err("a granted batch still holds ordinary publication");
    assert!(refusal.contains("granted"), "{refusal}");
    assert_eq!(origin_tip(), sibling_head);
    orch.fleet.handle_executor_message(
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: bound_request.request_id.clone(),
            attempt_id: bound_request.attempt_id.clone(),
            outcome: CellOutcome::Completed {
                request_id: bound_request.request_id.clone(),
                attempt_id: bound_request.attempt_id.clone(),
                exit_code: Some(0),
                output: completed_output.clone(),
                timed_out: false,
                metadata: serde_json::from_value(serde_json::json!({
                    "slotId": "home", "cellEpoch": 7,
                    "startedAtUnixMs": 1, "finishedAtUnixMs": 2
                }))
                .unwrap(),
                mutation_delta: Some(Box::new(fx.delta.clone())),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            },
        },
    );
    let executed = submitting.await.unwrap();
    assert!(
        control.holds_branch(),
        "the branch remains held until publication"
    );
    assert_ne!(captured.commit_id, bound_request.base_commit);
    assert_eq!(bound_request.base_commit, sibling_head);
    assert_eq!(
        serde_json::to_value(&bound_request.repository).unwrap(),
        repository_before
    );
    assert_eq!(bound_request.resource_reservation, claimed_reservation);
    let recorded = orch
        .db
        .local
        .query_text(
            "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
            (control.request_id.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    let persisted: PersistedSettlement = serde_json::from_str(&recorded).unwrap();
    assert!(persisted.granted_ms.is_some());
    assert_eq!(persisted.bound_commit_for_test().unwrap(), sibling_head);
    let attribution = serde_json::to_value(&persisted).unwrap();
    assert_eq!(attribution["compile_coordinates"]["head"], sibling_head);
    assert_eq!(attribution["compile_coordinates"]["base"], fx.base);
    assert_eq!(attribution["compile_coordinates"]["base_ref"], "main");
    assert_eq!(attribution["compile_attempt"], bound_request.attempt_id);
    assert_eq!(
        persisted.routed_request.as_ref().unwrap().base_commit,
        sibling_head
    );
    let context = cairn_core_base::run_context::lookup_run_by_id(&orch.db.local, "run-feature")
        .await
        .unwrap();
    let mut settlement = RunBatchSettlement {
        compile_coordinates: None,
        compile_attempt: None,
        cited: None,
        request: request.clone(),
        run_context: Some(context),
        commit_msg: Some("the batch".into()),
        verdict_only: false,
        revision_label: None,
        logical_resolution: Some(captured.clone()),
        snapshot_attribution: Default::default(),
        store_lock: Some(fx.store().to_path_buf()),
        routed_request: Some(fx.request.clone()),
        cwd: request.cwd.clone(),
        tool_use_id: "own-call".into(),
        cd_advisory: String::new(),
        interpreter_tip: None,
        vcs: None,
        status_before: None,
        marker_escape: None,
        node_scratch: None,
        scratch_affinity: None,
        node_default: None,
        default_clear_notice: None,
        machine_notes: Vec::new(),
        prior_publication: None,
        item_count: 1,
    };
    let settled_live = settle_bound_joined_batch(
        &orch,
        &mut settlement,
        &control,
        Ok(BatchAttempts {
            placed: PlacedBatch::Cell(
                Box::new(executed.outcome),
                BatchResidence::Home,
                Box::default(),
            ),
            grant_without_result: executed.grant_without_result,
        }),
        None,
    )
    .await;
    assert_eq!(settled_live.verdict, "succeeded", "{}", settled_live.text);
    assert_eq!(
        settlement.logical_resolution.as_ref().unwrap().commit_id,
        sibling_head
    );
    assert_eq!(
        settlement.routed_request.as_ref().unwrap().base_commit,
        sibling_head
    );
    let live_head = fx.bookmark();
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{live_head}^")]),
        sibling_head
    );
    assert_eq!(fx.blob(&live_head, "after-grant.rs"), "new work");
    assert_eq!(fx.blob(&live_head, "sibling.rs"), "sibling");
    assert_eq!(
        origin_tip(),
        live_head,
        "live settlement publishes its own delta"
    );
    let target = &fx.target;
    fx.request = bound_request;

    cairn_core::internal::runs::batches::settlement::testing::release_branch(&orch, &settlement)
        .await;
    let row = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            row.state,
            detached::DetachedState::Parked | detached::DetachedState::Running
        ),
        "its call has not answered: {:?}",
        row.state
    );
    assert!(row.published_ms.is_some());
    assert!(!row.holds_branch, "a published batch holds no branch");
    let live = detached::live_state(&orch, &row);
    assert!(
        matches!(live, detached::LiveState::Published { .. }),
        "{live:?}"
    );
    assert!(
        !live.sentence().contains("publishing"),
        "{}",
        live.sentence()
    );
    assert!(
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            &orch.db.local,
            FEATURE_JOB,
            "feature",
        )
        .await
        .unwrap()
        .is_none(),
        "no writer on the branch is held by a published batch"
    );
    let after = finish_exported_landing(&orch, &target.store_dir, &target.branch, &live_head).await;
    after.expect("the writer refused while the batch held the branch is now admitted");

    assert_eq!(
        cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "operator",
            std::time::Duration::ZERO,
        )
        .await,
        cancel::CancelReport::CheckWaitEnded
    );
    let ended = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        control.check_wait_ended(),
    )
    .await
    .expect("the call's check wait is told to end");
    assert_eq!(ended, "operator");
    assert_eq!(
        cancel::cancel_batch(
            &orch,
            &orch.db.local,
            &control.request_id,
            "a later caller",
            std::time::Duration::ZERO,
        )
        .await,
        cancel::CancelReport::CheckWaitEnded
    );
    assert_eq!(
        control.check_wait_ended().await,
        "operator",
        "the first principal is kept"
    );
    assert!(
        cairn_core::internal::runs::batches::settlement::testing::check_wait_ended(&ended)
            .contains("The commit above stands")
    );

    detached::settle_answered_inline(
        &orch,
        &orch.db.local,
        &control.request_id,
        "succeeded",
        "✓ Committed changes\n\nwhen:write checks pending after 120s",
    )
    .await;
    let settled = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.state, detached::DetachedState::Settled);
    assert!(settled
        .output
        .as_deref()
        .is_some_and(|output| output.contains("when:write checks pending")));

    let mut restarted_request = fx.request.clone();
    restarted_request.request_id = "restart-bound".into();
    restarted_request.attempt_id = "restart-attempt".into();
    restarted_request.base_commit = live_head.clone();
    let restarting = BatchControl::with_request_id(&restarted_request.request_id, true);
    let provisional = resolve_provisional_for_batch(
        &orch,
        &request,
        &restarting,
        true,
        CallDeadlines::for_request(tokio::time::Instant::now(), &request),
    )
    .await
    .unwrap();
    let (mut sibling_request, sibling_delta) =
        absorbing_delta(&fx, &[("restart-sibling.rs", "sibling\n")]);
    sibling_request.request_id = "restart-sibling".into();
    sibling_request.attempt_id = "restart-sibling-attempt".into();
    let sibling_publication = publish_delta(
        &orch,
        &fx,
        &sibling_request,
        &sibling_delta,
        "restart sibling",
    )
    .await
    .unwrap();
    let restart_sibling = expect_landed(sibling_publication);
    bind_publication_batch(&orch, &fx, &request, &restarting, &mut restarted_request).await;
    assert_ne!(provisional.commit_id, restarted_request.base_commit);
    assert_eq!(restarted_request.base_commit, restart_sibling.head);
    let stored = orch
        .db
        .local
        .query_text(
            "SELECT settlement_json FROM run_batch_detached WHERE request_id=?1",
            (restarting.request_id.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    let persisted: PersistedSettlement = serde_json::from_str(&stored).unwrap();
    let attribution = serde_json::to_value(&persisted).unwrap();
    assert_eq!(
        attribution["compile_coordinates"]["head"],
        restart_sibling.head
    );
    assert_eq!(attribution["compile_coordinates"]["base"], fx.base);
    assert_eq!(attribution["compile_attempt"], restarted_request.attempt_id);
    fx.delta = sibling_delta;
    let (_, result_delta) = absorbing_delta(&fx, &[("restart-result.rs", "adopted\n")]);
    let tree = git_stdout(
        &fx.repository,
        &[
            "rev-parse",
            &format!("{}^{{tree}}", result_delta.delta_commit),
        ],
    );
    let restarted_delta = git_stdout(
        &fx.repository,
        &[
            "commit-tree",
            &tree,
            "-p",
            &restart_sibling.head,
            "-m",
            "restart result",
        ],
    );
    let restarted_id = restarting.request_id.clone();
    drop(restarting);
    let metadata = serde_json::from_value(serde_json::json!({
        "slotId": "home", "cellEpoch": 7, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
    }))
    .unwrap();
    let (text, verdict) = settle_adopted_result_for_test(
        &orch,
        &restarted_id,
        &persisted,
        0,
        CellOutcome::Completed {
            request_id: restarted_id.clone(),
            attempt_id: restarted_request.attempt_id.clone(),
            exit_code: Some(0),
            output: completed_output.clone(),
            timed_out: false,
            metadata,
            mutation_delta: Some(Box::new(cairn_common::executor_protocol::MutationDelta {
                base_commit: restart_sibling.head.clone(),
                delta_commit: restarted_delta,
                upload_receipt: None,
            })),
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        },
        "fake executor",
    )
    .await;
    assert_eq!(verdict, "succeeded", "{text}");
    let adopted_head = fx.bookmark();
    assert_ne!(adopted_head, restart_sibling.head, "{text}");
    assert_eq!(fx.blob(&adopted_head, "restart-result.rs"), "adopted");
    assert_eq!(fx.blob(&adopted_head, "restart-sibling.rs"), "sibling");
    assert_eq!(
        git_stdout(&fx.repository, &["rev-parse", &format!("{adopted_head}^")]),
        restart_sibling.head
    );

    detached::settle_answered_inline(&orch, &orch.db.local, &restarted_id, &verdict, &text).await;
    super::grant_timeout_tests::verify_grant_timeouts(fx, orch).await;
}
