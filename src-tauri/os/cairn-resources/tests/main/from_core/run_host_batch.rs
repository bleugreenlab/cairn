use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::fleet::DispatchFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::fleet::QueueTestingFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::testing::{carried_by_codex, env};
use cairn_core::internal::runs::batches::{detached, BatchControl};
use cairn_mcp::handlers::run::host_batch_testing::*;
use cairn_mcp::handlers::run::*;
use serde_json::json;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread")]
async fn a_committing_batch_waiting_for_its_home_detaches_parked_naming_its_predecessor() {
    let orch = env().await;
    carried_by_codex(&orch).await;
    let mut request = call_request(declared_payload());
    request.tool_use_id = None;
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(1_500),
        Some(ms(600_000)),
    );
    let control = BatchControl::new(true);
    let waiting = home_wait_sentence(
        &cairn_mcp::handlers::run::testing::busy_home(),
        Some("bgsrv-mac"),
    );
    assert_eq!(
        waiting,
        "waiting for the job's residency on bgsrv-mac: running `cairn:~/batches/1`"
    );
    control.begin_placement(waiting.clone());
    let (tx, rx) = tokio::sync::oneshot::channel();
    let text = envelope_text(&answer_call(&orch, &request, deadlines, control.clone(), rx).await);
    assert_eq!(
        text,
        detached::detach_answer_parked_text(&control.handle(), NO_RESUMABLE_CALL, &waiting)
    );
    assert!(!text.contains("still running"), "{text}");
    let (state, holds, waiting_on) = detached_row(&orch, &control.request_id).await;
    assert_eq!(state, "parked", "never `running` while no machine has it");
    assert_eq!(holds, 0, "no machine grant, so no branch hold");
    assert_eq!(waiting_on.as_deref(), Some(waiting.as_str()));
    let rendered = cairn_resources::testing::request_lifecycle::read_request(
        &orch,
        "prj",
        &control.request_id,
        false,
    )
    .await
    .unwrap();
    assert!(
        rendered.contains("detached and not yet started"),
        "{rendered}"
    );
    assert!(
        rendered.contains("running `cairn:~/batches/1`"),
        "{rendered}"
    );

    deliver_and_expect_one_notice(&orch, &control.request_id, tx, "never placed").await;
}

fn write_request(run_id: Option<&str>) -> McpCallbackRequest {
    McpCallbackRequest {
        run_id: run_id.map(str::to_string),
        origin: run_id
            .is_none()
            .then_some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        tool: "write".into(),
        tool_use_id: Some("tool-write".into()),
        ..call_request(json!({}))
    }
}

async fn cancel_through_write(
    orch: &Orchestrator,
    run_id: Option<&str>,
    target: &str,
    dry_run: bool,
) -> Result<String, String> {
    cancel_through_write_with_reason(orch, run_id, target, dry_run, None).await
}

async fn cancel_through_write_with_reason(
    orch: &Orchestrator,
    run_id: Option<&str>,
    target: &str,
    dry_run: bool,
    reason: Option<&str>,
) -> Result<String, String> {
    let mut payload = json!({"action": "cancel"});
    if let Some(reason) = reason {
        payload["reason"] = json!(reason);
    }
    let item = cairn_core::internal::callback::types::ChangeItem {
        target: target.to_string(),
        mode: cairn_core::internal::callback::types::ChangeMode::Patch,
        payload: Some(payload),
    };
    cairn_resources::testing::mutations::dispatch_resource_change(
        orch,
        &write_request(run_id),
        0,
        &item,
        dry_run,
    )
    .await
    .map(|applied| applied.summary)
    .map_err(|failure| failure.error)
}

#[tokio::test(flavor = "multi_thread")]
async fn the_owner_cancels_one_parked_batch_and_releases_its_branch() {
    let orch = env().await;
    orch.db
        .local
        .execute("UPDATE jobs SET branch='agent/cancel' WHERE id='job-1'", ())
        .await
        .unwrap();
    let a = BatchControl::new(true);
    a.set_owner(detached::BatchOwner {
        job_id: "job-1".into(),
        home: Some(BUILDER.into()),
    });
    a.set_items(vec!["cargo nextest run".into()]);
    let _a_claim = orch
        .fleet
        .claim_job_command_for_test(&a.request_id, "job-1", 1);
    let _finish_a = park_simulated_batch(&orch, "tool-1", &a).await;
    a.item_started(0, chrono::Utc::now().timestamp_millis());

    let b = BatchControl::new(false);
    b.set_owner(detached::BatchOwner {
        job_id: "job-1".into(),
        home: Some(BUILDER.into()),
    });
    let _b_live = detached::LiveBatch::claim(&b);
    let _b_claim = orch
        .fleet
        .claim_job_command_for_test(&b.request_id, "job-1", 1);
    detached::insert(
        &orch.db.local,
        &detached::DetachedBatch {
            request_id: b.request_id.clone(),
            job_id: "job-1".into(),
            run_id: "run-1".into(),
            label: Some("bun run lint".into()),
            identity: None,
            commits: false,
            holds_branch: false,
            state: detached::DetachedState::Running,
            waiting_on: None,
            verdict: None,
            output: None,
            commit_id: None,
            reason: TRANSPORT_CLOSED.into(),
            lost_evidence: None,
            created_ms: 1,
            settled_ms: None,
            notified_ms: None,
            settlement: None,
            late_report: None,
            published_ms: None,
            notice_undeliverable: None,
            number: None,
            owner_home: None,
        },
    )
    .await
    .unwrap();

    let hold = cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
        &orch.db.local,
        "job-1",
        "agent/cancel",
    )
    .await
    .unwrap()
    .expect("the parked commit-capable batch holds its branch")
    .with_live_progress(&orch);
    assert_eq!(hold.request_id, a.request_id);
    let said = cairn_core::internal::orchestrator::base_advance::mutation_boundary_hold(
        &Ok(Some(hold)),
        &[],
    );
    assert!(
        said.contains("now running item 1 of 1 (`cargo nextest run`)"),
        "{said}"
    );
    let a_uri = format!("cairn://p/prj/requests/{}", a.request_id);
    assert!(said.contains(&a_uri), "{said}");

    let answer = cancel_through_write(&orch, Some("run-1"), &a_uri, false)
        .await
        .unwrap_or_else(|refusal| panic!("{refusal}"));
    assert!(answer.starts_with("Cancelled run batch"), "{answer}");

    assert!(orch.fleet.was_retired_for_test(&a.request_id));
    assert!(
        !orch.fleet.was_retired_for_test(&b.request_id),
        "only the cancelled batch's request is retired"
    );
    let named = format!("Run cancelled: cancelled by {BUILDER} at ");
    let resumed = eventually(Duration::from_secs(10), || {
        tool_result_containing(&orch, &named)
    })
    .await;
    assert!(
        resumed.is_some(),
        "A's call resumes saying who cancelled it"
    );
    eventually(Duration::from_secs(10), || async {
        (successor_turns(&orch).await == 1).then_some(())
    })
    .await
    .expect("the turn resumes");
    assert_eq!(successor_turns(&orch).await, 1, "the turn resumes once");
    assert!(
        cairn_core::internal::orchestrator::base_advance::inflight_run_batch_on_branch(
            &orch.db.local,
            "job-1",
            "agent/cancel",
        )
        .await
        .unwrap()
        .is_none(),
        "the cancelled batch no longer holds its branch"
    );

    assert_eq!(
        detached_state(&orch, &b.request_id).await.as_deref(),
        Some("running")
    );
    assert!(!b.stop_placement.is_stopped());
    assert!(orch.fleet.claimed_executor_of(&b.request_id).is_some());
    assert_eq!(run_batch_notices(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unrelated_issue_node_is_refused_but_owner_branch_sharer_and_operator_can_cancel() {
    let orch = env().await;
    for sql in [
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('issue-parent','p','models',1,1)",
        "UPDATE issues SET parent_thread_id='issue-parent' WHERE id='i'",
        "UPDATE jobs SET branch='agent/cancel' WHERE id='job-1'",
        "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment,branch) VALUES ('job-2','e','i','p','Reviewer','running',1,1,'reviewer','agent/other')",
        "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-2','job-2','open','handle-2',1,1)",
        "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-2','i','p','job-2','live','session-2',1,1)",
    ] {
        orch.db.local.execute(sql, ()).await.unwrap();
    }
    let control = BatchControl::new(false);
    control.set_owner(detached::BatchOwner {
        job_id: "job-1".into(),
        home: Some(BUILDER.into()),
    });
    let _live = detached::LiveBatch::claim(&control);
    let own = format!("{BUILDER}/batches/{}", control.request_id);

    cancel_through_write(&orch, Some("run-2"), &own, true)
        .await
        .unwrap_err();

    let elsewhere = format!("cairn://p/prj/1/1/reviewer/batches/{}", control.request_id);
    cancel_through_write(&orch, None, &elsewhere, true)
        .await
        .unwrap_err();

    for run_id in [None, Some("run-1")] {
        cancel_through_write(&orch, run_id, &own, true)
            .await
            .unwrap_or_else(|refusal| panic!("{refusal}"));
    }
    orch.db
        .local
        .execute("UPDATE jobs SET branch='agent/cancel' WHERE id='job-2'", ())
        .await
        .unwrap();
    cancel_through_write(&orch, Some("run-2"), &own, true)
        .await
        .unwrap_or_else(|refusal| panic!("a node on the same branch may cancel: {refusal}"));
    assert!(!control.stop_placement.is_stopped());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_address_cancels_only_its_own_projects_run_and_reports_what_was_sent() {
    use cairn_fleet::project_services::{rows, ServiceOwner};
    let orch = env().await;
    let db = &orch.db.local;
    db.execute(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('q','w','Other','other','/tmp/other',1,1)",
        (),
    )
    .await
    .unwrap();
    let control = BatchControl::new(false);
    control.set_owner(detached::BatchOwner {
        job_id: "job-1".into(),
        home: Some(BUILDER.into()),
    });
    let _live = detached::LiveBatch::claim(&control);
    let id = &control.request_id;
    let relative = format!("cairn:@/requests/{id}");
    let own = format!("cairn://p/prj/requests/{id}");

    let unrecorded = cancel_through_write(&orch, Some("run-1"), &relative, true)
        .await
        .unwrap();
    assert!(unrecorded.contains(&format!("`{own}`")), "{unrecorded}");
    assert!(
        !unrecorded.contains("batches/") && !unrecorded.contains("Adjusted"),
        "{unrecorded}"
    );

    let elsewhere = format!("cairn://p/other/requests/{id}");
    let refused = cancel_through_write(&orch, None, &elsewhere, false)
        .await
        .unwrap_err();
    assert!(
        refused.contains("different project") && refused.contains(&format!("`{own}`")),
        "{refused}"
    );
    assert!(!control.stop_placement.is_stopped());

    cairn_core::internal::runs::batches::ledger::testing::seed(
        db, id, "tool-1", "job-1", "run-1", "p", 1_000,
    )
    .await;
    let recorded = cancel_through_write(&orch, Some("run-1"), &relative, true)
        .await
        .unwrap();
    assert!(
        recorded.contains(&format!("`{own}`"))
            && recorded.contains(&format!("`{BUILDER}/calls/1`"))
            && !recorded.contains("batches/"),
        "{recorded}"
    );

    let job = rows::ensure_service_job(db, "p", &ServiceOwner::Project, "echo")
        .await
        .unwrap();
    let service = BatchControl::new(false);
    service.set_owner(detached::BatchOwner {
        job_id: job,
        home: None,
    });
    let _service_live = detached::LiveBatch::claim(&service);
    let target = format!("cairn://p/prj/requests/{}", service.request_id);
    let refused = cancel_through_write(&orch, None, &target, false)
        .await
        .unwrap_err();
    assert!(refused.contains("belongs to a service call"), "{refused}");
    assert!(!service.stop_placement.is_stopped());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parked_runs_answer_names_its_address_when_its_call_is_not_found_by_tool_id() {
    for recorded in [true, false] {
        let orch = env().await;
        let db = &orch.db.local;
        let control = BatchControl::new(true);
        control.set_owner(detached::BatchOwner {
            job_id: "job-1".into(),
            home: Some(BUILDER.into()),
        });
        cairn_core::internal::runs::batches::ledger::testing::seed(
            db,
            &control.request_id,
            "tool-1",
            "job-1",
            "run-1",
            "p",
            1_000,
        )
        .await;
        let line = if recorded {
            "Call cairn:~/calls/1.".to_string()
        } else {
            db.execute("UPDATE run_batch_requests SET call_number = NULL", ())
                .await
                .unwrap();
            format!("Run `cairn:@/requests/{}`.", control.request_id)
        };
        let finish = park_simulated_batch(&orch, "tool-1", &control).await;
        finish.send("the batch's output".into()).unwrap();
        let answer = eventually(Duration::from_secs(10), || {
            tool_result_containing(&orch, "the batch's output")
        })
        .await
        .expect("the parked call is answered");
        assert_eq!(answer.matches(&line).count(), 1, "{line}: {answer}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_or_its_task_cancels_another_threads_child_batch_across_projects() {
    for (caller_task, owner_task, reason) in [
        (false, false, Some("idle capacity is available")),
        (false, true, None),
        (true, true, Some("cancel this task batch only")),
    ] {
        let orch = env().await;
        orch.db.local.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('q','w','Other','other','/tmp/other',1,1);
             INSERT INTO threads(id,project_id,name,created_at,updated_at)
               VALUES('thread-caller','q','execution',1,1),('thread-owner','p','models',1,1);
             UPDATE issues SET parent_thread_id='thread-owner' WHERE id='i';
             UPDATE jobs SET branch='agent/owner' WHERE id='job-1';
             INSERT INTO jobs(id,project_id,node_name,status,thread_id,uri_segment,created_at,updated_at)
               VALUES('job-thread','q','session','running','thread-caller','thread',1,1);
             INSERT INTO jobs(id,project_id,node_name,status,parent_job_id,uri_segment,created_at,updated_at)
               VALUES('job-thread-task','q','helper','running','job-thread','helper',1,1);
             INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
               VALUES('run-thread','q','job-thread','live',1,1),
                     ('run-thread-task','q','job-thread-task','live',1,1);"
        ).await.unwrap();
        let home = if owner_task {
            orch.db.local.execute_script(
                "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,uri_segment,branch,created_at,updated_at)
                   VALUES('job-parent','e','i','p','Parent','running','parent','agent/owner',1,1);
                 UPDATE jobs SET parent_job_id='job-parent' WHERE id='job-1';"
            ).await.unwrap();
            "cairn://p/prj/1/1/parent/task/builder"
        } else {
            BUILDER
        };
        let control = BatchControl::new(true);
        control.set_owner(detached::BatchOwner {
            job_id: "job-1".into(),
            home: Some(home.into()),
        });
        let _claim = orch
            .fleet
            .claim_job_command_for_test(&control.request_id, "job-1", 1);
        let _finish = park_simulated_batch(&orch, "tool-1", &control).await;
        let target = format!("{home}/batches/{}", control.request_id);
        let caller = if caller_task {
            "run-thread-task"
        } else {
            "run-thread"
        };
        cancel_through_write_with_reason(&orch, Some(caller), &target, false, reason)
            .await
            .unwrap_or_else(|refusal| panic!("{refusal}"));
        let principal = "cairn://p/other/t/execution";
        let expected_by = match reason {
            Some(reason) => format!("{principal} (reason: {reason})"),
            None => principal.to_owned(),
        };
        let cancelled = control
            .cancelled()
            .expect("the batch records its canceller");
        assert_eq!(cancelled.by, expected_by);
        assert!(cancelled.at_ms > 0);
        let attribution = format!("cancelled by {expected_by} at ");
        eventually(Duration::from_secs(10), || {
            tool_result_containing(&orch, &attribution)
        })
        .await
        .expect("owner resumes with the cancelling thread and reason");
        eventually(Duration::from_secs(10), || async {
            (successor_turns(&orch).await == 1).then_some(())
        })
        .await
        .expect("the owner's turn resumes");
        assert_eq!(successor_turns(&orch).await, 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inline_cancel_retains_its_batch_page_without_a_wait_or_a_notice() {
    let orch = env().await;
    let control = BatchControl::new(false);
    control.set_owner(detached::BatchOwner {
        job_id: "job-1".into(),
        home: Some(BUILDER.into()),
    });
    let request = call_request(json!({"commands": [{"command": "cargo nextest run"}]}));
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(5_000),
        ms(6_000),
        ms(10_000),
        None,
    );
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (_finish, finish_rx) = tokio::sync::oneshot::channel();
    simulated_routed_batch(control.clone(), tx, finish_rx);
    let target = format!("{BUILDER}/batches/{}", control.request_id);
    let (answer, cancelled) = tokio::join!(
        answer_call(&orch, &request, deadlines, control.clone(), rx),
        cancel_through_write_with_reason(
            &orch,
            Some("run-1"),
            &target,
            false,
            Some("cancel inline work"),
        ),
    );
    assert!(cancelled.unwrap().starts_with("Cancelled run batch"));
    assert!(answer.contains("cancel inline work"), "{answer}");
    assert_eq!(count(&orch, "SELECT COUNT(*) FROM agent_waits").await, 0);
    let page =
        cairn_resources::testing::read_cairn_resource(&orch, &write_request(None), &target).await;
    assert!(page.contains("cancel inline work"), "{page}");
    assert_eq!(run_batch_notices(&orch).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_calls_batch_links_its_own_lifecycle_not_the_callers() {
    use cairn_fleet::project_services::rows;
    use cairn_fleet::project_services::ServiceOwner;
    let orch = env().await;
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread-models','p','models',1,1);
         INSERT INTO jobs(id,project_id,node_name,status,thread_id,uri_segment,created_at,updated_at)
           VALUES('job-thread','p','session','running','thread-models','thread',1,1);
         INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at)
           VALUES('run-thread','p','job-thread','live',1,1);",
    )
    .await
    .unwrap();
    const THREAD_BATCH: &str = "0d1a4f61-0000-4000-8000-0000000000bb";
    cairn_core::internal::runs::batches::ledger::testing::seed(
        db,
        THREAD_BATCH,
        "toolu_thread",
        "job-thread",
        "run-thread",
        "p",
        1_000,
    )
    .await;
    let job = rows::ensure_service_job(db, "p", &ServiceOwner::Project, "echo")
        .await
        .unwrap();
    let service_run = cairn_core::internal::project_services::mint_service_run(db, "p", &job)
        .await
        .unwrap();

    let mut request = call_request(json!({
        "executor": {"name": "no-such-machine"},
        "commands": [{"command": "true", "timeout": 30_000}],
    }));
    request.run_id = Some(service_run);
    request.tool_use_id = Some("toolu_service".into());
    let control = BatchControl::new(false);
    control.set_owner(detached::BatchOwner {
        job_id: job.clone(),
        home: cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, &request)
            .await
            .ok(),
    });
    let deadlines = CallDeadlines::new(
        tokio::time::Instant::now(),
        ms(100),
        ms(200),
        ms(1_500),
        Some(ms(600_000)),
    );
    let (_tx, rx) = tokio::sync::oneshot::channel();
    let text = envelope_text(&answer_call(&orch, &request, deadlines, control.clone(), rx).await);
    assert!(!text.contains("cairn:~/batches/"), "{text}");
    let link = text
        .split('`')
        .find(|part| part.starts_with("cairn://p/prj/requests/"))
        .unwrap_or_else(|| panic!("the failure links its lifecycle: {text}"));
    let service_batch = link.trim_start_matches("cairn://p/prj/requests/");
    assert_ne!(service_batch, THREAD_BATCH);

    let as_thread = McpCallbackRequest {
        run_id: Some("run-thread".into()),
        tool: "read".into(),
        ..call_request(json!({}))
    };
    let service_page = cairn_resources::testing::read_cairn_resource(&orch, &as_thread, link).await;
    assert!(
        service_page.starts_with(&format!("# Request `{service_batch}`")),
        "{service_page}"
    );
    let own_page =
        cairn_resources::testing::read_cairn_resource(&orch, &as_thread, "cairn:~/calls/1").await;
    assert!(
        own_page.contains(&format!("# Request `{THREAD_BATCH}`")),
        "{own_page}"
    );
}
