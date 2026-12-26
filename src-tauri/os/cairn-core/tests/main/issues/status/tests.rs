use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::issues::crud;
use cairn_core::issues::status::*;
use cairn_core::transitions::Resolution;
use cairn_core_base::storage::RowExt;

#[tokio::test]
async fn done_requires_finished_direct_children_but_closed_does_not() {
    let orch = orch_with_queued_job().await;
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, progress, attention, parent_issue_id, created_at, updated_at)
         VALUES('child-1', 'p-1', 2, 'Queued slice', 'backlog', 'backlog', 'none', 'issue-1', 1, 1),
               ('child-2', 'p-1', 3, 'Failed slice', 'failed', 'failed', 'none', 'issue-1', 1, 1),
               ('child-3', 'p-1', 4, 'Merged slice', 'merged', 'merged', 'none', 'issue-1', 1, 1),
               ('grandchild', 'p-1', 5, 'Open grandchild', 'backlog', 'backlog', 'none', 'child-3', 1, 1);",
    )
    .await
    .unwrap();
    let status = |id: &'static str| async move {
        db.query_opt_text("SELECT status FROM issues WHERE id = ?1", (id,))
            .await
            .unwrap()
            .unwrap()
    };

    let refusal = update_status(&orch, "issue-1", "done", ResolutionActor::Agent)
        .await
        .expect_err("open direct children must block done")
        .to_string();
    for expected in [
        "cairn://p/proj/2",
        "Queued slice",
        "cairn://p/proj/3",
        "Failed slice",
    ] {
        assert!(refusal.contains(expected), "{refusal}");
    }
    for excluded in ["Merged slice", "Open grandchild"] {
        assert!(!refusal.contains(excluded), "{refusal}");
    }
    assert_eq!(status("issue-1").await, "active");
    assert_eq!(
        db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-queued'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("pending")
    );

    update_status(&orch, "issue-1", "closed", ResolutionActor::Agent)
        .await
        .unwrap();
    assert_eq!(status("issue-1").await, "closed");
    assert_eq!(status("child-1").await, "backlog");
    update_status(&orch, "issue-1", "backlog", ResolutionActor::Agent)
        .await
        .unwrap();

    for (id, resolution) in [("child-1", "closed"), ("child-2", "done")] {
        update_status(&orch, id, resolution, ResolutionActor::Agent)
            .await
            .unwrap();
    }
    update_status(&orch, "issue-1", "done", ResolutionActor::Agent)
        .await
        .expect("all direct children are finished, regardless of grandchildren");
    assert_eq!(status("issue-1").await, "done");
    assert_eq!(status("grandchild").await, "backlog");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn racing_duplicate_closures_refuse_the_loser_before_stopping_its_work() {
    let orch = orch_with_queued_job().await;
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('issue-2', 'p-1', 2, 'Other', 'active', 'idle', 'none', 1, 1);
         INSERT INTO jobs(id, project_id, issue_id, node_name, status, created_at, updated_at)
          VALUES('job-2', 'p-1', 'issue-2', 'reviewer', 'pending', 1, 1);",
    )
    .await
    .unwrap();
    let (one, two) = tokio::join!(
        close_as_duplicate(&orch, "issue-1", "issue-2", ResolutionActor::Agent),
        close_as_duplicate(&orch, "issue-2", "issue-1", ResolutionActor::Agent),
    );
    assert!(one.is_ok() != two.is_ok(), "{one:?} {two:?}");
    let (loser, job) = if one.is_ok() {
        ("issue-2", "job-2")
    } else {
        ("issue-1", "job-queued")
    };
    let text = |sql: &'static str, id: &'static str| {
        let db = db.clone();
        async move { db.query_opt_text(sql, (id,)).await.unwrap().unwrap() }
    };
    assert_eq!(
        text("SELECT status FROM issues WHERE id = ?1", loser).await,
        "active"
    );
    assert_eq!(
        text("SELECT status FROM jobs WHERE id = ?1", job).await,
        "pending",
        "the refused closure left its issue's work alone"
    );
}

#[tokio::test]
async fn a_duplicate_closure_is_a_fact_of_the_resolution_that_made_it() {
    use cairn_core::issues::duplicates::of_issue;
    let orch = orch_with_queued_job().await;
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('issue-2', 'p-1', 2, 'Owner', 'backlog', 'backlog', 'none', 1, 1),
                ('issue-3', 'p-1', 3, 'Other', 'backlog', 'backlog', 'none', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
          VALUES('p-2', 'w', 'Elsewhere', 'else', '/tmp/else', 1, 1);
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
          VALUES('issue-x', 'p-2', 1, 'Foreign', 'backlog', 'backlog', 'none', 1, 1);",
    )
    .await
    .unwrap();
    let status = |id: &'static str| {
        let db = db.clone();
        async move {
            db.query_opt_text("SELECT status FROM issues WHERE id = ?1", (id,))
                .await
                .unwrap()
                .unwrap()
        }
    };
    let recorded = || {
        let db = db.clone();
        async move {
            db.query_opt_i64("SELECT COUNT(*) FROM issue_duplicate_resolutions", ())
                .await
                .unwrap()
                .unwrap()
        }
    };

    for owner in ["issue-1", "issue-x", "missing"] {
        close_as_duplicate(&orch, "issue-1", owner, ResolutionActor::Agent)
            .await
            .expect_err(owner);
        assert_eq!(status("issue-1").await, "active", "{owner} left it open");
    }
    assert_eq!(recorded().await, 0);

    close_as_duplicate(&orch, "issue-1", "issue-2", ResolutionActor::Agent)
        .await
        .unwrap();
    assert_eq!(status("issue-1").await, "closed");
    let duplicate = of_issue(&db, "issue-1").await.unwrap();
    assert_eq!(duplicate.duplicate_of.as_deref(), Some("cairn://p/proj/2"));
    let owner = of_issue(&db, "issue-2").await.unwrap();
    assert_eq!(owner.duplicates, vec!["cairn://p/proj/1".to_string()]);

    close_as_duplicate(&orch, "issue-1", "issue-2", ResolutionActor::Agent)
        .await
        .expect("the same owner again is a retry");
    assert_eq!(recorded().await, 1);
    close_as_duplicate(&orch, "issue-1", "issue-3", ResolutionActor::Agent)
        .await
        .expect_err("a different owner");
    close_as_duplicate(&orch, "issue-2", "issue-1", ResolutionActor::Agent)
        .await
        .expect_err("a cycle");
    assert_eq!(status("issue-2").await, "backlog");
    close_as_duplicate(&orch, "issue-2", "issue-3", ResolutionActor::Agent)
        .await
        .unwrap();
    close_as_duplicate(&orch, "issue-3", "issue-1", ResolutionActor::Agent)
        .await
        .expect_err("a three-issue cycle");
    assert_eq!(status("issue-3").await, "backlog");
    update_status(&orch, "issue-2", "backlog", ResolutionActor::Agent)
        .await
        .unwrap();

    update_status(&orch, "issue-1", "backlog", ResolutionActor::Agent)
        .await
        .unwrap();
    assert_eq!(of_issue(&db, "issue-1").await.unwrap(), Default::default());
    assert!(of_issue(&db, "issue-2")
        .await
        .unwrap()
        .duplicates
        .is_empty());
    update_status(&orch, "issue-1", "closed", ResolutionActor::Agent)
        .await
        .unwrap();
    assert_eq!(of_issue(&db, "issue-1").await.unwrap().duplicate_of, None);
    assert_eq!(recorded().await, 2, "reopened closures stay as history");
}

#[tokio::test]
async fn status_resolutions_release_endorsements_without_revival() {
    use cairn_core::issues::crud::endorsement_lifecycle_tests::{assert_released, seed};
    for status in ["merged", "closed", "done"] {
        let orch = orch_with_queued_job().await;
        let db = &orch.db.local;
        seed(db, "issue-1").await;
        db.execute("UPDATE issues SET status='failed' WHERE id='issue-1'", ())
            .await
            .unwrap();
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM issue_endorsements WHERE ended_at IS NULL",
                (),
                |row| row.i64(0)
            )
            .await
            .unwrap(),
            2
        );
        update_status(&orch, "issue-1", status, ResolutionActor::User)
            .await
            .unwrap();
        assert_released(db, "issue-1", status).await;
        update_status(&orch, "issue-1", status, ResolutionActor::User)
            .await
            .unwrap();
        crud::unresolve(db, &*orch.services.clock, "issue-1")
            .await
            .unwrap();
        assert_released(db, "issue-1", status).await;
    }
}

#[tokio::test]
async fn a_failed_project_lookup_never_lets_a_resolution_through_unordered() {
    let orch = orch_with_queued_job().await;
    let counter = std::sync::atomic::AtomicU32::new(0);
    let calls = &counter;
    let flaky = move || async move {
        if calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            Err("database is busy".to_string())
        } else {
            Ok(Some("/tmp/proj".to_string()))
        }
    };
    let hold = revocation_store_lock_with(&orch, "issue-1", flaky)
        .await
        .expect("the retry reads the project");
    assert!(matches!(
        hold,
        Some(cairn_core::internal::orchestrator::EdgeHold::Acquired(_))
    ));
    drop(hold);
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);

    let failing = || async { Err::<Option<String>, _>("database is busy".to_string()) };
    let error = revocation_store_lock_with(&orch, "issue-1", failing)
        .await
        .err()
        .expect("a lookup that keeps failing is an error, not 'no store'");
    assert!(error.contains("database is busy"), "{error}");

    let absent = || async { Ok::<_, String>(None) };
    assert!(revocation_store_lock_with(&orch, "issue-1", absent)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_reopen_does_not_reauthorize_the_session_the_resolution_closed() {
    use cairn_core::runs::branch::{
        publication_authority_in, PublicationAuthority, RetirementCause,
    };
    let orch = orch_with_queued_job().await;
    let db = orch.db.local.clone();
    db.execute_script(
        "
        INSERT INTO jobs(id, project_id, issue_id, node_name, status, branch, current_session_id, created_at, updated_at)
         VALUES('job-live', 'p-1', 'issue-1', 'builder', 'complete', 'agent/proj-1-builder-0', 's-old', 1, 1);
        INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
         VALUES('s-old', 'job-live', 'claude', 'open', 1, 1);
        INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
         VALUES('r-old', 'issue-1', 'p-1', 'job-live', 'live', 's-old', 1, 1);
        ",
    )
    .await
    .unwrap();

    crud::resolve(
        &db,
        &*orch.services.clock,
        "issue-1",
        Resolution::Merged,
        "device",
    )
    .await
    .unwrap();
    crud::unresolve(&db, &*orch.services.clock, "issue-1")
        .await
        .unwrap();

    let PublicationAuthority::Retired(retired) =
        publication_authority_in(&db, "job-live", Some("r-old"), None).await
    else {
        panic!("the session the resolution closed is still refused after the reopen");
    };
    assert_eq!(retired.cause, RetirementCause::SessionClosed);
    assert_eq!(retired.branch, "agent/proj-1-builder-0");

    let successor = db
        .query_opt_text(
            "SELECT current_session_id FROM jobs WHERE id = 'job-live'",
            (),
        )
        .await
        .unwrap()
        .expect("the reopen continues the job in a session");
    assert_ne!(successor, "s-old");
    db.execute(
        "INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
         VALUES('r-new', 'issue-1', 'p-1', 'job-live', 'live', ?1, 2, 2)",
        (successor.as_str(),),
    )
    .await
    .unwrap();
    assert_eq!(
        publication_authority_in(&db, "job-live", Some("r-new"), None).await,
        PublicationAuthority::Authorized,
        "the reopened issue's own work publishes"
    );
}

#[test]
fn a_failed_branch_listing_is_reported_in_the_reply() {
    let update = StatusUpdate {
        branches_unlisted: Some("database is locked".to_string()),
        ..StatusUpdate::default()
    };
    assert_eq!(
        update.report_lines(),
        vec![
            "Branches: could not be listed (database is locked); teardown still retires them."
                .to_string()
        ]
    );
}

#[tokio::test]
async fn an_unsettable_status_is_refused_by_the_preflight() {
    let orch = orch_with_queued_job().await;

    for status in ["active", "waiting", "frobnicate"] {
        check_resolution(&orch, "issue-1", status, None, ResolutionActor::Agent)
            .await
            .expect_err("a derived status is not settable");
    }

    check_resolution(&orch, "issue-1", "backlog", None, ResolutionActor::Agent)
        .await
        .expect("backlog is settable");
}

async fn postcondition_fixture() -> Orchestrator {
    let orch = orch_with_queued_job().await;
    orch.db.local.execute_script(
        "UPDATE jobs SET status='complete' WHERE id='job-queued';
         INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s-post','job-queued','claude','closed',1,1);
         INSERT INTO runs(id,job_id,session_id,project_id,issue_id,status,created_at,updated_at)
           VALUES('r-post','job-queued','s-post','p-1','issue-1','live',1,1);
         INSERT INTO turns(id,session_id,job_id,run_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-post','s-post','job-queued','r-post',1,'running','initial',1,1);"
    ).await.unwrap();
    orch
}

#[tokio::test]
async fn closed_session_censuses_ignore_yields_superseded_in_another_session() {
    let orch = postcondition_fixture().await;
    let db = &orch.db.local;
    db.execute_script(
        "UPDATE turns SET state = 'yielded' WHERE id = 't-post';
         INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s-new','job-queued','claude','open',2,2);
         INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,predecessor_id,created_at,updated_at)
           VALUES('t-new','s-new','job-queued',2,'pending','follow_up','t-post',2,2);",
    )
    .await
    .unwrap();
    let sessions = ["s-post".to_string()];
    for head_update in [
        "UPDATE jobs SET current_turn_id = 't-post' WHERE id = 'job-queued';",
        "UPDATE jobs SET current_turn_id = 't-new' WHERE id = 'job-queued';
         UPDATE turns SET predecessor_id = NULL WHERE id = 't-new';",
    ] {
        db.execute_script(head_update).await.unwrap();
        assert!(jobs_left_on_closed_sessions(db, "issue-1")
            .await
            .unwrap()
            .is_empty());
        assert!(jobs_with_live_turns(db, &sessions)
            .await
            .unwrap()
            .is_empty());
    }

    db.execute_script("UPDATE jobs SET current_turn_id = 't-post' WHERE id = 'job-queued';")
        .await
        .unwrap();
    assert_eq!(
        jobs_left_on_closed_sessions(db, "issue-1").await.unwrap(),
        ["job-queued"]
    );
    assert_eq!(
        jobs_with_live_turns(db, &sessions).await.unwrap(),
        ["job-queued"]
    );
}

#[tokio::test]
async fn postcondition_only_cancellation_reports_success_and_census_failure() {
    let orch = postcondition_fixture().await;
    let resources = settle_work_left_on_closed_sessions(
        &orch,
        &orch.db.local,
        &["s-post".into()],
        "cairn://p/proj/1",
        Resolution::Merged,
        None,
    )
    .await;
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].outcome, SettlementOutcome::Cancelled);
    assert!(resources[0].diagnostic.is_none());

    let broken = cairn_core_base::storage::migrated_test_db("postcondition-census.db").await;
    broken
        .execute_script("ALTER TABLE turns RENAME TO unavailable_turns;")
        .await
        .unwrap();
    let resources = settle_work_left_on_closed_sessions(
        &orch,
        &broken,
        &["s-post".into()],
        "cairn://p/proj/1",
        Resolution::Merged,
        None,
    )
    .await;
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].outcome, SettlementOutcome::CleanupPending);
}

#[tokio::test]
async fn postcondition_only_call_failure_survives_finalization_and_retries_after_reopen() {
    let orch = postcondition_fixture().await;
    let db = &orch.db.local;
    db.execute(
        "INSERT INTO events(id,run_id,turn_id,sequence,timestamp,event_type,data,created_at)
           VALUES('call-post','r-post','t-post',1,1,'assistant',?1,1)",
        (serde_json::json!({
            "eventType":"assistant", "sessionId":"s-post", "isError":false,
            "toolUses":[{"id":"read-post","name":"read","input":{"paths":["file:a"]}}]
        })
        .to_string(),),
    )
    .await
    .unwrap();
    assert_eq!(
        cairn_core::internal::orchestrator::lifecycle::open_call_names(db, "r-post", "t-post")
            .await
            .unwrap()
            .len(),
        1
    );
    db.execute_script(
        "CREATE TRIGGER fail_post_result BEFORE INSERT ON events
         WHEN NEW.event_type='tool_result'
         BEGIN SELECT RAISE(ABORT,'postcondition persistence unavailable'); END;",
    )
    .await
    .unwrap();
    let resources = settle_work_left_on_closed_sessions(
        &orch,
        db,
        &["s-post".into()],
        "cairn://p/proj/1",
        Resolution::Merged,
        None,
    )
    .await;
    assert_eq!(resources.len(), 1);
    assert_eq!(resources[0].outcome, SettlementOutcome::CleanupPending);
    assert!(resources[0]
        .diagnostic
        .as_deref()
        .unwrap()
        .contains("postcondition persistence unavailable"));
    assert!(orch.process_state.run_ids().is_empty());
    assert_eq!(
        db.query_opt_text("SELECT status FROM runs WHERE id='r-post'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("exited")
    );
    let pending = cairn_core::execution::teardown::settle_issue_resources(
        &orch,
        db,
        "issue-1",
        Resolution::Merged,
    )
    .await;
    assert!(pending.iter().any(
        |resource| resource.outcome == SettlementOutcome::CleanupPending
            && resource
                .diagnostic
                .as_deref()
                .is_some_and(|reason| reason.contains("tool-call settlement"))
    ));
    assert_eq!(
        db.query_opt_text("SELECT state FROM turns WHERE id='t-post'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("cancelled")
    );
    cairn_core::execution::teardown::reconcile_resolved_resources(&orch).await;
    assert_eq!(
        cairn_core::internal::orchestrator::lifecycle::open_call_names(db, "r-post", "t-post")
            .await
            .unwrap()
            .len(),
        1
    );
    db.execute_script(
        "DROP TRIGGER fail_post_result;
         UPDATE issues SET status='active',resolution_generation=resolution_generation+1 WHERE id='issue-1';
         INSERT INTO sessions(id,job_id,backend,status,created_at,updated_at)
           VALUES('s-new','job-queued','claude','open',2,2);
         INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t-new','s-new','job-queued',1,'pending','initial',2,2);"
    ).await.unwrap();
    let retry_due = chrono::Utc::now().timestamp_millis()
        + cairn_core::execution::resolution_cleanups::RETRY_CAP_MS;
    cairn_core::execution::teardown::reconcile_resolved_resources_at(&orch, retry_due).await;
    assert!(
        cairn_core::internal::orchestrator::lifecycle::open_call_names(db, "r-post", "t-post")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        db.query_opt_text("SELECT state FROM turns WHERE id='t-new'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("pending")
    );
    cairn_core::execution::teardown::reconcile_resolved_resources(&orch).await;
    assert_eq!(
        db.query_opt(
            "SELECT COUNT(*) FROM events WHERE run_id='r-post' AND event_type='tool_result'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        Some(1)
    );
}

#[test]
fn a_finished_job_holding_its_session_is_stopped_but_not_called_running() {
    let job = |status: &str, holds_process: bool| LiveJob {
        id: "j".into(),
        name: "classify-batch-1".into(),
        status: status.into(),
        holds_process,
        from_dependent_issue: false,
    };
    let finished = job("complete", true);
    assert!(finished.is_started());
    assert_eq!(
        finished.summary(),
        "classify-batch-1 (finished, its session still open)"
    );
    assert_eq!(
        job("running", true).summary(),
        "classify-batch-1 (running now)"
    );
    assert_eq!(
        job("pending", false).summary(),
        "classify-batch-1 (queued, never started)"
    );
    assert!(!job("pending", false).is_started());
}

#[tokio::test]
async fn explicit_reopen_and_generation_pinned_cascade_share_one_order() {
    let orch = orch_with_queued_job().await;
    let db = orch.db.local.clone();
    let hold = crud::lock_resolution(&db, "issue-1").await;
    let reopen = crud::unresolve(&db, &*orch.services.clock, "issue-1");
    tokio::pin!(reopen);
    std::future::poll_fn(|cx| {
        assert!(std::future::Future::poll(reopen.as_mut(), cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    resolve_terminal_locked(
        &orch,
        &db,
        "issue-1",
        Resolution::Merged,
        None,
        StopFailure::Escalates,
        None,
        Some(0),
        0,
        &hold,
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("merged"),
    );
    drop(hold);
    reopen.await.unwrap();

    let hold = crud::lock_resolution(&db, "issue-1").await;
    let before = db
        .query_opt_text("SELECT status FROM jobs WHERE id = 'job-queued'", ())
        .await
        .unwrap();
    let report = resolve_terminal_locked(
        &orch,
        &db,
        "issue-1",
        Resolution::Merged,
        None,
        StopFailure::Escalates,
        None,
        Some(0),
        0,
        &hold,
    )
    .await
    .unwrap();
    assert!(report.resources.is_empty());
    assert_eq!(
        db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-queued'", ())
            .await
            .unwrap(),
        before,
    );
    assert_ne!(
        db.query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("merged"),
    );
}

#[tokio::test]
async fn a_resolution_waits_for_a_publication_holding_the_store_lock() {
    use cairn_core::runs::branch::{publication_authority_in, PublicationAuthority};
    let orch = orch_with_queued_job().await;
    let store =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, std::path::Path::new("/tmp/proj"));
    let publisher = orch
        .acquire_jj_store_lock(
            &store,
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "publisher past its authority check",
        )
        .await;
    assert_eq!(
        publication_authority_in(&orch.db.local, "job-queued", None, None).await,
        PublicationAuthority::Authorized
    );

    let resolver = orch.clone();
    let mut resolving = cairn_common::task::spawn(async move {
        let db = resolver.db.local.clone();
        resolve_terminal(
            &resolver,
            &db,
            "issue-1",
            Resolution::Merged,
            StopFailure::Escalates,
        )
        .await
    });
    let within = std::time::Duration::from_secs(30);
    tokio::select! {
        queued = orch.wait_for_store_lock_waiter(&store, "terminal resolution", within) => {
            assert!(
                queued,
                "the resolution queues on the store lock within {within:?}; queued instead: {:?}",
                orch.jj_store_lock_waiters_for_test(&store)
            );
        }
        finished = &mut resolving => {
            panic!("the resolution finished without queueing behind the publisher: {finished:?}");
        }
    }
    let status = orch
        .db
        .local
        .query_opt_text("SELECT status FROM issues WHERE id = 'issue-1'", ())
        .await
        .unwrap();
    assert_ne!(
        status.as_deref(),
        Some("merged"),
        "nothing is recorded while the publication holds the lock"
    );
    assert!(!resolving.is_finished());

    drop(publisher);
    resolving.await.unwrap().unwrap();
    assert!(matches!(
        publication_authority_in(&orch.db.local, "job-queued", None, None).await,
        PublicationAuthority::Retired(_)
    ));
}
