use super::*;
use cairn_core::execution::teardown::{release_settled_job_environments, settle_issue_resources};
use cairn_core::issues::status::{SettlementOutcome, SettlementResource};
use cairn_core::runs::batches::{detached, BatchControl};
use cairn_core::transitions::Resolution;

async fn resolved_issue(orch: &Orchestrator, jobs: &[&str]) {
    let db = &orch.db.local;
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','default','P','p','',1,1);
         INSERT INTO issues(id,project_id,number,title,status,completed_at,created_at,updated_at)
           VALUES('resolved','p',1,'R','merged',1,1,1),('other','p',2,'O','active',NULL,1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
           VALUES('resolved-batches-other','p','other','running',1,1);",
    )
    .await
    .unwrap();
    for job in jobs {
        db.execute(
            "INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
               VALUES(?1,'p','resolved','complete',1,1)",
            (job.to_string(),),
        )
        .await
        .unwrap();
    }
}

async fn batch_row(orch: &Orchestrator, id: &str, job: &str, commits: bool, state: &str) {
    orch.db
        .local
        .execute(
            "INSERT INTO run_batch_detached(request_id,job_id,run_id,commits,holds_branch,state,reason,created_ms)
               VALUES(?1,?2,'run',?3,?3,?4,'detached',1)",
            (
                id.to_string(),
                job.to_string(),
                commits as i64,
                state.to_string(),
            ),
        )
        .await
        .unwrap();
}

async fn state_of(orch: &Orchestrator, id: &str) -> &'static str {
    detached::load(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap()
        .state
        .as_str()
}

fn owned_live(id: &str, job: &str, commits: bool) -> (Arc<BatchControl>, detached::LiveBatch) {
    let control = BatchControl::with_request_id(id, commits);
    control.set_owner(detached::BatchOwner {
        job_id: job.into(),
        home: None,
    });
    let live = detached::LiveBatch::claim(&control);
    (control, live)
}

fn pending(resources: &[SettlementResource], id: &str) -> Option<String> {
    resources
        .iter()
        .filter(|resource| resource.outcome == SettlementOutcome::CleanupPending)
        .filter_map(|resource| resource.diagnostic.clone())
        .find(|diagnostic| diagnostic.contains(id))
}

#[tokio::test]
async fn a_queued_commitless_batch_leaves_the_queue_when_its_issue_resolves() {
    for (resolution, cause) in [
        (Resolution::Merged, CancelCause::IssueMerged),
        (Resolution::Closed, CancelCause::IssueClosed),
        (Resolution::Done, CancelCause::IssueDone),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let orch = Arc::new(test_orchestrator(temp.path()).await);
        let job = "resolved-batches-queued";
        resolved_issue(&orch, &[job]).await;
        let (sender, _machine) = mpsc::unbounded_channel();
        orch.fleet.attach_announced_executor(sender);
        orch.fleet
            .set_update_hold_for_test(COLOCATED_EXECUTOR_ID, true);
        let id = provenance_request().request_id;
        let (control, live) = owned_live(&id, job, false);
        batch_row(&orch, &id, job, false, "parked").await;
        let mut request = provenance_request();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: request.project_id.clone(),
        };
        request.executor = Some(ExecutorSelector {
            name: Some(cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME.into()),
            ..ExecutorSelector::default()
        });
        assert!(matches!(
            cairn_fleet::connection::candidate_rejection(
                &orch.fleet.lock_connections()[COLOCATED_EXECUTOR_ID],
                PlacementScope::of(&request),
                unix_time_ms(),
            ),
            Some(PlacementRejectionReason::UpdatePending { .. })
        ));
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
            items: vec![cache_batch_item(Vec::new())],
            runner_context_id: None,
            execution_residency: None,
            containment: None,
            node_scratch: None,
        };
        let prepared = orch
            .fleet
            .prepare_execution(orch.residency_ports().as_ref(), &mut request)
            .await
            .expect("a scratch request prepares");
        let submitting = cairn_common::task::spawn({
            let orch = orch.clone();
            async move {
                orch.fleet
                    .execute_prepared_accounted(&*orch, request, Some(batch), prepared, None, None)
                    .await
            }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            while orch.fleet.queue.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the batch is queued");
        assert!(orch.fleet.claimed_executor_of(&id).is_none());

        settle_issue_resources(&orch, &orch.db.local, "resolved", resolution).await;

        let executed = tokio::time::timeout(Duration::from_secs(5), submitting)
            .await
            .expect("a batch no machine took ends without a machine's answer")
            .unwrap();
        assert!(matches!(executed.outcome, CellOutcome::Cancelled { .. }));
        assert_eq!(executed.account.cancel_cause, Some(cause));
        assert_eq!(orch.fleet.queue.len(), 0);
        assert!(orch.fleet.unplaced_stalls().is_empty());
        assert!(control.stop_placement.is_stopped());

        drop(live);
        let settled = settle_issue_resources(&orch, &orch.db.local, "resolved", resolution).await;
        assert_eq!(state_of(&orch, &id).await, "lost");
        assert_eq!(pending(&settled, &id), None, "{settled:?}");
    }
}

#[tokio::test]
async fn rows_left_by_an_earlier_runner_settle_only_on_evidence() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (plain, committing) = ("resolved-batches-plain", "resolved-batches-committing");
    resolved_issue(&orch, &[plain, committing]).await;
    batch_row(&orch, "plain-parked", plain, false, "parked").await;
    batch_row(&orch, "plain-running", plain, false, "running").await;
    batch_row(&orch, "commit-parked", committing, true, "parked").await;
    batch_row(&orch, "commit-running", committing, true, "running").await;
    let other = "resolved-batches-other";
    batch_row(&orch, "other-parked", other, false, "parked").await;

    let resources =
        settle_issue_resources(&orch, &orch.db.local, "resolved", Resolution::Merged).await;

    assert_eq!(
        state_of(&orch, "plain-parked").await,
        "lost",
        "no machine was ever granted it"
    );
    assert_eq!(pending(&resources, "plain-parked"), None);
    for (id, state) in [
        ("plain-running", "running"),
        ("commit-parked", "parked"),
        ("commit-running", "running"),
    ] {
        assert_eq!(
            state_of(&orch, id).await,
            state,
            "an absent machine is not evidence that {id} ended"
        );
        assert!(pending(&resources, id).is_some(), "{id}: {resources:?}");
    }
    assert!(pending(&resources, "plain-running")
        .unwrap()
        .contains("holds no branch"));
    assert_eq!(state_of(&orch, "other-parked").await, "parked");
    assert_eq!(pending(&resources, "other-parked"), None);

    let db = &orch.db.local;
    assert!(
        release_settled_job_environments(&orch, db, &[plain.into()], "cairn://")
            .await
            .is_empty(),
        "a commitless batch holds nothing"
    );
    let held = release_settled_job_environments(&orch, db, &[committing.into()], "cairn://").await;
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].outcome, SettlementOutcome::CleanupPending);
}

#[tokio::test]
async fn a_live_batch_is_stopped_and_only_a_committing_one_keeps_its_hold() {
    for commits in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let job = "resolved-batches-live";
        let id = format!("resolved-live-{commits}");
        resolved_issue(&orch, &[job]).await;
        batch_row(&orch, &id, job, commits, "running").await;
        let (control, _live) = owned_live(&id, job, commits);

        let resources =
            settle_issue_resources(&orch, &orch.db.local, "resolved", Resolution::Merged).await;

        assert!(control.stop_placement.is_stopped());
        assert_eq!(control.cancelled().unwrap().by, "issue resolution (merged)");
        let diagnostic = pending(&resources, &id).expect("its result has not settled");
        assert_eq!(
            diagnostic.contains("holds no branch"),
            !commits,
            "{diagnostic}"
        );
        assert_eq!(state_of(&orch, &id).await, "running");
        let held =
            release_settled_job_environments(&orch, &orch.db.local, &[job.into()], "cairn://")
                .await;
        assert_eq!(held.len(), usize::from(commits), "{held:?}");
    }
}
