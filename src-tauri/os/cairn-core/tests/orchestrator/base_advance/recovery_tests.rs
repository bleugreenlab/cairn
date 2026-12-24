use cairn_core::internal::orchestrator::base_advance::preparation::testing::{
    git, Harness, BRANCH, MAIN_LINE,
};
use cairn_core::internal::orchestrator::base_advance::preparation::{
    persist_preparation_recoveries, PreparationPurpose, PreparationRefusal,
};
use cairn_core::internal::orchestrator::base_advance::retirement;
use cairn_core::internal::orchestrator::branch_recovery;
use cairn_core::preparation_harness_or_skip as harness_or_skip;

async fn upkeep(h: &Harness) {
    retirement::upkeep_pass(&h.orch, &retirement::LegacyQueue::default()).await;
}

async fn make_due(h: &Harness) {
    h.db.execute("UPDATE jj_branch_recoveries SET next_repair_at = 0", ())
        .await
        .unwrap();
}

fn store_coordinates() -> cairn_core_base::jj::RecoveryCoordinates {
    cairn_core_base::jj::RecoveryCoordinates {
        scope: cairn_core_base::jj::RecoveryScope::Store,
        phase: cairn_core_base::jj::RollbackFailurePhase::RestoreOutcomeUnknown,
        pre_op: Some("0".repeat(40)),
        pre_view: None,
        pre_git: None,
        failed_view: None,
        bookmarks: Vec::new(),
        survivors: Vec::new(),
        evidence: vec!["test".into()],
    }
}

async fn fenced_refusal(h: &Harness, purpose: PreparationPurpose) -> String {
    match h.prepare(purpose).await.err() {
        Some(PreparationRefusal::Fenced { refusal }) => refusal,
        Some(other) => panic!("refused, but not by the fence: {other}"),
        None => panic!("prepared through a recovery fence"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_unrecorded_recovery_survives_a_restart_until_upkeep_records_it() {
    let h = harness_or_skip!("recovery_marker");
    h.db.execute(
        "ALTER TABLE jj_branch_recoveries RENAME TO jj_branch_recoveries_away",
        (),
    )
    .await
    .unwrap();
    branch_recovery::record_recoveries(
        &h.db,
        "proj-1",
        &h.store,
        Some(BRANCH),
        branch_recovery::BUDGET_AUTOMATIC,
        "test",
        vec![store_coordinates()],
    )
    .await
    .unwrap_err();
    let marker = h.store.join(".jj/cairn-unrecorded-recoveries.json");
    assert!(marker.exists());

    branch_recovery::forget_process_state_for_test();
    fenced_refusal(&h, PreparationPurpose::Check).await;

    upkeep(&h).await;
    assert!(
        marker.exists(),
        "the marker is removed only after a recorded insert"
    );

    h.db.execute(
        "ALTER TABLE jj_branch_recoveries_away RENAME TO jj_branch_recoveries",
        (),
    )
    .await
    .unwrap();
    upkeep(&h).await;
    assert!(!marker.exists(), "recorded, so the marker is gone");
    let fences = branch_recovery::fences(&h.db, &h.store).await.unwrap();
    assert_eq!(fences.len(), 1, "the recovery now stands in the table");
    assert_eq!(fences[0].scope, cairn_core_base::jj::RecoveryScope::Store);
    fenced_refusal(&h, PreparationPurpose::OwnerCommit).await;

    std::fs::write(&marker, "not json").unwrap();
    branch_recovery::refuse_if_fenced(&h.db, &h.store, &["agent/other"], "Probe")
        .await
        .unwrap_err();
    std::fs::remove_file(&marker).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_recovery_that_cannot_be_persisted_keeps_the_store_refused() {
    let h = harness_or_skip!("recovery_unpersisted");
    h.db.execute("DROP TABLE jj_branch_recoveries", ())
        .await
        .unwrap();
    persist_preparation_recoveries(
        &h.db,
        "proj-1",
        &h.store,
        BRANCH,
        false,
        "test transaction",
        vec![store_coordinates()],
    )
    .await
    .expect("a recovery was taken");
    fenced_refusal(&h, PreparationPurpose::Check).await;
    assert!(
        h.wakes().await.is_empty(),
        "a fence refusal is no conflict observation: it wakes nobody"
    );
    branch_recovery::forget_process_state_for_test();
}

const RETIRED: &str = "agent/retired";

fn git_ref(h: &Harness, bookmark: &str) -> Option<String> {
    let out = cairn_core::internal::env::git()
        .args([
            "rev-parse",
            "--verify",
            "-q",
            &format!("refs/heads/{bookmark}"),
        ])
        .current_dir(&h.repo)
        .output()
        .unwrap();
    out.status
        .success()
        .then(|| String::from_utf8(out.stdout).unwrap().trim().to_string())
}

async fn merged_missing_recovery_fixture(h: &Harness) -> String {
    let own = h.commit(&h.branch_ws, BRANCH, "own.txt", "own\n");
    let squash = h.commit(&h.main_ws, MAIN_LINE, "own.txt", "own\n");
    h.set_bookmark("main", &squash);
    h.set_bookmark(RETIRED, &own);
    cairn_core_base::jj::export_git_verified(
        &h.jj,
        &h.store,
        true,
        "fixture export",
        &[(RETIRED, &own), ("main", &squash)],
    )
    .unwrap();
    assert!(!h.is_ancestor(&own, &squash));
    assert_eq!(
        git(&h.repo, &["rev-parse", &format!("{own}^{{tree}}")]),
        git(&h.repo, &["rev-parse", &format!("{squash}^{{tree}}")])
    );
    h.set_bookmark(BRANCH, &squash);
    cairn_core_base::jj::export_git_verified(
        &h.jj,
        &h.store,
        true,
        "failed export",
        &[(BRANCH, &squash)],
    )
    .unwrap();
    git(
        &h.repo,
        &["update-ref", "-d", &format!("refs/heads/{RETIRED}")],
    );
    let coordinates = cairn_core_base::jj::RecoveryCoordinates {
        scope: cairn_core_base::jj::RecoveryScope::Branch,
        phase: cairn_core_base::jj::RollbackFailurePhase::ExportUnverified,
        pre_op: Some(cairn_core_base::jj::operation_id(&h.jj, &h.store).unwrap()),
        pre_view: None,
        pre_git: None,
        failed_view: None,
        bookmarks: vec![
            cairn_core_base::jj::BookmarkRecovery {
                bookmark: BRANCH.into(),
                pre: cairn_vcs::BookmarkState::normal(&own),
                pre_git: Some(own.clone()),
                failed: cairn_vcs::BookmarkState::normal(&squash),
            },
            cairn_core_base::jj::BookmarkRecovery {
                bookmark: RETIRED.into(),
                pre: cairn_vcs::BookmarkState::normal(&own),
                pre_git: Some(own.clone()),
                failed: cairn_vcs::BookmarkState::normal(&own),
            },
        ],
        survivors: vec![],
        evidence: vec!["two-bookmark rollback export failed".into()],
    };
    branch_recovery::record_recoveries(
        &h.db,
        "proj-1",
        &h.store,
        Some(BRANCH),
        branch_recovery::BUDGET_AUTOMATIC,
        "fixture",
        vec![coordinates],
    )
    .await
    .unwrap();
    own
}

async fn record_retired_owner(h: &Harness, issue_status: &str) {
    h.db.execute_script(format!(
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
         VALUES ('retired-issue', 'proj-1', 2, 'Retired', '{issue_status}', 1, 1);
         INSERT INTO jobs (id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
         VALUES ('retired-job', 'retired-issue', 'proj-1', 'complete', '{RETIRED}', 'main', 1, 1);
         INSERT INTO merge_requests (id, job_id, issue_id, project_id, title, status, source_branch, target_branch, opened_at, updated_at)
         VALUES ('retired-pr', 'retired-job', 'retired-issue', 'proj-1', 'Retired', 'merged', '{RETIRED}', 'main', 1, 1);"
    ))
    .await
    .unwrap();
}

async fn repair_now(h: &Harness) {
    make_due(h).await;
    upkeep(h).await;
}

fn retired_in_store(h: &Harness) -> Option<String> {
    cairn_vcs::read_local_bookmark_view(&h.store)
        .unwrap()
        .bookmarks
        .get(RETIRED)
        .and_then(|state| state.commit().map(str::to_string))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn automatic_recovery_does_not_overwrite_a_foreign_git_head() {
    let h = harness_or_skip!("recovery_merged_foreign_git");
    let own = merged_missing_recovery_fixture(&h).await;
    record_retired_owner(&h, "merged").await;
    let foreign = h.tip("main");
    git(
        &h.repo,
        &["update-ref", &format!("refs/heads/{RETIRED}"), &foreign],
    );
    repair_now(&h).await;
    assert_eq!(
        branch_recovery::fences(&h.db, &h.store)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(git_ref(&h, RETIRED), Some(foreign));
    assert_eq!(retired_in_store(&h), Some(own));
}
