use cairn_common::executor_protocol::{
    ExecutorMessage, RepositoryLocator, ResidencyOperation, ResidencyResult,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use cairn_core::internal::fleet::{CoreFleetInternal2, DispatchFleetExt};
use cairn_core::internal::orchestrator::{base_advance::*, Orchestrator};
use cairn_core_base::jj::RECONCILE_TIMEOUT;
use cairn_core_base::routing::owning_db_for_job;
use cairn_core_base::services::terminal_checkout::CheckoutHoldCause;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;
use cairn_fleet::residency_store::ResidencyRoute;
use cairn_fleet::testing::{fleet_entry_at, materialization_read_cell};
use cairn_fleet::unix_time_ms;
use std::path::Path;

#[tokio::test]
async fn replay_comparison_missing_tip_read_error_and_exhausted_budget_are_unreadable() {
    let store = tempfile::tempdir().unwrap();
    let jj = cairn_core_base::jj::JjEnv::resolve("jj", store.path());
    let tip = "missing-tip".to_string();
    assert_eq!(
        read_replayed_patch(&jj, store.path(), None, Some(&tip), &tip, Default::default).0,
        ReplayComparison::Unreadable {
            reason: "missing before or after tip".to_string()
        }
    );
    let (error, _) = read_replayed_patch(
        &jj,
        store.path(),
        Some(&tip),
        Some(&tip),
        &tip,
        Default::default,
    );
    assert!(matches!(error, ReplayComparison::Unreadable { .. }));
    let timed = compare_replayed_patch_bounded(
        jj,
        store.path().to_path_buf(),
        tip.clone(),
        tip.clone(),
        tip,
        None,
        std::time::Duration::ZERO,
    )
    .await;
    assert!(matches!(timed, ReplayComparison::Unreadable { .. }));
}

#[test]
fn a_patch_drops_only_sections_whose_path_is_declared() {
    let section = |header: &str, line: &str| format!("diff --git {header}\n@@\n{line}\n");
    let kept = [
        section(
            "a/src/b/lib.rs b/src/b/lib.rs",
            "+diff --git a/x.gen b/x.gen",
        ),
        section(r#""a/\303\251.gen" "b/\303\251.gen""#, "+quoted"),
    ]
    .concat();
    let declared = section("a/x b/y.gen b/x b/y.gen", "+derived");
    let covers = |path: &str| path.ends_with(".gen");
    assert_eq!(
        patch_outside(&format!("{declared}{kept}{declared}"), covers),
        kept
    );
}

#[test]
fn gained_paths_are_the_undeclared_sections_only_the_later_patch_has() {
    let section = |header: &str| format!("diff --git {header}\n@@\n+line\n");
    let kept = section("a/kept.rs b/kept.rs");
    let quoted = section(r#""a/d/\303\251 \"q\".rs" "b/d/\303\251 \"q\".rs""#);
    let after = [
        kept.clone(),
        section("a/new b/x.rs b/new b/x.rs"),
        quoted.clone(),
        section("a/out.gen b/out.gen"),
        section(r#""a/\303\251.gen" "b/\303\251.gen""#),
    ]
    .concat();
    let covers = |path: &str| path.ends_with(".gen");
    let before = format!("{kept}{}", section("a/lost.rs b/lost.rs"));
    assert_eq!(
        gained_patch_paths(&before, &after, covers),
        ["new b/x.rs", "d/é \"q\".rs"]
    );
    assert!(gained_patch_paths(&format!("{before}{quoted}"), &quoted, covers).is_empty());
}

use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{MockGitClient, TestServicesBuilder};
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::path::PathBuf;
use std::sync::Arc;

#[tokio::test]
async fn publication_authority_uses_the_configured_default_and_literal_store_identity() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    let repository = tempfile::tempdir().unwrap();
    let config = repository.path().join(".cairn/config.yaml");
    std::fs::create_dir_all(config.parent().unwrap()).unwrap();
    let settings = "defaultBranch: trunk\n";
    std::fs::write(&config, settings).unwrap();
    db.execute(
        "UPDATE projects SET repo_path = ?1 WHERE id = 'proj-1'",
        (repository.path().to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET branch = 'trunk' WHERE id = 'job-clean'",
        (),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db, MockGitClient::new());
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repository.path());
    std::fs::create_dir_all(&store).unwrap();

    assert_eq!(
        load_project_default_branch(&orch.db.local, &orch.config_dir, "proj-1")
            .await
            .unwrap()
            .as_deref(),
        Some("trunk")
    );
    assert!(
        managed_publication_claims(&orch, &store, "trunk")
            .await
            .unwrap()
            .is_none(),
        "a job naming the integration default cannot authorize rewriting it"
    );
    assert!(managed_publication_claims(&orch, &store, "unmanaged")
        .await
        .unwrap()
        .is_none());
    let managed = managed_publication_claims(&orch, &store.join("."), "agent/overlap")
        .await
        .unwrap();
    assert!(
        managed.is_some_and(|claims| claims.is_empty()),
        "the literal managed branch is authorized even before any accepted drops exist"
    );
    assert_eq!(std::fs::read_to_string(&config).unwrap(), settings);
    let stored = orch
        .db
        .local
        .query_one(
            "SELECT default_branch FROM projects WHERE id = 'proj-1'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        stored, "main",
        "resolving settings never rewrites the project row"
    );
}

#[tokio::test]
async fn a_panicking_sweep_pass_does_not_retire_the_loop() {
    let passes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for attempt in 0..3 {
        let counter = passes.clone();
        let outcome = supervised_sweep_pass(async move {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt == 0 {
                panic!("dirty pages should be empty for read txn");
            }
        })
        .await;
        assert_eq!(
            outcome.is_err(),
            attempt == 0,
            "the panicking pass reports, and only it reports"
        );
    }
    assert_eq!(
        passes.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "every pass after the panic still ran"
    );
}

#[tokio::test]
async fn a_sessionless_replay_refuses_the_keys_that_need_a_session() {
    let db = Arc::new(migrated_db().await);
    seed_base_advance_fixture(&db).await;
    let root = tempfile::tempdir().unwrap().keep();
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    let fingerprinted = request_branch_replay(
        &orch,
        &db,
        "job-clean",
        "agent/clean",
        Some("base:ours:theirs"),
        false,
        None,
    )
    .await
    .expect_err("a fingerprint pins session coordinates that do not exist");
    assert!(
        fingerprinted.contains("no open rebase session") && fingerprinted.contains("without one"),
        "the refusal names the missing artifact and the way forward: {fingerprinted}"
    );

    let restored = request_branch_replay(&orch, &db, "job-clean", "agent/clean", None, true, None)
        .await
        .expect_err("there is no set of conflicting paths to restore");
    assert!(
        restored.contains("CONFLICTING paths") && restored.contains("Request a plain"),
        "the refusal explains the scope it cannot resolve and offers the plain replay: \
             {restored}"
    );
}

async fn text_field(db: &LocalDb, sql: &'static str, id: &str) -> Option<String> {
    let id = id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn.query(sql, params![id]).await?;
            match rows.next().await? {
                Some(row) => row.opt_text(0),
                None => Ok(None),
            }
        })
    })
    .await
    .unwrap()
}

const JOB_BASE: &str = "SELECT base_branch FROM jobs WHERE id = ?1";
const MR_TARGET: &str = "SELECT target_branch FROM merge_requests WHERE id = ?1";

#[tokio::test]
async fn failed_publication_invalidates_the_open_pull_requests_cached_verdict() {
    let db = Arc::new(migrated_db().await);
    seed_base_advance_fixture(&db).await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-2', 'default', 'Other', 'other', '/other', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-other', 'proj-2', 1, 'Other', 'active', 1, 1);
             INSERT INTO jobs (id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
               VALUES ('job-other', 'issue-other', 'proj-2', 'running', 'agent/clean', 'main', 1, 1);
             INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                status, github_state, github_mergeable, github_fetched_at, opened_at, updated_at)
             VALUES
               ('mr-open', 'job-clean', 'proj-1', 'issue-3', 'Open',
                'agent/clean', 'main', 'open', 'OPEN', 'MERGEABLE', 100, 1, 1),
               ('mr-github-resolved', 'job-overlap', 'proj-1', 'issue-2', 'Resolved remotely',
                'agent/clean', 'main', 'open', 'MERGED', 'MERGEABLE', 100, 1, 1),
               ('mr-other-project', 'job-other', 'proj-2', 'issue-other', 'Other project',
                'agent/clean', 'main', 'open', 'OPEN', 'MERGEABLE', 100, 1, 1);",
    )
    .await
    .unwrap();
    let root = tempfile::tempdir().unwrap().keep();
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();

    mark_publication_unconfirmed(&orch, &db, "proj-1", "agent/clean")
        .await
        .unwrap();

    let open: (String, Option<i64>) = db
        .query_one(
            "SELECT github_mergeable, github_fetched_at FROM merge_requests WHERE id = 'mr-open'",
            (),
            |row| Ok((row.text(0)?, row.opt_i64(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(open, ("UNKNOWN".to_string(), None));
    for (id, reason) in [
        (
            "mr-github-resolved",
            "GitHub-resolved pull requests are historical records",
        ),
        (
            "mr-other-project",
            "the same branch name in another project is unrelated",
        ),
    ] {
        assert_eq!(
            text_field(
                &db,
                "SELECT github_mergeable FROM merge_requests WHERE id = ?1",
                id,
            )
            .await
            .as_deref(),
            Some("MERGEABLE"),
            "{reason} and must not be rewritten"
        );
    }
}

#[tokio::test]
async fn merging_a_parent_re_points_the_work_cut_from_its_branch() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    db.execute_script(
        "
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
              VALUES ('issue-child', 'proj-1', 5, 'Child', 'active', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES ('exec-5', 'recipe-default', 'issue-child', 'proj-1', 'running', 1, 1);
            INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
              VALUES ('job-child', 'exec-5', 'node', 'issue-child', 'proj-1', 'running', 'agent/child', 'agent/merged', 1, 1);
            INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
              VALUES ('mr-child', 'job-child', 'proj-1', 'issue-child', 'PR', 'agent/child', 'agent/merged', 'open', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
              VALUES ('issue-done', 'proj-1', 6, 'Done', 'merged', 1, 1);
            INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
              VALUES ('exec-6', 'recipe-default', 'issue-done', 'proj-1', 'complete', 1, 1);
            INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
              VALUES ('job-done', 'exec-6', 'node', 'issue-done', 'proj-1', 'complete', 'agent/done', 'agent/merged', 1, 1);
            ",
    )
    .await
    .unwrap();

    let orch = test_orchestrator(migrated_db().await, MockGitClient::new());
    let guard = orch
        .acquire_jj_store_lock(
            Path::new("/fixture/store"),
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "test declared-base repoint",
        )
        .await;
    repoint_children_of_merged_branch(&db, &guard, "proj-1", "agent/merged", "integration")
        .await
        .unwrap();

    assert_eq!(
        text_field(&db, JOB_BASE, "job-child").await.as_deref(),
        Some("integration"),
        "the child is cut from what its parent merged into"
    );
    assert_eq!(
        text_field(&db, MR_TARGET, "mr-child").await.as_deref(),
        Some("integration"),
        "the open pull request follows, so nothing later tries to merge into a deleted branch"
    );
    assert_eq!(
        text_field(&db, JOB_BASE, "job-done").await.as_deref(),
        Some("agent/merged"),
        "work that resolved alongside its parent keeps the record of where it was cut from"
    );

    db.execute_script(
        "CREATE TRIGGER refuse_child_retarget BEFORE UPDATE OF target_branch ON merge_requests
             WHEN NEW.target_branch = 'refused-base'
             BEGIN SELECT RAISE(ABORT, 'retarget refused'); END;",
    )
    .await
    .unwrap();
    let error =
        repoint_children_of_merged_branch(&db, &guard, "proj-1", "integration", "refused-base")
            .await
            .unwrap_err();
    assert!(error.contains("retarget refused"), "{error}");
    assert_eq!(
        text_field(&db, JOB_BASE, "job-child").await.as_deref(),
        Some("integration"),
        "a refused PR retarget must roll back the job's relationship too"
    );
    assert_eq!(
        text_field(&db, MR_TARGET, "mr-child").await.as_deref(),
        Some("integration")
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_replay_after_its_parent_merged_lands_on_the_surviving_base() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        eprintln!("skipping a_replay_after_its_parent_merged_lands_on_the_surviving_base: no jj");
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    cairn_core_base::jj::tests::init_project(project.path());
    cairn_core_base::jj::tests::git(project.path(), &["checkout", "-q", "-b", "agent/child"]);
    std::fs::write(project.path().join("child.rs"), "child\n").unwrap();
    cairn_core_base::jj::tests::git(project.path(), &["add", "-A"]);
    cairn_core_base::jj::tests::git(project.path(), &["commit", "-q", "-m", "child"]);
    cairn_core_base::jj::tests::git(project.path(), &["checkout", "-q", "main"]);

    let db = Arc::new(migrated_db().await);
    db.execute_script(format!(
        "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
              VALUES ('proj-1', 'default', 'Project', 'proj', '{repo}', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
              VALUES ('issue-child', 'proj-1', 1, 'Child', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, base_branch, created_at, updated_at)
              VALUES ('job-child', 'proj-1', 'issue-child', 'running', 'agent/child', 'agent/deleted-parent', 1, 1);
            ",
        repo = project.path().display()
    ))
    .await
    .unwrap();

    let root = home.path().to_path_buf();
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().build()),
        root.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.clone())
    .build();
    let jj = cairn_core_base::jj::environment(&bin, &root);
    let store = cairn_core_base::jj::project_store_dir(&root, project.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, project.path()).unwrap();

    let summary = request_branch_replay(&orch, &db, "job-child", "agent/child", None, false, None)
        .await
        .expect("a deleted base is not a dead end");

    assert!(
        summary.contains("agent/deleted-parent")
            && summary.contains("no longer exists")
            && summary.contains("`main`"),
        "the answer names the base that vanished and the one it is measured against: {summary}"
    );
    assert_eq!(
        text_field(&db, JOB_BASE, "job-child").await.as_deref(),
        Some("main"),
        "the correction is durable, so the next surface to ask gets the same answer"
    );
}

fn held() -> Result<Option<InflightRunBatch>, String> {
    Ok(Some(InflightRunBatch {
        job_id: "job-builder".into(),
        holder: Some("cairn://p/cairn/5069/1/builder".into()),
        request_id: "ba0e0085".into(),
        number: Some(cairn_core::runs::batches::detached::BatchNumber::Call(3)),
        label: Some("rust-tests on main".into()),
        parked_at_ms: 1_760_788_078_000,
        detached_because: None,
        progress: None,
    }))
}

#[test]
fn the_hold_names_the_running_item_and_offers_the_batch_cancel() {
    use cairn_core::runs::batches::detached::BatchProgress;
    let started = 1_760_788_078_000;
    let mut batch = held().unwrap().unwrap();
    batch.progress = Some(BatchProgress::Running {
        index: 2,
        total: 5,
        header: "cargo nextest run -p cairn-core".into(),
        since_ms: started,
        note: None,
    });
    assert!(
        batch
            .describe_at(started + 14 * 60_000)
            .contains("now running item 3 of 5 (`cargo nextest run -p cairn-core`) for 14m 0s"),
        "{}",
        batch.describe_at(started + 14 * 60_000)
    );
    let said = mutation_boundary_hold(&Ok(Some(batch)), &[]);
    assert!(said.contains("now running item 3 of 5"), "{said}");
    assert!(
        said.contains(
            "target:\"cairn://p/cairn/5069/1/builder/calls/3\",mode:\"patch\",payload:{action:\"cancel\"}"
        ),
        "offers the batch's own cancel: {said}"
    );
    assert!(said.contains("cancel_holding_batch:true"), "{said}");
    assert!(said.contains("operator stops the node"), "{said}");
    assert!(said.contains("Ending a turn does not release it"), "{said}");
    assert!(
        said.contains("next commit, requested check or run, or merge"),
        "{said}"
    );
    assert!(!said.contains("stopping the turn"), "{said}");
    assert!(!said.contains("or is stopped"), "{said}");

    let mut inline = held().unwrap().unwrap();
    inline.detached_because = Some(cairn_core::runs::batches::detached::INLINE_CAPTURE.into());
    let inline = inline.describe_at(started);
    assert!(inline.contains("granted a machine at"), "{inline}");
    assert!(!inline.contains("captured since"), "{inline}");
    assert!(inline.contains("its call is waiting inline"), "{inline}");
    assert!(!inline.contains("detached"), "{inline}");

    let mut task = held().unwrap().unwrap();
    task.holder = Some("cairn://p/cairn/5069/1/builder/task/verify".into());
    assert_eq!(
        task.cancel_uri().as_deref(),
        Some("cairn://p/cairn/5069/1/builder/task/verify/calls/3")
    );
    let mut unresolved = held().unwrap().unwrap();
    unresolved.holder = None;
    let said = mutation_boundary_hold(&Ok(Some(unresolved)), &[]);
    assert!(said.contains("`calls/3` under job `job-builder`"), "{said}");
    assert!(!said.contains("ba0e0085"), "{said}");
}

#[test]
fn a_host_run_batch_does_not_hold_the_branch() {
    let host = r#"{"kind":"run_batch","request_id":"r","commits":false,"host":true}"#;
    assert_eq!(run_batch_from_wait("job".into(), host, 1), None);
    let legacy = r#"{"kind":"run_batch","request_id":"r","commits":true}"#;
    assert_eq!(
        run_batch_from_wait("job".into(), legacy, 1).map(|batch| batch.request_id),
        Some("r".to_string())
    );
}

#[tokio::test]
async fn commitless_waits_and_legacy_detached_holds_leave_the_branch_free() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    for sql in [
        "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('snapshot-session','job-overlap','open','backend',1,1)",
        "UPDATE runs SET session_id='snapshot-session' WHERE id='run-job-overlap'",
        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('snapshot-turn','snapshot-session','run-job-overlap','job-overlap',1,'yielded','initial',1,1)",
        r#"INSERT INTO agent_waits (id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES ('snapshot-wait','job-overlap','run-job-overlap','snapshot-session','snapshot-turn','snapshot-tool','{"kind":"run_batch","request_id":"snapshot-request","commits":false,"verdict_only":false,"host":false}','pending',1)"#,
        "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms) VALUES ('legacy-check-wrapper','job-overlap','run-job-overlap','cairn check run rust-tests',0,1,'running','old cached hold',2)",
        "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms) VALUES ('parked-check-wrapper','job-overlap','run-job-overlap','cairn check run rust-tests',0,1,'parked','waiting for memory',3)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    for state in ["pending", "resolving", "resolved"] {
        db.execute(
            "UPDATE agent_waits SET state=?1 WHERE id='snapshot-wait'",
            [state],
        )
        .await
        .unwrap();
        assert!(
            inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
                .await
                .unwrap()
                .is_none(),
            "a commitless wrapper holds nothing, including a {state} wait or legacy cached hold"
        );
    }
    db.execute(
        "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms) VALUES ('captured-commit','job-overlap','run-job-overlap','generate source',1,0,'running','granted a machine',4)",
        (),
    )
    .await
    .unwrap();
    let committing = inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
        .await
        .unwrap()
        .expect("a granted committing batch holds regardless of its cached hold bit");
    assert_eq!(committing.request_id, "captured-commit");
    db.execute(
        "UPDATE run_batch_detached SET state='settled' WHERE request_id='captured-commit'",
        (),
    )
    .await
    .unwrap();
    assert!(
        inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_published_batch_holds_nothing_while_its_call_waits() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    for sql in [
        "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('waiting-session','job-overlap','open','backend',1,1)",
        "UPDATE runs SET session_id='waiting-session' WHERE id='run-job-overlap'",
        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('waiting-turn','waiting-session','run-job-overlap','job-overlap',1,'running','initial',1,1)",
        r#"INSERT INTO agent_waits (id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES ('committing-wait','job-overlap','run-job-overlap','waiting-session','waiting-turn','waiting-tool','{"kind":"run_batch","request_id":"committing","commits":true,"verdict_only":false,"host":false}','pending',1)"#,
        "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms) VALUES ('committing','job-overlap','run-job-overlap','generate source',1,1,'running','its committing call is still waiting inline',2)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    for batch_state in ["parked", "lost", "settled"] {
        db.execute(
            "UPDATE run_batch_detached SET state=?1, holds_branch=1 WHERE request_id='committing'",
            (batch_state.to_string(),),
        )
        .await
        .unwrap();
        for wait_state in ["pending", "resolving"] {
            db.execute(
                "UPDATE agent_waits SET state=?1 WHERE id='committing-wait'",
                (wait_state.to_string(),),
            )
            .await
            .unwrap();
            assert!(
                inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
                    .await.unwrap().is_none(),
                "a {batch_state} canonical batch suppresses its {wait_state} wait despite a cached hold"
            );
        }
    }
    db.execute(
        "UPDATE run_batch_detached SET state='running', holds_branch=0, settlement_json='{ \"granted_ms\": 2000 }' WHERE request_id='committing'",
        (),
    )
    .await
    .unwrap();
    let held = inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
        .await
        .unwrap()
        .expect("an unpublished committing batch holds its branch");
    assert_eq!(
        held.parked_at_ms, 2000,
        "the wait reports grant time, not filing time"
    );
    let clause = held.describe_at(3000);
    assert!(clause.contains("granted a machine at"), "{clause}");
    assert!(!clause.contains("captured since"), "{clause}");
    assert_eq!(held.request_id, "committing");
    db.execute(
        "UPDATE agent_waits SET state='resolved' WHERE id='committing-wait'",
        (),
    )
    .await
    .unwrap();
    let detached = inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        detached.parked_at_ms, 2000,
        "the detached row also reports grant time"
    );
    db.execute(
        "UPDATE agent_waits SET state='pending' WHERE id='committing-wait'",
        (),
    )
    .await
    .unwrap();

    db.execute(
        "UPDATE run_batch_detached SET published_ms=3, holds_branch=0 WHERE request_id='committing'",
        (),
    )
    .await
    .unwrap();
    assert!(
        inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
            .await
            .unwrap()
            .is_none(),
        "its open wait and unsettled row no longer hold the branch"
    );
    db.execute(
        "DELETE FROM run_batch_detached WHERE request_id='committing'",
        (),
    )
    .await
    .unwrap();
    assert!(
        inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
            .await
            .unwrap()
            .is_some(),
        "a legacy committing wait with no detached row still fails closed"
    );
}

#[tokio::test]
async fn the_reported_hold_spans_every_live_job_sharing_the_branch() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    for sql in [
        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at) VALUES ('job-child','exec-2','node','issue-2','proj-1','running','agent/overlap','integration',1,1)",
        "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-child','job-child','open','backend',1,1)",
        "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-child','issue-2','proj-1','job-child','live','session-child',1,1)",
        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('turn-child','session-child','run-child','job-child',1,'yielded','initial',1,1)",
        "INSERT INTO agent_waits (id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES ('wait-child','job-child','run-child','session-child','turn-child','tool-child','{\"kind\":\"run_batch\",\"request_id\":\"request-child\",\"commits\":true,\"label\":\"child suite\"}','pending',1)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }

    let hold = inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap").await;
    let batch = hold
        .clone()
        .unwrap()
        .expect("the child's batch holds the shared branch");
    assert_eq!(batch.job_id, "job-child");
    assert_eq!(batch.request_id, "request-child");
    assert!(
        batch.holder.is_some() || batch.describe().contains("job `job-child`"),
        "names whose turn to stop: {}",
        batch.describe()
    );
    let said = mutation_boundary_hold(&hold, &[]);
    assert!(
        said.contains("`cairn:@/requests/request-child`") && !said.contains("nothing holds"),
        "{said}"
    );

    assert!(
        inflight_run_batch_on_branch(&db, "job-clean", "agent/clean")
            .await
            .unwrap()
            .is_none(),
        "another branch's batch holds nothing here"
    );

    for sql in [
        "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-parent','job-overlap','open','backend',1,1)",
        "UPDATE runs SET session_id='session-parent' WHERE id='run-job-overlap'",
        "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('turn-parent','session-parent','run-job-overlap','job-overlap',1,'yielded','initial',1,1)",
        "INSERT INTO agent_waits (id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES ('wait-parent','job-overlap','run-job-overlap','session-parent','turn-parent','tool-parent','{\"kind\":\"run_batch\",\"request_id\":\"request-parent\",\"commits\":true}','pending',5)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    let own = inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(own.request_id, "request-parent");
    let child_view = inflight_run_batch_on_branch(&db, "job-child", "agent/overlap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(child_view.request_id, "request-child");

    let publishing = inflight_run_batch_except(
        &db,
        "proj-1",
        "agent/overlap",
        Some("job-overlap"),
        Some(("job-overlap", "request-parent")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        publishing.request_id, "request-child",
        "excluding the publisher must continue scanning"
    );
    let not_own = inflight_run_batch_except(
        &db,
        "proj-1",
        "agent/overlap",
        Some("job-overlap"),
        Some(("job-overlap", "request-child")),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        not_own.request_id, "request-parent",
        "another job's request cannot grant admission"
    );
    db.execute(
        "UPDATE agent_waits SET state = 'resolved' WHERE id = 'wait-child'",
        (),
    )
    .await
    .unwrap();
    assert!(
        inflight_run_batch_except(
            &db,
            "proj-1",
            "agent/overlap",
            Some("job-overlap"),
            Some(("job-overlap", "request-parent")),
        )
        .await
        .unwrap()
        .is_none(),
        "the publisher must not wait for its own suspension to resolve"
    );
    assert_eq!(
        inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
            .await
            .unwrap()
            .unwrap()
            .request_id,
        "request-parent",
        "ordinary callers still honor the publisher's wait",
    );
}

#[tokio::test]
async fn a_batch_running_detached_holds_its_branch_until_it_settles() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    for sql in [
        "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms) VALUES('req-detached','job-overlap','run-job-overlap','cargo test',1,1,'running','its wait was abandoned while the batch ran',7)",
        "INSERT INTO run_batch_detached(request_id,job_id,run_id,label,commits,holds_branch,state,reason,created_ms) VALUES('req-verdict','job-clean','run-job-clean','branch: main',0,0,'running','x',7)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    let waits = db
        .query_one("SELECT COUNT(*) FROM agent_waits", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(waits, 0, "no wait row exists for either batch");

    let hold = inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap").await;
    assert_eq!(
        hold.clone().unwrap(),
        Some(InflightRunBatch {
            job_id: "job-overlap".into(),
            holder: hold.clone().unwrap().unwrap().holder,
            request_id: "req-detached".into(),
            number: hold.clone().unwrap().unwrap().number,
            label: Some("cargo test".into()),
            parked_at_ms: 7,
            detached_because: Some("its wait was abandoned while the batch ran".into()),
            progress: None,
        })
    );
    let said = mutation_boundary_hold(&hold, &[]);
    assert!(said.contains("`cairn:@/requests/req-detached`"), "{said}");
    assert!(
        said.contains(
            "because its wait was abandoned while the batch ran, so no call is waiting for it"
        ),
        "the hold tells the owner, who stopped waiting, why its batch still holds: {said}"
    );
    assert!(
        inflight_run_batch_except(&db, "proj-1", "agent/overlap", None, None)
            .await
            .unwrap()
            .is_some(),
        "every writer admission sees it too"
    );
    assert!(
        inflight_run_batch_except(
            &db,
            "proj-1",
            "agent/overlap",
            None,
            Some(("job-overlap", "req-detached")),
        )
        .await
        .unwrap()
        .is_none(),
        "a publication's own sealed request is exempt, detached or not"
    );
    assert!(
        inflight_run_batch_on_branch(&db, "job-clean", "agent/clean")
            .await
            .unwrap()
            .is_none(),
        "a verdict-only batch never holds its branch"
    );

    db.execute(
        "UPDATE run_batch_detached SET state='settled' WHERE request_id='req-detached'",
        (),
    )
    .await
    .unwrap();
    assert!(
        inflight_run_batch_on_branch(&db, "job-overlap", "agent/overlap")
            .await
            .unwrap()
            .is_none(),
        "settlement releases the hold"
    );
}

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("base-advance-test.db").await
}

#[tokio::test]
async fn live_job_lookups_by_branch_seek_project_and_branch() {
    let db = migrated_db().await;
    for (name, sql) in [
        (
            "branch named by a job",
            BRANCH_NAMED_BY_A_JOB_SQL.to_string(),
        ),
        (
            "live owners on a branch",
            preparation::live_owners_on_branch_sql(),
        ),
    ] {
        let plan =
            cairn_core_base::storage::query_plan(&db, &sql, vec!["p".into(), "agent/x".into()])
                .await;
        assert!(
            plan.lines().any(|step| step.starts_with("SEARCH j USING ")
                && step.contains("INDEX idx_jobs_project_branch (project_id=? AND branch=?)")),
            "{name}: jobs must be sought on project and branch, got\n{plan}"
        );
        assert!(
            !plan
                .lines()
                .any(|step| step.starts_with("SCAN ") && step != "SCAN CONSTANT ROW"),
            "{name}: no table may be scanned, got\n{plan}"
        );
    }
}

#[tokio::test]
async fn the_dependent_lookup_seeks_project_and_base_branch() {
    let db = migrated_db().await;
    let plan = cairn_core_base::storage::query_plan(
        &db,
        preparation::DEPENDENT_BRANCHES_SQL,
        vec!["p".into(), "agent/x".into(), 513_i64.into()],
    )
    .await;
    assert!(
        plan.contains(
            "SEARCH j USING INDEX idx_jobs_project_base_branch (project_id=? AND base_branch=?)"
        ),
        "dependents must be sought on project and base branch, got\n{plan}"
    );
    assert!(
        !plan.lines().any(|step| step.starts_with("SCAN "))
            && !cairn_core_base::storage::plan_has_sort(&plan),
        "no table walk or sort, got\n{plan}"
    );
}

fn test_orchestrator(db: LocalDb, git: MockGitClient) -> Orchestrator {
    let temp = tempfile::tempdir().unwrap();
    let config_dir = temp.keep();
    let index_path = config_dir.join("search-index.db");
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
    ));
    let services = Arc::new(TestServicesBuilder::new().with_git(git).build());
    Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

async fn seed_base_advance_fixture(db: &LocalDb) {
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                (),
            )
            .await?;
            for (id, number) in [
                ("issue-1", 1_i64),
                ("issue-2", 2_i64),
                ("issue-3", 3_i64),
                ("issue-4", 4_i64),
            ] {
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                         VALUES (?1, 'proj-1', ?2, 'Issue', 'active', 1, 1)",
                    params![id, number],
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                         VALUES (?1, 'recipe-default', ?2, 'proj-1', 'running', 1, 1)",
                    params![format!("exec-{}", number).as_str(), id],
                )
                .await?;
            }
            for (job, exec, issue, status, branch) in [
                ("job-merged", "exec-1", "issue-1", "complete", "agent/merged"),
                ("job-overlap", "exec-2", "issue-2", "running", "agent/overlap"),
                ("job-clean", "exec-3", "issue-3", "running", "agent/clean"),
                ("job-complete", "exec-4", "issue-4", "complete", "agent/complete"),
            ] {
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
                         VALUES (?1, ?2, 'node', ?3, 'proj-1', ?4, ?5, 'integration', 1, 1)",
                    params![job, exec, issue, status, branch],
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
                         VALUES (?1, ?2, 'proj-1', ?3, 'live', 1, 1)",
                    params![format!("run-{}", job).as_str(), issue, job],
                )
                .await?;
            }
            conn.execute(
                "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, github_pr_number)
                     VALUES ('mr-1', 'job-merged', 'proj-1', 'issue-1', 'PR', 'feature', 'integration', 'merged', 1, 1, 42)",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn timeout_cooldown_persists_coordinates_and_grows_across_main_advances() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    let store = Path::new("/store");
    let first_note = record_reconcile_timeout(
        &db,
        "proj-1",
        store,
        "agent/overlap",
        "tip-a",
        "main-a",
        "jj rebase timed out after 10s and was killed",
    )
    .await
    .unwrap();
    let first = load_reconcile_quarantine(&db, "proj-1", store, "agent/overlap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.fingerprint, "tip-a:main-a");
    assert_eq!(first.strike_count, 1);
    assert_eq!(first.retry_at() - first.updated_at, 300);
    assert!(quarantine_blocks_automatic_replay(
        &first,
        Some("tip-a"),
        "external advance main-b"
    ));
    assert!(!quarantine_blocks_automatic_replay(
        &first,
        Some("tip-b"),
        "child merge"
    ));
    assert!(
        load_reconcile_quarantine(&db, "proj-1", store, "agent/clean")
            .await
            .unwrap()
            .is_none(),
        "one expensive branch does not park its peers"
    );
    let comments = cairn_core_base::issues::comments::list(&db, "issue-2")
        .await
        .unwrap();
    assert_eq!(comments.len(), 1);
    assert_eq!(comments[0].content, first_note);
    assert!(cairn_core_base::issues::comments::list(&db, "issue-3")
        .await
        .unwrap()
        .is_empty());

    record_reconcile_timeout(
        &db,
        "proj-1",
        store,
        "agent/overlap",
        "tip-a",
        "main-b",
        "jj rebase timed out after 10s and was killed",
    )
    .await
    .unwrap();
    let mut second = load_reconcile_quarantine(&db, "proj-1", store, "agent/overlap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.fingerprint, "tip-a:main-b");
    assert_eq!(second.strike_count, 2);
    assert_eq!(second.retry_at() - second.updated_at, 600);
    second.updated_at = chrono::Utc::now().timestamp() - 601;
    assert!(!quarantine_blocks_automatic_replay(
        &second,
        Some("tip-a"),
        "sweep"
    ));
    for (strikes, seconds) in [
        (1, 300),
        (2, 600),
        (3, 1200),
        (4, 2400),
        (5, 3600),
        (i64::MAX, 3600),
    ] {
        assert_eq!(timeout_backoff_seconds(strikes), seconds);
    }

    record_reconcile_timeout(
        &db,
        "proj-1",
        store,
        "agent/overlap",
        "tip-b",
        "main-c",
        "jj rebase timed out after 10s and was killed",
    )
    .await
    .unwrap();
    let moved = load_reconcile_quarantine(&db, "proj-1", store, "agent/overlap")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        moved.strike_count, 1,
        "a changed stack starts a new failure series"
    );
    assert_eq!(moved.observed_tip(), "tip-b");
}

#[test]
fn rolled_back_conflict_parks_only_automatic_replays_of_the_same_tip() {
    let quarantine = ReconcileQuarantine {
        failure_kind: ROLLED_BACK_CONFLICT.to_string(),
        fingerprint: "tip-a".to_string(),
        strike_count: 1,
        updated_at: 0,
    };

    for advance in 0..5 {
        assert!(
            quarantine_blocks_automatic_replay(
                &quarantine,
                Some("tip-a"),
                &format!("base advance {advance}")
            ),
            "every later automatic base advance stays parked"
        );
    }
    assert!(
        !quarantine_blocks_automatic_replay(
            &quarantine,
            Some("tip-a"),
            "replay requested for agent/test"
        ),
        "an explicit plain replay bypasses the automatic circuit breaker"
    );
    assert!(
        !quarantine_blocks_automatic_replay(
            &quarantine,
            Some("tip-a"),
            "resolved replay requested for agent/test"
        ),
        "an explicit resolved replay bypasses the automatic circuit breaker"
    );
    assert!(
        !quarantine_blocks_automatic_replay(
            &quarantine,
            Some("tip-with-resolution"),
            "base advance after resolution"
        ),
        "a new clean resolution commit changes the tip and resets eligibility"
    );
}

#[test]
fn permanent_failure_quarantine_keeps_existing_automatic_behavior() {
    let quarantine = ReconcileQuarantine {
        failure_kind: "immutable_commit".to_string(),
        fingerprint: "tip-a".to_string(),
        strike_count: 1,
        updated_at: 0,
    };

    assert!(quarantine_blocks_automatic_replay(
        &quarantine,
        Some("tip-a"),
        "base advance"
    ));
    assert!(!quarantine_blocks_automatic_replay(
        &quarantine,
        Some("tip-b"),
        "base advance"
    ));
    assert!(
        quarantine_blocks_automatic_replay(
            &quarantine,
            Some("tip-a"),
            "replay requested for agent/test"
        ),
        "explicit replay authority is limited to rolled-back content conflicts"
    );
}

#[test]
fn explicit_replay_bypasses_unchanged_automatic_timeout_cooldown() {
    let quarantine = ReconcileQuarantine {
        failure_kind: RECONCILE_TIMEOUT.to_string(),
        fingerprint: "tip-a:main-a".to_string(),
        strike_count: 1,
        updated_at: chrono::Utc::now().timestamp(),
    };
    assert!(quarantine_blocks_automatic_replay(
        &quarantine,
        Some("tip-a"),
        "external advance main-b"
    ));
    for label in [
        "replay requested for agent/replay",
        "resolved replay requested for agent/replay",
    ] {
        assert!(
            !quarantine_blocks_automatic_replay(&quarantine, Some("tip-a"), label),
            "an explicit request must bypass automatic cooldown: {label}"
        );
    }
    assert!(!quarantine_blocks_automatic_replay(
        &quarantine,
        Some("tip-b"),
        "external advance main-b"
    ));
}

#[tokio::test]
async fn releasing_a_timeout_cooldown_at_a_tip_spares_every_other_quarantine() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    let store = Path::new("/store");
    let error = "jj rebase timed out after 10s and was killed";
    record_reconcile_timeout(&db, "proj-1", store, "agent/a", "tip-a", "main-a", error)
        .await
        .unwrap();
    record_reconcile_timeout(&db, "proj-1", store, "agent/b", "tip-b", "main-a", error)
        .await
        .unwrap();
    db.execute(
        "INSERT INTO jj_reconcile_quarantines
             (project_id, store_path, bookmark, failure_kind, fingerprint, last_diagnostic,
              strike_count, created_at, updated_at)
             VALUES ('proj-1', '/store', 'agent/c', ?1, 'tip-a:main-a', '{}', 1, 1, 1)",
        (cairn_core::internal::orchestrator::catch_up::MERGE_CONFLICT_QUARANTINE,),
    )
    .await
    .unwrap();

    for branch in ["agent/a", "agent/b", "agent/c"] {
        release_timeout_cooldown_at(&db, "proj-1", store, branch, "tip-a")
            .await
            .unwrap();
    }
    release_timeout_cooldown_at(&db, "proj-1", store, "agent/b", "tip")
        .await
        .unwrap();

    let kept = |branch: &'static str| {
        let db = &db;
        async move {
            load_reconcile_quarantine(db, "proj-1", store, branch)
                .await
                .unwrap()
        }
    };
    assert!(
        kept("agent/a").await.is_none(),
        "the timeout at tip-a is released"
    );
    assert_eq!(
        kept("agent/b").await.map(|q| q.fingerprint).as_deref(),
        Some("tip-b:main-a"),
        "a timeout at another tip stands"
    );
    assert_eq!(
        kept("agent/c").await.map(|q| q.failure_kind).as_deref(),
        Some(cairn_core::internal::orchestrator::catch_up::MERGE_CONFLICT_QUARANTINE),
        "a merge quarantine at the same tip stands"
    );
}

async fn recorded_durable_base(db: &LocalDb, job_id: &str) -> Option<String> {
    db.query_opt_text(
        "SELECT base_commit FROM jobs WHERE id = ?1",
        (job_id.to_string(),),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_durable_base_already_at_the_target_is_agreement() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    db.execute(
        "UPDATE jobs SET base_commit = 'new-tip' WHERE id = 'job-overlap'",
        (),
    )
    .await
    .unwrap();
    let sibling = SiblingJob {
        id: "job-overlap".to_string(),
        base_commit: Some("stale-snapshot".to_string()),
        owns_branch: true,
    };

    advance_sibling_durable_base(&db, &sibling, "new-tip")
        .await
        .expect("a row already holding the target is not a lost race");

    assert_eq!(
        recorded_durable_base(&db, "job-overlap").await.as_deref(),
        Some("new-tip")
    );
}

#[tokio::test]
async fn a_stale_snapshot_still_records_this_reconciles_target() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    db.execute(
        "UPDATE jobs SET base_commit = 'somebody-elses-tip' WHERE id = 'job-overlap'",
        (),
    )
    .await
    .unwrap();
    let sibling = SiblingJob {
        id: "job-overlap".to_string(),
        base_commit: Some("stale-snapshot".to_string()),
        owns_branch: true,
    };

    advance_sibling_durable_base(&db, &sibling, "new-tip")
        .await
        .expect("a stale snapshot does not block the record");

    assert_eq!(
        recorded_durable_base(&db, "job-overlap").await.as_deref(),
        Some("new-tip")
    );
}

#[tokio::test]
async fn a_job_with_no_recorded_base_is_recorded_not_refused() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    db.execute(
        "UPDATE jobs SET base_commit = NULL WHERE id = 'job-overlap'",
        (),
    )
    .await
    .unwrap();
    let sibling = SiblingJob {
        id: "job-overlap".to_string(),
        base_commit: None,
        owns_branch: true,
    };

    advance_sibling_durable_base(&db, &sibling, "new-tip")
        .await
        .expect("an unrecorded base is not a reason to refuse the record");

    assert_eq!(
        recorded_durable_base(&db, "job-overlap").await.as_deref(),
        Some("new-tip")
    );
}

#[tokio::test]
async fn a_vanished_job_does_not_fail_the_record() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    let sibling = SiblingJob {
        id: "job-that-was-deleted".to_string(),
        base_commit: Some("stale-snapshot".to_string()),
        owns_branch: true,
    };

    advance_sibling_durable_base(&db, &sibling, "new-tip")
        .await
        .expect("a missing job row is logged, not raised");
}

#[tokio::test(flavor = "current_thread")]
async fn tenancy_release_resolves_the_current_head_not_the_deferred_head() {
    use cairn_core::preparation_harness_or_skip as harness_or_skip;
    use cairn_core::runs::batches::occupancy::{claim, HomeClaim};
    use preparation::testing::{BRANCH, JOB};
    let h = harness_or_skip!("vacated-job-current-head.db");
    let job = "job-vacancy-head";
    h.db.execute(
        "INSERT INTO jobs (id, project_id, issue_id, status, branch, created_at, updated_at)
             SELECT ?1, project_id, issue_id, status, branch, created_at, updated_at FROM jobs WHERE id = ?2",
        (job, JOB),
    ).await.unwrap();
    let old_head = h.tip(BRANCH);
    let (mut executor, generation, cell) =
        attach_job_home_for_test(&h.orch.fleet, "proj-1", job, &h.repo);
    let residency = cell.residency.as_ref().unwrap();
    h.db.execute(
        "INSERT INTO job_terminals (id, job_id, session_id, command, status, created_at, slug,
                residency_holder, residency_incarnation_id, cell_epoch)
             VALUES ('vacancy-terminal', ?1, 'session', 'true', 'running', 1, 'live', ?2, ?3, ?4)",
        params![
            job,
            residency.holder.storage_key(),
            residency.incarnation_id.as_str(),
            cell.cell_epoch as i64
        ],
    )
    .await
    .unwrap();
    let orch = h.orch.clone();
    let HomeClaim::Tenant(tenancy) = claim(job, "current-head-refresh", "cairn:~/batches/1", false)
    else {
        panic!("fixture home is vacant");
    };
    let tenancy = tenancy.refresh_on_release(move || {
        refresh_vacated_job_terminals(orch, job.into());
    });
    let deferred =
        refresh_residencies_for_branch(&h.orch, &h.db, "proj-1", BRANCH, &old_head).await;
    assert_eq!(deferred.failed, 0);
    assert_eq!(
        deferred.deferred,
        vec![(job.into(), "current-head-refresh".into())]
    );
    assert!(
        executor.try_recv().is_err(),
        "an occupied home sends no refresh frame"
    );
    let (captured, captured_rx) = tokio::sync::oneshot::channel();
    let (resume, resume_rx) = tokio::sync::oneshot::channel();
    VACANCY_GATES
        .lock()
        .unwrap()
        .insert(job.into(), (captured, resume_rx));
    drop(tenancy);
    tokio::time::timeout(std::time::Duration::from_secs(10), captured_rx)
        .await
        .unwrap()
        .unwrap();

    let mut newest = h.commit(&h.branch_ws, BRANCH, "newest.txt", "newest head\n");
    assert_ne!(newest, old_head);
    let orch = h.orch.clone();
    let db = h.db.clone();
    let desired = newest.clone();
    let mut ordinary = Some(cairn_common::task::spawn(async move {
        refresh_residencies_for_branch(&orch, &db, "proj-1", BRANCH, &desired).await
    }));
    let mut resume = Some(resume);
    use cairn_common::executor_protocol::ExecutorMessage;
    for round in 0..2 {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                match executor.recv().await.unwrap() {
                    ExecutorMessage::DrainModeRequest { .. }
                    | ExecutorMessage::WaitingRequests { .. } => continue,
                    frame => break frame,
                }
            }
        })
        .await
        .expect("the production vacancy worker sends a checkout refresh");
        let ExecutorMessage::ResidencyRequest {
            correlation_id,
            operation:
                ResidencyOperation::RefreshCheckout {
                    fence, base_commit, ..
                },
            ..
        } = frame
        else {
            panic!("expected RefreshCheckout, got {frame:?}");
        };
        assert_eq!(
            base_commit, newest,
            "neither refresh may restore the captured A head"
        );
        assert!(
            matches!(
                claim(job, "competing-commit", "cairn:~/batches/2", true),
                HomeClaim::Wait(_)
            ),
            "the refresh owns the home until its executor reply"
        );
        assert!(matches!(
            claim(job, "competing-read", "cairn:~/batches/3", false),
            HomeClaim::Elsewhere(_)
        ));
        assert_eq!(fence.holder, residency.holder);
        assert_eq!(fence.incarnation_id, residency.incarnation_id);
        assert_eq!(fence.cell_epoch, cell.cell_epoch);
        if round == 0 {
            let observer = ordinary.take().unwrap();
            observer.abort();
            assert!(observer.await.err().unwrap().is_cancelled());
            assert!(matches!(
                claim(job, "cancelled-observer-commit", "cairn:~/batches/4", true),
                HomeClaim::Wait(_)
            ));
            assert!(matches!(
                claim(job, "cancelled-observer-read", "cairn:~/batches/5", false),
                HomeClaim::Elsewhere(_)
            ));
            assert!(terminal_refresh_order(&residency.holder.storage_key())
                .try_lock()
                .is_err());
            newest = h.commit(&h.branch_ws, BRANCH, "after-cancel.txt", "after cancel\n");
            let (waiting, waiting_rx) = tokio::sync::oneshot::channel();
            REFRESH_ORDER_WAITERS
                .lock()
                .unwrap()
                .insert(residency.holder.storage_key(), waiting);
            resume.take().unwrap().send(()).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(10), waiting_rx)
                .await
                .unwrap()
                .expect("the second refresh reaches the pending order lock");
            assert!(terminal_refresh_order(&residency.holder.storage_key())
                .try_lock()
                .is_err());
            while let Ok(frame) = executor.try_recv() {
                assert!(
                    matches!(
                        frame,
                        ExecutorMessage::DrainModeRequest { .. }
                            | ExecutorMessage::WaitingRequests { .. }
                    ),
                    "the queued refresh sent before the first remote completion: {frame:?}"
                );
            }
        }
        h.orch.fleet.handle_executor_message(
            &cell.executor_id,
            generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State { cell: cell.clone() },
            },
        );
    }
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            if let HomeClaim::Tenant(tenancy) =
                claim(job, "after-refresh-completion", "cairn:~/batches/6", true)
            {
                drop(tenancy);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all refresh ownership releases after the final executor reply");
}

async fn held_terminal_fixture(
    h: &preparation::testing::Harness,
    job: &str,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>,
    u64,
    cairn_common::executor_protocol::PersistentCellState,
    std::sync::Arc<std::sync::Mutex<cairn_core_base::services::OutputRing>>,
) {
    use preparation::testing::JOB;
    h.db.execute(
        "INSERT INTO jobs (id, project_id, issue_id, status, branch, created_at, updated_at)
             SELECT ?1, project_id, issue_id, status, branch, created_at, updated_at FROM jobs WHERE id = ?2",
        (job, JOB),
    )
    .await
    .unwrap();
    h.db.execute(
        "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
             VALUES ('run-' || ?1, 'issue-1', 'proj-1', ?1, 'live', 1, 1)",
        [job],
    )
    .await
    .unwrap();
    let (executor, generation, cell) =
        attach_job_home_for_test(&h.orch.fleet, "proj-1", job, &h.repo);
    let residency = cell.residency.as_ref().unwrap();
    let session = format!("{job}-session");
    h.db.execute(
        "INSERT INTO job_terminals (id, job_id, session_id, command, status, created_at, slug,
                residency_holder, residency_incarnation_id, cell_epoch)
             VALUES (?1 || '-terminal', ?1, ?2, 'cargo test', 'running', 1, 'compile', ?3, ?4, ?5)",
        params![
            job,
            session.as_str(),
            residency.holder.storage_key(),
            residency.incarnation_id.as_str(),
            cell.cell_epoch as i64
        ],
    )
    .await
    .unwrap();
    let transcript = cairn_core_base::services::testing::transcript_session_for_test(
        &h.orch.pty_state,
        &session,
    );
    (executor, generation, cell, transcript)
}

fn transcript_text(transcript: &std::sync::Mutex<cairn_core_base::services::OutputRing>) -> String {
    let bytes: Vec<u8> = transcript.lock().unwrap().iter().copied().collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

async fn owner_messages(db: &LocalDb, job: &str) -> Vec<String> {
    let job = job.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT m.content FROM messages m
                         JOIN message_recipients r ON r.message_id = m.id
                         WHERE r.recipient_job_id = ?1 ORDER BY m.created_at, m.rowid",
                    [job.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(row.text(0)?);
            }
            Ok(out)
        })
    })
    .await
    .unwrap()
}

async fn next_refresh(
    executor: &mut tokio::sync::mpsc::UnboundedReceiver<
        cairn_common::executor_protocol::ExecutorMessage,
    >,
) -> (String, String, bool) {
    use cairn_common::executor_protocol::ExecutorMessage;
    let frame = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            match executor.recv().await.unwrap() {
                ExecutorMessage::DrainModeRequest { .. }
                | ExecutorMessage::WaitingRequests { .. } => continue,
                frame => break frame,
            }
        }
    })
    .await
    .expect("a checkout refresh is sent");
    let ExecutorMessage::ResidencyRequest {
        correlation_id,
        operation:
            ResidencyOperation::RefreshCheckout {
                base_commit,
                hold_for_terminal_command,
                ..
            },
        ..
    } = frame
    else {
        panic!("expected RefreshCheckout, got {frame:?}");
    };
    (correlation_id, base_commit, hold_for_terminal_command)
}

#[tokio::test(flavor = "current_thread")]
async fn a_held_terminal_refresh_is_rechecked_until_the_checkout_moves() {
    use cairn_common::executor_protocol::{ExecutorMessage, TerminalCommandHold};
    use cairn_core::preparation_harness_or_skip as harness_or_skip;
    use preparation::testing::BRANCH;
    let h = harness_or_skip!("terminal-command-hold.db");
    let job = "job-terminal-command-hold";
    let tick = drive_watcher(job);
    let (mut executor, generation, cell, transcript) = held_terminal_fixture(&h, job).await;
    let head = h.tip(BRANCH);
    let answer = |correlation_id: String, result: ResidencyResult| {
        h.orch.fleet.handle_executor_message(
            &cell.executor_id,
            generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result,
            },
        );
    };
    let refresh_job = || {
        let orch = h.orch.clone();
        let db = h.db.clone();
        cairn_common::task::spawn(async move {
            refresh_terminal_residencies(&orch, &db, "proj-1", BRANCH, Some(job)).await
        })
    };

    let refreshing = refresh_job();
    let (correlation_id, base_commit, held) = next_refresh(&mut executor).await;
    assert_eq!(base_commit, head);
    assert!(
        held,
        "a base advance asks the executor to hold for a command"
    );
    answer(
        correlation_id,
        ResidencyResult::CheckoutHeld {
            cell: cell.clone(),
            checkout: "0123456789abcdef".into(),
            held_by: vec![TerminalCommandHold {
                slug: "compile".into(),
                reason: "it is running the command it was started with".into(),
            }],
        },
    );
    let refresh = refreshing.await.unwrap();
    assert_eq!(refresh.failed, 0, "a held refresh is not a failure");
    assert_eq!(refresh.held.len(), 1);
    let holds = terminal_checkout_holds(&h.orch, "proj-1", BRANCH);
    assert_eq!(holds.len(), 1);
    let said = mutation_boundary_hold(&Ok(None), &holds);
    assert!(
        said.contains(&format!("The branch is at `{}`", &head[..12]))
            && said.contains("stays at `0123456789ab`")
            && said.contains("terminal `compile` (it is running the command it was started with)")
            && said.contains("a run batch in that job's home moves it"),
        "{said}"
    );
    let told = owner_messages(&h.db, job).await;
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(
        told[0].contains("[Terminal checkout held]") && told[0].contains("terminal `compile`"),
        "{told:?}"
    );
    assert_eq!(
        transcript_text(&transcript),
        "",
        "nothing moved, so nothing said"
    );

    let rechecking = refresh_job();
    let (correlation_id, _, held) = next_refresh(&mut executor).await;
    assert!(held);
    answer(
        correlation_id,
        ResidencyResult::State { cell: cell.clone() },
    );
    assert_eq!(rechecking.await.unwrap().failed, 0);
    assert!(terminal_checkout_holds(&h.orch, "proj-1", BRANCH).is_empty());
    let marker = format!(
        "[cairn] checkout advanced 0123456789ab -> {} by base advance",
        &head[..12]
    );
    assert!(
        transcript_text(&transcript).contains(&marker),
        "{}",
        transcript_text(&transcript)
    );
    let told = owner_messages(&h.db, job).await;
    assert_eq!(told.len(), 2, "{told:?}");
    assert!(told[1].contains("[Terminal checkout advanced]"), "{told:?}");

    let idle = refresh_job();
    let (correlation_id, _, _) = next_refresh(&mut executor).await;
    answer(
        correlation_id,
        ResidencyResult::State { cell: cell.clone() },
    );
    let idle = idle.await.unwrap();
    assert_eq!((idle.failed, idle.held.len()), (0, 0));
    assert_eq!(transcript_text(&transcript).matches("[cairn]").count(), 1);
    assert_eq!(owner_messages(&h.db, job).await.len(), 2);

    let contended = || ResidencyResult::Failed {
        kind: cairn_common::executor_protocol::ResidencyFailureKind::Persistence,
        diagnostic: "recover missing resident checkout: registry lock held".into(),
        cell_outcome: None,
        contended: true,
    };
    let contended_holds = || {
        terminal_checkout_holds(&h.orch, "proj-1", BRANCH)
            .into_iter()
            .filter(|hold| matches!(hold.cause, CheckoutHoldCause::Contended(_)))
            .count()
    };
    let refreshing = refresh_job();
    let (correlation_id, base_commit, _) = next_refresh(&mut executor).await;
    assert_eq!(base_commit, head);
    answer(correlation_id, contended());
    let refresh = refreshing.await.unwrap();
    assert_eq!((refresh.failed, refresh.held.len()), (0, 1));
    assert_eq!(contended_holds(), 1);
    assert_eq!(owner_messages(&h.db, job).await.len(), 3);
    let rechecking = refresh_job();
    let (correlation_id, _, _) = next_refresh(&mut executor).await;
    answer(correlation_id, contended());
    assert_eq!(rechecking.await.unwrap().failed, 0);
    assert_eq!(contended_holds(), 1);
    assert_eq!(owner_messages(&h.db, job).await.len(), 3);
    tick.notify_one();
    let (correlation_id, base_commit, _) = next_refresh(&mut executor).await;
    assert_eq!(base_commit, head, "the retry asks for the committed head");
    answer(
        correlation_id,
        ResidencyResult::State { cell: cell.clone() },
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while owner_messages(&h.db, job).await.len() < 4 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the watcher's retry moves the checkout and says so");
    assert!(terminal_checkout_holds(&h.orch, "proj-1", BRANCH).is_empty());
    assert_eq!(
        transcript_text(&transcript)
            .matches(&format!("-> {} by base advance", &head[..12]))
            .count(),
        2
    );
    assert_eq!(owner_messages(&h.db, job).await.len(), 4);

    let refreshing = refresh_job();
    let (correlation_id, _, _) = next_refresh(&mut executor).await;
    answer(correlation_id, contended());
    refreshing.await.unwrap();
    assert_eq!(contended_holds(), 1);
    let failing = refresh_job();
    let (correlation_id, _, _) = next_refresh(&mut executor).await;
    answer(
        correlation_id,
        ResidencyResult::Failed {
            kind: cairn_common::executor_protocol::ResidencyFailureKind::Persistence,
            diagnostic: "held checkout integrity failure".into(),
            cell_outcome: None,
            contended: false,
        },
    );
    assert_eq!(failing.await.unwrap().failed, 1);
    assert!(terminal_checkout_holds(&h.orch, "proj-1", BRANCH).is_empty());
    assert_eq!(owner_messages(&h.db, job).await.len(), 6);
}

#[tokio::test(flavor = "current_thread")]
async fn an_executor_that_cannot_hold_is_sent_no_refresh_and_a_run_batch_ends_the_hold() {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core::preparation_harness_or_skip as harness_or_skip;
    use preparation::testing::BRANCH;
    let h = harness_or_skip!("terminal-command-hold-older.db");
    let job = "job-terminal-command-hold-older";
    let _tick = drive_watcher(job);
    let (mut executor, _generation, cell, transcript) = held_terminal_fixture(&h, job).await;
    advertise_terminal_command_hold_for_test(&h.orch.fleet, &cell.executor_id, false);
    let refresh = refresh_terminal_residencies(&h.orch, &h.db, "proj-1", BRANCH, Some(job)).await;
    assert_eq!((refresh.failed, refresh.held.len()), (0, 1));
    while let Ok(frame) = executor.try_recv() {
        assert!(
            matches!(
                frame,
                ExecutorMessage::DrainModeRequest { .. } | ExecutorMessage::WaitingRequests { .. }
            ),
            "an executor that cannot hold is sent no refresh: {frame:?}"
        );
    }
    let holds = terminal_checkout_holds(&h.orch, "proj-1", BRANCH);
    assert_eq!(holds.len(), 1);
    assert_eq!(holds[0].checkout, None);
    assert!(
        matches!(&holds[0].cause, CheckoutHoldCause::Command(held_by) if held_by.contains("predates")),
        "{:?}",
        holds[0]
    );
    let told = owner_messages(&h.db, job).await;
    assert!(
        told.len() == 1 && told[0].contains("stays at an earlier commit"),
        "{told:?}"
    );

    observe_home_grants(&h.orch);
    h.orch.fleet.note_home_granted("another-job", "elsewhere");
    assert_eq!(terminal_checkout_holds(&h.orch, "proj-1", BRANCH).len(), 1);
    h.orch.fleet.note_home_granted(job, "granted-batch");
    assert!(terminal_checkout_holds(&h.orch, "proj-1", BRANCH).is_empty());
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !transcript_text(&transcript).contains("for a run batch; a command still running") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the run batch's move is said in the terminal's output");
}

#[tokio::test(flavor = "current_thread")]
async fn occupied_terminal_refresh_is_deferred_without_contacting_the_executor() {
    use cairn_core::runs::batches::occupancy::{claim, HomeClaim};
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    db.execute_script(
        "INSERT INTO job_terminals
                (id, job_id, session_id, command, status, created_at, slug,
                 residency_holder, residency_incarnation_id, cell_epoch)
             VALUES ('occupied-terminal', 'job-overlap', 'session', 'true', 'running', 1,
                     'live', 'job:job-overlap', 'inc', 7);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db, MockGitClient::new());
    let db = owning_db_for_job(&orch.db, "job-overlap").await.unwrap();
    let HomeClaim::Tenant(tenancy) = claim(
        "job-overlap",
        "occupied-refresh-batch",
        "cairn:~/batches/1",
        false,
    ) else {
        panic!("fixture home is vacant");
    };
    let refresh =
        refresh_residencies_for_branch(&orch, &db, "proj-1", "agent/overlap", "captured-head")
            .await;
    assert_eq!(refresh.failed, 0);
    assert_eq!(
        refresh.deferred,
        vec![("job-overlap".into(), "occupied-refresh-batch".into())]
    );
    drop(tenancy);
    let refresh =
        refresh_terminal_residencies(&orch, &db, "proj-1", "agent/overlap", Some("job-overlap"))
            .await;
    assert_eq!(refresh.failed, 1);
    assert!(refresh.deferred.is_empty());
}

#[tokio::test]
async fn terminal_lease_enumeration_includes_only_running_terminals() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    db.execute_script(
        "UPDATE jobs SET branch = 'agent/proj-2-builder-0' WHERE id = 'job-overlap';
             INSERT INTO job_terminals
                 (id, job_id, session_id, command, status, created_at, slug,
                  residency_holder, residency_incarnation_id, cell_epoch)
             VALUES
                 ('live-terminal', 'job-overlap', 'live-session', 'true', 'running', 1, 'live', 'live-lease', 'live-inc', 7),
                 ('exited-terminal', 'job-overlap', 'exited-session', 'true', 'exited', 1, 'exited', 'exited-lease', 'exited-inc', 8);",
    )
    .await
    .unwrap();

    let leases = load_live_terminal_leases(&db, "proj-1", "agent/proj-2-builder-0")
        .await
        .unwrap();
    assert_eq!(
        leases,
        vec![(
            "live-lease".to_string(),
            "live-inc".to_string(),
            7,
            "job-overlap".to_string(),
        )]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn on_branch_query_selects_only_the_coordinator_on_the_branch() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    db.execute_script(
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
             VALUES ('issue-coord', 'proj-1', 5, 'Coord', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-coord', 'recipe-default', 'issue-coord', 'proj-1', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
             VALUES ('job-coord', 'exec-coord', 'node', 'issue-coord', 'proj-1', 'running', 'integration', 'main', 1, 1);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db, MockGitClient::new());

    let on_branch = load_on_branch_jobs(&orch.db.local, "proj-1", "integration")
        .await
        .unwrap();
    let on_ids: std::collections::HashSet<&str> = on_branch.iter().map(|s| s.id.as_str()).collect();
    assert!(
        on_ids.contains("job-coord"),
        "the job ON the integration branch (the coordinator) is selected"
    );
    assert_eq!(
        on_ids.len(),
        1,
        "only the on-branch job; children branched FROM it are excluded"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_fetch_does_not_block_publication_lock_during_external_reconcile() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Arc::new(std::sync::Mutex::new(release_rx));
    let mut git = MockGitClient::new();
    git.expect_fetch_origin_branch()
        .with(
            mockall::predicate::eq(PathBuf::from("/repo")),
            mockall::predicate::eq("integration".to_string()),
        )
        .return_once(move |_, _| {
            entered_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
            Err("the stall ended".into())
        });
    let orch = Arc::new(test_orchestrator(db, git));
    let reconcile_orch = orch.clone();
    let reconcile = cairn_common::task::spawn(async move {
        reconcile_default_advance(&reconcile_orch, "proj-1", "integration").await
    });
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("production reconcile reached the injected fetch stall");
    let main_moved = || {
        cairn_core::operator_requests::republish::signalled().contains(
            &cairn_core::operator_requests::republish::FactsInput::ProjectMain("proj-1".into()),
        )
    };
    assert!(
        !main_moved(),
        "rebuild cards are not recomputed while the fetch holds the old tip"
    );

    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new("/repo"));
    orch.acquire_jj_store_lock_with_timeout(
        &store,
        cairn_core::internal::orchestrator::StoreLockClass::Background,
        "test run commit barrier publication",
        Some(std::time::Duration::from_millis(100)),
    )
    .await
    .expect("publication acquires the canonical store lock while reconcile fetch is stalled");

    release_tx.send(()).unwrap();
    let _ = reconcile.await.unwrap();
    assert!(!main_moved(), "a bookmark that never moved signals nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn background_master_sync_preserves_diverged_and_conflicted_checkouts() {
    assert_background_master_sync(false).await;
    assert_background_master_sync(true).await;
}

async fn assert_background_master_sync(conflicted: bool) {
    let Some(_bin) = cairn_core_base::jj::tests::jj_bin() else {
        eprintln!("skipping background_master_sync_preserves_the_checkout: jj not resolvable");
        return;
    };
    use cairn_core_base::jj::tests::{git, git_stdout, init_project};

    let origin = tempfile::tempdir().unwrap();
    let proj = tempfile::tempdir().unwrap();
    git(origin.path(), &["init", "-q", "--bare", "-b", "master"]);
    init_project(proj.path());
    git(proj.path(), &["branch", "-m", "master"]);
    git(
        proj.path(),
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(proj.path(), &["push", "-q", "origin", "master"]);
    let repo_path = proj.path().to_string_lossy().into_owned();

    let db = migrated_db().await;
    let seed_repo = repo_path.clone();
    db.write(|conn| {
        let seed_repo = seed_repo.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-jj', 'default', 'Project', 'PJJ', ?1, 'master', 1, 1)",
                params![seed_repo.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();

    let mut git_client = MockGitClient::new();
    git_client
        .expect_fetch_origin_branch()
        .returning(|repo, branch| {
            cairn_core_base::services::GitClient::fetch_origin_branch(
                &cairn_core_base::services::RealGitClient,
                repo,
                branch,
            )
        });
    let orch = test_orchestrator(db, git_client);

    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    cairn_core_base::jj::ensure_project_store(&jj, &store, Path::new(&repo_path)).unwrap();

    let fork = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    std::fs::write(proj.path().join("local.rs"), "unpushed\n").unwrap();
    git(proj.path(), &["add", "local.rs"]);
    git(proj.path(), &["commit", "-q", "-m", "local work"]);
    let local = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    git(proj.path(), &["checkout", "-q", "--detach", &fork]);
    std::fs::write(proj.path().join("merged.rs"), "landed\n").unwrap();
    git(proj.path(), &["add", "-A"]);
    git(proj.path(), &["commit", "-q", "-m", "squash merge (#1)"]);
    let landed = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    git(proj.path(), &["push", "-q", "-f", "origin", "HEAD:master"]);
    git(proj.path(), &["checkout", "-q", "master"]);
    let index = git_stdout(proj.path(), &["write-tree"]);
    if conflicted {
        jj.run(
            &store,
            &["bookmark", "track", "master", "--remote=origin"],
            "track fixture master",
        )
        .unwrap();
        git(proj.path(), &["fetch", "-q", "origin", "master"]);
        jj.run(
            &store,
            &["git", "import", "--ignore-working-copy"],
            "import pre-existing conflict",
        )
        .unwrap();
        assert!(cairn_core_base::jj::bookmark_commit(&jj, &store, "master").is_none());
    }

    reconcile_default_advance_with_budget(
        &orch,
        "proj-jj",
        "master",
        cairn_core_base::jj::ComputeBudget::Unbounded,
    )
    .await
    .unwrap();

    assert!(
        cairn_core::operator_requests::republish::signalled().contains(
            &cairn_core::operator_requests::republish::FactsInput::ProjectMain("proj-jj".into()),
        ),
        "rebuild cards are recomputed once the bookmark has moved"
    );
    assert_eq!(
        cairn_core_base::jj::default_base_commit(&jj, &store, "master").unwrap(),
        Some(landed.clone()),
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "refs/heads/master"]),
        local
    );
    assert_eq!(git_stdout(proj.path(), &["write-tree"]), index);
    assert_eq!(
        std::fs::read_to_string(proj.path().join("local.rs")).unwrap(),
        "unpushed\n"
    );
    let resolved = cairn_core::runs::branch::resolve_for_project_read(&orch, "proj-jj", "main")
        .await
        .unwrap();
    let content =
        cairn_core_base::jj::file_show(&jj, &store, &resolved.commit_id, "merged.rs").unwrap();
    assert_eq!(String::from_utf8_lossy(&content), "landed\n");

    let wts = tempfile::tempdir().unwrap();
    cairn_core_base::jj::add_workspace(
        &jj,
        &store,
        &wts.path().join("job"),
        "agent/cairn-3192-builder-0",
        "master",
        None,
    )
    .expect("a fresh job must spawn off the reconciled default base");
    assert_eq!(
        std::fs::read_to_string(wts.path().join("job/merged.rs")).unwrap(),
        "landed\n"
    );
    assert!(!wts.path().join("job/local.rs").exists());
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn an_origin_advance_moves_and_publishes_no_sibling() {
    use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
    let Some(bin) = jj_bin() else {
        eprintln!("skipping an_origin_advance_moves_and_publishes_no_sibling: no jj");
        return;
    };
    const LOCAL: &str = "agent/local";
    const OPEN: &str = "agent/open";
    const INTEGRATION: &str = "agent/integration";

    let home = tempfile::tempdir().unwrap();
    let origin = tempfile::tempdir().unwrap();
    let proj = tempfile::tempdir().unwrap();
    let workspaces = tempfile::tempdir().unwrap();
    git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
    init_project(proj.path());
    git(
        proj.path(),
        &["remote", "add", "origin", &origin.path().to_string_lossy()],
    );
    git(proj.path(), &["push", "-q", "origin", "main"]);

    let db = Arc::new(migrated_db().await);
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1', 'default', 'Project', 'proj', '{repo}', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
             INSERT INTO jobs (id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
               VALUES ('job-local', 'issue-1', 'proj-1', 'running', '{LOCAL}', 'main', 1, 1),
                      ('job-open', 'issue-1', 'proj-1', 'running', '{OPEN}', 'main', 1, 1),
                      ('job-coordinator', 'issue-1', 'proj-1', 'running', '{INTEGRATION}', 'main', 1, 1),
                      ('job-child', 'issue-1', 'proj-1', 'running', 'agent/child', '{INTEGRATION}', 1, 1);
             INSERT INTO merge_requests
               (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                status, github_state, is_local, opened_at, updated_at)
             VALUES
               ('mr-open', 'job-open', 'proj-1', 'issue-1', 'Open', '{OPEN}', 'main',
                'open', 'OPEN', 0, 1, 1),
               ('mr-child', 'job-child', 'proj-1', 'issue-1', 'Child', 'agent/child', '{INTEGRATION}',
                'open', 'OPEN', 0, 1, 1);",
        repo = proj.path().to_string_lossy().replace('\'', "''"),
    ))
    .await
    .unwrap();

    let mut git_client = MockGitClient::new();
    git_client
        .expect_fetch_origin_branch()
        .returning(|repo, branch| {
            cairn_core_base::services::GitClient::fetch_origin_branch(
                &cairn_core_base::services::RealGitClient,
                repo,
                branch,
            )
        });
    git_client.expect_remote_get_url().returning(|repo| {
        cairn_core_base::services::GitClient::remote_get_url(
            &cairn_core_base::services::RealGitClient,
            repo,
        )
    });
    let root = home.path().to_path_buf();
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().with_git(git_client).build()),
        root.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.clone())
    .build();
    let jj = cairn_core_base::jj::environment(&bin, &root);
    let store = cairn_core_base::jj::project_store_dir(&root, proj.path());
    cairn_core_base::jj::ensure_project_store(&jj, &store, proj.path()).unwrap();

    for branch in [LOCAL, OPEN, INTEGRATION] {
        let workspace = workspaces.path().join(branch.replace('/', "-"));
        cairn_core_base::jj::add_workspace(&jj, &store, &workspace, branch, "main", None).unwrap();
        std::fs::write(
            workspace.join(format!("{}.rs", branch.replace('/', "-"))),
            "work\n",
        )
        .unwrap();
        cairn_core_base::jj::seal(&jj, &workspace, &format!("work on {branch}"), None).unwrap();
        let tip = cairn_core_base::jj::bookmark_commit(&jj, &store, branch).unwrap();
        cairn_core_base::jj::export_git_verified(
            &jj,
            &store,
            true,
            "test commit",
            &[(branch, &tip)],
        )
        .unwrap();
    }
    for branch in [OPEN, INTEGRATION] {
        publish_managed_branch(
            &orch,
            &store,
            branch,
            cairn_core::internal::orchestrator::BatchAdmission::None,
        )
        .await
        .unwrap();
    }
    let origin_head = |branch: &str| {
        git_stdout(
            origin.path(),
            &[
                "for-each-ref",
                "--format=%(objectname)",
                &format!("refs/heads/{branch}"),
            ],
        )
    };
    assert_eq!(
        origin_head(LOCAL),
        "",
        "no commit has published the PR-less branch"
    );

    git(proj.path(), &["checkout", "-q", "--detach"]);
    std::fs::write(proj.path().join("landed.rs"), "landed\n").unwrap();
    git(proj.path(), &["add", "-A"]);
    git(proj.path(), &["commit", "-q", "-m", "squash merge (#1)"]);
    let landed = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    git(proj.path(), &["push", "-q", "-f", "origin", "HEAD:main"]);

    let store_tip =
        |branch: &str| cairn_core_base::jj::bookmark_commit(&jj, &store, branch).unwrap();
    let before = [LOCAL, OPEN, INTEGRATION].map(store_tip);
    let published = [OPEN, INTEGRATION].map(origin_head);

    reconcile_default_advance(&orch, "proj-1", "main")
        .await
        .unwrap();

    assert_eq!(
        cairn_core_base::jj::default_base_commit(&jj, &store, "main").unwrap(),
        Some(landed.clone()),
        "the advance is imported into the store"
    );
    assert_eq!(
        [LOCAL, OPEN, INTEGRATION].map(store_tip),
        before,
        "no sibling is replayed onto the advance"
    );
    for branch in [LOCAL, OPEN, INTEGRATION] {
        assert_eq!(
            cairn_core_base::jj::revset_commit(&jj, &store, &format!("{landed} & ::{branch}")),
            None,
            "{branch} stays at its literal head until its own demand"
        );
    }
    assert_eq!(
        origin_head(LOCAL),
        "",
        "nothing is published for a PR-less branch"
    );
    for table in [
        "messages",
        "attention_pushes",
        "jj_reconcile_intents",
        "jj_reconcile_items",
    ] {
        assert_eq!(
            db.query_text(format!("SELECT CAST(COUNT(*) AS TEXT) FROM {table}"), ())
                .await
                .unwrap()
                .as_deref(),
            Some("0"),
            "an origin advance writes no {table} row for any sibling"
        );
    }
    assert_eq!(
        [OPEN, INTEGRATION].map(origin_head),
        published,
        "published heads are not rewritten on origin"
    );

    publish_managed_branch(
        &orch,
        &store,
        LOCAL,
        cairn_core::internal::orchestrator::BatchAdmission::None,
    )
    .await
    .expect("an untouched branch publishes when its pull request opens");
    assert_eq!(origin_head(LOCAL), store_tip(LOCAL));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_non_default_branch_is_never_reconciled_onto_origin() {
    let db = migrated_db().await;
    seed_base_advance_fixture(&db).await;

    assert!(
        branch_is_project_default(
            &db,
            std::path::Path::new("/unused-cairn-home"),
            "proj-1",
            "main"
        )
        .await
    );
    assert!(
        !branch_is_project_default(
            &db,
            std::path::Path::new("/unused-cairn-home"),
            "proj-1",
            "integration"
        )
        .await
    );
    assert!(
        !branch_is_project_default(
            &db,
            std::path::Path::new("/unused-cairn-home"),
            "proj-1",
            "agent/cairn-1-builder-0"
        )
        .await
    );
    assert!(
        !branch_is_project_default(
            &db,
            std::path::Path::new("/unused-cairn-home"),
            "no-such-project",
            "main"
        )
        .await,
        "an unreadable project must decline to reconcile rather than guess"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn project_has_origin_uses_live_git_config() {
    let db = migrated_db().await;
    let mut git = MockGitClient::new();
    git.expect_remote_get_url()
        .with(mockall::predicate::function(|path: &Path| {
            path == Path::new("/repo/remote")
        }))
        .returning(|_| Ok("https://github.com/acme/repo.git".to_string()));
    let orch = test_orchestrator(db, git);

    assert!(project_has_origin(&orch, Path::new("/repo/remote")));
}

#[tokio::test(flavor = "current_thread")]
async fn project_has_origin_skips_missing_or_empty_origin() {
    let db = migrated_db().await;
    let mut git = MockGitClient::new();
    git.expect_remote_get_url()
        .with(mockall::predicate::function(|path: &Path| {
            path == Path::new("/repo/no-remote")
        }))
        .returning(|_| Err("No such remote 'origin'".to_string()));
    git.expect_remote_get_url()
        .with(mockall::predicate::function(|path: &Path| {
            path == Path::new("/repo/empty")
        }))
        .returning(|_| Ok("   ".to_string()));
    let orch = test_orchestrator(db, git);

    assert!(!project_has_origin(&orch, Path::new("/repo/no-remote")));
    assert!(!project_has_origin(&orch, Path::new("/repo/empty")));
}

#[tokio::test(flavor = "current_thread")]
async fn default_reconcile_projects_fall_back_when_unset_and_skip_unusable_projects() {
    let db = migrated_db().await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p-ok', 'default', 'Ok', 'OK', '/repo/ok', 'main', 1, 1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p-no-repo', 'default', 'NoRepo', 'NR', '', 'main', 1, 1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p-no-branch', 'default', 'NoBranch', 'NB', '/repo/nb', NULL, 1, 1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
             VALUES ('p-empty-branch', 'default', 'EmptyBranch', 'EB', '/repo/eb', '', 1, 1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, config_source, created_at, updated_at)
             VALUES ('p-unreadable', 'default', 'Unreadable', 'UR', '/repo/ur', 'main', 'workspace', 1, 1);",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db, MockGitClient::new());

    let projects = load_projects_for_default_reconcile(&orch).await.unwrap();
    let ids: std::collections::HashSet<&str> = projects
        .iter()
        .map(|(_, project)| project.id.as_str())
        .collect();

    assert!(
        ids.contains("p-ok"),
        "a project with a local checkout and default branch is eligible"
    );
    assert!(
        !ids.contains("p-no-repo"),
        "a cloud-only project with no local checkout is skipped"
    );
    assert!(
        !ids.contains("p-unreadable"),
        "a project whose configuration source is unavailable is skipped rather than guessed"
    );
    for unset in ["p-no-branch", "p-empty-branch"] {
        let (_, project) = projects
            .iter()
            .find(|(_, project)| project.id == unset)
            .unwrap_or_else(|| panic!("{unset} is eligible under the unset-branch fallback"));
        assert_eq!(project.default_branch, "main", "{unset}");
    }
    let ok = projects
        .iter()
        .find(|(_, project)| project.id == "p-ok")
        .unwrap();
    assert_eq!(
        ok.1.repo_path, "/repo/ok",
        "the repository path is returned for live remote detection"
    );
    assert_eq!(
        ok.1.default_branch, "main",
        "the default branch is returned alongside the id"
    );
}

fn attach_job_home_for_test(
    fleet: &cairn_fleet::Fleet<()>,
    project_id: &str,
    job_id: &str,
    repository_path: &Path,
) -> (
    tokio::sync::mpsc::UnboundedReceiver<ExecutorMessage>,
    u64,
    cairn_common::executor_protocol::PersistentCellState,
) {
    let (id, mut connection) = fleet_entry_at(
        COLOCATED_EXECUTOR_ID,
        std::env::consts::OS,
        0,
        &[],
        unix_time_ms(),
    );
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    connection.sender = sender;
    connection.snapshots_received = 1;
    connection
        .advertisement
        .make_mut()
        .capabilities
        .terminal_command_hold = true;
    let mut cell = materialization_read_cell("terminal-refresh-home", job_id);
    cell.project_id = project_id.into();
    cell.executor_id = id.clone();
    let residency = cell.residency.as_mut().unwrap();
    residency.repository = RepositoryLocator::ColocatedPath {
        project_id: project_id.into(),
        repository_id: project_id.into(),
        absolute_path: repository_path.to_string_lossy().into_owned(),
    };
    residency.owner_ref.as_mut().unwrap().project_id = project_id.into();
    let route = ResidencyRoute {
        holder: residency.holder.clone(),
        repository: residency.repository.clone(),
        executor_id: id.clone(),
        pending: false,
    };
    Arc::make_mut(&mut connection.snapshot).cells = vec![cell.clone()];
    let generation = connection.generation;
    fleet.lock_connections().insert(id.clone(), connection);
    fleet
        .residency_routes
        .lock()
        .unwrap()
        .insert((id, route.holder.storage_key()), route);
    (receiver, generation, cell)
}

fn advertise_terminal_command_hold_for_test(fleet: &cairn_fleet::Fleet<()>, id: &str, holds: bool) {
    if let Some(connection) = fleet.lock_connections().get_mut(id) {
        connection
            .advertisement
            .make_mut()
            .capabilities
            .terminal_command_hold = holds;
    }
}
