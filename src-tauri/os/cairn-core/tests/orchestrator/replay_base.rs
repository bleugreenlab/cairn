use cairn_core::internal::orchestrator::replay_base::*;
use cairn_core_base::storage::LocalDb;
use std::path::Path;

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("replay-base-test.db").await
}

async fn seed(db: &LocalDb) {
    db.execute_script(
            "
            INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
              VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1);
            INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
              VALUES ('issue-1', 'proj-1', 1, 'Child', 'active', 1, 1);
            INSERT INTO jobs (id, project_id, issue_id, status, branch, base_branch, created_at, updated_at)
              VALUES ('job-child', 'proj-1', 'issue-1', 'running', 'agent/child', 'agent/parent', 1, 1);
            ",
        )
        .await
        .unwrap();
}

async fn candidates_for(db: &LocalDb, job_id: &str) -> BaseCandidates {
    let job_id = job_id.to_string();
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move { load_base_candidates(conn, &job_id).await })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn candidates_carry_the_record_the_pull_request_and_the_project_default() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute(
            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES ('mr-1', 'job-child', 'proj-1', 'issue-1', 'PR', 'agent/child', 'main', 'open', 1, 1)",
            (),
        )
        .await
        .unwrap();

    let candidates = candidates_for(&db, "job-child").await;
    assert_eq!(candidates.recorded.as_deref(), Some("agent/parent"));
    assert_eq!(candidates.pull_request_target.as_deref(), Some("main"));
    assert_eq!(candidates.project_default.as_deref(), Some("main"));
}

#[tokio::test]
async fn a_closed_pull_request_is_not_a_destination() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute(
            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
             VALUES ('mr-1', 'job-child', 'proj-1', 'issue-1', 'PR', 'agent/child', 'release', 'merged', 1, 1)",
            (),
        )
        .await
        .unwrap();

    let candidates = candidates_for(&db, "job-child").await;
    assert_eq!(candidates.pull_request_target, None);
}

#[tokio::test]
async fn an_empty_recorded_base_is_no_base_at_all() {
    let db = migrated_db().await;
    seed(&db).await;
    db.execute(
        "UPDATE jobs SET base_branch = '' WHERE id = 'job-child'",
        (),
    )
    .await
    .unwrap();

    let candidates = candidates_for(&db, "job-child").await;
    assert_eq!(candidates.recorded, None);
}

#[test]
fn a_historical_session_only_fills_a_missing_recorded_destination() {
    let candidates = BaseCandidates {
        recorded: Some("agent/parent".into()),
        ..BaseCandidates::default()
    };
    assert_eq!(
        candidates
            .clone()
            .with_session_fallback(Some("integration"))
            .recorded
            .as_deref(),
        Some("agent/parent")
    );
    assert_eq!(
        BaseCandidates::default()
            .with_session_fallback(Some("integration"))
            .recorded
            .as_deref(),
        Some("integration")
    );
    assert_eq!(
        candidates.clone().with_session_fallback(None).recorded,
        candidates.recorded
    );
    assert_eq!(
        candidates.clone().with_session_fallback(Some("")).recorded,
        candidates.recorded
    );
}

#[tokio::test]
async fn re_pointing_replaces_the_dead_name_on_the_job() {
    let db = migrated_db().await;
    seed(&db).await;

    let home = tempfile::tempdir().unwrap();
    let state = std::sync::Arc::new(cairn_core_base::db::DbState::new(
        std::sync::Arc::new(migrated_db().await),
        std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search.db"))
                .unwrap(),
        ),
    ));
    let orch = cairn_core::internal::orchestrator::Orchestrator::builder(
        state,
        std::sync::Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    let guard = orch
        .acquire_jj_store_lock(
            Path::new("/fixture/store"),
            cairn_core::internal::orchestrator::StoreLockClass::Foreground,
            "test replay-base correction",
        )
        .await;
    repoint_recorded_base(&db, &guard, "job-child", "main")
        .await
        .unwrap();

    assert_eq!(
        candidates_for(&db, "job-child").await.recorded.as_deref(),
        Some("main")
    );
    let missing = repoint_recorded_base(&db, &guard, "missing-job", "main")
        .await
        .unwrap_err();
    assert!(missing.contains("disappeared"), "{missing}");
    assert_eq!(
        candidates_for(&db, "job-child").await.recorded.as_deref(),
        Some("main")
    );
}

struct Store {
    answers: Vec<(&'static str, Result<Option<String>, String>)>,
    asked: std::cell::RefCell<Vec<String>>,
}

impl Store {
    fn new(answers: Vec<(&'static str, Result<Option<String>, String>)>) -> Self {
        Store {
            answers,
            asked: std::cell::RefCell::new(Vec::new()),
        }
    }

    fn ask(&self, name: &str) -> Result<Option<String>, String> {
        self.asked.borrow_mut().push(name.to_string());
        self.answers
            .iter()
            .find(|(candidate, _)| *candidate == name)
            .map(|(_, answer)| answer.clone())
            .unwrap_or(Ok(None))
    }
}

fn present(commit: &str) -> Result<Option<String>, String> {
    Ok(Some(commit.to_string()))
}

fn absent() -> Result<Option<String>, String> {
    Ok(None)
}

fn unreadable() -> Result<Option<String>, String> {
    Err("resolved to more than one commit (conflicted bookmark name)".to_string())
}

fn candidates(recorded: &str, pull_request: Option<&str>, default: &str) -> BaseCandidates {
    BaseCandidates {
        recorded: Some(recorded.to_string()),
        pull_request_target: pull_request.map(str::to_string),
        project_default: Some(default.to_string()),
    }
}

#[test]
fn a_gone_base_prefers_the_pull_requests_target_over_the_default() {
    let store = Store::new(vec![
        ("agent/parent", absent()),
        ("release/2", present("commit-release")),
        ("main", present("commit-main")),
    ]);

    let resolved = resolve_with(
        |name| store.ask(name),
        "agent/child",
        &candidates("agent/parent", Some("release/2"), "main"),
    )
    .expect("the pull request names where this work is going");

    assert_eq!(resolved.branch, "release/2");
    assert_eq!(resolved.source, BaseSource::PullRequestTarget);
    assert_eq!(
        store.asked.borrow().as_slice(),
        ["agent/parent", "release/2"],
        "the default is never reached once something more specific answers"
    );
}

#[test]
fn an_unreadable_fallback_refuses_instead_of_reaching_past_it() {
    let store = Store::new(vec![
        ("agent/parent", absent()),
        ("release/2", unreadable()),
        ("main", present("commit-main")),
    ]);

    let error = resolve_with(
        |name| store.ask(name),
        "agent/child",
        &candidates("agent/parent", Some("release/2"), "main"),
    )
    .expect_err("an unreadable destination is not a destination");

    assert_eq!(
        error,
        BaseResolutionError::Unresolvable {
            branch: "agent/child".into(),
            candidate: "release/2".into(),
            source: BaseSource::PullRequestTarget,
            diagnostic: "resolved to more than one commit (conflicted bookmark name)".into(),
        },
        "the refusal names the candidate nobody could read, not the recorded base"
    );
    assert_eq!(
        store.asked.borrow().as_slice(),
        ["agent/parent", "release/2"],
        "the project default is never even asked, so it cannot be silently substituted"
    );
}

#[test]
fn a_fallback_repeating_the_recorded_base_is_skipped() {
    let store = Store::new(vec![
        ("agent/parent", absent()),
        ("main", present("commit-main")),
    ]);

    let resolved = resolve_with(
        |name| store.ask(name),
        "agent/child",
        &candidates("agent/parent", Some("agent/parent"), "main"),
    )
    .expect("the project default still answers");

    assert_eq!(resolved.source, BaseSource::ProjectDefault);
    assert_eq!(
        store.asked.borrow().as_slice(),
        ["agent/parent", "main"],
        "a name already proven gone is not asked about twice"
    );
}

use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::jj::{ensure_project_store, JjEnv};
use std::path::PathBuf;
use tempfile::TempDir;

struct StoreFixture {
    _home: TempDir,
    _project: TempDir,
    jj: JjEnv,
    store: PathBuf,
    main: String,
    parent: String,
}

fn store_fixture() -> Option<StoreFixture> {
    let bin = jj_bin()?;
    let home = TempDir::new().unwrap();
    let project = TempDir::new().unwrap();
    init_project(project.path());
    let main = git_stdout(project.path(), &["rev-parse", "HEAD"]);
    git(project.path(), &["checkout", "-q", "-b", "agent/parent"]);
    std::fs::write(project.path().join("parent.rs"), "parent\n").unwrap();
    git(project.path(), &["add", "-A"]);
    git(project.path(), &["commit", "-q", "-m", "parent"]);
    let parent = git_stdout(project.path(), &["rev-parse", "HEAD"]);
    git(project.path(), &["checkout", "-q", "main"]);

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let store = home.path().join("jj-stores").join("proj");
    ensure_project_store(&jj, &store, project.path()).unwrap();
    Some(StoreFixture {
        _home: home,
        _project: project,
        jj,
        store,
        main,
        parent,
    })
}

#[test]
#[serial_test::serial(jj)]
fn a_live_recorded_base_outranks_every_fallback() {
    let Some(fx) = store_fixture() else {
        eprintln!("skipping a_live_recorded_base_outranks_every_fallback: no jj");
        return;
    };

    let resolved = resolve_base(
        &fx.jj,
        &fx.store,
        "agent/child",
        &BaseCandidates {
            recorded: Some("agent/parent".into()),
            pull_request_target: Some("main".into()),
            project_default: Some("main".into()),
        },
    )
    .expect("a base that is present resolves");

    assert_eq!(resolved.branch, "agent/parent");
    assert_eq!(resolved.commit, fx.parent);
    assert_eq!(resolved.source, BaseSource::Recorded);
    assert_eq!(resolved.superseded, None, "nothing was superseded");
}

#[test]
#[serial_test::serial(jj)]
fn a_deleted_base_falls_through_to_the_pull_requests_target() {
    let Some(fx) = store_fixture() else {
        eprintln!("skipping a_deleted_base_falls_through_to_the_pull_requests_target: no jj");
        return;
    };

    let resolved = resolve_base(
        &fx.jj,
        &fx.store,
        "agent/child",
        &BaseCandidates {
            recorded: Some("agent/deleted-parent".into()),
            pull_request_target: Some("main".into()),
            project_default: Some("main".into()),
        },
    )
    .expect("a base that is gone is not the end of the road");

    assert_eq!(resolved.branch, "main");
    assert_eq!(resolved.commit, fx.main);
    assert_eq!(resolved.source, BaseSource::PullRequestTarget);
    assert_eq!(
        resolved.superseded.as_deref(),
        Some("agent/deleted-parent"),
        "the dead name is carried back so the caller can say what happened"
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_deleted_base_falls_through_to_the_project_default() {
    let Some(fx) = store_fixture() else {
        eprintln!("skipping a_deleted_base_falls_through_to_the_project_default: no jj");
        return;
    };

    let resolved = resolve_base(
        &fx.jj,
        &fx.store,
        "agent/child",
        &BaseCandidates {
            recorded: Some("agent/deleted-parent".into()),
            pull_request_target: None,
            project_default: Some("main".into()),
        },
    )
    .expect("the project default is the floor");

    assert_eq!(resolved.branch, "main");
    assert_eq!(resolved.source, BaseSource::ProjectDefault);

    let project = fx._project.path();
    git(project, &["remote", "add", "origin", "/fixture/origin"]);
    cairn_core_base::jj::declare_origin_authority(&fx.store, "main").unwrap();
    let on_main = BaseCandidates {
        recorded: Some("main".into()),
        ..BaseCandidates::default()
    };
    resolve_base(&fx.jj, &fx.store, "agent/child", &on_main)
        .expect_err("the local default never stands in for an unread origin");

    git(
        project,
        &["update-ref", "refs/remotes/origin/main", &fx.parent],
    );
    cairn_core_base::jj::import_git_with_remote_authority(&fx.jj, &fx.store, "main").unwrap();
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "main").as_deref(),
        Some(fx.main.as_str()),
        "the premise: the local default lags origin"
    );
    let resolved = resolve_base(&fx.jj, &fx.store, "agent/child", &on_main).unwrap();
    assert_eq!(
        (resolved.branch.as_str(), resolved.commit),
        ("main", fx.parent)
    );
}

#[test]
#[serial_test::serial(jj)]
fn a_base_with_no_survivor_refuses_and_names_what_it_tried() {
    let Some(fx) = store_fixture() else {
        eprintln!("skipping a_base_with_no_survivor_refuses_and_names_what_it_tried: no jj");
        return;
    };

    let error = resolve_base(
        &fx.jj,
        &fx.store,
        "agent/child",
        &BaseCandidates {
            recorded: Some("agent/deleted-parent".into()),
            pull_request_target: Some("agent/also-gone".into()),
            project_default: Some("release/never-existed".into()),
        },
    )
    .expect_err("there is nowhere to land");

    let BaseResolutionError::NoSurvivingBase { tried, .. } = &error else {
        panic!("a gone base with no survivor is not any other kind of failure: {error:?}");
    };
    assert_eq!(tried, &["agent/also-gone", "release/never-existed"]);
}
