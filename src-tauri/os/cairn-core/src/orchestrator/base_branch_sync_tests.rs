use super::*;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{MockGitClient, TestServicesBuilder};
use cairn_core_base::services::GitClient;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;

const OLD: &str = "086a7e5f0000000000000000000000000000000a";
const NEW: &str = "9e77a2750000000000000000000000000000000b";

/// The runner and the server once ran different startup catch-ups and only the
/// server's started the poll, so production ran without it. Both boot
/// schedules now call `spawn_default_advance_reconcile` (pinned by
/// `maintenance_policies_cover_the_same_inventory` in cairn-transport's
/// `runtime.rs`); this pins that the poll starts there and nowhere else, so a
/// second catch-up cannot quietly leave it out again.
#[test]
fn the_poll_starts_from_the_catch_up_both_boot_schedules_share() {
    const ORCHESTRATOR: &str = include_str!("mod.rs");
    assert_eq!(
        ORCHESTRATOR.matches("spawn_base_branch_poll(").count(),
        1,
        "the polling floor must have exactly one start site"
    );
    let catch_up = ORCHESTRATOR
        .split("pub fn spawn_default_advance_reconcile(")
        .nth(1)
        .unwrap()
        .split("\n    }\n")
        .next()
        .unwrap();
    assert!(
        catch_up.contains("base_branch_sync::spawn_base_branch_poll(&orch);"),
        "the default-advance catch-up must start the polling floor"
    );
}

fn at(seconds: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(seconds, 0).unwrap()
}

fn test_orchestrator(db: LocalDb, git: Arc<dyn GitClient>) -> Orchestrator {
    test_orchestrator_builder(db, git).build()
}

/// An orchestrator over real git and jj whose automatic computations run
/// under the fixture budget.
fn real_jj_orchestrator(db: LocalDb) -> Orchestrator {
    test_orchestrator_builder(db, Arc::new(cairn_core_base::services::RealGitClient))
        .fixture_compute_budgets()
        .build()
}

fn test_orchestrator_builder(
    db: LocalDb,
    git: Arc<dyn GitClient>,
) -> crate::orchestrator::OrchestratorBuilder {
    test_orchestrator_builder_with(db, git, crate::surface_testing::surface_ports())
}

fn test_orchestrator_builder_with(
    db: LocalDb,
    git: Arc<dyn GitClient>,
    ports: crate::surface_ports::SurfacePorts,
) -> crate::orchestrator::OrchestratorBuilder {
    let config_dir = tempfile::tempdir().unwrap().keep();
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(config_dir.join("search-index.db")).unwrap()),
    ));
    let mut services = TestServicesBuilder::new().build();
    services.git = git;
    Orchestrator::builder(db_state, Arc::new(services), config_dir, ports)
}

/// The pull-request host the base-branch sync reaches: when origin is ahead of
/// the store it asks the host to read pull requests resolved outside Cairn.
/// This fixture records each `(project, branch)` it is asked about; every other
/// pull-request method stays a tripwire, so a test using it still fails on any
/// reach beyond the sync's.
#[derive(Default)]
pub(crate) struct OutsideResolutionReads {
    reads: std::sync::Mutex<Vec<(String, String)>>,
}

impl OutsideResolutionReads {
    /// Surface hosts with this fixture as the pull-request host.
    pub(crate) fn surface_ports(self: &Arc<Self>) -> crate::surface_ports::SurfacePorts {
        crate::surface_ports::SurfacePorts {
            pr: self.clone(),
            ..crate::surface_testing::surface_ports()
        }
    }

    /// Wait for the sync's background read of `branch`, which it spawns.
    pub(crate) async fn expect_read(&self, project_id: &str, branch: &str) {
        let wanted = (project_id.to_string(), branch.to_string());
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if self.reads.lock().unwrap().contains(&wanted) {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the sync never asked for outside resolutions on {wanted:?}; it asked for {:?}",
                self.reads.lock().unwrap()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

impl crate::merge_requests::port::PrPort for OutsideResolutionReads {
    fn handle_pr_node<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a crate::models::ActionRun,
        _: std::collections::HashMap<String, serde_json::Value>,
    ) -> futures_util::future::BoxFuture<'a, Result<crate::merge_requests::port::PrOpened, String>>
    {
        crate::surface_testing::tripped("pull-request", "handle_pr_node")
    }

    fn open_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a LocalDb,
        _: &'a str,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a str,
        _: Option<&'a str>,
        _: &'a str,
        _: Option<&'a str>,
    ) -> futures_util::future::BoxFuture<'a, Result<crate::merge_requests::port::PrOpened, String>>
    {
        crate::surface_testing::tripped("pull-request", "open_pr_for_job")
    }

    fn refresh_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
    ) -> futures_util::future::BoxFuture<'a, Result<crate::models::PrCache, String>> {
        crate::surface_testing::tripped("pull-request", "refresh_pr_for_job")
    }

    fn merge_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Option<String>,
        _: Option<crate::merge_requests::resolution::PrResolutionAttribution>,
        _: Option<crate::merge_requests::resolution::MergePrecondition>,
    ) -> futures_util::future::BoxFuture<'a, Result<String, String>> {
        crate::surface_testing::tripped("pull-request", "merge_pr_for_job")
    }

    fn close_pr_for_job<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a str,
        _: Option<crate::merge_requests::resolution::PrResolutionAttribution>,
    ) -> futures_util::future::BoxFuture<'a, Result<String, String>> {
        crate::surface_testing::tripped("pull-request", "close_pr_for_job")
    }

    fn pr_publish_input_revision<'a>(
        &'a self,
        _: &'a Orchestrator,
        _: &'a crate::models::ActionRun,
    ) -> futures_util::future::BoxFuture<'a, Result<Option<String>, String>> {
        crate::surface_testing::tripped("pull-request", "pr_publish_input_revision")
    }

    fn observe_external_resolutions<'a>(
        &'a self,
        _: &'a Orchestrator,
        project_id: &'a str,
        branch: &'a str,
    ) -> futures_util::future::BoxFuture<'a, ()> {
        self.reads
            .lock()
            .unwrap()
            .push((project_id.to_string(), branch.to_string()));
        Box::pin(async {})
    }
}

async fn seed_project(db: &LocalDb, id: &str, repo_path: &str) {
    let (id, repo_path) = (id.to_string(), repo_path.to_string());
    db.write(|conn| {
        let (id, repo_path) = (id.clone(), repo_path.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES (?1, 'default', 'Project', ?1, ?2, 'main', 1, 1)",
                params![id.as_str(), repo_path.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

// ---------------------------------------------------------------------------
// Fetch ref-lock races.
// ---------------------------------------------------------------------------

#[test]
fn a_lost_race_counts_as_success_only_when_the_ref_holds_the_winner() {
    let repo = tempfile::tempdir().unwrap();
    cairn_core_base::jj::tests::init_project(repo.path());
    let head = cairn_core_base::jj::tests::git_stdout(repo.path(), &["rev-parse", "HEAD"]);
    cairn_core_base::jj::tests::git(
        repo.path(),
        &["update-ref", "refs/remotes/origin/main", &head],
    );
    let race = |at: &str| {
        format!("error: cannot lock ref 'refs/remotes/origin/main': is at {at} but expected {OLD}")
    };
    assert!(lost_ref_race_is_settled(repo.path(), &race(&head)));
    assert!(!lost_ref_race_is_settled(repo.path(), &race(NEW)));
    assert!(!lost_ref_race_is_settled(
        repo.path(),
        "fatal: network down"
    ));
}

// ---------------------------------------------------------------------------
// The single-flight driver.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_observations_run_exactly_one_pass() {
    let registry = BaseBranchSyncRegistry::default();
    let passes = AtomicUsize::new(0);
    let pass = || async {
        passes.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(())
    };
    let caught_up = || async { false };
    tokio::join!(
        drive(&registry, "p", "main", pass, caught_up),
        drive(&registry, "p", "main", pass, caught_up),
        drive(&registry, "p", "main", pass, caught_up),
    );
    assert_eq!(passes.load(Ordering::SeqCst), 1);
    assert!(!registry.in_flight("p", "main"));
    assert_eq!(
        registry.snapshot("p", "main").unwrap().sync_started_at,
        None
    );
}

#[tokio::test]
async fn a_tip_observed_mid_sync_earns_one_follow_up_pass() {
    let registry = BaseBranchSyncRegistry::default();
    let passes = AtomicUsize::new(0);
    let moved_again = AtomicBool::new(true);
    drive(
        &registry,
        "p",
        "main",
        || async {
            passes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        || async { moved_again.swap(false, Ordering::SeqCst) },
    )
    .await;
    assert_eq!(passes.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_failed_pass_records_the_error_and_a_later_success_clears_it() {
    let registry = BaseBranchSyncRegistry::default();
    let passes = AtomicUsize::new(0);
    drive(
        &registry,
        "p",
        "main",
        || async {
            passes.fetch_add(1, Ordering::SeqCst);
            Err("git fetch origin failed: offline".to_string())
        },
        || async { true },
    )
    .await;
    assert_eq!(
        passes.load(Ordering::SeqCst),
        1,
        "a failure is not retried hot"
    );
    let error = registry.snapshot("p", "main").unwrap().last_error.unwrap();
    assert_eq!(error.phase, Phase::Sync);
    assert_eq!(error.message, "git fetch origin failed: offline");

    drive(
        &registry,
        "p",
        "main",
        || async { Ok(()) },
        || async { false },
    )
    .await;
    assert_eq!(registry.snapshot("p", "main").unwrap().last_error, None);
}

#[tokio::test]
async fn a_panicking_pass_is_recorded_as_a_failed_sync_and_does_not_wedge_the_project() {
    let registry = BaseBranchSyncRegistry::default();
    drive(
        &registry,
        "p",
        "main",
        || async { panic!("pass blew up") },
        || async { true },
    )
    .await;
    assert!(!registry.in_flight("p", "main"));
    let error = registry.snapshot("p", "main").unwrap().last_error.unwrap();
    assert_eq!(error.phase, Phase::Sync);
    assert_eq!(error.message, "the sync panicked: pass blew up");
    let ran = AtomicBool::new(false);
    drive(
        &registry,
        "p",
        "main",
        || async {
            ran.store(true, Ordering::SeqCst);
            Ok(())
        },
        || async { false },
    )
    .await;
    assert!(ran.load(Ordering::SeqCst));
    assert_eq!(registry.snapshot("p", "main").unwrap().last_error, None);
}

// ---------------------------------------------------------------------------
// Check recording.
// ---------------------------------------------------------------------------

#[test]
fn a_successful_check_clears_a_check_error_but_not_a_sync_error() {
    let registry = BaseBranchSyncRegistry::default();
    registry.record_check_error("p", "main", "offline", registry.observe_at(at(1)));
    registry.record_check(
        "p",
        "main",
        Some(NEW.into()),
        Source::Poll,
        registry.observe_at(at(2)),
    );
    let state = registry.snapshot("p", "main").unwrap();
    assert_eq!(state.last_error, None);
    assert_eq!(state.remote_tip.as_deref(), Some(NEW));
    assert_eq!(state.remote_tip_source, Some(Source::Poll));

    registry.record_sync_error("p", "main", "import failed", at(3));
    registry.record_check("p", "main", None, Source::Fetch, registry.observe_at(at(4)));
    let state = registry.snapshot("p", "main").unwrap();
    assert_eq!(state.last_error.unwrap().phase, Phase::Sync);
    assert_eq!(
        state.remote_tip.as_deref(),
        Some(NEW),
        "a check that cannot name the tip keeps the last known one"
    );
    assert_eq!(state.checked_at, Some(at(4)));
}

/// A poll's `ls-remote` asked before the store's own publication and answered
/// after it is the older observation, however late it is recorded: it must not
/// put the pre-publication tip back. The same order holds for every other way
/// of learning about origin, and a newer observation still moves the tip.
#[test]
fn an_answer_asked_before_a_publication_and_recorded_after_it_is_dropped() {
    let registry = BaseBranchSyncRegistry::default();
    let poll = registry.observe_at(at(10));
    let publication = registry.observe_at(at(11));
    assert!(registry.record_check("p", "b", Some(NEW.into()), Source::Publish, publication));

    assert!(
        !registry.record_check("p", "b", Some(OLD.into()), Source::Poll, poll),
        "the poll's older answer is not recorded"
    );
    assert!(!registry.record_tip("p", "b", OLD, Source::Push, poll));
    registry.record_absent("p", "b", poll);
    registry.record_no_origin("p", "b", poll);
    registry.record_check_error("p", "b", "offline", poll);
    let state = registry.snapshot("p", "b").unwrap();
    assert_eq!(state.remote_tip.as_deref(), Some(NEW));
    assert_eq!(state.remote_tip_source, Some(Source::Publish));
    assert_eq!(state.checked_at, Some(at(11)));
    assert!(!state.no_origin);
    assert_eq!(
        state.last_error, None,
        "an older check's failure is not news"
    );

    let later = registry.observe_at(at(12));
    assert!(registry.record_check("p", "b", Some(OLD.into()), Source::Poll, later));
    let state = registry.snapshot("p", "b").unwrap();
    assert_eq!(state.remote_tip.as_deref(), Some(OLD));
    assert_eq!(state.remote_tip_source, Some(Source::Poll));
}

/// A failed check says nothing about the tip, so an older check that did name
/// one still records it; the failure stays the newest check outcome.
#[test]
fn a_newer_failure_does_not_hide_an_older_answer_s_tip() {
    let registry = BaseBranchSyncRegistry::default();
    let poll = registry.observe_at(at(10));
    let fetch = registry.observe_at(at(11));
    registry.record_check_error("p", "b", "offline", fetch);
    assert!(registry.record_check("p", "b", Some(NEW.into()), Source::Poll, poll));
    let state = registry.snapshot("p", "b").unwrap();
    assert_eq!(state.remote_tip.as_deref(), Some(NEW));
    assert_eq!(state.checked_at, None);
    assert_eq!(state.last_error.unwrap().phase, Phase::Check);
}

#[tokio::test]
async fn a_failed_poll_keeps_the_last_successful_check_time() {
    let db = cairn_core_base::storage::migrated_test_db("default-branch-poll-failure.db").await;
    seed_project(&db, "proj", "/repo").await;
    let mut git = MockGitClient::new();
    git.expect_remote_get_url()
        .returning(|_| Ok("git@github.com:acme/repo.git".into()));
    git.expect_ls_remote_branches()
        .returning(|_, _, _| Err("git ls-remote origin refs/heads/main failed: offline".into()));
    let orch = test_orchestrator(db, Arc::new(git));
    let registry = &orch.base_branch_sync;
    registry.record_check(
        "proj",
        "main",
        Some(OLD.into()),
        Source::Poll,
        registry.observe_at(at(100)),
    );

    poll_project(&orch, "proj", Path::new("/repo"), &["main".to_string()]).await;

    let state = orch.base_branch_sync.snapshot("proj", "main").unwrap();
    assert_eq!(state.checked_at, Some(at(100)));
    assert_eq!(state.remote_tip.as_deref(), Some(OLD));
    let error = state.last_error.unwrap();
    assert_eq!(error.phase, Phase::Check);
    assert!(error.message.contains("offline"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_check_that_outlives_its_budget_is_recorded_as_failed() {
    let db = cairn_core_base::storage::migrated_test_db("default-branch-poll-timeout.db").await;
    let mut git = MockGitClient::new();
    git.expect_remote_get_url()
        .returning(|_| Ok("git@github.com:acme/repo.git".into()));
    git.expect_ls_remote_branches().returning(|_, _, _| {
        std::thread::sleep(Duration::from_millis(500));
        Ok(HashMap::new())
    });
    let orch = test_orchestrator(db, Arc::new(git));

    poll_project_within(
        &orch,
        "proj",
        Path::new("/repo"),
        &["main".to_string()],
        Duration::from_millis(50),
    )
    .await;

    let state = orch.base_branch_sync.snapshot("proj", "main").unwrap();
    assert_eq!(state.checked_at, None);
    let error = state.last_error.unwrap();
    assert_eq!(error.phase, Phase::Check);
    assert!(
        error.message.contains("did not answer"),
        "{}",
        error.message
    );
}

#[tokio::test]
async fn a_project_without_origin_is_recorded_as_such() {
    let db = cairn_core_base::storage::migrated_test_db("default-branch-poll-no-origin.db").await;
    let mut git = MockGitClient::new();
    git.expect_remote_get_url()
        .returning(|_| Err("No such remote 'origin'".into()));
    let orch = test_orchestrator(db, Arc::new(git));

    poll_project(&orch, "proj", Path::new("/repo"), &["main".to_string()]).await;

    assert!(
        orch.base_branch_sync
            .snapshot("proj", "main")
            .unwrap()
            .no_origin
    );
}

// ---------------------------------------------------------------------------
// Fetch serialization.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_fetches_of_one_repository_never_overlap() {
    let db = cairn_core_base::storage::migrated_test_db("default-branch-fetch-serial.db").await;
    let inside = Arc::new(AtomicBool::new(false));
    let fetches = Arc::new(AtomicUsize::new(0));
    let mut git = MockGitClient::new();
    {
        let inside = inside.clone();
        let fetches = fetches.clone();
        git.expect_fetch_origin_branch().returning(move |_, _| {
            assert!(
                !inside.swap(true, Ordering::SeqCst),
                "two fetches of one repository overlapped"
            );
            std::thread::sleep(Duration::from_millis(40));
            fetches.fetch_add(1, Ordering::SeqCst);
            inside.store(false, Ordering::SeqCst);
            Ok(())
        });
    }
    let orch = test_orchestrator(db, Arc::new(git));
    let repo = Path::new("/repo");
    let (a, b, c) = tokio::join!(
        fetch_origin_serialized(&orch, repo, "main", None),
        fetch_origin_serialized(&orch, repo, "main", None),
        fetch_origin_serialized(&orch, repo, "main", None),
    );
    a.unwrap();
    b.unwrap();
    c.unwrap();
    assert_eq!(fetches.load(Ordering::SeqCst), 3);
}

/// The work handed to `with_fetch_lock` must not start until the lock is held.
/// A `spawn_blocking` handle passed in directly would already be running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_work_starts_only_once_the_lock_is_held() {
    let db = cairn_core_base::storage::migrated_test_db("default-branch-fetch-lazy.db").await;
    let orch = test_orchestrator(db, Arc::new(MockGitClient::new()));
    let store = PathBuf::from("/store");
    let (held_tx, held_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let holder = {
        let orch = orch.clone();
        let store = store.clone();
        cairn_common::task::spawn(async move {
            with_fetch_lock(&orch, &store, || async move {
                held_tx.send(()).unwrap();
                release_rx.await.unwrap();
            })
            .await
        })
    };
    held_rx.await.unwrap();

    let started = Arc::new(AtomicBool::new(false));
    let waiter = {
        let orch = orch.clone();
        let store = store.clone();
        let started = started.clone();
        cairn_common::task::spawn(async move {
            with_fetch_lock(&orch, &store, || {
                tokio::task::spawn_blocking(move || started.store(true, Ordering::SeqCst))
            })
            .await
            .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !started.load(Ordering::SeqCst),
        "fetch work ran while another fetch held the lock"
    );
    release_tx.send(()).unwrap();
    holder.await.unwrap();
    waiter.await.unwrap();
    assert!(started.load(Ordering::SeqCst));
}

/// A fetch on the default branch's behalf touches the default branch's tracking
/// ref and nothing else. A whole-remote fetch that received a lagging
/// advertisement once rewrote two agent branches' tracking refs backwards.
#[tokio::test]
async fn a_default_branch_fetch_leaves_agent_branch_tracking_refs_alone() {
    use cairn_core_base::jj::tests::{git, git_stdout, init_project};

    let origin = tempfile::tempdir().unwrap();
    let proj = tempfile::tempdir().unwrap();
    git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
    init_project(proj.path());
    let origin_url = origin.path().to_string_lossy().into_owned();
    git(proj.path(), &["remote", "add", "origin", &origin_url]);
    git(proj.path(), &["push", "-q", "origin", "main"]);
    let base = git_stdout(proj.path(), &["rev-parse", "HEAD"]);

    // Origin holds an agent branch one commit ahead of base, and main moves on.
    std::fs::write(proj.path().join("agent.rs"), "agent\n").unwrap();
    git(proj.path(), &["add", "-A"]);
    git(proj.path(), &["commit", "-q", "-m", "agent work"]);
    git(
        proj.path(),
        &["push", "-q", "origin", "HEAD:refs/heads/agent/x"],
    );
    git(proj.path(), &["checkout", "-q", "--detach", &base]);
    std::fs::write(proj.path().join("main.rs"), "main\n").unwrap();
    git(proj.path(), &["add", "-A"]);
    git(proj.path(), &["commit", "-q", "-m", "main advance"]);
    let advanced = git_stdout(proj.path(), &["rev-parse", "HEAD"]);
    git(proj.path(), &["push", "-q", "origin", "HEAD:main"]);

    // The local tracking refs disagree with origin on both branches.
    git(
        proj.path(),
        &["update-ref", "refs/remotes/origin/main", &base],
    );
    git(
        proj.path(),
        &["update-ref", "refs/remotes/origin/agent/x", &base],
    );

    let db = cairn_core_base::storage::migrated_test_db("default-branch-fetch-scope.db").await;
    let orch = test_orchestrator(db, Arc::new(cairn_core_base::services::RealGitClient));
    fetch_origin_serialized(&orch, proj.path(), "main", None)
        .await
        .unwrap();

    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "refs/remotes/origin/main"]),
        advanced,
        "the default branch is fetched"
    );
    assert_eq!(
        git_stdout(proj.path(), &["rev-parse", "refs/remotes/origin/agent/x"]),
        base,
        "an agent branch's tracking ref is not the default-branch fetch's to write"
    );
}

#[tokio::test]
async fn a_recorded_fetch_failure_is_a_check_error() {
    let db = cairn_core_base::storage::migrated_test_db("default-branch-fetch-error.db").await;
    let mut git = MockGitClient::new();
    git.expect_fetch_origin_branch()
        .returning(|_, _| Err("git fetch origin failed: offline".into()));
    let orch = test_orchestrator(db, Arc::new(git));
    let error = fetch_origin_serialized(
        &orch,
        Path::new("/repo"),
        "main",
        Some(FetchRecord {
            project_id: "proj",
            source: Source::Fetch,
        }),
    )
    .await
    .unwrap_err();
    assert!(error.contains("offline"));
    let state = orch.base_branch_sync.snapshot("proj", "main").unwrap();
    assert_eq!(state.checked_at, None);
    assert_eq!(state.last_error.unwrap().phase, Phase::Check);
}

// ---------------------------------------------------------------------------
// End to end: an advance made outside Cairn reaches the store on one poll.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// End to end: a parent's integration branch advanced outside Cairn.
// ---------------------------------------------------------------------------

const PARENT: &str = "agent/proj-1-builder-0";
const CHILD: &str = "agent/proj-2-builder-0";

async fn seed_job(db: &LocalDb, id: &str, branch: &str, base_branch: &str) {
    db.execute(
        "INSERT INTO jobs (id, project_id, status, branch, base_branch, created_at, updated_at)
         VALUES (?1, 'proj-parent', 'running', ?2, ?3, 1, 1)",
        params![id, branch, base_branch],
    )
    .await
    .unwrap();
}

/// The specimen of cairn/5038: a child's pull request into its parent's
/// integration branch is merged in GitHub's UI, so origin's copy of the parent
/// moves and Cairn is told nothing. One poll pass must bring it into the store,
/// and a child cut afterwards must start from the new tip. The child already
/// cut from the old tip is not rewritten by the parent's move: the next demand
/// for it (here a verdict-only branch run) carries it onto the advanced parent.
#[tokio::test(flavor = "multi_thread")]
async fn one_poll_pass_takes_an_outside_merge_into_a_parent_branch_and_a_demand_carries_its_child()
{
    if cairn_core_base::jj::tests::jj_bin().is_none() {
        eprintln!("skipping: jj not resolvable");
        return;
    }
    use cairn_core_base::jj::tests::{git, git_stdout, init_project};

    let origin = tempfile::tempdir().unwrap();
    let proj = tempfile::tempdir().unwrap();
    let workspaces = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
    init_project(proj.path());
    let origin_url = origin.path().to_string_lossy().into_owned();
    git(proj.path(), &["remote", "add", "origin", &origin_url]);
    git(proj.path(), &["push", "-q", "origin", "main"]);
    let repo_path = proj.path().to_string_lossy().into_owned();

    let db = cairn_core_base::storage::migrated_test_db("base-branch-parent-e2e.db").await;
    seed_project(&db, "proj-parent", &repo_path).await;
    let outside_reads = Arc::new(OutsideResolutionReads::default());
    let orch = test_orchestrator_builder_with(
        db,
        Arc::new(cairn_core_base::services::RealGitClient),
        outside_reads.surface_ports(),
    )
    .fixture_compute_budgets()
    .build();
    let db = orch.db.local.clone();
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    cairn_core_base::jj::ensure_project_store(&jj, &store, Path::new(&repo_path)).unwrap();

    // The parent's integration branch, published, and a child cut from it.
    let seal = |workspace: &Path, branch: &str, file: &str| {
        std::fs::write(workspace.join(file), format!("{file}\n")).unwrap();
        cairn_core_base::jj::seal(&jj, workspace, &format!("edit {file}"), None).unwrap();
        let tip = cairn_core_base::jj::bookmark_commit(&jj, &store, branch).unwrap();
        cairn_core_base::jj::export_git_verified(
            &jj,
            &store,
            true,
            "fixture",
            &[(branch, tip.as_str())],
        )
        .unwrap();
        tip
    };
    let parent_ws = workspaces.path().join("parent");
    cairn_core_base::jj::add_workspace(&jj, &store, &parent_ws, PARENT, "main", None).unwrap();
    let parent_tip = seal(&parent_ws, PARENT, "parent.rs");
    cairn_core_base::jj::tests::push_bookmark_to_origin(&jj, &store, PARENT);
    let child_ws = workspaces.path().join("child");
    cairn_core_base::jj::add_workspace(&jj, &store, &child_ws, CHILD, PARENT, None).unwrap();
    let child_tip = seal(&child_ws, CHILD, "child.rs");
    seed_job(&db, "parent", PARENT, "main").await;
    seed_job(&db, "child", CHILD, PARENT).await;

    assert_eq!(
        crate::orchestrator::base_advance::load_tracked_base_branches(&db, "proj-parent", "main")
            .await
            .unwrap(),
        vec![PARENT.to_string()],
        "a branch live work is cut from is tracked"
    );

    // A sibling's pull request into the parent is merged in GitHub's UI.
    let clone = outside.path().join("c");
    git(
        outside.path(),
        &[
            "clone",
            "-q",
            "--branch",
            PARENT,
            &origin_url,
            &clone.to_string_lossy(),
        ],
    );
    git(&clone, &["config", "user.email", "o@e.com"]);
    git(&clone, &["config", "user.name", "o"]);
    std::fs::write(clone.join("step3.rs"), "step 3\n").unwrap();
    git(&clone, &["add", "-A"]);
    git(
        &clone,
        &["commit", "-q", "-m", "Merge pull request #26 (step 3)"],
    );
    git(
        &clone,
        &["push", "-q", "origin", &format!("HEAD:refs/heads/{PARENT}")],
    );
    let landed = git_stdout(&clone, &["rev-parse", "HEAD"]);

    // While origin is known to be ahead, a read of the parent says STALE.
    let registry = &orch.base_branch_sync;
    registry.record_tip(
        "proj-parent",
        PARENT,
        &landed,
        Source::Push,
        registry.observe(),
    );
    let drift = known_drift(&orch, "proj-parent", &store, PARENT)
        .await
        .expect("the store is known to be behind");
    assert_eq!(drift.remote, landed);
    assert_eq!(drift.local.as_deref(), Some(parent_tip.as_str()));

    poll_project(
        &orch,
        "proj-parent",
        Path::new(&repo_path),
        &["main".to_string(), PARENT.to_string()],
    )
    .await;
    // Origin ahead of the store means a pull request may have merged outside
    // Cairn, so the poll asks the pull-request host to read it.
    outside_reads.expect_read("proj-parent", PARENT).await;
    sync(&orch, "proj-parent", PARENT).await;

    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&jj, &store, PARENT).as_deref(),
        Some(landed.as_str()),
        "one poll pass must bring the outside merge into the store's parent branch"
    );
    assert_eq!(
        known_drift(&orch, "proj-parent", &store, PARENT).await,
        None
    );

    // A child cut now starts from the new tip.
    let git_rev_parse = |revision: &str| {
        cairn_core_base::services::GitClient::rev_parse(
            &cairn_core_base::services::RealGitClient,
            Path::new(&repo_path),
            vec![revision.to_string()],
        )
        .ok()
        .filter(|sha| !sha.is_empty())
    };
    assert_eq!(
        cairn_core_base::jj::resolve_base_rev(&jj, &store, PARENT, git_rev_parse),
        landed,
        "a child created after the sync is cut from the new tip"
    );

    // The parent's move rewrites nothing on its own.
    assert_eq!(
        cairn_core_base::jj::bookmark_commit(&jj, &store, CHILD).as_deref(),
        Some(child_tip.as_str()),
        "the parent's move must not replay the child eagerly"
    );

    // A demand for the child carries it onto the advanced parent.
    use crate::orchestrator::base_advance::preparation::{prepare_branch, PreparationRequest};
    let request = PreparationRequest::for_run("proj-parent", CHILD, Some("child".to_string()));
    let prepared = prepare_branch(&orch, request)
        .await
        .unwrap_or_else(|refusal| panic!("the child's preparation was refused: {refusal}"));
    assert!(prepared.advanced, "the child was carried onto the new tip");
    assert_eq!(prepared.base_commit, landed);
    let tip = cairn_core_base::jj::bookmark_commit(&jj, &store, CHILD).unwrap();
    assert_eq!(
        tip, prepared.head_after,
        "the store holds the prepared child"
    );
    assert_ne!(tip, child_tip);
    assert!(
        cairn_core_base::jj::revset_descends_from(&jj, &store, &tip, &landed),
        "the prepared child descends from the advanced parent"
    );
}

// ---------------------------------------------------------------------------
// Publication against origin's copy of a store-owned branch.
// ---------------------------------------------------------------------------

/// A published parent integration branch with a child cut from it, so the
/// parent is a tracked base branch.
struct PublishedParent {
    _dirs: Vec<tempfile::TempDir>,
    orch: Orchestrator,
    jj: cairn_core_base::jj::JjEnv,
    store: PathBuf,
    repo_path: String,
    origin: PathBuf,
    parent_ws: PathBuf,
    published: String,
}

impl PublishedParent {
    async fn new(db_name: &str) -> Option<Self> {
        cairn_core_base::jj::tests::jj_bin()?;
        use cairn_core_base::jj::tests::{git, init_project};
        let origin = tempfile::tempdir().unwrap();
        let proj = tempfile::tempdir().unwrap();
        let workspaces = tempfile::tempdir().unwrap();
        git(origin.path(), &["init", "-q", "--bare", "-b", "main"]);
        init_project(proj.path());
        let origin_url = origin.path().to_string_lossy().into_owned();
        git(proj.path(), &["remote", "add", "origin", &origin_url]);
        git(proj.path(), &["push", "-q", "origin", "main"]);
        let repo_path = proj.path().to_string_lossy().into_owned();

        let db = cairn_core_base::storage::migrated_test_db(db_name).await;
        seed_project(&db, "proj-parent", &repo_path).await;
        let orch = real_jj_orchestrator(db);
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
        cairn_core_base::jj::ensure_project_store(&jj, &store, Path::new(&repo_path)).unwrap();

        let parent_ws = workspaces.path().join("parent");
        cairn_core_base::jj::add_workspace(&jj, &store, &parent_ws, PARENT, "main", None).unwrap();
        let fixture = Self {
            orch,
            jj,
            store,
            repo_path,
            origin: origin.path().to_path_buf(),
            parent_ws,
            published: String::new(),
            _dirs: vec![origin, proj, workspaces],
        };
        let published = fixture.seal("parent.rs");
        cairn_core_base::jj::tests::push_bookmark_to_origin(&fixture.jj, &fixture.store, PARENT);
        let child_ws = fixture._dirs[2].path().join("child");
        cairn_core_base::jj::add_workspace(
            &fixture.jj,
            &fixture.store,
            &child_ws,
            CHILD,
            PARENT,
            None,
        )
        .unwrap();
        let db = fixture.orch.db.local.clone();
        seed_job(&db, "parent", PARENT, "main").await;
        seed_job(&db, "child", CHILD, PARENT).await;
        Some(Self {
            published,
            ..fixture
        })
    }

    /// Seal a new file onto the parent's branch in the store, exported.
    fn seal(&self, file: &str) -> String {
        std::fs::write(self.parent_ws.join(file), format!("{file}\n")).unwrap();
        cairn_core_base::jj::seal(&self.jj, &self.parent_ws, &format!("edit {file}"), None)
            .unwrap();
        let tip = cairn_core_base::jj::bookmark_commit(&self.jj, &self.store, PARENT).unwrap();
        cairn_core_base::jj::export_git_verified(
            &self.jj,
            &self.store,
            true,
            "fixture",
            &[(PARENT, &tip)],
        )
        .unwrap();
        tip
    }

    /// Push a commit onto origin's `branch` from a clone Cairn knows nothing of.
    fn push_outside(&self, branch: &str, file: &str) -> String {
        use cairn_core_base::jj::tests::{git, git_stdout};
        let outside = tempfile::tempdir().unwrap();
        let clone = outside.path().join("c");
        git(
            outside.path(),
            &[
                "clone",
                "-q",
                "--branch",
                branch,
                &self.origin.to_string_lossy(),
                &clone.to_string_lossy(),
            ],
        );
        git(&clone, &["config", "user.email", "o@e.com"]);
        git(&clone, &["config", "user.name", "o"]);
        std::fs::write(clone.join(file), format!("{file}\n")).unwrap();
        git(&clone, &["add", "-A"]);
        git(&clone, &["commit", "-q", "-m", "pushed outside Cairn"]);
        git(
            &clone,
            &["push", "-q", "origin", &format!("HEAD:refs/heads/{branch}")],
        );
        git_stdout(&clone, &["rev-parse", "HEAD"])
    }

    fn origin_tip(&self, branch: &str) -> String {
        cairn_core_base::jj::tests::git_stdout(
            &self.origin,
            &["rev-parse", &format!("refs/heads/{branch}")],
        )
    }

    fn store_tip(&self) -> String {
        cairn_core_base::jj::bookmark_commit(&self.jj, &self.store, PARENT).unwrap()
    }

    async fn publish(&self) -> Result<(), String> {
        crate::orchestrator::base_advance::publish_managed_branch(
            &self.orch,
            &self.store,
            PARENT,
            crate::orchestrator::BatchAdmission::None,
        )
        .await
    }
}

/// The specimen of sink report #398: `main` advances, the parent owner's next
/// commit prepares the already-published parent onto it (every commit gets a
/// new id), and origin still holds the pre-rewrite tip, which the poll has just
/// confirmed. That tip is the store's own replaced publication, not drift: the
/// replay's publication goes ahead, as a sideways move leased on exactly that
/// tip.
///
/// A poll that asked origin before the publication and is answered after it
/// still holds the pre-rewrite tip; recording that answer last must not make
/// the store's own replaced publication read as drift again.
#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_replay_of_a_published_parent_is_published_over_its_old_tip() {
    let Some(f) = PublishedParent::new("base-advance-republish.db").await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let registry = &f.orch.base_branch_sync;
    poll_project(
        &f.orch,
        "proj-parent",
        Path::new(&f.repo_path),
        &["main".to_string(), PARENT.to_string()],
    )
    .await;
    assert_eq!(
        registry
            .snapshot("proj-parent", PARENT)
            .and_then(|state| state.remote_tip),
        Some(f.published.clone()),
        "the poll knows origin's parent is at the published tip"
    );
    let late_poll = registry.observe();

    let main = f.push_outside("main", "main-advance.rs");
    sync(&f.orch, "proj-parent", "main").await;
    assert_eq!(
        f.store_tip(),
        f.published,
        "main's move must not replay the parent eagerly"
    );

    // The parent owner's commit demands the current base, then publishes.
    use crate::orchestrator::base_advance::preparation::{
        prepare_branch, PreparationPurpose, PreparationRequest,
    };
    let request = PreparationRequest::new(
        "proj-parent",
        PARENT,
        Some("parent".to_string()),
        PreparationPurpose::OwnerCommit,
    );
    let prepared = prepare_branch(&f.orch, request)
        .await
        .unwrap_or_else(|refusal| panic!("the parent's preparation was refused: {refusal}"));
    assert!(prepared.advanced, "the parent was carried onto main");
    f.publish()
        .await
        .expect("the replay is published over the store's own old tip");
    let recorded = registry
        .snapshot("proj-parent", PARENT)
        .filter(|state| state.remote_tip_source == Some(Source::Publish))
        .and_then(|state| state.remote_tip)
        .expect("the publication is recorded");
    let tip = f.store_tip();
    assert_eq!(tip, prepared.head_after);
    assert_ne!(tip, f.published, "the replay rewrote the published parent");
    assert_eq!(recorded, tip, "the publication recorded the replayed tip");
    assert!(cairn_core_base::jj::revset_descends_from(
        &f.jj, &f.store, &tip, &main
    ));
    assert_eq!(f.origin_tip(PARENT), tip, "origin took the replay sideways");
    assert!(
        !registry.record_check(
            "proj-parent",
            PARENT,
            Some(f.published.clone()),
            Source::Poll,
            late_poll
        ),
        "the late poll's pre-publication answer is dropped"
    );
    assert_eq!(
        known_drift(&f.orch, "proj-parent", &f.store, PARENT).await,
        None
    );
    assert_eq!(
        f.orch
            .base_branch_sync
            .snapshot("proj-parent", PARENT)
            .and_then(|state| state.last_error),
        None,
        "no sync recorded the replaced publication as a divergence"
    );
}

/// cairn/7558: child pull requests on GitHub target their parent's branch, so a
/// carry of the parent that stays in the store is the commit a GitHub merge
/// into the parent forks from. While an open remote PR targets the parent, the
/// carry is published in the same preparation and origin equals the store;
/// with none, the carry stays local until the branch's next publication.
#[tokio::test(flavor = "multi_thread")]
async fn a_carried_parent_is_published_while_an_open_child_pr_targets_it() {
    let Some(f) = PublishedParent::new("carry-publishes-parent.db").await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    use crate::orchestrator::base_advance::preparation::{prepare_branch, PreparationRequest};
    let f = &f;
    let carry = |expected_base: String| async move {
        let sync = f.orch.base_branch_sync.snapshot("proj-parent", "main");
        assert_eq!(
            cairn_core_base::jj::default_base_commit(&f.jj, &f.store, "main")
                .unwrap()
                .as_deref(),
            Some(expected_base.as_str()),
            "the default sync must install the outside advance before the carry: {sync:?}"
        );
        let request =
            PreparationRequest::for_check("proj-parent", PARENT, Some("parent".to_string()));
        let prepared = prepare_branch(&f.orch, request)
            .await
            .unwrap_or_else(|refusal| panic!("the parent's preparation was refused: {refusal}"));
        assert_eq!(prepared.base_commit, expected_base);
        assert!(
            prepared.advanced,
            "the parent was carried onto main: {prepared:?}"
        );
        assert_eq!(f.store_tip(), prepared.head_after);
        prepared
    };

    let first_main = f.push_outside("main", "main-one.rs");
    sync(&f.orch, "proj-parent", "main").await;
    let first = carry(first_main.clone()).await;
    assert!(cairn_core_base::jj::revset_descends_from(
        &f.jj,
        &f.store,
        &first.head_after,
        &first_main
    ));
    assert_eq!(
        f.origin_tip(PARENT),
        f.published,
        "with no open remote PR on or into the parent, the carry stays in the store"
    );

    f.orch
        .db
        .local
        .execute(
            "INSERT INTO merge_requests
             (id, job_id, project_id, title, source_branch, target_branch, status, is_local, opened_at, updated_at)
             VALUES ('mr-child', 'child', 'proj-parent', 'Child', ?1, ?2, 'open', 0, 1, 1)",
            params![CHILD, PARENT],
        )
        .await
        .unwrap();
    let second_main = f.push_outside("main", "main-two.rs");
    sync(&f.orch, "proj-parent", "main").await;
    let second = carry(second_main.clone()).await;
    assert!(
        !second
            .warnings
            .iter()
            .any(|warning| warning.contains("publishing it failed")),
        "{:?}",
        second.warnings
    );
    assert!(cairn_core_base::jj::revset_descends_from(
        &f.jj,
        &f.store,
        &second.head_after,
        &second_main
    ));
    assert_eq!(
        f.origin_tip(PARENT),
        f.store_tip(),
        "the parent a child PR targets is on origin exactly as the store carried it"
    );
}

/// The store's commit and a commit pushed to origin outside Cairn, both on
/// `PARENT`, and a two-parent merge of them made outside Cairn too.
fn split_parent_and_outside_merge(f: &PublishedParent) -> (String, String, String) {
    use cairn_core_base::jj::tests::{git, git_stdout};
    let store_side = f.seal("store-side.rs");
    let origin_side = f.push_outside(PARENT, "origin-side.rs");
    let repo = Path::new(&f.repo_path);
    git(
        repo,
        &[
            "fetch",
            "-q",
            &f.origin.to_string_lossy(),
            &format!("refs/heads/{PARENT}"),
        ],
    );
    let tree = git_stdout(
        repo,
        &["merge-tree", "--write-tree", &store_side, &origin_side],
    );
    let merge = git_stdout(
        repo,
        &[
            "-c",
            "user.name=o",
            "-c",
            "user.email=o@e.com",
            "commit-tree",
            &tree,
            "-p",
            &store_side,
            "-p",
            &origin_side,
            "-m",
            "merged outside Cairn",
        ],
    );
    (store_side, origin_side, merge)
}

/// cairn/7558's recovery: the store's name was conflicted between its own
/// carry and origin's GitHub merge, and origin then held a merge of both. The
/// fast-forward takes that merge and settles the name, since it drops nothing,
/// rather than refusing for the conflict.
#[tokio::test(flavor = "multi_thread")]
async fn a_conflicted_name_is_settled_onto_an_origin_copy_holding_every_version() {
    let Some(f) = PublishedParent::new("origin-settles-conflicted-name.db").await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    use cairn_core_base::jj::tests::git;
    let (store_side, origin_side, merge) = split_parent_and_outside_merge(&f);
    // Importing origin's move of a bookmark the store also moved conflicts it.
    f.jj.run(
        &f.store,
        &[
            "git",
            "fetch",
            "--remote",
            "origin",
            "--branch",
            PARENT,
            "--ignore-working-copy",
        ],
        "test: import origin's move",
    )
    .unwrap();
    let mut sides = vec![store_side.clone(), origin_side.clone()];
    sides.sort();
    assert_eq!(
        cairn_vcs::local_bookmark_targets(&f.store, PARENT).unwrap(),
        sides,
        "the fixture's name is conflicted between both versions"
    );
    git(
        Path::new(&f.repo_path),
        &[
            "push",
            "-q",
            &f.origin.to_string_lossy(),
            &format!("{merge}:refs/heads/{PARENT}"),
        ],
    );

    let answer = fast_forward_now(&f.orch, "proj-parent", PARENT)
        .await
        .unwrap_or_else(|error| panic!("the settling take was refused: {error}"));
    assert!(answer.starts_with("Settled "), "{answer}");
    for version in [&store_side, &origin_side] {
        assert!(answer.contains(short(version)), "{answer}");
    }
    assert_eq!(
        cairn_vcs::local_bookmark_targets(&f.store, PARENT).unwrap(),
        vec![merge.clone()],
        "the name is settled on origin's merge"
    );
    assert_eq!(f.origin_tip(PARENT), merge);
}

/// When the store and origin each hold a commit the other lacks, the remedy
/// that loses nothing: one two-parent merge, the store's tip first, pushed to
/// origin as a fast-forward and taken into the store. Neither side is
/// rewritten.
#[tokio::test(flavor = "multi_thread")]
async fn merge_origin_combines_a_diverged_branch_without_rewriting_either_side() {
    let Some(f) = PublishedParent::new("merge-origin-divergence.db").await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    use cairn_core_base::jj::tests::git_stdout;
    let store_side = f.seal("store-side.rs");
    let origin_side = f.push_outside(PARENT, "origin-side.rs");
    let refused = fast_forward_now(&f.orch, "proj-parent", PARENT).await;
    assert!(
        format!("{refused:?}").contains("merge-origin"),
        "the divergence names the merge remedy: {refused:?}"
    );
    assert_eq!(f.store_tip(), store_side, "the fast-forward moved nothing");
    // The integration branch is the head of its own open pull request.
    f.orch
        .db
        .local
        .execute(
            "INSERT INTO merge_requests
             (id, job_id, project_id, title, source_branch, target_branch, status, is_local,
              head_sha, opened_at, updated_at)
             VALUES ('mr-parent', 'parent', 'proj-parent', 'Parent', ?1, 'main', 'open', 0, ?2, 1, 1)",
            params![PARENT, store_side.as_str()],
        )
        .await
        .unwrap();

    let answer =
        crate::orchestrator::base_advance::merge_origin_into_branch(&f.orch, "proj-parent", PARENT)
            .await
            .unwrap_or_else(|error| panic!("the merge was refused: {error}"));
    let merge = f.store_tip();
    assert!(
        answer.contains("the store and origin now agree"),
        "{answer}"
    );
    assert_eq!(
        f.origin_tip(PARENT),
        merge,
        "origin fast-forwarded to the merge"
    );
    assert_eq!(
        f.orch
            .db
            .local
            .query_opt_text(
                "SELECT head_sha FROM merge_requests WHERE id = 'mr-parent'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
        Some(merge.as_str()),
        "the branch's open pull request names the head the store took"
    );
    let parents = git_stdout(
        Path::new(&f.repo_path),
        &["rev-list", "--parents", "-n", "1", &merge],
    );
    assert_eq!(
        parents.split_whitespace().skip(1).collect::<Vec<_>>(),
        vec![store_side.as_str(), origin_side.as_str()],
        "the merge's parents are the store's tip, then origin's, both unrewritten"
    );
    for file in ["store-side.rs", "origin-side.rs", "parent.rs"] {
        git_stdout(
            Path::new(&f.repo_path),
            &["cat-file", "-e", &format!("{merge}:{file}")],
        );
    }
    assert_eq!(
        known_drift(&f.orch, "proj-parent", &f.store, PARENT).await,
        None
    );
}

/// And when origin's extra commit is a pure fast-forward, the publication's
/// re-check takes it and goes ahead.
#[tokio::test(flavor = "multi_thread")]
async fn publishing_takes_an_outside_fast_forward_first() {
    let Some(f) = PublishedParent::new("publish-takes-fast-forward.db").await else {
        eprintln!("skipping: jj not resolvable");
        return;
    };
    let outside = f.push_outside(PARENT, "outside.rs");
    let registry = &f.orch.base_branch_sync;
    registry.record_tip(
        "proj-parent",
        PARENT,
        &outside,
        Source::Push,
        registry.observe(),
    );

    f.publish().await.unwrap();
    assert_eq!(f.store_tip(), outside);
    assert_eq!(f.origin_tip(PARENT), outside);
}

#[test]
fn origin_scaffolding_is_a_named_refusal_not_an_infrastructure_failure() {
    let message = format!(
        "{}: origin's `agent/example` at {NEW} carries jj conflict scaffolding \
         (JJ-CONFLICT-README, .jjconflict-base-0); nothing was taken. \
         Repair the tree on origin, then retry.",
        cairn_core_base::jj::ORIGIN_SCAFFOLDING_REFUSAL,
    );
    let error = SyncError {
        at: at(100),
        phase: Phase::Sync,
        message: message.clone(),
    };
    assert_eq!(
        fast_forward_sync_failure("agent/example", &error).unwrap(),
        format!("Fast-forward refused: {message}")
    );
    let state = BranchSync {
        last_error: Some(error.clone()),
        ..Default::default()
    };
    assert_eq!(
        stale_reason(&state, at(110)),
        format!("fast-forward refused: {message}")
    );
    for error in [
        SyncError {
            phase: Phase::Check,
            ..error.clone()
        },
        SyncError {
            message: "git could not run".into(),
            ..error.clone()
        },
        SyncError {
            message: cairn_core_base::jj::CONFLICT_SCAFFOLDING_EXPORT_REFUSAL.into(),
            ..error
        },
    ] {
        assert!(fast_forward_sync_failure("agent/example", &error).is_err());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn origin_scaffolding_refusal_reaches_the_rebase_action_and_freshness_read() {
    let f = PublishedParent::new("origin-scaffolding-refusal.db")
        .await
        .expect("real jj required");
    let outside = f.push_outside(PARENT, "JJ-CONFLICT-README");
    let answer = fast_forward_now(&f.orch, "proj-parent", PARENT)
        .await
        .expect("a content refusal must not be an infrastructure error");
    assert!(answer.starts_with("Fast-forward refused:"), "{answer}");
    for detail in [
        PARENT,
        &outside,
        "JJ-CONFLICT-README",
        "nothing was taken",
        "Repair the tree on origin",
    ] {
        assert!(answer.contains(detail), "{answer}");
    }
    assert_eq!(f.store_tip(), f.published);
    for name in [
        format!("refs/heads/{PARENT}"),
        format!("refs/remotes/origin/{PARENT}"),
    ] {
        assert_eq!(
            read_ref(Path::new(&f.repo_path), &name).as_deref(),
            Some(f.published.as_str())
        );
    }
}
